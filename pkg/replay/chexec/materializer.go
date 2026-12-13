// Package chexec is the ClickHouse-backed materializer for the replay verifier
// (design Appendix C.3). It plugs into payloadexec.Executor via the Materializer
// seam: for each payload-local INSERT it executes the statement on a real
// (pinned) ClickHouse scratch table and reads the materialized rows back, so the
// computed state root reflects ClickHouse's own materialization (type coercion,
// defaults, future JSON shredding) rather than a wire-side approximation. All
// part -> partition -> state-root assembly stays in payloadexec; this package
// only supplies rows.
//
// MVP scope: payload-local INSERTs over the scalar whitelist. It materializes a
// fresh scratch table per statement ("materialize only the new block in an empty
// scratch table"), reads the rows back, and drops it. NewMaterializer keeps its
// scratch tables in the connection's default database; NewMaterializerIn keeps
// them in a named database under a prefix (spec 2026-10-14 §8.5: a member's
// replay scratch lives in hg_rstage under its node-id prefix, which its startup
// sweep drops). NewMaterializerInWithStoragePolicy additionally pins that
// scratch to the member storage policy (spec §8.1), while both older
// constructors retain their default-policy SQL. The heavy pre-state mechanics (FREEZE/ATTACH,
// mutation scratch) of Appendix C.5 remain out of scope.
package chexec

import (
	"context"
	"fmt"
	"math/big"
	"reflect"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/housegate/housegate/pkg/replay"
	"github.com/housegate/housegate/pkg/replay/nativepayload"
	"github.com/housegate/housegate/pkg/replay/payloadexec"
)

// rowIDColumn is the reserved physical row-instance identity column (§5.2).
const rowIDColumn = "_hg_row_id"

// Materializer implements payloadexec.Materializer against a real ClickHouse.
type Materializer struct {
	networkID string
	conn      clickhouse.Conn
	// database and prefix place the replay scratch tables: both empty for
	// NewMaterializer (unqualified _hg_replay_scratch_<n> in the connection's
	// default database), both set by NewMaterializerIn
	// (`<database>`.`<prefix>replay_<n>`).
	database      string
	prefix        string
	storagePolicy string // empty preserves both legacy constructors verbatim
	counter       atomic.Uint64
}

var _ payloadexec.Materializer = (*Materializer)(nil)

var (
	materializerDatabasePattern      = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)
	materializerPrefixPattern        = regexp.MustCompile(`^[A-Za-z0-9_-]{1,96}$`)
	materializerStoragePolicyPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)
)

// NewMaterializer builds a ClickHouse-backed materializer. networkID must match
// the executor it is wired into (it derives the same _hg_row_id). Its scratch
// tables are the unqualified _hg_replay_scratch_<n> of the connection's
// default database.
func NewMaterializer(networkID string, conn clickhouse.Conn) *Materializer {
	return &Materializer{networkID: networkID, conn: conn}
}

// NewMaterializerIn is NewMaterializer whose scratch tables are
// `<database>`.`<prefix>replay_<n>` (n = 1, 2, … per materializer) in every
// CREATE, INSERT, read-back and drop-on-exit, so a stage-3 member keeps its
// replay scratch in hg_rstage under its own prefix (spec 2026-10-14 §8.5, last
// paragraph). The database must exist; nothing here creates it. Both names
// are interpolated into SQL, so the database must match [a-z_][a-z0-9_]* and
// the prefix [A-Za-z0-9_-]{1,96}.
func NewMaterializerIn(networkID string, conn clickhouse.Conn, database, prefix string) (*Materializer, error) {
	if !materializerDatabasePattern.MatchString(database) {
		return nil, fmt.Errorf("chexec: materializer database %q must match [a-z_][a-z0-9_]*", database)
	}
	if !materializerPrefixPattern.MatchString(prefix) {
		return nil, fmt.Errorf("chexec: materializer prefix %q must match [A-Za-z0-9_-]{1,96}", prefix)
	}
	return &Materializer{networkID: networkID, conn: conn, database: database, prefix: prefix}, nil
}

// NewMaterializerInWithStoragePolicy keeps replay scratch on the named policy.
// NewMaterializer and NewMaterializerIn retain their exact default-policy SQL.
// Policy existence is checked by ClickHouse at CREATE; a missing policy fails
// closed, without retrying on the default disk. The caller provisions the policy.
func NewMaterializerInWithStoragePolicy(networkID string, conn clickhouse.Conn, database, prefix, storagePolicy string) (*Materializer, error) {
	m, err := NewMaterializerIn(networkID, conn, database, prefix)
	if err != nil {
		return nil, err
	}
	if !materializerStoragePolicyPattern.MatchString(storagePolicy) {
		return nil, fmt.Errorf("chexec: materializer storage policy %q must match [A-Za-z_][A-Za-z0-9_]{0,127}", storagePolicy)
	}
	m.storagePolicy = storagePolicy
	return m, nil
}

// scratchTable is one replay scratch table: name for error texts, ref for SQL.
type scratchTable struct {
	name string
	ref  string
}

// nextScratch names this materializer's next scratch table.
func (m *Materializer) nextScratch() scratchTable {
	n := m.counter.Add(1)
	if m.database == "" {
		name := fmt.Sprintf("_hg_replay_scratch_%d", n)
		return scratchTable{name: name, ref: quoteIdent(name)}
	}
	table := fmt.Sprintf("%sreplay_%d", m.prefix, n)
	return scratchTable{name: m.database + "." + table, ref: quoteIdent(m.database) + "." + quoteIdent(table)}
}

// Materialize executes one payload-local INSERT on a fresh scratch table and
// returns the rows ClickHouse actually materialized. _hg_row_id is the
// deterministic id the agent would have injected (§5.2); partition assignment
// and RawBytes are carried from the signed wire payload (keyed by row id) so the
// root stays comparable to the in-process executor, while the row VALUES come
// from ClickHouse's read-back.
func (m *Materializer) Materialize(ctx context.Context, schema payloadexec.TableSchema, st replay.PreparedStatement) ([]payloadexec.Row, error) {
	decoded, err := decodeRows(ctx, schema, st)
	if err != nil {
		return nil, err
	}
	for ordinal := range decoded {
		decoded[ordinal].RowID = payloadexec.RowID(m.networkID, schema.TableID, st.StatementID, uint64(ordinal))
	}
	if len(decoded) == 0 {
		return decoded, nil // no-op insert: nothing for ClickHouse to materialize
	}

	wire := make(map[string]payloadexec.Row, len(decoded))
	for _, r := range decoded {
		wire[string(r.RowID)] = r
	}

	scratch := m.nextScratch()
	// Register cleanup before CREATE: a CREATE that commits server-side but
	// returns a client error (timeout/reset) would otherwise leak the table.
	// DROP ... IF EXISTS is a no-op if the CREATE never landed.
	defer func() { _ = m.conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+scratch.ref) }()
	if err := m.createScratch(ctx, scratch, schema); err != nil {
		return nil, err
	}

	if err := m.insertRows(ctx, scratch, decoded); err != nil {
		return nil, err
	}
	return m.readBack(ctx, scratch, schema, wire)
}

// decodeRows selects the wire decoder from the statement's signed
// payload_format. Native is the production SI lane; explicit CSVWithNames is
// kept for legacy executor tests. An empty format is never inferred.
func decodeRows(_ context.Context, schema payloadexec.TableSchema, st replay.PreparedStatement) ([]payloadexec.Row, error) {
	switch st.PayloadFormat {
	case nativepayload.PayloadFormat:
		if st.ClientRevision == 0 {
			return nil, fmt.Errorf("statement %s: native payload requires client_revision", st.StatementID)
		}
		return nativepayload.Decode(schema, int(st.ClientRevision), st.Payload)
	case payloadexec.PayloadFormatCSVWithNames:
		return payloadexec.DecodeCSV(st.Payload, schema)
	default:
		return nil, fmt.Errorf("statement %s: unsupported payload_format %q", st.StatementID, st.PayloadFormat)
	}
}

func (m *Materializer) createScratch(ctx context.Context, table scratchTable, schema payloadexec.TableSchema) error {
	// Validate every column type against the supported set before interpolating
	// it into DDL: defense-in-depth against a malformed anchored-DDL type, and a
	// clear error instead of a confusing read-back scan failure later.
	for _, c := range schema.Columns {
		if !supportedColumnType(c.Type) {
			return fmt.Errorf("unsupported column type %q for ClickHouse executor (column %q)", c.Type, c.Name)
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE %s (%s FixedString(32)", table.ref, rowIDColumn)
	for _, c := range schema.Columns {
		fmt.Fprintf(&b, ", %s %s", quoteIdent(c.Name), c.Type)
	}
	b.WriteString(") ENGINE = MergeTree ORDER BY tuple()")
	if m.storagePolicy != "" {
		fmt.Fprintf(&b, " SETTINGS storage_policy = '%s'", m.storagePolicy)
	}
	if err := m.conn.Exec(ctx, b.String()); err != nil {
		return fmt.Errorf("create scratch table %s: %w", table.name, err)
	}
	return nil
}

func (m *Materializer) insertRows(ctx context.Context, table scratchTable, rows []payloadexec.Row) error {
	batch, err := m.conn.PrepareBatch(ctx, "INSERT INTO "+table.ref)
	if err != nil {
		return fmt.Errorf("prepare insert batch: %w", err)
	}
	for i, r := range rows {
		args := make([]any, 0, len(r.Values)+1)
		args = append(args, r.RowID)
		args = append(args, r.Values...)
		if err := batch.Append(args...); err != nil {
			return fmt.Errorf("append row %d: %w", i, err)
		}
	}
	if err := batch.Send(); err != nil {
		return fmt.Errorf("send insert batch: %w", err)
	}
	return nil
}

func (m *Materializer) readBack(ctx context.Context, table scratchTable, schema payloadexec.TableSchema, wire map[string]payloadexec.Row) ([]payloadexec.Row, error) {
	var sel strings.Builder
	sel.WriteString("SELECT ")
	sel.WriteString(rowIDColumn)
	for _, c := range schema.Columns {
		sel.WriteString(", ")
		sel.WriteString(quoteIdent(c.Name))
	}
	fmt.Fprintf(&sel, " FROM %s", table.ref)

	chRows, err := m.conn.Query(ctx, sel.String())
	if err != nil {
		return nil, fmt.Errorf("read-back query: %w", err)
	}
	defer chRows.Close()

	out := make([]payloadexec.Row, 0, len(wire))
	for chRows.Next() {
		var rid []byte
		dests := make([]any, len(schema.Columns)+1)
		dests[0] = &rid
		holders := make([]any, len(schema.Columns))
		for i, c := range schema.Columns {
			p, err := newScanDest(c.Type)
			if err != nil {
				return nil, err
			}
			dests[i+1] = p
			holders[i] = p
		}
		if err := chRows.Scan(dests...); err != nil {
			return nil, fmt.Errorf("read-back scan: %w", err)
		}
		src, ok := wire[string(rid)]
		if !ok {
			return nil, fmt.Errorf("read-back row id %x not found among inserted rows", rid)
		}
		values := make([]any, len(schema.Columns))
		for i := range schema.Columns {
			v, err := derefScan(schema.Columns[i].Type, holders[i])
			if err != nil {
				return nil, err
			}
			values[i] = v
		}
		out = append(out, payloadexec.Row{
			RowID:       append([]byte(nil), rid...),
			Values:      values,
			PartitionID: src.PartitionID,
			RawBytes:    src.RawBytes,
		})
	}
	if err := chRows.Err(); err != nil {
		return nil, fmt.Errorf("read-back rows: %w", err)
	}
	if len(out) != len(wire) {
		return nil, fmt.Errorf("read-back returned %d rows, inserted %d", len(out), len(wire))
	}
	return out, nil
}

// supportedColumnType reports whether the executor can materialize and read
// back a column of this ClickHouse type. Spec Q Q-D1: it is a reader of the one
// column-type authority rather than a list of its own, because the private list
// it replaced accepted parameter spellings by prefix match that neither the
// authority nor the Native decoder admits.
func supportedColumnType(typeName string) bool {
	return payloadexec.SupportedColumnType(typeName)
}

// newScanDest returns a pointer of the Go type clickhouse-go scans this column
// into. The type comes from the authority, so ClickHouse read-back and Native
// decode hand lthash identical value types for the same row and the canonical
// element bytes agree across the two lanes. FixedString(N) scans into []byte
// (exactly N bytes, NUL-padded) to match parseFixedString.
//
// A Nullable(T) column scans into a pointer to a pointer: clickhouse-go leaves
// the inner pointer nil for NULL. Two inner types differ: *big.Int is already
// a pointer, so its destination is **big.Int as for the plain column, and
// clickhouse-go's FixedString has no **[]byte case, so Nullable(FixedString)
// scans through **string.
func newScanDest(typeName string) (any, error) {
	profile, err := payloadexec.ResolveColumnProfile(typeName)
	if err != nil {
		return nil, fmt.Errorf("chexec: unsupported column type %q for ClickHouse read-back: %w", typeName, err)
	}
	return reflect.New(scanType(profile)).Interface(), nil
}

var stringType = reflect.TypeOf("")

func scanType(profile payloadexec.ColumnProfile) reflect.Type {
	switch {
	case !profile.Nullable, profile.GoType.Kind() == reflect.Pointer:
		return profile.GoType
	case profile.Family == payloadexec.FamilyFixedString:
		return reflect.PointerTo(stringType)
	default:
		return reflect.PointerTo(profile.GoType)
	}
}

// derefScan unwraps a read-back destination and applies the lane-specific
// normalization the ClickHouse driver makes necessary. It dispatches on the
// authority's family and fails closed on any family it has no rule for, so a
// type admitted into the profile without a read-back decision cannot silently
// produce a differently-shaped value than the Native lane.
func derefScan(typeName string, p any) (any, error) {
	profile, err := payloadexec.ResolveColumnProfile(typeName)
	if err != nil {
		return nil, fmt.Errorf("chexec: unsupported column type %q for ClickHouse read-back: %w", typeName, err)
	}
	want := scanType(profile)
	holder := reflect.ValueOf(p)
	if holder.Kind() != reflect.Pointer || holder.IsNil() || holder.Elem().Type() != want {
		return nil, fmt.Errorf("chexec: scan destination %T does not match the profile value type %s for column type %q", p, want, typeName)
	}
	elem := holder.Elem()
	if profile.Nullable {
		if elem.IsNil() {
			return nil, nil // NULL: the untyped nil, as on the Native lane
		}
		if profile.GoType.Kind() != reflect.Pointer {
			elem = elem.Elem()
		}
		if profile.Family == payloadexec.FamilyFixedString {
			elem = reflect.ValueOf([]byte(elem.String()))
		}
	}
	value := elem.Interface()

	switch profile.Family {
	case payloadexec.FamilyString, payloadexec.FamilyBool,
		payloadexec.FamilyFloat, payloadexec.FamilyUInt, payloadexec.FamilyInt,
		payloadexec.FamilyUUID:
		return value, nil
	case payloadexec.FamilyFixedString:
		// Defensive copy: clickhouse-go's FixedString column aliases a shared
		// row buffer. The []byte flows through lthash's []byte->kindString path,
		// matching the in-process parseFixedString encoding.
		b := append([]byte(nil), value.([]byte)...)
		if len(b) != profile.FixedStringWidth {
			return nil, fmt.Errorf("chexec: %s read back %d bytes", typeName, len(b))
		}
		return b, nil
	case payloadexec.FamilyDate, payloadexec.FamilyDate32:
		// clickhouse-go preserves Date's calendar day but relocates its midnight
		// into the server/user timezone. Rebuild that calendar value at UTC
		// midnight so Date's day commitment is independent of the executor
		// session timezone and matches nativepayload.
		year, month, day := value.(time.Time).Date()
		return time.Date(year, month, day, 0, 0, 0, 0, time.UTC), nil
	case payloadexec.FamilyDateTime, payloadexec.FamilyDateTime64:
		return value.(time.Time).UTC(), nil
	case payloadexec.FamilyWideInt, payloadexec.FamilyWideUInt:
		n, ok := value.(*big.Int)
		if !ok || n == nil {
			return nil, fmt.Errorf("chexec: %s read back no integer", typeName)
		}
		n = new(big.Int).Set(n)
		if err := payloadexec.CheckWideIntRange(profile, n); err != nil {
			return nil, fmt.Errorf("chexec: %w", err)
		}
		return n, nil
	default:
		return nil, fmt.Errorf("chexec: no read-back normalization defined for column family %q (type %q)", profile.Family, typeName)
	}
}

func quoteIdent(name string) string {
	// ClickHouse also interprets backslash escapes inside quoted identifiers.
	name = strings.ReplaceAll(name, "\\", "\\\\")
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}
