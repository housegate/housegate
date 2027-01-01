package rewriter

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/housegate/housegate/pkg/chproto"
	pb "github.com/housegate/rewriter-proto/gen/pb"
)

// ReadModeSettingKey is the per-query ClickHouse custom setting that selects
// the storage-integrity read mode (Spec G D1). Like the other SQL_x_* keys
// it is read by housegate and forwarded unchanged (ClickHouse accepts it
// under custom_settings_prefixes = SQL_).
const ReadModeSettingKey = "SQL_x_read_mode"

// ReadMode selects which physical surface an SI table read resolves to.
type ReadMode string

const (
	ReadModeSafe         ReadMode = "safe"          // hg_safe only
	ReadModeUnsafeLatest ReadMode = "unsafe_latest" // hg_safe ∪ hg_unsafe minus promoted-not-yet-cleaned parts
)

// DefaultReservedRowIDColumn is the protocol row-identity column hidden
// from the logical surface (Spec G D3).
const DefaultReservedRowIDColumn = "_hg_row_id"

// ParseReadMode parses a setting/config value. Surrounding whitespace and
// the '…' / "…" quoting clickhouse-go's CustomSetting adds are stripped.
// Empty is an error -- callers decide their own default.
func ParseReadMode(raw string) (ReadMode, error) {
	v := strings.Trim(strings.TrimSpace(raw), "\"'")
	v = strings.TrimSpace(v)
	switch ReadMode(v) {
	case ReadModeSafe, ReadModeUnsafeLatest:
		return ReadMode(v), nil
	}
	return "", fmt.Errorf("%s: invalid value %q (want 'safe' or 'unsafe_latest')", ReadModeSettingKey, raw)
}

// StorageIntegrityArgsSource is the port through which the rewriter obtains
// the storage_integrity block of a rewrite request. Core owns the port and
// forwards the block; the storage-integrity package that owns the table state
// implements it (internal design doc 2026-12-16-repo-consolidation), so this
// package builds no block and imports no table-state type.
type StorageIntegrityArgsSource interface {
	// Begin starts one statement. sentioRewriter calls it once per Rewrite,
	// before it builds the statement's database map and remote routing, so
	// a source that takes a snapshot of its state takes it before anything
	// else of the statement is read. ctx is the Rewrite context, sql the
	// client's statement. A nil pass builds no block and changes no route.
	// An error fails the statement closed.
	Begin(ctx context.Context, sql string) (StorageIntegrityArgsPass, error)
}

// StorageIntegrityArgsPass yields the storage_integrity blocks of one
// statement, all from the state Begin took.
type StorageIntegrityArgsPass interface {
	// LocalizeRoutes is called once, after the remote routing of the
	// statement is built and before the first request. logicalToRemote is
	// the logical-database-to-remote-upstream index of this statement only;
	// the pass may delete entries from it, and the request then routes those
	// databases locally.
	LocalizeRoutes(logicalToRemote map[string]string)
	// First returns the block of the first request for the effective read
	// mode ("" means safe). A nil block sends none, which the rewriter
	// accepts only with storage integrity disabled. An error fails the
	// statement before any request is sent.
	First(mode ReadMode) (*pb.StorageIntegrityArgs, error)
	// Second is called at most once, and only with storage integrity enabled,
	// after a first request in unsafe_latest mode that First built a block
	// for was answered with Success. accessed is the sorted, de-duplicated
	// list of the logical ids the engine flagged as storage-integrity
	// tables. It returns the block of a second request, or nil when the
	// first answer stands. An error fails the statement; the first answer is
	// then discarded.
	Second(mode ReadMode, accessed []string) (*pb.StorageIntegrityArgs, error)
}

// StorageIntegrityOptions is the read-surface slice of rewriter.Options.
type StorageIntegrityOptions struct {
	// Enabled is storage_integrity.enabled. It activates fail-closed handling
	// and the contract-V2 acknowledgement gate on every answer, independent
	// of how many tables are Active (spec 2026-09-24 H6).
	Enabled bool
	// Args builds the storage_integrity block of every request. Nil sends no
	// block and leaves the remote routing as built, which is what a server
	// without storage integrity does. Required when Enabled: an enabled
	// rewriter refuses every statement it has no block for.
	Args            StorageIntegrityArgsSource
	DefaultReadMode ReadMode // "" → safe
	// InsertLaneEnabled is true when the SI ingress plugin is wired (it then
	// owns INSERT admission). When false, an INSERT whose accessed tables
	// include an SI table is rejected here (plan deviation D-1).
	InsertLaneEnabled bool
}

// storageIntegrityInsertLaneDisabledMessage is the refusal for an INSERT into
// a storage-integrity table on a server without the signed ingress lane. Only
// INSERT reaches it: the engines refuse every other statement on an SI table
// with their own append-only or reference message (housegate/housegate#323),
// so the lane is named only where it is the actionable route.
func storageIntegrityInsertLaneDisabledMessage(key string) string {
	return "storage-integrity table " + key +
		" accepts INSERT only through the signed statement lane, which is not enabled on this server"
}

type readModeCtxKey struct{}

// WithReadMode attaches the per-query read mode (from SQL_x_read_mode).
func WithReadMode(ctx context.Context, m ReadMode) context.Context {
	return context.WithValue(ctx, readModeCtxKey{}, m)
}

// ReadModeFromContext returns the per-query read mode, if any.
func ReadModeFromContext(ctx context.Context) (ReadMode, bool) {
	m, ok := ctx.Value(readModeCtxKey{}).(ReadMode)
	return m, ok && m != ""
}

// RejectedError is a rewrite outcome that MUST reach the client as an
// Exception (the plugin fails closed on it) instead of falling open to
// the original SQL. Used for every non-Success engine answer (spec
// 2026-09-26 T8), every storage-integrity rejection (reserved column,
// non-lane write, unavailable read mode), and every transport or
// availability failure except under rewriter.fail_open_on_unavailable with
// storage integrity disabled.
type RejectedError struct {
	Code    pb.RewriteCode
	Message string
	Cause   error
}

func (e *RejectedError) Error() string {
	return chproto.RewriterRefusalPrefix + e.Code.String() + "): " + e.Message
}

func (e *RejectedError) Unwrap() error {
	return e.Cause
}

// UnavailableError marks a rewrite failure classified as the rewriter being
// unreachable: a connect failure, a closed rewriter, or a deadline or
// cancellation that fired before the request was sent (spec 2026-09-26 T8,
// review M1). It is the only failure rewriter.fail_open_on_unavailable may
// forward past. The classification is a bounded heuristic, not a proof: the
// gRPC backend requires both that the request message never reached the
// transport and that the status is a transport code (Unavailable,
// DeadlineExceeded, Canceled). A request queued into a transport that then
// dies counts as sent (a rejection); a deadline that expires while a very
// large request is still being serialised or flow-controlled counts as
// unavailable. Every other backend error is treated as a rejection.
type UnavailableError struct {
	Cause error
}

func (e *UnavailableError) Error() string {
	if e.Cause == nil {
		return "rewriter unavailable"
	}
	return "rewriter unavailable: " + e.Cause.Error()
}

func (e *UnavailableError) Unwrap() error { return e.Cause }

// storageIntegrityAccessedIDs returns the sorted, de-duplicated logical ids of
// the SI-flagged accessed tables.
func storageIntegrityAccessedIDs(tables []*pb.AccessedTable) []string {
	seen := map[string]bool{}
	var out []string
	for _, t := range tables {
		if !t.GetIsStorageIntegrity() {
			continue
		}
		db := t.GetLogicalDatabase()
		if db == "" {
			db = t.GetOriginalDatabase()
		}
		id := t.GetOriginalTable()
		if db != "" {
			id = db + "." + id
		}
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

// storageIntegrityAccess returns the first SI-flagged accessed table's
// logical "db.table" key and whether one exists.
func storageIntegrityAccess(tables []*pb.AccessedTable) (string, bool) {
	for _, t := range tables {
		if t.GetIsStorageIntegrity() {
			db := t.GetLogicalDatabase()
			if db == "" {
				db = t.GetOriginalDatabase()
			}
			if db == "" {
				return t.GetOriginalTable(), true
			}
			return db + "." + t.GetOriginalTable(), true
		}
	}
	return "", false
}
