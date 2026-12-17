package sirewrite

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	pb "github.com/housegate/rewriter-proto/gen/pb"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/sitable"
)

// The request reference pins every RewriteSQLRequest the rewriter is sent,
// pass by pass, and the outcome the caller sees, for a matrix of table
// snapshots, read modes and session states. testdata/request_reference.json
// was captured from the code as it was before the storage_integrity block
// moved out of pkg/rewriter (internal design doc
// 2026-12-16-repo-consolidation), with the same cases and the same
// serialization, so a difference here is a change of the request contract or
// of a client-visible refusal, not of this test.
//
// To record a deliberate contract change, write the file again with
//
//	HOUSEGATE_WRITE_REQUEST_REFERENCE=<absolute path of the json file>
//
// and review its diff: every changed entry is a request both rewrite engines
// receive differently.

const requestReferenceFile = "testdata/request_reference.json"

// referenceEntry is one case of the reference file.
type referenceEntry struct {
	Name string `json:"name"`
	// Requests are the deterministic protobuf encodings of the requests the
	// backend received, in order, as lowercase hex.
	Requests []string `json:"requests"`
	// Outcome is what Rewrite returned: the result fields or the refusal.
	Outcome string `json:"outcome"`
	// PortCalls are the table ids the read-state port was asked for.
	PortCalls []string `json:"port_calls"`
	// SetLogical are the logical databases the rewriter recorded on the session.
	SetLogical []string `json:"set_logical"`
}

// referenceCase describes one Rewrite call.
type referenceCase struct {
	name string
	// enabled is storage_integrity.enabled; state is the table-state port
	// (nil with storage integrity disabled).
	enabled bool
	state   func() sitable.TableState
	// pinned, when set, is attached to the context as the query's snapshot,
	// as the rewrite plugin does; it may differ from state().Current().
	pinned func() sitable.Snapshot
	// defaultMode is storage_integrity.read.default_mode; ctxMode the
	// per-query SQL_x_read_mode.
	defaultMode, ctxMode rewriter.ReadMode
	// port is the read-state port; nil means none is wired.
	port       *referencePort
	insertLane bool

	auth          bool
	account       string
	logical, phys string
	delim         string

	sql    string
	script []*pb.RewriteSQLResponse
}

// referencePort is a read-state port with scripted parts.
type referencePort struct {
	parts map[string][]string
	err   error
	calls []string
}

func (p *referencePort) PromotedUnsafeParts(tableID string) ([]string, error) {
	p.calls = append(p.calls, tableID)
	if p.err != nil {
		return nil, p.err
	}
	return p.parts[tableID], nil
}

// referenceBackend records every request and answers from a script.
type referenceBackend struct {
	script   []*pb.RewriteSQLResponse
	requests []*pb.RewriteSQLRequest
}

func (b *referenceBackend) Rewrite(_ context.Context, req *pb.RewriteSQLRequest) (*pb.RewriteSQLResponse, error) {
	b.requests = append(b.requests, proto.Clone(req).(*pb.RewriteSQLRequest))
	if len(b.requests) > len(b.script) {
		return nil, errors.New("unexpected extra rewrite pass")
	}
	return b.script[len(b.requests)-1], nil
}

func (*referenceBackend) RewriteErrorMessage(context.Context, *pb.RewriteErrorMessageRequest) (*pb.RewriteErrorMessageResponse, error) {
	return nil, errors.New("not scripted")
}

func (*referenceBackend) MaterializeSQL(context.Context, *pb.MaterializeSQLRequest) (*pb.MaterializeSQLResponse, error) {
	return nil, errors.New("not scripted")
}

func (*referenceBackend) AnalyzeSnapshotQuery(context.Context, *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
	return nil, errors.New("not scripted")
}

func (*referenceBackend) PrepareSnapshotQuery(context.Context, *pb.PrepareSnapshotQueryRequest) (*pb.PrepareSnapshotQueryResponse, error) {
	return nil, errors.New("not scripted")
}

func (*referenceBackend) Close() error { return nil }

// referenceSession is the session the rewriter reads its context from.
type referenceSession struct {
	account, logical, physical string
	setLogical                 []string
}

func (s *referenceSession) Account() string              { return s.account }
func (s *referenceSession) LogicalDatabaseName() string  { return s.logical }
func (s *referenceSession) PhysicalDatabaseName() string { return s.physical }
func (s *referenceSession) SetLogicalDatabase(n string)  { s.setLogical = append(s.setLogical, n) }

// referenceNetwork is the registry of every case: this host is indexer 1 and
// hosts db1 and owndb; indexer 2 hosts rrdb and other. The account 0xreader
// may read db1 and rrdb.
func referenceNetwork() *network.InMemoryNetworkState {
	st := network.NewInMemoryNetworkState()
	st.DatabaseInfos["db1"] = network.DatabaseInfo{DatabaseId: "db1", IndexerId: 1}
	st.DatabaseInfos["owndb"] = network.DatabaseInfo{DatabaseId: "owndb", IndexerId: 1}
	st.DatabaseInfos["rrdb"] = network.DatabaseInfo{DatabaseId: "rrdb", IndexerId: 2}
	st.DatabaseInfos["other"] = network.DatabaseInfo{DatabaseId: "other", IndexerId: 2}
	st.IndexerInfos[1] = network.IndexerInfo{IndexerId: 1, IndexerUrl: "self.internal", ClickhouseProxyPort: 9000}
	st.IndexerInfos[2] = network.IndexerInfo{IndexerId: 2, IndexerUrl: "owner.internal", ClickhouseProxyPort: 9001}
	st.DatabasePermissions["0xreader"] = network.DatabasePermissions{"db1": registry.DbAuthRead, "rrdb": registry.DbAuthRead}
	return st
}

// referenceSnapshot overrides a snapshot's Active and Served lists, for the
// inconsistent snapshots a host must never publish.
type referenceSnapshot struct {
	sitable.Snapshot
	active, served []sitable.Table
}

func (s referenceSnapshot) Active() []sitable.Table { return s.active }
func (s referenceSnapshot) Served() []sitable.Table { return s.served }

func referenceAccessed(ids ...string) []*pb.AccessedTable {
	var out []*pb.AccessedTable
	for _, id := range ids {
		db, table, _ := strings.Cut(id, ".")
		out = append(out, &pb.AccessedTable{OriginalDatabase: db, OriginalTable: table, LogicalDatabase: db, IsStorageIntegrity: true})
	}
	return out
}

// referenceAnswer is a Success answer of the given statement type naming the
// given storage-integrity tables. acknowledged adds the contract-V2 echo a
// storage-integrity request requires.
func referenceAnswer(acknowledged bool, sql string, st pb.StatementType, ids ...string) *pb.RewriteSQLResponse {
	resp := &pb.RewriteSQLResponse{Code: pb.RewriteCode_Success, SqlAfterRewrite: sql, StatementType: st, OriginalAccessedTables: referenceAccessed(ids...)}
	if acknowledged {
		resp.StorageIntegrityContractVersion = rewriter.StorageIntegrityContractV2
	}
	return resp
}

func referenceCases() []referenceCase {
	const sel = pb.StatementType_STATEMENT_TYPE_SELECT
	empty := func() sitable.TableState { return sitable.NewFake(sitable.Pending) }
	oneActive := func() sitable.TableState { return sitable.NewStatic([]string{"db1.t"}, nil, "net") }
	twoActive := func() sitable.TableState {
		return sitable.NewFake(sitable.Ordinary,
			sitable.Table{ID: "db1.t", Status: sitable.Active},
			sitable.Table{ID: "db1.u", Status: sitable.Active},
		)
	}
	mixed := func() sitable.TableState {
		return sitable.NewFake(sitable.Pending,
			sitable.Table{ID: "db1.a", Status: sitable.Active},
			sitable.Table{ID: "db1.p", Status: sitable.Pending},
			sitable.Table{ID: "db1.r", Status: sitable.Refused, RefusedCode: "schema_not_allowed", RefusedReason: "no"},
			sitable.Table{ID: "db1.q", Status: sitable.Refused, RefusedCode: "indexer_quarantined"},
			sitable.Table{ID: "db1.g", Status: sitable.Gone},
		)
	}
	pendingRefused := func() sitable.TableState {
		return sitable.NewFake(sitable.Pending,
			sitable.Table{ID: "db1.p", Status: sitable.Pending},
			sitable.Table{ID: "db1.r", Status: sitable.Refused, RefusedCode: "schema_not_allowed", RefusedReason: "no"},
		)
	}
	replica := func() sitable.TableState {
		return sitable.NewFake(sitable.Ordinary,
			sitable.Table{ID: "db1.t", Status: sitable.Active},
			sitable.Table{ID: "rrdb.a", Status: sitable.Replica, CopyTable: "rrdb__a__i3", ReplicaOf: 2},
			sitable.Table{ID: "rrdb.b", Status: sitable.Replica, CopyTable: "rrdb__b__i5", ReplicaOf: 2},
		)
	}
	promoted := func() *referencePort {
		return &referencePort{parts: map[string][]string{"db1.t": {"all_1_1_0", "all_2_2_0"}, "db1.u": {"all_9_9_0"}, "rrdb.a": {"all_7_7_0"}}}
	}
	ok := func(ids ...string) []*pb.RewriteSQLResponse {
		return []*pb.RewriteSQLResponse{referenceAnswer(true, "pass1", sel, ids...)}
	}
	twoPasses := func(ids ...string) []*pb.RewriteSQLResponse {
		return []*pb.RewriteSQLResponse{referenceAnswer(true, "pass1", sel, ids...), referenceAnswer(true, "pass2", sel, ids...)}
	}
	plain := []*pb.RewriteSQLResponse{referenceAnswer(false, "plain", sel)}
	use := func(db string) []*pb.RewriteSQLResponse {
		resp := referenceAnswer(true, "USE phys", pb.StatementType_STATEMENT_TYPE_USE)
		resp.DatabaseRewrites = map[string]string{db: "phys"}
		return []*pb.RewriteSQLResponse{resp}
	}

	return []referenceCase{
		// Storage integrity disabled: no block, whatever else is set.
		{name: "disabled/select", sql: "SELECT a FROM db1.t", script: plain},
		{name: "disabled/session-context", auth: true, account: "0xreader", logical: "db1", phys: "phys", sql: "SELECT a FROM t", script: plain},
		{name: "disabled/anonymous-with-auth", auth: true, sql: "SELECT 1", script: plain},
		{name: "disabled/delimiter", delim: "__", sql: "SELECT a FROM db1.t", script: plain},
		{name: "disabled/use-of-a-remote-database", sql: "USE rrdb", script: plain},
		{name: "disabled/unsafe-latest-requested", ctxMode: rewriter.ReadModeUnsafeLatest, sql: "SELECT a FROM db1.t",
			script: []*pb.RewriteSQLResponse{referenceAnswer(false, "plain", sel, "db1.t")}},
		{name: "disabled/default-unsafe-latest-with-port", defaultMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT a FROM db1.t",
			script: []*pb.RewriteSQLResponse{referenceAnswer(false, "plain", sel, "db1.t")}},
		{name: "disabled/non-success", sql: "OPTIMIZE TABLE other.u",
			script: []*pb.RewriteSQLResponse{{Code: pb.RewriteCode_UnsupportedStatement, Message: "nope"}}},

		// Enabled with an empty snapshot: the block is sent with no table.
		{name: "empty/safe", enabled: true, state: empty, sql: "SELECT 1", script: ok()},
		{name: "empty/unsafe-latest", enabled: true, state: empty, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT 1", script: ok()},
		{name: "empty/session-set-refused", enabled: true, state: empty, sql: "SET max_threads = 1",
			script: []*pb.RewriteSQLResponse{{Code: pb.RewriteCode_UnsupportedStatement, Message: "storage-integrity is configured; statement class is not modelled by the rewriter and cannot be forwarded", StorageIntegrityContractVersion: rewriter.StorageIntegrityContractV2}}},

		// One Active table.
		{name: "active/safe", enabled: true, state: oneActive, port: promoted(), insertLane: true, sql: "SELECT a FROM db1.t", script: ok("db1.t")},
		{name: "active/safe-session-context", enabled: true, state: oneActive, auth: true, account: "0xreader", logical: "db1", phys: "phys", sql: "SELECT a FROM t", script: ok("db1.t")},
		{name: "active/safe-over-default-unsafe-latest", enabled: true, state: oneActive, defaultMode: rewriter.ReadModeUnsafeLatest, ctxMode: rewriter.ReadModeSafe, port: promoted(), sql: "SELECT a FROM db1.t", script: ok("db1.t")},
		{name: "active/unsafe-latest-two-passes", enabled: true, state: oneActive, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT a FROM db1.t", script: twoPasses("db1.t")},
		{name: "active/default-unsafe-latest-two-passes", enabled: true, state: oneActive, defaultMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT a FROM db1.t", script: twoPasses("db1.t")},
		{name: "active/unsafe-latest-no-promoted-part", enabled: true, state: oneActive, ctxMode: rewriter.ReadModeUnsafeLatest, port: &referencePort{}, sql: "SELECT a FROM db1.t", script: twoPasses("db1.t")},
		{name: "active/unsafe-latest-no-accessed-table", enabled: true, state: oneActive, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT 1", script: twoPasses()},
		{name: "active/unsafe-latest-without-port", enabled: true, state: oneActive, ctxMode: rewriter.ReadModeUnsafeLatest, sql: "SELECT a FROM db1.t", script: twoPasses("db1.t")},
		{name: "active/unsafe-latest-port-error", enabled: true, state: oneActive, ctxMode: rewriter.ReadModeUnsafeLatest, port: &referencePort{err: errors.New("journal locked")}, sql: "SELECT a FROM db1.t", script: twoPasses("db1.t")},
		{name: "active/unsafe-latest-accessed-outside-the-active-set", enabled: true, state: oneActive, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT a FROM db1.x", script: twoPasses("db1.x")},
		{name: "active/unsafe-latest-first-pass-refused", enabled: true, state: oneActive, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "DROP TABLE db1.t",
			script: []*pb.RewriteSQLResponse{{Code: pb.RewriteCode_UnsupportedStatement, Message: "append-only", OriginalAccessedTables: referenceAccessed("db1.t"), StorageIntegrityContractVersion: rewriter.StorageIntegrityContractV2}}},
		{name: "active/unsafe-latest-first-pass-unacknowledged", enabled: true, state: oneActive, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT a FROM db1.t",
			script: []*pb.RewriteSQLResponse{referenceAnswer(false, "pass1", sel, "db1.t")}},
		{name: "active/unacknowledged", enabled: true, state: oneActive, sql: "SELECT a FROM db1.t",
			script: []*pb.RewriteSQLResponse{referenceAnswer(false, "pass1", sel, "db1.t")}},
		{name: "active/insert-without-the-lane", enabled: true, state: oneActive, sql: "INSERT INTO db1.t (a) VALUES (1)",
			script: []*pb.RewriteSQLResponse{referenceAnswer(true, "INSERT INTO phys.x (a) VALUES (1)", pb.StatementType_STATEMENT_TYPE_INSERT, "db1.t")}},
		{name: "active/insert-with-the-lane", enabled: true, state: oneActive, insertLane: true, sql: "INSERT INTO db1.t (a) VALUES (1)",
			script: []*pb.RewriteSQLResponse{referenceAnswer(true, "INSERT INTO phys.x (a) VALUES (1)", pb.StatementType_STATEMENT_TYPE_INSERT, "db1.t")}},

		// Two Active tables: only the accessed one carries excluded parts.
		{name: "two-active/unsafe-latest-one-accessed", enabled: true, state: twoActive, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT a FROM db1.t", script: twoPasses("db1.t")},
		{name: "two-active/unsafe-latest-both-accessed", enabled: true, state: twoActive, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT a FROM db1.t JOIN db1.u USING (a)", script: twoPasses("db1.u", "db1.t")},
		{name: "two-active/unsafe-latest-moving-accessed-set", enabled: true, state: twoActive, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT a FROM db1.t",
			script: []*pb.RewriteSQLResponse{referenceAnswer(true, "pass1", sel, "db1.t"), referenceAnswer(true, "pass2", sel, "db1.t", "db1.u")}},
		{name: "two-active/unsafe-latest-second-pass-refused", enabled: true, state: twoActive, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT a FROM db1.t",
			script: []*pb.RewriteSQLResponse{referenceAnswer(true, "pass1", sel, "db1.t"),
				{Code: pb.RewriteCode_RewriteError, Message: "engine refused the exclusions", OriginalAccessedTables: referenceAccessed("db1.t"), StorageIntegrityContractVersion: rewriter.StorageIntegrityContractV2}}},

		// Pending, Refused and Gone tables are not listed.
		{name: "mixed/safe", enabled: true, state: mixed, sql: "SELECT a FROM db1.a", script: ok("db1.a")},
		{name: "mixed/unsafe-latest", enabled: true, state: mixed, ctxMode: rewriter.ReadModeUnsafeLatest, port: &referencePort{parts: map[string][]string{"db1.a": {"all_3_3_0"}, "db1.p": {"all_4_4_0"}}}, sql: "SELECT a FROM db1.a", script: twoPasses("db1.a")},
		{name: "pending-refused/safe", enabled: true, state: pendingRefused, sql: "SELECT a FROM db1.p", script: ok()},
		{name: "pending-refused/unsafe-latest-of-a-pending-table", enabled: true, state: pendingRefused, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT a FROM db1.p", script: twoPasses("db1.p")},

		// A replica-served database: rrdb keeps its remote mapping except for
		// a standalone USE of it.
		{name: "replica/select-qualified", enabled: true, state: replica, port: promoted(), sql: "SELECT count() FROM rrdb.a", script: ok("rrdb.a")},
		{name: "replica/select-in-session", enabled: true, state: replica, auth: true, account: "0xreader", logical: "rrdb", phys: "phys", sql: "SELECT count() FROM a", script: ok("rrdb.a")},
		{name: "replica/use-served-database", enabled: true, state: replica, sql: "USE rrdb", script: use("rrdb")},
		{name: "replica/use-served-database-quoted", enabled: true, state: replica, sql: "use `rrdb`;", script: use("rrdb")},
		{name: "replica/use-served-database-with-settings", enabled: true, state: replica, sql: "USE rrdb SETTINGS max_threads = 1", script: use("rrdb")},
		{name: "replica/use-other-remote-database", enabled: true, state: replica, sql: "USE other", script: use("other")},
		{name: "replica/unsafe-latest-of-a-copy", enabled: true, state: replica, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT count() FROM rrdb.a", script: twoPasses("rrdb.a")},
		{name: "replica/unsafe-latest-of-a-copy-and-an-active-table", enabled: true, state: replica, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT count() FROM db1.t JOIN rrdb.a USING (id)", script: twoPasses("db1.t", "rrdb.a")},
		{name: "replica/unsafe-latest-of-an-active-table", enabled: true, state: replica, ctxMode: rewriter.ReadModeUnsafeLatest, port: promoted(), sql: "SELECT count() FROM db1.t", script: twoPasses("db1.t")},

		// The query's snapshot comes from the context when one is attached.
		{name: "pinned/context-snapshot-wins", enabled: true, state: empty, sql: "SELECT a FROM db1.t", script: ok("db1.t"),
			pinned: func() sitable.Snapshot { return oneActive().Current() }},
		{name: "pinned/use-served-database", enabled: true, state: empty, sql: "USE rrdb", script: use("rrdb"),
			pinned: func() sitable.Snapshot { return replica().Current() }},
		{name: "pinned/both-active-and-replica", enabled: true, state: empty, sql: "SELECT 1", script: ok(),
			pinned: func() sitable.Snapshot {
				return referenceSnapshot{Snapshot: sitable.NewFake(sitable.Ordinary).Current(),
					active: []sitable.Table{{ID: "rrdb.a", Status: sitable.Active}},
					served: []sitable.Table{{ID: "rrdb.a", Status: sitable.Replica, CopyTable: "rrdb__a__i3", ReplicaOf: 2}}}
			}},
		{name: "pinned/replica-without-a-copy-table", enabled: true, state: empty, sql: "SELECT 1", script: ok(),
			pinned: func() sitable.Snapshot {
				return referenceSnapshot{Snapshot: sitable.NewFake(sitable.Ordinary).Current(),
					served: []sitable.Table{{ID: "rrdb.b", Status: sitable.Replica, ReplicaOf: 2}}}
			}},
	}
}

// referenceFactory builds the rewriter factory of one case over be.
func referenceFactory(c referenceCase, be rewriter.Backend) *rewriter.SentioNetworkFactory {
	si := rewriter.StorageIntegrityOptions{
		Enabled:           c.enabled,
		DefaultReadMode:   c.defaultMode,
		InsertLaneEnabled: c.insertLane,
	}
	args := ArgsOptions{Enabled: c.enabled}
	if c.state != nil {
		args.TableState = c.state()
	}
	if c.port != nil {
		args.ReadState = c.port
	}
	si.Args = NewArgsSource(args)
	f := rewriter.NewSentioNetworkFactoryWithBackend(rewriter.Options{
		PhysicalDatabase: "phys",
		Listen:           "127.0.0.1:9000",
		AuthEnabled:      c.auth,
		Delim:            c.delim,
		StorageIntegrity: si,
	}, referenceNetwork(), be)
	f.SetGetIndexerId(func() uint64 { return 1 })
	return f
}

// referenceFactoryWithoutArgsSource builds the factory of a case with storage
// integrity disabled and StorageIntegrityOptions.Args left nil.
func referenceFactoryWithoutArgsSource(c referenceCase, be rewriter.Backend) *rewriter.SentioNetworkFactory {
	f := rewriter.NewSentioNetworkFactoryWithBackend(rewriter.Options{
		PhysicalDatabase: "phys",
		Listen:           "127.0.0.1:9000",
		AuthEnabled:      c.auth,
		Delim:            c.delim,
		StorageIntegrity: rewriter.StorageIntegrityOptions{DefaultReadMode: c.defaultMode, InsertLaneEnabled: c.insertLane},
	}, referenceNetwork(), be)
	f.SetGetIndexerId(func() uint64 { return 1 })
	return f
}

// runReferenceCase runs one case and renders what it produced.
func runReferenceCase(t *testing.T, c referenceCase, build func(referenceCase, rewriter.Backend) *rewriter.SentioNetworkFactory) referenceEntry {
	t.Helper()
	be := &referenceBackend{script: c.script}
	sess := &referenceSession{account: c.account, logical: c.logical, physical: c.phys}
	ctx := context.Background()
	if c.pinned != nil {
		ctx = WithTableSnapshot(ctx, c.pinned())
	}
	if c.ctxMode != "" {
		ctx = rewriter.WithReadMode(ctx, c.ctxMode)
	}
	res, err := build(c, be).NewRewriter(sess).Rewrite(ctx, c.sql, c.account)

	entry := referenceEntry{Name: c.name, Requests: []string{}, PortCalls: []string{}, SetLogical: []string{}}
	for _, req := range be.requests {
		raw, mErr := proto.MarshalOptions{Deterministic: true}.Marshal(req)
		if mErr != nil {
			t.Fatalf("%s: marshal request: %v", c.name, mErr)
		}
		entry.Requests = append(entry.Requests, hex.EncodeToString(raw))
	}
	var rej *rewriter.RejectedError
	switch {
	case err == nil:
		entry.Outcome = fmt.Sprintf("ok sql=%q statement_type=%d accessed=%d contract=%d", res.SQL, res.StatementType, len(res.AccessedTables), res.StorageIntegrityContractVersion)
	case errors.As(err, &rej):
		entry.Outcome = fmt.Sprintf("rejected code=%s message=%q cause=%t", rej.Code, rej.Message, rej.Cause != nil)
	default:
		entry.Outcome = fmt.Sprintf("error %T: %v", err, err)
	}
	if c.port != nil {
		entry.PortCalls = append(entry.PortCalls, c.port.calls...)
	}
	entry.SetLogical = append(entry.SetLogical, sess.setLogical...)
	return entry
}

func describeReferenceRequest(t *testing.T, encoded string) string {
	t.Helper()
	raw, err := hex.DecodeString(encoded)
	if err != nil {
		t.Fatalf("reference request is not hex: %v", err)
	}
	var req pb.RewriteSQLRequest
	if err := proto.Unmarshal(raw, &req); err != nil {
		t.Fatalf("reference request does not decode: %v", err)
	}
	return prototext.MarshalOptions{Multiline: true}.Format(&req)
}

// requireReferenceEntry compares one produced entry with its reference, field
// for field and then byte for byte.
func requireReferenceEntry(t *testing.T, got, want referenceEntry) {
	t.Helper()
	if got.Outcome != want.Outcome {
		t.Errorf("outcome = %s\nwant      %s", got.Outcome, want.Outcome)
	}
	if strings.Join(got.PortCalls, ",") != strings.Join(want.PortCalls, ",") {
		t.Errorf("read-state port calls = %v, want %v", got.PortCalls, want.PortCalls)
	}
	if strings.Join(got.SetLogical, ",") != strings.Join(want.SetLogical, ",") {
		t.Errorf("session logical databases = %v, want %v", got.SetLogical, want.SetLogical)
	}
	if len(got.Requests) != len(want.Requests) {
		t.Fatalf("passes = %d, want %d", len(got.Requests), len(want.Requests))
	}
	for i := range want.Requests {
		if got.Requests[i] != want.Requests[i] {
			t.Errorf("pass %d request differs from the reference:\n got: %s\nwant: %s", i+1,
				describeReferenceRequest(t, got.Requests[i]), describeReferenceRequest(t, want.Requests[i]))
		}
	}
}

// TestRewriteRequestsMatchReference: every request the rewriter is sent, and
// every outcome, equals the reference captured before the storage_integrity
// block was built outside pkg/rewriter.
func TestRewriteRequestsMatchReference(t *testing.T) {
	cases := referenceCases()
	if path := os.Getenv("HOUSEGATE_WRITE_REQUEST_REFERENCE"); path != "" {
		entries := make([]referenceEntry, 0, len(cases))
		for _, c := range cases {
			entries = append(entries, runReferenceCase(t, c, referenceFactory))
		}
		raw, err := json.MarshalIndent(entries, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("wrote %d reference entries to %s", len(entries), path)
		return
	}

	raw, err := os.ReadFile(requestReferenceFile)
	if err != nil {
		t.Fatal(err)
	}
	var entries []referenceEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		t.Fatal(err)
	}
	want := make(map[string]referenceEntry, len(entries))
	for _, e := range entries {
		want[e.Name] = e
	}
	if len(want) != len(cases) {
		t.Fatalf("reference has %d entries, the test has %d cases", len(want), len(cases))
	}
	withBlock, withoutBlock := 0, 0
	for _, c := range cases {
		ref, ok := want[c.name]
		if !ok {
			t.Fatalf("no reference entry for case %q", c.name)
		}
		t.Run(c.name, func(t *testing.T) {
			requireReferenceEntry(t, runReferenceCase(t, c, referenceFactory), ref)
		})
		for _, encoded := range ref.Requests {
			if strings.Contains(describeReferenceRequest(t, encoded), "storage_integrity") {
				withBlock++
			} else {
				withoutBlock++
			}
		}
	}
	// The reference must exercise both shapes, or the comparison proves less
	// than it says.
	if withBlock == 0 || withoutBlock == 0 {
		t.Fatalf("reference requests with a storage_integrity block = %d, without = %d; want both", withBlock, withoutBlock)
	}

	// A factory given no args source at all, which is what a server without
	// the storage-integrity packages builds, sends the requests and returns
	// the outcomes the code produced with storage integrity disabled.
	disabled := 0
	for _, c := range cases {
		if c.enabled {
			continue
		}
		disabled++
		t.Run("without-args-source/"+c.name, func(t *testing.T) {
			requireReferenceEntry(t, runReferenceCase(t, c, referenceFactoryWithoutArgsSource), want[c.name])
		})
	}
	if disabled == 0 {
		t.Fatal("the reference has no case with storage integrity disabled")
	}
}
