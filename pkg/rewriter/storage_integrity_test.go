package rewriter

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	pb "github.com/housegate/rewriter-proto/gen/pb"

	"github.com/housegate/housegate/pkg/network"
)

func TestParseReadMode(t *testing.T) {
	for raw, want := range map[string]ReadMode{"safe": ReadModeSafe, "'unsafe_latest'": ReadModeUnsafeLatest, `" safe "`: ReadModeSafe} {
		got, err := ParseReadMode(raw)
		if err != nil || got != want {
			t.Fatalf("ParseReadMode(%q) = %q, %v", raw, got, err)
		}
	}
	for _, bad := range []string{"", "latest", "SAFE "} {
		if _, err := ParseReadMode(bad); err == nil {
			t.Fatalf("ParseReadMode(%q) must fail", bad)
		}
	}
}

func TestReadModeContext(t *testing.T) {
	if _, ok := ReadModeFromContext(context.Background()); ok {
		t.Fatal("empty ctx must report no mode")
	}
	ctx := WithReadMode(context.Background(), ReadModeUnsafeLatest)
	if m, ok := ReadModeFromContext(ctx); !ok || m != ReadModeUnsafeLatest {
		t.Fatalf("got %q %v", m, ok)
	}
}

// recordingArgs is a StorageIntegrityArgsSource that records how the rewriter
// drives it and answers with scripted blocks.
type recordingArgs struct {
	// first and second are the blocks First and Second return.
	first, second *pb.StorageIntegrityArgs
	secondErr     error
	// localize are the logical databases LocalizeRoutes deletes from the
	// routing map.
	localize []string
	// events is the order of the calls: "begin", "localize", "first",
	// "second".
	events []string

	beginSQL     []string
	beginRouting []map[string]string
	beginCtx     []context.Context
	firstModes   []ReadMode
	secondModes  []ReadMode
	secondIDs    [][]string
}

func (r *recordingArgs) Begin(ctx context.Context, sql string) (StorageIntegrityArgsPass, error) {
	r.events = append(r.events, "begin")
	r.beginCtx = append(r.beginCtx, ctx)
	r.beginSQL = append(r.beginSQL, sql)
	return r, nil
}

func (r *recordingArgs) LocalizeRoutes(logicalToRemote map[string]string) {
	r.events = append(r.events, "localize")
	seen := make(map[string]string, len(logicalToRemote))
	for k, v := range logicalToRemote {
		seen[k] = v
	}
	r.beginRouting = append(r.beginRouting, seen)
	for _, db := range r.localize {
		delete(logicalToRemote, db)
	}
}

func (r *recordingArgs) First(mode ReadMode) (*pb.StorageIntegrityArgs, error) {
	r.events = append(r.events, "first")
	r.firstModes = append(r.firstModes, mode)
	return r.first, nil
}

func (r *recordingArgs) Second(mode ReadMode, accessed []string) (*pb.StorageIntegrityArgs, error) {
	r.secondModes = append(r.secondModes, mode)
	r.secondIDs = append(r.secondIDs, accessed)
	return r.second, r.secondErr
}

// nilPassArgs is a source that starts no pass.
type nilPassArgs struct{}

func (nilPassArgs) Begin(context.Context, string) (StorageIntegrityArgsPass, error) { return nil, nil }

// passBackend answers successive Rewrite calls from a script and keeps every
// request.
type passBackend struct {
	fakeBackend
	script   []*pb.RewriteSQLResponse
	requests []*pb.RewriteSQLRequest
}

func (b *passBackend) Rewrite(_ context.Context, req *pb.RewriteSQLRequest) (*pb.RewriteSQLResponse, error) {
	b.requests = append(b.requests, req)
	if len(b.requests) > len(b.script) {
		return nil, errors.New("unexpected extra rewrite pass")
	}
	return b.script[len(b.requests)-1], nil
}

func dynamicArgsOf(req *pb.RewriteSQLRequest) *pb.RewriteTableDynamicArgs {
	return req.GetOptions()[0].GetTableNameArgs().GetDynamicArgs()
}

// remoteRoutingFactory is a host (indexer 1) whose registry places rrdb and
// other on indexer 2, so both get a remote upstream.
func remoteRoutingFactory(be Backend, si StorageIntegrityOptions) *SentioNetworkFactory {
	st := network.NewInMemoryNetworkState()
	st.DatabaseInfos["db1"] = network.DatabaseInfo{DatabaseId: "db1", IndexerId: 1}
	st.DatabaseInfos["rrdb"] = network.DatabaseInfo{DatabaseId: "rrdb", IndexerId: 2}
	st.DatabaseInfos["other"] = network.DatabaseInfo{DatabaseId: "other", IndexerId: 2}
	st.IndexerInfos[1] = network.IndexerInfo{IndexerId: 1, IndexerUrl: "self.internal", ClickhouseProxyPort: 9000}
	st.IndexerInfos[2] = network.IndexerInfo{IndexerId: 2, IndexerUrl: "owner.internal", ClickhouseProxyPort: 9001}
	f := NewSentioNetworkFactoryWithBackend(Options{PhysicalDatabase: "phys", Listen: "127.0.0.1:9000", StorageIntegrity: si}, st, be)
	f.SetGetIndexerId(func() uint64 { return 1 })
	return f
}

// siFlagged is an accessed-table list naming the given storage-integrity ids.
func siFlagged(ids ...string) []*pb.AccessedTable {
	var out []*pb.AccessedTable
	for _, id := range ids {
		db, table, _ := strings.Cut(id, ".")
		out = append(out, &pb.AccessedTable{OriginalDatabase: db, OriginalTable: table, LogicalDatabase: db, IsStorageIntegrity: true})
	}
	return out
}

// TestRewrite_NilArgsSourceSendsNoBlock: without an args source the request
// carries no storage_integrity block and the remote routing is left as built,
// in every read mode, and an answer naming a storage-integrity table starts no
// second pass. That is what a server with storage integrity disabled sends.
// Enabled without a source is a wiring defect and refuses the statement before
// the engine sees it.
func TestRewrite_NilArgsSourceSendsNoBlock(t *testing.T) {
	for name, ctx := range map[string]context.Context{
		"default mode":  context.Background(),
		"unsafe_latest": WithReadMode(context.Background(), ReadModeUnsafeLatest),
	} {
		t.Run(name, func(t *testing.T) {
			be := &passBackend{script: []*pb.RewriteSQLResponse{{Code: pb.RewriteCode_Success, SqlAfterRewrite: "x", OriginalAccessedTables: siFlagged("db1.t")}}}
			res, err := remoteRoutingFactory(be, StorageIntegrityOptions{}).NewRewriter(&fakeSession{}).Rewrite(ctx, "USE rrdb", "")
			if err != nil || res.SQL != "x" {
				t.Fatalf("Rewrite = %q, %v; want the engine's answer", res.SQL, err)
			}
			if len(be.requests) != 1 {
				t.Fatalf("passes = %d, want 1", len(be.requests))
			}
			dyn := dynamicArgsOf(be.requests[0])
			if dyn.GetStorageIntegrity() != nil {
				t.Fatalf("storage_integrity = %v, want no block", dyn.GetStorageIntegrity())
			}
			routing := dyn.GetLogicalDatabaseToRemoteUpstreamIndex()
			if routing["rrdb"] != "2" || routing["other"] != "2" || len(routing) != 2 {
				t.Fatalf("remote routing = %v, want rrdb and other on indexer 2", routing)
			}
		})
	}

	// Storage integrity enabled and no block for the request: a missing
	// source, a source that starts no pass, and a pass that builds no block
	// are refused alike, before the engine sees the statement.
	for name, src := range map[string]StorageIntegrityArgsSource{
		"enabled without a source is refused": nil,
		"enabled with a nil pass is refused":  nilPassArgs{},
		"enabled with a nil block is refused": &recordingArgs{},
	} {
		t.Run(name, func(t *testing.T) {
			be := &passBackend{script: []*pb.RewriteSQLResponse{{Code: pb.RewriteCode_Success, SqlAfterRewrite: "x", StorageIntegrityContractVersion: StorageIntegrityContractV2}}}
			_, err := remoteRoutingFactory(be, StorageIntegrityOptions{Enabled: true, Args: src}).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT 1", "")
			var rej *RejectedError
			if !errors.As(err, &rej) || rej.Code != pb.RewriteCode_RewriteError || rej.Message != "storage-integrity rewrite classification unavailable" || rej.Cause == nil {
				t.Fatalf("err = %v, want the storage-integrity classification refusal with its cause", err)
			}
			if len(be.requests) != 0 {
				t.Fatalf("passes = %d, want the refusal before the engine", len(be.requests))
			}
		})
	}
}

// TestRewrite_SecondPassOnlyUnderUnsafeLatestSuccess: the source's Second is
// called once, with the sorted and de-duplicated storage-integrity ids of the
// first answer, only when storage integrity is enabled, the effective mode is
// unsafe_latest and the first answer is Success. Its block, when it returns
// one, rides on a second request, and a nil block keeps the first answer.
func TestRewrite_SecondPassOnlyUnderUnsafeLatestSuccess(t *testing.T) {
	firstBlock := &pb.StorageIntegrityArgs{ContractVersion: StorageIntegrityContractV2, ReadMode: pb.StorageIntegrityArgs_READ_MODE_UNSAFE_LATEST, ReservedRowIdColumn: "first"}
	secondBlock := &pb.StorageIntegrityArgs{ContractVersion: StorageIntegrityContractV2, ReadMode: pb.StorageIntegrityArgs_READ_MODE_UNSAFE_LATEST, ReservedRowIdColumn: "second"}
	answer := func(sql string, code pb.RewriteCode, ids ...string) *pb.RewriteSQLResponse {
		return &pb.RewriteSQLResponse{Code: code, SqlAfterRewrite: sql, Message: "engine message", OriginalAccessedTables: siFlagged(ids...), StorageIntegrityContractVersion: StorageIntegrityContractV2}
	}
	unsafeLatest := WithReadMode(context.Background(), ReadModeUnsafeLatest)

	t.Run("unsafe_latest Success runs it once", func(t *testing.T) {
		src := &recordingArgs{first: firstBlock, second: secondBlock}
		be := &passBackend{script: []*pb.RewriteSQLResponse{
			answer("pass1", pb.RewriteCode_Success, "db1.u", "db1.t", "db1.u"),
			answer("pass2", pb.RewriteCode_Success, "db1.t", "db1.u"),
		}}
		res, err := remoteRoutingFactory(be, StorageIntegrityOptions{Enabled: true, Args: src, InsertLaneEnabled: true}).NewRewriter(&fakeSession{}).Rewrite(unsafeLatest, "SELECT 1", "")
		if err != nil || res.SQL != "pass2" {
			t.Fatalf("Rewrite = %q, %v; want the second pass", res.SQL, err)
		}
		if len(src.beginSQL) != 1 || !slices.Equal(src.firstModes, []ReadMode{ReadModeUnsafeLatest}) || !slices.Equal(src.secondModes, []ReadMode{ReadModeUnsafeLatest}) {
			t.Fatalf("Begin calls = %d, First modes = %v, Second modes = %v; want one each in unsafe_latest", len(src.beginSQL), src.firstModes, src.secondModes)
		}
		if len(src.secondIDs) != 1 || !slices.Equal(src.secondIDs[0], []string{"db1.t", "db1.u"}) {
			t.Fatalf("Second accessed = %v, want [[db1.t db1.u]]", src.secondIDs)
		}
		if len(be.requests) != 2 || dynamicArgsOf(be.requests[0]).GetStorageIntegrity().GetReservedRowIdColumn() != "first" || dynamicArgsOf(be.requests[1]).GetStorageIntegrity().GetReservedRowIdColumn() != "second" {
			t.Fatalf("requests = %v, want the first block then the second", be.requests)
		}
	})

	t.Run("a nil second block keeps the first answer", func(t *testing.T) {
		src := &recordingArgs{first: firstBlock}
		be := &passBackend{script: []*pb.RewriteSQLResponse{answer("pass1", pb.RewriteCode_Success, "db1.t")}}
		res, err := remoteRoutingFactory(be, StorageIntegrityOptions{Enabled: true, Args: src, InsertLaneEnabled: true}).NewRewriter(&fakeSession{}).Rewrite(unsafeLatest, "SELECT 1", "")
		if err != nil || res.SQL != "pass1" || len(be.requests) != 1 || len(src.secondIDs) != 1 {
			t.Fatalf("Rewrite = %q, %v; passes = %d, Second calls = %d; want the first answer after one Second call", res.SQL, err, len(be.requests), len(src.secondIDs))
		}
	})

	t.Run("a Second error fails the statement", func(t *testing.T) {
		refusal := &RejectedError{Code: pb.RewriteCode_RewriteError, Message: "refused by the source"}
		src := &recordingArgs{first: firstBlock, secondErr: refusal}
		be := &passBackend{script: []*pb.RewriteSQLResponse{answer("pass1", pb.RewriteCode_Success, "db1.t")}}
		res, err := remoteRoutingFactory(be, StorageIntegrityOptions{Enabled: true, Args: src, InsertLaneEnabled: true}).NewRewriter(&fakeSession{}).Rewrite(unsafeLatest, "SELECT 1", "")
		if !errors.Is(err, refusal) || res.SQL != "" || len(be.requests) != 1 {
			t.Fatalf("Rewrite = %q, %v; passes = %d; want the source's refusal and no statement", res.SQL, err, len(be.requests))
		}
	})

	for name, tc := range map[string]struct {
		ctx     context.Context
		si      StorageIntegrityOptions
		code    pb.RewriteCode
		wantRej bool
	}{
		"safe mode":                         {ctx: context.Background(), si: StorageIntegrityOptions{Enabled: true}, code: pb.RewriteCode_Success},
		"explicit safe over a default":      {ctx: WithReadMode(context.Background(), ReadModeSafe), si: StorageIntegrityOptions{Enabled: true, DefaultReadMode: ReadModeUnsafeLatest}, code: pb.RewriteCode_Success},
		"unsafe_latest refused":             {ctx: unsafeLatest, si: StorageIntegrityOptions{Enabled: true}, code: pb.RewriteCode_UnsupportedStatement, wantRej: true},
		"unsafe_latest rewrite error":       {ctx: unsafeLatest, si: StorageIntegrityOptions{Enabled: true}, code: pb.RewriteCode_RewriteError, wantRej: true},
		"unsafe_latest with it not enabled": {ctx: unsafeLatest, si: StorageIntegrityOptions{}, code: pb.RewriteCode_Success},
	} {
		t.Run(name+" never runs it", func(t *testing.T) {
			src := &recordingArgs{first: firstBlock, second: secondBlock}
			if !tc.wantRej {
				src.first = &pb.StorageIntegrityArgs{ContractVersion: StorageIntegrityContractV2, ReadMode: pb.StorageIntegrityArgs_READ_MODE_SAFE}
			}
			tc.si.Args = src
			tc.si.InsertLaneEnabled = true
			be := &passBackend{script: []*pb.RewriteSQLResponse{answer("pass1", tc.code, "db1.t")}}
			_, err := remoteRoutingFactory(be, tc.si).NewRewriter(&fakeSession{}).Rewrite(tc.ctx, "SELECT 1", "")
			var rej *RejectedError
			if errors.As(err, &rej) != tc.wantRej || (err != nil) != tc.wantRej {
				t.Fatalf("err = %v, want a rejection: %v", err, tc.wantRej)
			}
			if len(src.secondIDs) != 0 || len(be.requests) != 1 || len(src.firstModes) != 1 {
				t.Fatalf("Second calls = %d, passes = %d, First calls = %d; want 0, 1 and 1", len(src.secondIDs), len(be.requests), len(src.firstModes))
			}
		})
	}

	t.Run("default unsafe_latest runs it", func(t *testing.T) {
		src := &recordingArgs{first: firstBlock, second: secondBlock}
		be := &passBackend{script: []*pb.RewriteSQLResponse{answer("pass1", pb.RewriteCode_Success, "db1.t"), answer("pass2", pb.RewriteCode_Success, "db1.t")}}
		si := StorageIntegrityOptions{Enabled: true, Args: src, DefaultReadMode: ReadModeUnsafeLatest, InsertLaneEnabled: true}
		if res, err := remoteRoutingFactory(be, si).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT 1", ""); err != nil || res.SQL != "pass2" {
			t.Fatalf("Rewrite = %q, %v; want the second pass", res.SQL, err)
		}
		if !slices.Equal(src.firstModes, []ReadMode{ReadModeUnsafeLatest}) || len(src.secondIDs) != 1 {
			t.Fatalf("First modes = %v, Second calls = %d; want the default mode and one Second call", src.firstModes, len(src.secondIDs))
		}
	})
}

// TestRewrite_BeginMayLocalizeRoutes: Begin receives the statement first, the
// pass then receives the routing map after the remote upstreams are built, and
// an entry it deletes is absent from the request while the others stay. The
// map belongs to one statement: the next statement is routed from the registry
// again.
func TestRewrite_BeginMayLocalizeRoutes(t *testing.T) {
	type ctxKey struct{}
	src := &recordingArgs{localize: []string{"rrdb"}}
	be := &passBackend{script: []*pb.RewriteSQLResponse{
		{Code: pb.RewriteCode_Success, SqlAfterRewrite: "one"},
		{Code: pb.RewriteCode_Success, SqlAfterRewrite: "two"},
	}}
	rw := remoteRoutingFactory(be, StorageIntegrityOptions{Args: src}).NewRewriter(&fakeSession{})
	ctx := context.WithValue(context.Background(), ctxKey{}, "query")
	if _, err := rw.Rewrite(ctx, "USE rrdb", ""); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(src.beginSQL, []string{"USE rrdb"}) || src.beginCtx[0].Value(ctxKey{}) != "query" {
		t.Fatalf("Begin saw sql %v and context value %v, want the statement and the Rewrite context", src.beginSQL, src.beginCtx[0].Value(ctxKey{}))
	}
	if !slices.Equal(src.events, []string{"begin", "localize", "first"}) {
		t.Fatalf("calls = %v, want Begin, then LocalizeRoutes, then First", src.events)
	}
	if got := src.beginRouting[0]; got["rrdb"] != "2" || got["other"] != "2" || len(got) != 2 {
		t.Fatalf("LocalizeRoutes saw routing %v, want rrdb and other on indexer 2", got)
	}
	dyn := dynamicArgsOf(be.requests[0])
	routing := dyn.GetLogicalDatabaseToRemoteUpstreamIndex()
	if _, mapped := routing["rrdb"]; mapped || routing["other"] != "2" {
		t.Fatalf("request routing = %v, want rrdb local and other kept on indexer 2", routing)
	}
	if dyn.GetRemoteUpstreams()["2"] == nil {
		t.Fatalf("remote upstreams = %v, want indexer 2 kept for the other database", dyn.GetRemoteUpstreams())
	}

	src.localize = nil
	if _, err := rw.Rewrite(ctx, "SELECT 1", ""); err != nil {
		t.Fatal(err)
	}
	if got := dynamicArgsOf(be.requests[1]).GetLogicalDatabaseToRemoteUpstreamIndex(); got["rrdb"] != "2" || got["other"] != "2" {
		t.Fatalf("next statement's routing = %v, want it built from the registry again", got)
	}
}

func TestEffectiveReadModeRequiresMatchingEngineContract(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		enabled                 bool
		ctxMode, argsMode, want ReadMode
		refuse                  bool
	}{
		{"client setting alone", false, ReadModeSafe, "", "", false},
		{"default", true, "", ReadModeSafe, ReadModeSafe, false},
		{"wrong default", true, "", ReadModeUnsafeLatest, "", true},
		{"wrong override", true, ReadModeUnsafeLatest, ReadModeSafe, "", true},
		{"unsafe", true, ReadModeUnsafeLatest, ReadModeUnsafeLatest, ReadModeUnsafeLatest, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var opts StorageIntegrityOptions
			if tc.enabled {
				args, _ := enabledArgs{}.First(tc.argsMode)
				if tc.argsMode == ReadModeUnsafeLatest {
					args.ReadMode = pb.StorageIntegrityArgs_READ_MODE_UNSAFE_LATEST
				}
				opts = StorageIntegrityOptions{Enabled: true, Args: &recordingArgs{first: args}}
			}
			ctx := t.Context()
			if tc.ctxMode != "" {
				ctx = WithReadMode(ctx, tc.ctxMode)
			}
			b := &passBackend{script: []*pb.RewriteSQLResponse{{Code: pb.RewriteCode_Success, SqlAfterRewrite: "SELECT 1", StorageIntegrityContractVersion: StorageIntegrityContractV2}}}
			got, err := remoteRoutingFactory(b, opts).NewRewriter(&fakeSession{}).Rewrite(ctx, "SELECT 1", "")
			if (err != nil) != tc.refuse || got.EffectiveReadMode != tc.want {
				t.Fatalf("got %q, %v", got.EffectiveReadMode, err)
			}
		})
	}
}
