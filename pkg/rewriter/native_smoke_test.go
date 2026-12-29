package rewriter

import (
	"context"
	"strings"
	"testing"

	pb "github.com/housegate/rewriter-proto/gen/pb"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/ffifetch/ffitest"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/sqlmeta"
)

// TestNativeEngineSmoke drives the real in-process rewriter-go engine
// through the full factory path: dynamic args from network state →
// native backend → RewriteResult. Skips when the polyglot FFI library is
// not available (the CI unit gate requires it); run locally with:
//
//	bazel test //pkg/rewriter:rewriter_test \
//	  --test_filter=TestNativeEngineSmoke \
//	  --test_env=POLYGLOT_SQL_FFI_PATH=$HOME/Dev/housegate/rewriter-go/third_party/lib/libpolyglot_sql_ffi.dylib
func TestNativeEngineSmoke(t *testing.T) {
	ffitest.LibOrSkip(t)
	st := network.NewInMemoryNetworkState()
	st.DatabaseInfos["db1"] = network.DatabaseInfo{DatabaseId: "db1"}

	f, err := NewSentioNetworkFactory(Options{
		Engine:           EngineNative,
		PhysicalDatabase: "phys",
		Listen:           ":9000",
	}, st)
	if err != nil {
		t.Fatalf("NewSentioNetworkFactory(native): %v", err)
	}
	defer f.Close()

	rw := f.NewRewriter(&fakeSession{})
	res, err := rw.Rewrite(context.Background(), "SELECT a FROM db1.t", "")
	if err != nil {
		t.Fatalf("Rewrite: %v", err)
	}

	// Log the actual output — invaluable when the smoke test trips later.
	t.Logf("rewritten: %q tableRewrites=%v", res.SQL, res.TableRewrites)

	if res.StatementType != sqlmeta.StatementTypeSelect {
		t.Errorf("StatementType = %v, want SELECT (%v)", res.StatementType, sqlmeta.StatementTypeSelect)
	}
	// The native engine resolves db1.t into the physical database; the
	// physical table half is the dotted, double-quoted logical name
	// (phys."db1.t"), NOT an underscore join.
	if !strings.Contains(res.SQL, "phys.") {
		t.Errorf("SQL = %q, want it moved into the physical database", res.SQL)
	}
	if res.SQL == "SELECT a FROM db1.t" {
		t.Errorf("SQL unchanged — rewrite did not fire")
	}
	if len(res.TableRewrites) == 0 {
		t.Errorf("TableRewrites empty, want the db1.t mapping")
	}

	// Require the real native service to acknowledge this execution and
	// return the logical table name through the same per-session caller.
	msg, err := rw.RewriteErrorMessage(context.Background(), "Table phys.`db1.t` does not exist")
	if err != nil || !strings.Contains(msg, "db1.t") || strings.Contains(msg, "phys.") {
		t.Fatal("native exception inversion did not restore the logical table")
	}
}

// TestNativeEngineProbeSmoke runs the real startup build probe and the
// table-reference policy probe against the pinned native engine. The scripted
// probe tests prove the probes' logic; this proves the engine the pin actually
// resolves to answers every case, including the Spec N tagged-heredoc and the
// v0.16.0 / v0.17.0 / ClickHouse 26.8 (v0.22.0) / statement-chain (v0.28.0) table-reference discriminators. Without it the floor in go.mod and
// ci.yml would be asserted only against a fake.
func TestNativeEngineProbeSmoke(t *testing.T) {
	ffitest.LibOrSkip(t)
	st := network.NewInMemoryNetworkState()
	st.DatabaseInfos["db1"] = network.DatabaseInfo{DatabaseId: "db1"}

	f, err := NewSentioNetworkFactory(Options{
		Engine:           EngineNative,
		PhysicalDatabase: "phys",
		Listen:           ":9000",
	}, st)
	if err != nil {
		t.Fatalf("NewSentioNetworkFactory(native): %v", err)
	}
	defer f.Close()

	if err := f.ProbeStorageIntegrityBuild(context.Background()); err != nil {
		t.Fatalf("the pinned native engine failed its own startup build probe: %v", err)
	}
	if err := f.ProbeTableReferencePolicy(context.Background()); err != nil {
		t.Fatalf("the pinned native engine failed the table-reference probe: %v", err)
	}
}

// TestNativeEngine_ErrorTextOfAnAccountWithRoutes: the account can see db2 on
// another indexer, so every statement it sends is rewritten with a route that
// carries a credential. Its errors on a local table are mapped back all the
// same; those of a statement that reads db2 are withheld.
func TestNativeEngine_ErrorTextOfAnAccountWithRoutes(t *testing.T) {
	ffitest.LibOrSkip(t)
	st := network.NewInMemoryNetworkState()
	st.DatabaseInfos["db1"] = network.DatabaseInfo{DatabaseId: "db1", IndexerId: 1}
	st.DatabaseInfos["db2"] = network.DatabaseInfo{DatabaseId: "db2", IndexerId: 2}
	st.IndexerInfos[2] = network.IndexerInfo{IndexerId: 2, IndexerUrl: "two.example", ClickhouseProxyPort: 9002}
	f, err := NewSentioNetworkFactory(Options{Engine: EngineNative, PhysicalDatabase: "phys", Listen: ":9000"}, st)
	if err != nil {
		t.Fatalf("NewSentioNetworkFactory(native): %v", err)
	}
	defer f.Close()
	f.SetGetIndexerId(func() uint64 { return 1 })
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatal(err)
	}
	f.SetPeerSigner(signer)
	inversions := &inversionRecorder{Backend: f.backend}
	f.backend = inversions
	rw := f.NewRewriter(&fakeSession{})
	ctx := context.Background()

	local, err := rw.Rewrite(ctx, "SELECT missing FROM db1.t", "")
	if err != nil || strings.Contains(local.SQL, "remote(") {
		t.Fatalf("local rewrite = %q, %v; want no remote()", local.SQL, err)
	}
	msg, err := rw.RewriteErrorMessage(ctx, "Unknown expression identifier `missing` in scope SELECT missing FROM phys.`db1.t`.")
	if err != nil || !strings.Contains(msg, "`missing`") || !strings.Contains(msg, "db1.t") || strings.Contains(msg, "phys") {
		t.Fatalf("error of a local statement = %q, %v; want the text with the logical names", msg, err)
	}
	if len(inversions.requests) != 1 {
		t.Fatalf("%d inversion requests for a local statement, want 1", len(inversions.requests))
	}
	for id, remote := range inversions.requests[0].GetOptions()[0].GetTableNameArgs().GetDynamicArgs().GetRemoteUpstreams() {
		if remote.GetPassword() != "" {
			t.Errorf("the inversion request carries the password of route %s", id)
		}
	}

	for _, sql := range []string{
		"SELECT missing FROM db2.t",
		"SELECT missing FROM db1.t WHERE a IN (SELECT a FROM db2.t)",
		"SHOW TABLES FROM db2",
	} {
		remote, err := rw.Rewrite(ctx, sql, "")
		if err != nil || !strings.Contains(remote.SQL, "remote(") {
			t.Fatalf("%s: rewrite = %q, %v; want a remote()", sql, remote.SQL, err)
		}
		if msg, err := rw.RewriteErrorMessage(ctx, "Unknown expression identifier `missing`"); err == nil || msg != "" {
			t.Errorf("%s: error text = %q, %v; want it withheld", sql, msg, err)
		}
	}
	if len(inversions.requests) != 1 {
		t.Errorf("a statement with a credential was sent for inversion: %d requests in all, want the local one", len(inversions.requests))
	}
}

// inversionRecorder records the requests that map an error back.
type inversionRecorder struct {
	Backend
	requests []*pb.RewriteErrorMessageRequest
}

func (r *inversionRecorder) RewriteErrorMessage(ctx context.Context, req *pb.RewriteErrorMessageRequest) (*pb.RewriteErrorMessageResponse, error) {
	r.requests = append(r.requests, req)
	return r.Backend.RewriteErrorMessage(ctx, req)
}
