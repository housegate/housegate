package rewriter

import (
	"context"
	"strings"
	"testing"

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
// v0.16.0 / v0.17.0 / ClickHouse 26.8 (v0.22.0) table-reference discriminators. Without it the floor in go.mod and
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
