package testenv

import (
	"context"
	"os"
	"testing"

	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/registry"
)

// RequireNativeLib returns the native rewriter library named by
// POLYGLOT_SQL_FFI_PATH and skips the test when the variable is not set.
func RequireNativeLib(t *testing.T) string {
	t.Helper()
	lib := os.Getenv("POLYGLOT_SQL_FFI_PATH")
	if lib == "" {
		t.Skip("POLYGLOT_SQL_FFI_PATH not set; run `go run ./cmd fetch-rewriter-lib --tag v0.25.0` and pass --test_env")
	}
	return lib
}

// StartTableRefProxy starts a server proxy on the native engine in front of
// the ClickHouse at chAddr. Its physical database is phys (created fresh on
// ClickHouse), logical database db1 is registered and the guard runs in
// guardMode. Auth is off unless extra turns it on, so the session's account is
// empty; that account owns db1, so commitgate admits its DDL.
func StartTableRefProxy(t *testing.T, chAddr, phys, guardMode string, extra ...ProxyOption) *TestProxy {
	t.Helper()
	lib := RequireNativeLib(t)
	ctx := context.Background()
	seed := OpenConnNoDB(t, chAddr)
	for _, q := range []string{"DROP DATABASE IF EXISTS " + phys, "CREATE DATABASE " + phys} {
		if err := seed.Exec(ctx, q); err != nil {
			t.Fatalf("seed %q: %v", q, err)
		}
	}
	t.Cleanup(func() { _ = seed.Exec(ctx, "DROP DATABASE IF EXISTS "+phys) })
	opts := append([]ProxyOption{
		WithExtraDatabases("db1"),
		WithDatabasePermission("", "db1", registry.DbAuthOwner),
		WithConfigMutator(func(cfg *config.Config) {
			cfg.Rewriter.Engine = "native"
			cfg.Rewriter.NativeLibraryPath = lib
			cfg.Rewriter.PhysicalDatabase = phys
			cfg.TableRefGuard.Mode = guardMode
		}),
	}, extra...)
	return StartServerProxy(t, chAddr, opts...)
}
