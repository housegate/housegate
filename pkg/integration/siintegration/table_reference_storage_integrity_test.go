package siintegration

import (
	"context"
	"strings"
	"testing"

	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/integration/testenv"
	"github.com/housegate/housegate/pkg/siconfig"
	"github.com/housegate/housegate/pkg/simodule"
	"github.com/housegate/housegate/pkg/sitable"
)

// TestTableReference_StorageIntegrity: an IN operand naming an Active table
// reads the safe surface; an escaped MV target naming a Pending table is
// refused by sitablestate (T10). The guard observes so G5 does not answer
// first.
func TestTableReference_StorageIntegrity(t *testing.T) {
	ctx := context.Background()
	seed := testenv.OpenConnNoDB(t, chEnv.Addr)
	for _, q := range []string{
		"CREATE DATABASE IF NOT EXISTS hg_safe",
		"CREATE DATABASE IF NOT EXISTS hg_unsafe",
		"DROP TABLE IF EXISTS hg_safe.db1__t",
		"CREATE TABLE hg_safe.db1__t (_hg_row_id FixedString(32), a UInt64) ENGINE = MergeTree ORDER BY a",
		"INSERT INTO hg_safe.db1__t VALUES (repeat('a', 32), 1)",
	} {
		if err := seed.Exec(ctx, q); err != nil {
			t.Fatalf("seed %q: %v", q, err)
		}
	}
	// seed is the package's own testcontainers ClickHouse (chEnv), so the
	// whole-database drops touch nothing outside this test run.
	t.Cleanup(func() {
		_ = seed.Exec(ctx, "DROP DATABASE IF EXISTS hg_safe")
		_ = seed.Exec(ctx, "DROP DATABASE IF EXISTS hg_unsafe")
	})
	state := sitable.NewFake(sitable.Ordinary,
		sitable.Table{ID: "db1.t", Status: sitable.Active},
		sitable.Table{ID: "db1.p", Status: sitable.Pending},
	)
	proxy := testenv.StartTableRefProxy(t, chEnv.Addr, "phys_tr3", "observe",
		testenv.WithConfigMutator(func(cfg *config.Config) {
			enabled := true
			siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Enabled = &enabled })
		}),
		withStorageIntegrity(simodule.Options{TableState: state}),
	)
	conn := testenv.OpenConn(t, proxy.Addr)
	for _, q := range []string{
		"CREATE TABLE db1.o (a UInt64) ENGINE = MergeTree ORDER BY a",
		"INSERT INTO db1.o SELECT number + 1 FROM numbers(3)",
	} {
		if err := conn.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var n uint64
	if err := conn.QueryRow(ctx, "SELECT count() FROM db1.o WHERE a IN db1.t").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("count = %d, want 1 (only a = 1 is in the safe read)", n)
	}
	err := conn.Exec(ctx, "CREATE MATERIALIZED VIEW db1.mv TO db1.`\\x70` AS SELECT a FROM db1.o")
	if err == nil || !strings.Contains(err.Error(), "the materialized view header cannot be read") {
		t.Fatalf("err = %v, want the sitablestate unreadable-header refusal", err)
	}
}
