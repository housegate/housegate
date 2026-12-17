package sitable_test

import (
	"strings"
	"testing"

	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/sitable"
)

// TestSitablePhysicalNamesMatchConfig pins the D2 names pkg/sitable and
// pkg/config both export, and pins by literal the stage-3 member databases
// (spec 2026-10-14 §8.1, §14), for which config has no constant: it keeps its
// three. The test lives here, in an external test package, because pkg/config
// reaches pkg/sitable through pkg/rewriter, and a core package may not import
// a storage-integrity one.
func TestSitablePhysicalNamesMatchConfig(t *testing.T) {
	want := []string{config.StorageIntegritySafeDatabase, config.StorageIntegrityUnsafeDatabase, config.StorageIntegrityPromoteDatabase,
		"hg_member_unsafe", "hg_replica", "hg_rstage", "hg_xfer"}
	if got := sitable.ReservedDatabases(); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("sitable.ReservedDatabases() = %v drifted from %v", got, want)
	}
	if sitable.SafeDatabase != config.StorageIntegritySafeDatabase || sitable.UnsafeDatabase != config.StorageIntegrityUnsafeDatabase || sitable.PromoteDatabase != config.StorageIntegrityPromoteDatabase {
		t.Fatalf("sitable databases %q/%q/%q drifted from config", sitable.SafeDatabase, sitable.UnsafeDatabase, sitable.PromoteDatabase)
	}
	if sitable.MemberUnsafeDatabase != "hg_member_unsafe" || sitable.ReplicaDatabase != "hg_replica" ||
		sitable.ReplicaStageDatabase != "hg_rstage" || sitable.TransferDatabase != "hg_xfer" {
		t.Fatalf("sitable stage-3 databases %q/%q/%q/%q drifted", sitable.MemberUnsafeDatabase, sitable.ReplicaDatabase, sitable.ReplicaStageDatabase, sitable.TransferDatabase)
	}
	for _, id := range []string{"db1.t", "a_b.c_d"} {
		if sitable.PhysicalTable(id) != config.StorageIntegrityPhysicalTable(id) {
			t.Fatalf("PhysicalTable(%q) = %q, config = %q", id, sitable.PhysicalTable(id), config.StorageIntegrityPhysicalTable(id))
		}
	}
}
