package reservedns

import (
	"slices"
	"testing"
)

// TestDatabases_OrderAndValues pins the seven reserved names and their order.
// The order is wire-visible: it is the order of reserved_databases and of the
// reserved tail of protected_databases on every rewrite request.
func TestDatabases_OrderAndValues(t *testing.T) {
	want := []string{"hg_safe", "hg_unsafe", "hg_promote", "hg_member_unsafe", "hg_replica", "hg_rstage", "hg_xfer"}
	if got := Databases(); !slices.Equal(got, want) {
		t.Fatalf("Databases() = %v, want %v", got, want)
	}
	constants := []string{
		SafeDatabase, UnsafeDatabase, PromoteDatabase,
		MemberUnsafeDatabase, ReplicaDatabase, ReplicaStageDatabase, TransferDatabase,
	}
	if !slices.Equal(constants, want) {
		t.Fatalf("constants = %v, want %v", constants, want)
	}
}

// TestDatabases_ReturnsFreshSlice pins that a caller may append to or edit the
// result without changing what the next caller reads.
func TestDatabases_ReturnsFreshSlice(t *testing.T) {
	first := Databases()
	first[0] = "changed"
	_ = append(first[:1], "appended")
	if got := Databases(); got[0] != SafeDatabase || got[1] != UnsafeDatabase {
		t.Fatalf("Databases() after a caller's edit = %v, want it unchanged", got)
	}
}
