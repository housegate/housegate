// Package reservedns names the databases the protocol reserves (Spec C D2
// naming freeze; spec 2026-10-14 §8.1, §14). HouseGate sends them as
// protected_databases on every rewrite request, whether or not storage
// integrity is enabled, and hands them to the table-reference guard on every
// server that forwards to ClickHouse; each of those decides what a session
// may do with a reserved name. The names are therefore core policy, and this
// leaf package, which imports nothing, owns them (internal design doc
// 2026-12-16-repo-consolidation). The storage-integrity packages read the
// same names through their sitable package.
package reservedns

// The first three databases are the SNode's: the physical homes of
// storage-integrity tables. The last four are the stage-3 member databases,
// owned by the si-member process rather than the SNode: a member's
// ReplicatedMergeTree replicas of an owner's unsafe tables, its verified
// copies, its install and replay scratch tables, and a name reserved for a
// later transfer phase. HouseGate creates none of the last four; it only
// reserves their names.
const (
	SafeDatabase         = "hg_safe"
	UnsafeDatabase       = "hg_unsafe"
	PromoteDatabase      = "hg_promote"
	MemberUnsafeDatabase = "hg_member_unsafe"
	ReplicaDatabase      = "hg_replica"
	ReplicaStageDatabase = "hg_rstage"
	TransferDatabase     = "hg_xfer"
)

// Databases returns the reserved databases in this fixed order, the SNode's
// three first. The order is wire-visible: it is the order of
// StorageIntegrityArgs.reserved_databases and of the reserved tail of
// protected_databases. Every call returns a fresh slice.
func Databases() []string {
	return []string{
		SafeDatabase, UnsafeDatabase, PromoteDatabase,
		MemberUnsafeDatabase, ReplicaDatabase, ReplicaStageDatabase, TransferDatabase,
	}
}
