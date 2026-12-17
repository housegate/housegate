// Package sirewrite is the storage-integrity side of the SQL rewrite: it
// builds the storage_integrity block of every rewrite request from the query's
// table snapshot, takes that snapshot for the rewrite plugin, and scrubs
// protocol-owned names out of upstream Exception text. Core owns the two ports
// it implements, rewriter.StorageIntegrityArgsSource and rewrite.QueryExtension,
// and imports nothing from here (internal design doc
// 2026-12-16-repo-consolidation).
package sirewrite

import (
	"context"
	"fmt"
	"slices"

	pb "github.com/housegate/rewriter-proto/gen/pb"

	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/sitable"
	"github.com/housegate/housegate/pkg/sqlsurface"
)

// ReadState is the host port supplying the unsafe parts a promotion already
// copied into hg_safe but whose cleanup is not yet acknowledged (Spec G D2).
// sentio-node satisfies it with *snode.Role. Nil means "no co-located SNode":
// unsafe_latest is refused, never degraded.
type ReadState interface {
	PromotedUnsafeParts(tableID string) ([]string, error)
}

// ArgsOptions configures the args source of one server.
type ArgsOptions struct {
	// Enabled is storage_integrity.enabled. When false the source builds no
	// block; when true it builds one for every request, even with an empty
	// table map, because the V2 contract is activated by version (spec
	// 2026-09-24 H6).
	Enabled bool
	// TableState supplies the query's snapshot when the caller did not attach
	// one to the context (WithTableSnapshot). Required when Enabled.
	TableState sitable.TableState
	ReadState  ReadState // nil → unsafe_latest refused
}

// NewArgsSource returns the source the rewriter asks for the
// storage_integrity block of each request (rewriter.StorageIntegrityOptions.Args).
func NewArgsSource(o ArgsOptions) rewriter.StorageIntegrityArgsSource {
	return argsSource{opts: o}
}

type argsSource struct {
	opts ArgsOptions
}

// Begin takes the statement's snapshot: the one attached to ctx, or else the
// table state's current one. The rewriter calls it before it reads anything
// else of the statement, so an unpinned snapshot is the state as Rewrite
// began. It is taken whether or not storage integrity is enabled, and every
// block and the route localization of the statement use it.
func (s argsSource) Begin(ctx context.Context, sql string) (rewriter.StorageIntegrityArgsPass, error) {
	return argsPass{opts: s.opts, snap: s.opts.snapshotFor(ctx), sql: sql}, nil
}

// argsPass builds the blocks of one statement from one snapshot.
type argsPass struct {
	opts ArgsOptions
	snap sitable.Snapshot
	sql  string
}

// LocalizeRoutes drops the remote mapping of a standalone USE of a database
// the statement's snapshot serves from a copy (localizeReplicaServedUse).
func (p argsPass) LocalizeRoutes(logicalToRemote map[string]string) {
	localizeReplicaServedUse(p.sql, p.snap, logicalToRemote)
}

// First builds the block of the classification request: every Active and
// Replica table of the snapshot and no excluded parts.
func (p argsPass) First(mode rewriter.ReadMode) (*pb.StorageIntegrityArgs, error) {
	return buildStorageIntegrityArgs(p.opts, p.snap, mode, nil)
}

// Second runs after an unsafe_latest classification answered Success.
// unsafe_latest needs the promoted-not-yet-cleaned parts of the Active tables
// the query reads, and only the rewriter knows which those are, so the first
// request classifies with no exclusions and, when an accessed table has
// promoted parts, the second rewrites with exactly those (spec 2026-09-24
// §6.2). The exclusions are keyed by the snapshot's Active ids, so every
// accessed id must be one of them or its parts would be dropped silently, and
// none may be a Replica table (spec 2026-10-14 §11: a copy answers safe reads
// only; the first request never reaches ClickHouse, so refusing here sends
// nothing). It returns nil when no accessed table has a promoted part. The
// rewriter calls it only after First built a block for the same mode, and
// First refuses unsafe_latest without a read-state port, so the port is set
// whenever the rewriter gets here.
func (p argsPass) Second(mode rewriter.ReadMode, accessed []string) (*pb.StorageIntegrityArgs, error) {
	if err := requireNoReplicaUnderUnsafeLatest(p.snap, accessed); err != nil {
		return nil, err
	}
	if err := requireActiveAccessedIDs(p.snap, accessed); err != nil {
		return nil, err
	}
	parts, err := promotedPartsFor(p.opts.ReadState, accessed)
	if err != nil {
		return nil, err
	}
	if len(parts) == 0 {
		return nil, nil
	}
	return buildStorageIntegrityArgs(p.opts, p.snap, mode, parts)
}

// buildStorageIntegrityArgs renders the proto block for one call. It returns
// nil only when storage integrity is disabled; when enabled the block is sent
// even with an empty table map, because the V2 contract is activated by
// version (spec 2026-09-24 H6), and it always names the reserved databases. Every Active table of the snapshot is listed;
// parts carries the promoted-but-not-yet-cleaned unsafe parts of the Active
// tables the query accesses, and is consulted only in unsafe_latest mode.
//
// Every Replica table (spec 2026-10-14 §11) is listed too, with SafeTable =
// UnsafeTable = hg_replica.<CopyTable> (both engines refuse an empty unsafe
// table) and no excluded parts in any mode; unsafe_latest reads of it are
// refused after the first pass (requireNoReplicaUnderUnsafeLatest), so the
// copy is never read twice. A Replica table without a copy table, or listed
// Active too, is refused.
func buildStorageIntegrityArgs(opts ArgsOptions, snap sitable.Snapshot, mode rewriter.ReadMode, parts map[string][]string) (*pb.StorageIntegrityArgs, error) {
	if !opts.Enabled {
		return nil, nil
	}
	if mode == "" {
		mode = rewriter.ReadModeSafe
	}
	active := snap.Active()
	served := snap.Served()
	out := &pb.StorageIntegrityArgs{
		Tables:              make(map[string]*pb.StorageIntegrityArgs_Table, len(active)+len(served)),
		ReadMode:            pb.StorageIntegrityArgs_READ_MODE_SAFE,
		ReservedRowIdColumn: rewriter.DefaultReservedRowIDColumn,
		ContractVersion:     rewriter.StorageIntegrityContractV2,
		// Sent on every enabled request: under V2 the engines protect these
		// databases even when no table is Active (plan A handoff).
		ReservedDatabases: sitable.ReservedDatabases(),
	}
	if mode == rewriter.ReadModeUnsafeLatest {
		if opts.ReadState == nil {
			return nil, &rewriter.RejectedError{Code: pb.RewriteCode_RewriteError,
				Message: "storage_integrity read mode unsafe_latest is unavailable on this housegate: no promotion-state port (co-located SNode) is wired"}
		}
		out.ReadMode = pb.StorageIntegrityArgs_READ_MODE_UNSAFE_LATEST
	}
	for _, t := range active {
		phys := sitable.PhysicalTable(t.ID)
		entry := &pb.StorageIntegrityArgs_Table{
			SafeTable:   sitable.SafeDatabase + "." + phys,
			UnsafeTable: sitable.UnsafeDatabase + "." + phys,
		}
		if mode == rewriter.ReadModeUnsafeLatest {
			entry.ExcludedUnsafeParts = parts[t.ID]
		}
		out.Tables[t.ID] = entry
	}
	for _, t := range served {
		if _, isActive := out.Tables[t.ID]; isActive || t.CopyTable == "" {
			return nil, &rewriter.RejectedError{Code: pb.RewriteCode_RewriteError,
				Message: fmt.Sprintf("storage-integrity table %s is listed both Active and Replica, or Replica without a copy table", t.ID)}
		}
		replica := sitable.ReplicaDatabase + "." + t.CopyTable
		out.Tables[t.ID] = &pb.StorageIntegrityArgs_Table{SafeTable: replica, UnsafeTable: replica}
	}
	return out, nil
}

// promotedPartsFor fetches the promoted-but-not-yet-cleaned unsafe parts of
// exactly the given Active tables (spec 2026-09-24 §6.2). Every port error is a
// rewriter.RejectedError: unsafe_latest fails closed, never degrades (Spec G D2).
func promotedPartsFor(rs ReadState, tableIDs []string) (map[string][]string, error) {
	out := make(map[string][]string, len(tableIDs))
	for _, id := range tableIDs {
		parts, err := rs.PromotedUnsafeParts(id)
		if err != nil {
			return nil, &rewriter.RejectedError{Code: pb.RewriteCode_RewriteError,
				Message: fmt.Sprintf("storage_integrity read mode unsafe_latest: cannot resolve promoted unsafe parts for %s: %v", id, err),
				Cause:   err}
		}
		if len(parts) > 0 {
			out[id] = parts
		}
	}
	return out, nil
}

// requireNoReplicaUnderUnsafeLatest refuses an unsafe_latest read of a table
// the host serves from its member's copy (spec 2026-10-14 §11 Read modes): the
// copy holds the owner's published safe data only, and its args entry names
// the copy as both surfaces, so the first pass's rendering would read it
// twice. It runs on the first pass's accessed ids, before anything reaches
// ClickHouse, and names the first served id in sorted order.
func requireNoReplicaUnderUnsafeLatest(snap sitable.Snapshot, ids []string) error {
	owners := make(map[string]uint64)
	for _, t := range snap.Served() {
		owners[t.ID] = t.ReplicaOf
	}
	for _, id := range ids {
		if owner, served := owners[id]; served {
			return &rewriter.RejectedError{Code: pb.RewriteCode_RewriteError,
				Message: fmt.Sprintf("storage_integrity read mode unsafe_latest is not available for %s: it is served read-only from a copy of indexer %d's published data; read it with SQL_x_read_mode='safe'", id, owner)}
		}
	}
	return nil
}

// localizeReplicaServedUse drops the remote mapping of the target of a bare
// USE (the form forward.Plugin routes, sqlsurface.ParseUseDatabase) when the
// query's snapshot serves that database from a member's copy (spec 2026-10-14
// §11): forward.Plugin kept the session on this host, and both engines refuse
// a USE of a remote-mapped database. A USE names no table, so no read loses
// its remote mapping; every later statement rebuilds the mapping and keeps it.
func localizeReplicaServedUse(sql string, snap sitable.Snapshot, logicalToRemote map[string]string) {
	if len(logicalToRemote) == 0 || snap == nil {
		return
	}
	db, ok := sqlsurface.ParseUseDatabase(sql)
	if ok && slices.Contains(sitable.ServedDatabases(snap), db) {
		delete(logicalToRemote, db)
	}
}

// requireActiveAccessedIDs refuses an SI-flagged accessed id that is not an
// Active table of the query's snapshot. unsafe_latest keys its exclusions by
// Active id, so such an id would lose its exclusions without a trace
// (final ruling I2): an engine reporting ids differently fails loudly instead.
func requireActiveAccessedIDs(snap sitable.Snapshot, ids []string) error {
	active := map[string]bool{}
	for _, t := range snap.Active() {
		active[t.ID] = true
	}
	for _, id := range ids {
		if !active[id] {
			return &rewriter.RejectedError{Code: pb.RewriteCode_RewriteError,
				Message: fmt.Sprintf("storage-integrity unsafe_latest rewrite accessed %q, which is not an Active storage-integrity table of this query's snapshot", id)}
		}
	}
	return nil
}
