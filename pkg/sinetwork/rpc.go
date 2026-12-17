package sinetwork

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/network"
)

// RPCDiscovery is the storage-integrity side of a JSON-RPC network state. It
// embeds the state, so it is also a registry.Registry and a
// registry.DatabaseHosting, and adds the calls answered by the indexer that
// hosts a database:
//
//	sentio_getStorageIntegrityTableStatus -> StorageIntegrityTableStatus
//	sentio_getStorageIntegrityInfo        -> StorageIntegrityInfo, StorageIntegrityReplicaHosts
//	sentio_isDatabaseWriter               -> StorageIntegrityWriterCheck
//
// The requests, their clients and the hosting cache are the state's, shared
// with every other user of the same state. The replica-hosts cache belongs to
// the RPCDiscovery value. It is safe for concurrent use. Build it with
// NewRPCDiscovery.
type RPCDiscovery struct {
	*network.RpcNetworkState

	// now is the replica-hosts cache's clock; nil means time.Now.
	now          func() time.Time
	replicaMu    sync.Mutex
	replicaHosts map[string]replicaHostsEntry // guarded by replicaMu
}

// NewRPCDiscovery returns the storage-integrity calls over s, with an empty
// replica-hosts cache of its own.
func NewRPCDiscovery(s *network.RpcNetworkState) *RPCDiscovery {
	return &RPCDiscovery{RpcNetworkState: s}
}

// DefaultReplicaHostsTTL is how long an RPCDiscovery reuses one database's
// replica_hosts answer (Plan S3-C4 K50).
const DefaultReplicaHostsTTL = 30 * time.Second

// replicaHostsEntry is a cached successful replica_hosts answer.
type replicaHostsEntry struct {
	hosts []uint64
	until time.Time
}

// clock is the replica-hosts cache's current time.
func (d *RPCDiscovery) clock() time.Time {
	if d.now != nil {
		return d.now()
	}
	return time.Now()
}

// StorageIntegrityTableStatus calls sentio_getStorageIntegrityTableStatus
// (spec 2026-09-24 §10.2; the status replica and its additive fields, spec
// 2026-10-14 §11). A transport error, a JSON-null result, or an unknown
// status name is an error: the agent then passes the INSERT through unsigned
// and counts the failure.
func (d *RPCDiscovery) StorageIntegrityTableStatus(ctx context.Context, database, table string) (TableStatus, error) {
	endpoint, err := d.StorageEndpointFor(ctx, database)
	if err != nil {
		return TableStatus{}, fmt.Errorf("rpc: getStorageIntegrityTableStatus %s.%s: %w", database, table, err)
	}
	var status TableStatus
	ok, err := d.CallHosting(ctx, database, endpoint, "sentio_getStorageIntegrityTableStatus", []interface{}{database, table}, &status)
	if err != nil {
		return TableStatus{}, fmt.Errorf("rpc: getStorageIntegrityTableStatus %s.%s: %w", database, table, err)
	}
	if !ok {
		return TableStatus{}, fmt.Errorf("rpc: getStorageIntegrityTableStatus %s.%s returned null", database, table)
	}
	switch status.Status {
	case TableStatusOrdinary, TableStatusPending, TableStatusRefused,
		TableStatusActive, TableStatusGone, TableStatusReplica:
		return status, nil
	default:
		return TableStatus{}, fmt.Errorf("rpc: getStorageIntegrityTableStatus %s.%s: unknown status %q", database, table, status.Status)
	}
}

var _ TableStatuses = (*RPCDiscovery)(nil)

// StorageIntegrityInfo calls sentio_getStorageIntegrityInfo (no params) on the
// indexer hosting database (spec 2026-10-09 §6.7).
func (d *RPCDiscovery) StorageIntegrityInfo(ctx context.Context, database string) (StorageIntegrityInfo, error) {
	endpoint, err := d.StorageEndpointFor(ctx, database)
	if err != nil {
		return StorageIntegrityInfo{}, err
	}
	var info StorageIntegrityInfo
	ok, err := d.CallHosting(ctx, database, endpoint, "sentio_getStorageIntegrityInfo", nil, &info)
	if err != nil {
		return StorageIntegrityInfo{}, fmt.Errorf("rpc: getStorageIntegrityInfo at %s: %w", endpoint, err)
	}
	if !ok {
		return StorageIntegrityInfo{}, fmt.Errorf("rpc: getStorageIntegrityInfo at %s returned null", endpoint)
	}
	return info, nil
}

// StorageIntegrityWriterCheck calls sentio_isDatabaseWriter(database,
// account) on the hosting indexer (Plan A2). Errors mean "unknown". Unlike
// the status and info lookups it never asks the bootstrap: a database no
// indexer hosts answers ErrDatabaseNotHosted, because a node that does not
// host the database cannot know its writers.
func (d *RPCDiscovery) StorageIntegrityWriterCheck(ctx context.Context, database, account string) (bool, error) {
	endpoint, hosted, err := d.HostingStorageEndpoint(ctx, database)
	if err != nil {
		return false, err
	}
	if !hosted {
		return false, fmt.Errorf("rpc: isDatabaseWriter %s: %w", database, ErrDatabaseNotHosted)
	}
	var writer bool
	ok, err := d.CallHosting(ctx, database, endpoint, "sentio_isDatabaseWriter", []interface{}{database, account}, &writer)
	if err != nil {
		return false, fmt.Errorf("rpc: isDatabaseWriter at %s: %w", endpoint, err)
	}
	if !ok {
		return false, fmt.Errorf("rpc: isDatabaseWriter at %s returned null", endpoint)
	}
	return writer, nil
}

var _ StorageIntegrityDiscovery = (*RPCDiscovery)(nil)

// StorageIntegrityReplicaHosts implements StorageIntegrityReplicaDiscovery
// (spec 2026-10-14 §11, Plan S3-C4 K50). It returns replica_hosts[database] of the first decoded
// sentio_getStorageIntegrityInfo answer, an empty list included (an older
// server answers none), asking the network-state source endpoint first and
// then, in ascending id, the storage endpoint of every indexer but owner, so
// an unreachable owner never blocks the lookup; every host computes the same
// map. A successful answer is reused for DefaultReplicaHostsTTL per database;
// a failed lookup is not cached.
func (d *RPCDiscovery) StorageIntegrityReplicaHosts(ctx context.Context, database string, owner uint64) ([]uint64, error) {
	at := d.clock()
	d.replicaMu.Lock()
	if e, ok := d.replicaHosts[database]; ok && at.Before(e.until) {
		d.replicaMu.Unlock()
		return append([]uint64(nil), e.hosts...), nil
	}
	d.replicaMu.Unlock()
	hosts, ok := d.replicaHostsAt(ctx, d.SourceEndpoint(), database)
	if !ok {
		hosts, ok = d.replicaHostsFromPeers(ctx, database, owner)
	}
	if !ok {
		return nil, fmt.Errorf("rpc: replica hosts of %s: no indexer answered sentio_getStorageIntegrityInfo", database)
	}
	d.replicaMu.Lock()
	if d.replicaHosts == nil {
		d.replicaHosts = make(map[string]replicaHostsEntry)
	}
	d.replicaHosts[database] = replicaHostsEntry{hosts: hosts, until: at.Add(DefaultReplicaHostsTTL)}
	d.replicaMu.Unlock()
	return append([]uint64(nil), hosts...), nil
}

// replicaHostsAt asks one endpoint; ok=false means it gave no decoded answer.
func (d *RPCDiscovery) replicaHostsAt(ctx context.Context, endpoint, database string) ([]uint64, bool) {
	var info StorageIntegrityInfo
	ok, err := d.CallAt(ctx, endpoint, "sentio_getStorageIntegrityInfo", nil, &info)
	if err != nil || !ok {
		log.Debugw("rpc: replica-hosts lookup failed at this endpoint", "endpoint", endpoint, "database", database, "err", err)
		return nil, false
	}
	return append([]uint64(nil), info.ReplicaHosts[database]...), true
}

// replicaHostsFromPeers asks, in ascending id, every indexer but owner that
// advertises a storage endpoint not asked yet.
func (d *RPCDiscovery) replicaHostsFromPeers(ctx context.Context, database string, owner uint64) ([]uint64, bool) {
	// AllIndexers uses a background context for the legacy topology port.
	// Use the same RPC with the failover caller's context here, so its
	// candidate lookup deadline also bounds this fallback's topology read.
	var infos []network.IndexerInfo
	ok, err := d.Call(ctx, "sentio_getIndexerInfos", nil, &infos)
	if err != nil || !ok {
		return nil, false
	}
	all := make(map[uint64]network.IndexerInfo, len(infos))
	for _, info := range infos {
		all[info.IndexerId] = info
	}
	ids := make([]uint64, 0, len(all))
	for id := range all {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	asked := map[string]bool{d.SourceEndpoint(): true}
	for _, id := range ids {
		info := all[id]
		if id == owner || info.IndexerUrl == "" || info.StorageNodeRpcPort == 0 {
			continue
		}
		endpoint := d.StorageEndpoint(info.IndexerUrl, info.StorageNodeRpcPort)
		if asked[endpoint] {
			continue
		}
		asked[endpoint] = true
		if hosts, ok := d.replicaHostsAt(ctx, endpoint, database); ok {
			return hosts, true
		}
	}
	return nil, false
}

var _ StorageIntegrityReplicaDiscovery = (*RPCDiscovery)(nil)
