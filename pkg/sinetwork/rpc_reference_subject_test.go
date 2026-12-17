package sinetwork

import (
	"context"
	"time"

	"github.com/housegate/housegate/pkg/network"
)

// newRPCReferenceSubject wires the calls as the agent does: the ports from
// PortsOf, the owner and the addresses from the state itself.
func newRPCReferenceSubject(rpc *network.RpcNetworkState) rpcReferenceSubject {
	d := PortsOf(rpc).Statuses.(*RPCDiscovery)
	now := time.Unix(1_760_000_000, 0)
	d.now = func() time.Time { return now }
	policy := &ReplicaFailover{Discovery: d, Databases: rpc, Topology: rpc}
	return rpcReferenceSubject{
		status: func(ctx context.Context, database, table string) (any, error) {
			return d.StorageIntegrityTableStatus(ctx, database, table)
		},
		info: func(ctx context.Context, database string) (any, error) { return d.StorageIntegrityInfo(ctx, database) },
		writer: func(ctx context.Context, database, account string) (any, error) {
			return d.StorageIntegrityWriterCheck(ctx, database, account)
		},
		hosts: func(ctx context.Context, database string, owner uint64) (any, error) {
			return d.StorageIntegrityReplicaHosts(ctx, database, owner)
		},
		candidates: func(ctx context.Context, database string) (any, error) { return policy.Candidates(ctx, database) },
		reason:     policy.Reason,
		advance:    func(by time.Duration) { now = now.Add(by) },
	}
}
