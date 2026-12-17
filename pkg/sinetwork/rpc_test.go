package sinetwork

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/network"
)

// TestRPCDiscovery_MethodsAndParams pins the four JSON-RPC calls by method
// name and parameter list, the endpoint each is sent to, and the order in
// which the replica-hosts lookup falls back: the source, then the indexers in
// ascending id without the owner.
func TestRPCDiscovery_MethodsAndParams(t *testing.T) {
	ctx := context.Background()
	const account = "0x00000000000000000000000000000000000000b1"
	hosting, port := hostingFake(t, map[string]rpcMethod{
		"sentio_getStorageIntegrityTableStatus": func([]interface{}) (interface{}, *rpcErrEnvelope) {
			return map[string]any{"status": "active"}, nil
		},
		"sentio_getStorageIntegrityInfo": func([]interface{}) (interface{}, *rpcErrEnvelope) {
			return map[string]any{"network_id": "example-net"}, nil
		},
		"sentio_isDatabaseWriter": func([]interface{}) (interface{}, *rpcErrEnvelope) { return true, nil },
	})
	d, _ := bootstrapFor(t, port, nil)
	if got, err := d.StorageIntegrityTableStatus(ctx, "devuser1", "orders"); err != nil || got.Status != TableStatusActive {
		t.Fatalf("status = %+v, %v", got, err)
	}
	if got, err := d.StorageIntegrityInfo(ctx, "devuser1"); err != nil || got.NetworkID != "example-net" {
		t.Fatalf("info = %+v, %v", got, err)
	}
	if got, err := d.StorageIntegrityWriterCheck(ctx, "devuser1", account); err != nil || !got {
		t.Fatalf("writer = %v, %v", got, err)
	}
	want := strings.Join([]string{
		`sentio_getStorageIntegrityTableStatus ["devuser1","orders"]`,
		`sentio_getStorageIntegrityInfo []`,
		`sentio_isDatabaseWriter ["devuser1","` + account + `"]`,
	}, "\n")
	if got := hosting.joined(); got != want {
		t.Fatalf("the hosting indexer was asked\n%s\nwant\n%s", got, want)
	}

	// The replica-hosts fallback: order collects who was asked, in order.
	var order []string
	answer := func(name string, hosts []uint64) map[string]rpcMethod {
		return map[string]rpcMethod{"sentio_getStorageIntegrityInfo": func(params []interface{}) (interface{}, *rpcErrEnvelope) {
			order = append(order, name)
			if hosts == nil || len(params) != 0 {
				return nil, &rpcErrEnvelope{Code: -32000, Message: "unavailable"}
			}
			return map[string]any{"replica_hosts": map[string]any{"db2": hosts}}, nil
		}}
	}
	var indexers []network.IndexerInfo
	for _, peer := range []struct {
		id    uint64
		name  string
		hosts []uint64
	}{{3, "indexer 3", []uint64{3}}, {2, "indexer 2", nil}, {1, "owner", []uint64{1}}, {0, "indexer 0", nil}} {
		_, port := hostingFake(t, answer(peer.name, peer.hosts))
		indexers = append(indexers, network.IndexerInfo{IndexerId: peer.id, IndexerUrl: "127.0.0.1", StorageNodeRpcPort: port})
	}
	methods := answer("source", nil)
	methods["sentio_getIndexerInfos"] = func([]interface{}) (interface{}, *rpcErrEnvelope) { return indexers, nil }
	d, source := newFakeRpc(t, methods)
	if got, err := d.StorageIntegrityReplicaHosts(ctx, "db2", 1); err != nil || !reflect.DeepEqual(got, []uint64{3}) {
		t.Fatalf("replica hosts = %v, %v; want indexer 3's [3]", got, err)
	}
	if want := []string{"source", "indexer 0", "indexer 2", "indexer 3"}; !reflect.DeepEqual(order, want) {
		t.Fatalf("asked %v, want %v", order, want)
	}
	if got, want := source.joined(), "sentio_getStorageIntegrityInfo []\nsentio_getIndexerInfos []"; got != want {
		t.Fatalf("the source was asked\n%s\nwant\n%s", got, want)
	}
}

// TestPortsOf_CacheScope pins which cache belongs to what. The replica-hosts
// cache belongs to the value PortsOf returns: repeated lookups through one value
// cost one call, and a second value asks for itself. The hosting cache belongs
// to the RPC state, so every value over one state, and the state itself, share
// one resolution.
func TestPortsOf_CacheScope(t *testing.T) {
	ctx := context.Background()
	const hostsMethod = "sentio_getStorageIntegrityInfo"

	t.Run("replica hosts", func(t *testing.T) {
		first, source := newFakeRpc(t, map[string]rpcMethod{
			hostsMethod: func([]interface{}) (interface{}, *rpcErrEnvelope) {
				return map[string]any{"replica_hosts": map[string]any{"db2": []uint64{0}}}, nil
			},
		})
		lookup := func(p Ports) {
			t.Helper()
			got, err := p.ReplicaHosts.StorageIntegrityReplicaHosts(ctx, "db2", 1)
			if err != nil || !reflect.DeepEqual(got, []uint64{0}) {
				t.Fatalf("replica hosts = %v, %v", got, err)
			}
		}
		frozen := time.Unix(1_760_000_000, 0)
		ports := PortsOf(first.RpcNetworkState)
		ports.ReplicaHosts.(*RPCDiscovery).now = func() time.Time { return frozen }
		for range 5 {
			lookup(ports)
		}
		if got := source.count(hostsMethod); got != 1 {
			t.Fatalf("five lookups through one value cost %d calls, want 1", got)
		}
		lookup(PortsOf(first.RpcNetworkState))
		if got := source.count(hostsMethod); got != 2 {
			t.Fatalf("a lookup through a second value left %d calls, want 2", got)
		}
		lookup(ports)
		if got := source.count(hostsMethod); got != 2 {
			t.Fatalf("the first value's entry was lost: %d calls, want 2", got)
		}
		// This value reads the wall clock, so the second lookup may ask again
		// once the TTL has passed, and only then.
		started := time.Now()
		host := PortsOf(rpcHost{first.RpcNetworkState})
		lookup(host)
		lookup(host)
		if got := source.count(hostsMethod); got != 3 && time.Since(started) < DefaultReplicaHostsTTL {
			t.Fatalf("two lookups through an embedding host's value left %d calls, want 3", got)
		}
	})

	t.Run("hosting", func(t *testing.T) {
		_, port := hostingFake(t, map[string]rpcMethod{
			"sentio_getStorageIntegrityTableStatus": func([]interface{}) (interface{}, *rpcErrEnvelope) {
				return map[string]any{"status": "active"}, nil
			},
			"sentio_isDatabaseWriter": func([]interface{}) (interface{}, *rpcErrEnvelope) { return true, nil },
		})
		// The hosting cache reads the wall clock, so a run that outlasts its
		// TTL proves nothing; it starts again with a new state.
		for {
			started := time.Now()
			first, source := bootstrapFor(t, port, nil)
			state := first.RpcNetworkState
			if _, err := PortsOf(state).Statuses.StorageIntegrityTableStatus(ctx, "devuser1", "t"); err != nil {
				t.Fatal(err)
			}
			if _, err := PortsOf(state).Discovery.StorageIntegrityWriterCheck(ctx, "devuser1", "0xb1"); err != nil {
				t.Fatal(err)
			}
			if _, _, hosted, err := state.DatabaseHosting(ctx, "devuser1"); err != nil || !hosted {
				t.Fatalf("hosting: hosted = %v, %v", hosted, err)
			}
			got := source.joined()
			if time.Since(started) >= network.HostingTTL {
				continue
			}
			if want := "sentio_getDatabaseInfoById [\"devuser1\"]\nsentio_getIndexerInfoById [2]"; got != want {
				t.Fatalf("the source was asked\n%s\nwant one resolution\n%s", got, want)
			}
			return
		}
	})
}
