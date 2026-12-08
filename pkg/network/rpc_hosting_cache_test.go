package network_test

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/registry"
)

const (
	resolveOnce  = "sentio_getDatabaseInfoById,sentio_getIndexerInfoById"
	resolveTwice = resolveOnce + "," + resolveOnce
)

// The lookups an agent makes before one SI INSERT (status, info, writer
// pre-check, upstream switch) all need the hosting indexer. They resolve it
// once, not once each: every resolution is two sequential round trips to the
// bootstrap.
func TestRpcNetworkState_OneInsertResolvesTheHostingIndexerOnce(t *testing.T) {
	hosting, port := hostingFake(t, map[string]rpcMethod{
		"sentio_getStorageIntegrityTableStatus": func([]interface{}) (interface{}, *rpcErrEnvelope) {
			return map[string]any{"status": "active"}, nil
		},
		"sentio_getStorageIntegrityInfo": func([]interface{}) (interface{}, *rpcErrEnvelope) {
			return map[string]any{"network_id": "devnet2"}, nil
		},
		"sentio_isDatabaseWriter": func([]interface{}) (interface{}, *rpcErrEnvelope) { return true, nil },
	})
	rpc, bootstrap := bootstrapFor(t, port, nil)
	now := time.Unix(1_760_000_000, 0)
	rpc.SetClock(func() time.Time { return now })
	ctx := context.Background()
	if got, err := rpc.StorageIntegrityTableStatus(ctx, "devuser1", "t"); err != nil || got.Status != registry.TableStatusActive {
		t.Fatalf("status = %+v, %v", got, err)
	}
	if got, err := rpc.StorageIntegrityInfo(ctx, "devuser1"); err != nil || got.NetworkID != "devnet2" {
		t.Fatalf("info = %+v, %v", got, err)
	}
	if ok, err := rpc.StorageIntegrityWriterCheck(ctx, "devuser1", "0xb1"); err != nil || !ok {
		t.Fatalf("writer = %v, %v", ok, err)
	}
	if addr, id, hosted, err := rpc.DatabaseHosting(ctx, "devuser1"); err != nil || !hosted || id != 2 || addr.Addr() != "127.0.0.1:33001" {
		t.Fatalf("hosting = %+v %d %v %v", addr, id, hosted, err)
	}
	if got := strings.Join(bootstrap.calls, ","); got != resolveOnce {
		t.Fatalf("bootstrap calls = %s, want one resolution", got)
	}
	if len(hosting.calls) != 3 {
		t.Fatalf("hosting calls = %v, want one per question", hosting.calls)
	}

	now = now.Add(network.HostingTTL)
	if _, _, _, err := rpc.DatabaseHosting(ctx, "devuser1"); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(bootstrap.calls, ","); got != resolveTwice {
		t.Fatalf("bootstrap calls after the TTL = %s, want a second resolution", got)
	}
}

// Only a found, live database is remembered: a database created, or restored
// from PendingDelete, a moment after a lookup is seen by the next one.
func TestRpcNetworkState_UnhostedDatabaseIsNotRemembered(t *testing.T) {
	var db interface{}
	rpc, _ := newFakeRpc(t, map[string]rpcMethod{
		"sentio_getDatabaseInfoById": func([]interface{}) (interface{}, *rpcErrEnvelope) { return db, nil },
		"sentio_getIndexerInfoById": func([]interface{}) (interface{}, *rpcErrEnvelope) {
			return network.IndexerInfo{IndexerId: 2, IndexerUrl: "10.0.0.2", ClickhouseProxyPort: 9000}, nil
		},
	})
	for _, step := range []struct {
		name   string
		db     interface{}
		hosted bool
	}{
		{"unknown", nil, false},
		{"pending delete", network.DatabaseInfo{DatabaseId: "shop", IndexerId: 2, PendingDelete: true}, false},
		{"live", network.DatabaseInfo{DatabaseId: "shop", IndexerId: 2}, true},
	} {
		db = step.db
		if _, _, hosted, err := rpc.DatabaseHosting(context.Background(), "shop"); err != nil || hosted != step.hosted {
			t.Fatalf("%s: hosted = %v, %v; want %v", step.name, hosted, err, step.hosted)
		}
	}
}

// An unreachable hosting indexer may have moved, so the next lookup resolves
// it again. An indexer that answered with a JSON-RPC error is where the
// registry says it is: that resolution is kept.
func TestRpcNetworkState_UnreachableHostingIndexerIsResolvedAgain(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := uint16(l.Addr().(*net.TCPAddr).Port)
	l.Close()
	_, answering := hostingFake(t, nil) // method not found
	for _, tc := range []struct {
		name string
		port uint16
		want string
	}{
		{"unreachable", closed, resolveTwice},
		{"json-rpc error", answering, resolveOnce},
	} {
		rpc, bootstrap := bootstrapFor(t, tc.port, nil)
		for range 2 {
			if _, err := rpc.StorageIntegrityWriterCheck(context.Background(), "devuser1", "0xb1"); err == nil {
				t.Fatalf("%s: want an error", tc.name)
			}
		}
		if got := strings.Join(bootstrap.calls, ","); got != tc.want {
			t.Fatalf("%s: bootstrap calls = %s, want %s", tc.name, got, tc.want)
		}
	}
}
