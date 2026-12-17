package network_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/registry"
)

// hostingFake starts a second JSON-RPC server (the indexer hosting the
// database) and returns its storage port.
func hostingFake(t *testing.T, methods map[string]rpcMethod) (*fakeRpcServer, uint16) {
	t.Helper()
	fake := &fakeRpcServer{methods: methods}
	srv := httptest.NewServer(http.HandlerFunc(fake.handler))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, portText, _ := net.SplitHostPort(u.Host)
	port, _ := strconv.Atoi(portText)
	return fake, uint16(port)
}

func bootstrapFor(t *testing.T, hostingPort uint16, extra map[string]rpcMethod) (*network.RpcNetworkState, *fakeRpcServer) {
	t.Helper()
	methods := map[string]rpcMethod{
		"sentio_getDatabaseInfoById": func(params []interface{}) (interface{}, *rpcErrEnvelope) {
			if params[0] == "devuser1" {
				return network.DatabaseInfo{DatabaseId: "devuser1", IndexerId: 2}, nil
			}
			return nil, nil
		},
		"sentio_getIndexerInfoById": func([]interface{}) (interface{}, *rpcErrEnvelope) {
			return network.IndexerInfo{IndexerId: 2, IndexerUrl: "127.0.0.1", ClickhouseProxyPort: 33001, StorageNodeRpcPort: hostingPort}, nil
		},
	}
	for name, method := range extra {
		methods[name] = method
	}
	return newFakeRpc(t, methods)
}

func TestRpcNetworkState_ProxyAddressCarriesStorageRPCPort(t *testing.T) {
	rpc, _ := bootstrapFor(t, 32003, nil)
	addr, ok := rpc.ProxyByIndexerId(2)
	if !ok || addr.StorageRPCPort != 32003 || addr.Addr() != "127.0.0.1:33001" {
		t.Fatalf("addr = %+v ok=%v", addr, ok)
	}
}

// Spec 2026-10-09 §6.4 (D19): the agent's switch lookup separates "not
// hosted" (null or PendingDelete database) from a failed lookup.
func TestRpcNetworkState_DatabaseHosting(t *testing.T) {
	var _ registry.DatabaseHosting = (*network.RpcNetworkState)(nil)
	indexer := network.IndexerInfo{IndexerId: 2, IndexerUrl: "10.0.0.2", ClickhouseProxyPort: 9000}
	db := network.DatabaseInfo{DatabaseId: "shop", IndexerId: 2}
	dbErr, indexerErr := false, false
	rpc, _ := newFakeRpc(t, map[string]rpcMethod{
		"sentio_getDatabaseInfoById": func(params []interface{}) (interface{}, *rpcErrEnvelope) {
			if dbErr {
				return nil, &rpcErrEnvelope{Code: -32000, Message: "boom"}
			}
			if params[0] == "shop" {
				return db, nil
			}
			return nil, nil
		},
		"sentio_getIndexerInfoById": func([]interface{}) (interface{}, *rpcErrEnvelope) {
			if indexerErr {
				return nil, &rpcErrEnvelope{Code: -32000, Message: "boom"}
			}
			if indexer.IndexerId == 0 {
				return nil, nil
			}
			return indexer, nil
		},
	})
	// The registry's answers change between the calls below, so every reading
	// of the clock is past the previous answer's HostingTTL.
	now := time.Unix(1_760_000_000, 0)
	rpc.SetClock(func() time.Time { now = now.Add(network.HostingTTL); return now })
	ctx := context.Background()
	addr, id, hosted, err := rpc.DatabaseHosting(ctx, "shop")
	if err != nil || !hosted || id != 2 || addr.Addr() != "10.0.0.2:9000" {
		t.Fatalf("hosted = %+v %d %v %v", addr, id, hosted, err)
	}
	if _, _, hosted, err := rpc.DatabaseHosting(ctx, "nope"); err != nil || hosted {
		t.Fatalf("unknown database: hosted=%v err=%v; want not hosted, no error", hosted, err)
	}
	db.PendingDelete = true
	if _, _, hosted, err := rpc.DatabaseHosting(ctx, "shop"); err != nil || hosted {
		t.Fatalf("pending delete: hosted=%v err=%v; want not hosted, no error", hosted, err)
	}
	db.PendingDelete = false

	dbErr = true
	if _, _, hosted, err := rpc.DatabaseHosting(ctx, "shop"); err == nil || hosted {
		t.Fatalf("database RPC error: hosted=%v err=%v; want an error", hosted, err)
	}
	dbErr = false
	indexerErr = true
	if _, _, hosted, err := rpc.DatabaseHosting(ctx, "shop"); err == nil || hosted {
		t.Fatalf("indexer RPC error: hosted=%v err=%v; want an error", hosted, err)
	}
	indexerErr = false
	indexer.ClickhouseProxyPort = 0
	if _, _, hosted, err := rpc.DatabaseHosting(ctx, "shop"); err == nil || hosted {
		t.Fatalf("no housegate port: hosted=%v err=%v; want an error", hosted, err)
	}
	indexer = network.IndexerInfo{}
	if _, _, hosted, err := rpc.DatabaseHosting(ctx, "shop"); err == nil || hosted {
		t.Fatalf("unknown indexer: hosted=%v err=%v; want an error", hosted, err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, _, err := rpc.DatabaseHosting(canceled, "nope"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx: err=%v; want context.Canceled", err)
	}
}
