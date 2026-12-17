package network_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/network"
)

const (
	resolveOnce  = "sentio_getDatabaseInfoById,sentio_getIndexerInfoById"
	resolveTwice = resolveOnce + "," + resolveOnce
)

// askHosting calls method on the indexer hosting database, the way a caller of
// the exported RPC helpers does: resolve the endpoint, then CallHosting.
func askHosting(ctx context.Context, rpc *network.RpcNetworkState, database, method string, params ...interface{}) error {
	endpoint, hosted, err := rpc.HostingStorageEndpoint(ctx, database)
	if err != nil {
		return err
	}
	if !hosted {
		return errors.New(database + " is not hosted")
	}
	ok, err := rpc.CallHosting(ctx, database, endpoint, method, params, nil)
	if err == nil && !ok {
		return errors.New(method + " returned null")
	}
	return err
}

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
	for _, ask := range []struct {
		method string
		params []interface{}
	}{
		{"sentio_getStorageIntegrityTableStatus", []interface{}{"devuser1", "t"}},
		{"sentio_getStorageIntegrityInfo", nil},
		{"sentio_isDatabaseWriter", []interface{}{"devuser1", "0xb1"}},
	} {
		if err := askHosting(ctx, rpc, "devuser1", ask.method, ask.params...); err != nil {
			t.Fatalf("%s: %v", ask.method, err)
		}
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
			if err := askHosting(context.Background(), rpc, "devuser1", "sentio_isDatabaseWriter", "devuser1", "0xb1"); err == nil {
				t.Fatalf("%s: want an error", tc.name)
			}
		}
		if got := strings.Join(bootstrap.calls, ","); got != tc.want {
			t.Fatalf("%s: bootstrap calls = %s, want %s", tc.name, got, tc.want)
		}
	}
}

// movingDatabase is a registry where database "shop" moves from indexer 2 to
// indexer 3: the first lookup reads 2 and, when hold is set, is answered only
// once hold is closed; every later lookup reads 3.
func movingDatabase(t *testing.T, ports map[uint64]uint16, hold chan struct{}) (rpc *network.RpcNetworkState, entered chan struct{}, lookups *atomic.Int32) {
	t.Helper()
	entered, lookups = make(chan struct{}), new(atomic.Int32)
	rpc, _ = newFakeRpc(t, map[string]rpcMethod{
		"sentio_getDatabaseInfoById": func([]interface{}) (interface{}, *rpcErrEnvelope) {
			if lookups.Add(1) > 1 {
				return network.DatabaseInfo{DatabaseId: "shop", IndexerId: 3}, nil
			}
			close(entered)
			if hold != nil {
				<-hold
			}
			return network.DatabaseInfo{DatabaseId: "shop", IndexerId: 2}, nil
		},
		"sentio_getIndexerInfoById": func(params []interface{}) (interface{}, *rpcErrEnvelope) {
			id := uint64(params[0].(float64))
			return network.IndexerInfo{IndexerId: id, IndexerUrl: "127.0.0.1", ClickhouseProxyPort: 9000, StorageNodeRpcPort: ports[id]}, nil
		},
	})
	return rpc, entered, lookups
}

func hostingID(t *testing.T, rpc *network.RpcNetworkState) uint64 {
	t.Helper()
	_, id, hosted, err := rpc.DatabaseHosting(context.Background(), "shop")
	if err != nil || !hosted {
		t.Fatalf("hosting: hosted = %v, %v", hosted, err)
	}
	return id
}

// A lookup that started earlier but finishes later does not replace the newer
// answer.
func TestRpcNetworkState_SlowHostingLookupKeepsTheNewerAnswer(t *testing.T) {
	hold := make(chan struct{})
	rpc, entered, lookups := movingDatabase(t, nil, hold)
	slow := make(chan struct{})
	go func() {
		defer close(slow)
		_, _, _, _ = rpc.DatabaseHosting(context.Background(), "shop")
	}()
	<-entered
	if id := hostingID(t, rpc); id != 3 {
		t.Fatalf("indexer = %d, want 3", id)
	}
	close(hold)
	<-slow
	if id := hostingID(t, rpc); id != 3 || lookups.Load() != 2 {
		t.Fatalf("indexer = %d after %d lookups, want 3 still cached after 2", id, lookups.Load())
	}
}

// A lookup that started before its database's indexer proved unreachable may
// have read the same outdated registry, so its answer is not kept either.
func TestRpcNetworkState_HostingLookupOlderThanAFailureIsNotKept(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := uint16(l.Addr().(*net.TCPAddr).Port)
	l.Close()
	hold := make(chan struct{})
	rpc, entered, lookups := movingDatabase(t, map[uint64]uint16{3: closed}, hold)
	slow := make(chan struct{})
	go func() {
		defer close(slow)
		_, _, _, _ = rpc.DatabaseHosting(context.Background(), "shop")
	}()
	<-entered
	if err := askHosting(context.Background(), rpc, "shop", "sentio_isDatabaseWriter", "shop", "0xb1"); err == nil {
		t.Fatal("want an error from the closed port")
	}
	close(hold)
	<-slow
	if id := hostingID(t, rpc); id != 3 || lookups.Load() != 3 {
		t.Fatalf("indexer = %d after %d lookups, want 3 from a third lookup", id, lookups.Load())
	}
}

// A call that fails against the previous indexer does not drop the answer
// resolved since.
func TestRpcNetworkState_FailureAtThePreviousIndexerKeepsTheNewerAnswer(t *testing.T) {
	called, fail := make(chan struct{}), make(chan struct{})
	_, old := hostingFake(t, map[string]rpcMethod{
		"sentio_isDatabaseWriter": func([]interface{}) (interface{}, *rpcErrEnvelope) {
			close(called)
			<-fail
			panic(http.ErrAbortHandler) // closes the connection without an answer
		},
	})
	rpc, _, lookups := movingDatabase(t, map[uint64]uint16{2: old, 3: 1}, nil)
	var now atomic.Int64
	rpc.SetClock(func() time.Time { return time.Unix(now.Load(), 0) })
	failed := make(chan error)
	go func() {
		failed <- askHosting(context.Background(), rpc, "shop", "sentio_isDatabaseWriter", "shop", "0xb1")
	}()
	<-called
	now.Add(int64(network.HostingTTL / time.Second))
	if id := hostingID(t, rpc); id != 3 {
		t.Fatalf("indexer = %d, want 3", id)
	}
	close(fail)
	if err := <-failed; err == nil {
		t.Fatal("want an error from the aborted call")
	}
	if id := hostingID(t, rpc); id != 3 || lookups.Load() != 2 {
		t.Fatalf("indexer = %d after %d lookups, want 3 still cached after 2", id, lookups.Load())
	}
}

// Sweeping the cache does not forget the order: a lookup older than a swept
// answer is still not kept.
func TestRpcNetworkState_SweptHostingAnswerStillOutranksAnOlderLookup(t *testing.T) {
	hold := make(chan struct{})
	rpc, entered, lookups := movingDatabase(t, nil, hold)
	var now atomic.Int64
	rpc.SetClock(func() time.Time { return time.Unix(now.Load(), 0) })
	slow := make(chan struct{})
	go func() {
		defer close(slow)
		_, _, _, _ = rpc.DatabaseHosting(context.Background(), "shop")
	}()
	<-entered
	if id := hostingID(t, rpc); id != 3 {
		t.Fatalf("indexer = %d, want 3", id)
	}
	// The answer for shop expires, and enough other databases sweep it.
	now.Add(int64(network.HostingTTL / time.Second))
	for i := range network.HostingSweepSize {
		if _, _, _, err := rpc.DatabaseHosting(context.Background(), "other"+strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	before := lookups.Load()
	close(hold)
	<-slow
	if id := hostingID(t, rpc); id != 3 || lookups.Load() != before+1 {
		t.Fatalf("indexer = %d after %d more lookups, want 3 from one more", id, lookups.Load()-before)
	}
}

// A sweep of other databases does not make a recorded answer outrank a newer
// lookup of the same database.
func TestRpcNetworkState_NewerHostingLookupReplacesTheAnswerAfterASweep(t *testing.T) {
	// The first lookup of shop reads indexer 2 and the second, after a move,
	// indexer 3. Each is answered once its release channel is closed.
	var lookups atomic.Int32
	entered := make(chan struct{})
	release := []chan struct{}{make(chan struct{}), make(chan struct{})}
	rpc, _ := newFakeRpc(t, map[string]rpcMethod{
		"sentio_getDatabaseInfoById": func(params []interface{}) (interface{}, *rpcErrEnvelope) {
			name := params[0].(string)
			if name != "shop" {
				return network.DatabaseInfo{DatabaseId: name, IndexerId: 4}, nil
			}
			n := int(lookups.Add(1))
			if n <= len(release) {
				entered <- struct{}{}
				<-release[n-1]
			}
			return network.DatabaseInfo{DatabaseId: name, IndexerId: uint64(min(n+1, 3))}, nil
		},
		"sentio_getIndexerInfoById": func(params []interface{}) (interface{}, *rpcErrEnvelope) {
			return network.IndexerInfo{IndexerId: uint64(params[0].(float64)), IndexerUrl: "127.0.0.1", ClickhouseProxyPort: 9000}, nil
		},
	})
	var now atomic.Int64
	rpc.SetClock(func() time.Time { return time.Unix(now.Load(), 0) })
	var done []chan struct{}
	for range release {
		finished := make(chan struct{})
		done = append(done, finished)
		go func() {
			defer close(finished)
			_, _, _, _ = rpc.DatabaseHosting(context.Background(), "shop")
		}()
		<-entered
	}
	// Later lookups of other databases fill the cache and expire, so recording
	// the first answer for shop sweeps them.
	for i := range network.HostingSweepSize {
		if _, _, _, err := rpc.DatabaseHosting(context.Background(), "other"+strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	now.Add(int64(network.HostingTTL / time.Second))
	close(release[0])
	<-done[0]
	if id := hostingID(t, rpc); id != 2 {
		t.Fatalf("indexer = %d after the first lookup, want 2", id)
	}
	close(release[1])
	<-done[1]
	if id := hostingID(t, rpc); id != 3 || lookups.Load() != 2 {
		t.Fatalf("indexer = %d after %d lookups, want 3 cached from the second", id, lookups.Load())
	}
}
