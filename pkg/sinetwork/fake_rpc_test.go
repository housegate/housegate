package sinetwork

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/housegate/housegate/pkg/network"
)

// JSON-RPC 2.0 wire envelope, as a storage node reads and writes it.
type rpcRequest struct {
	JsonRpc string        `json:"jsonrpc"`
	Method  string        `json:"method"`
	Params  []interface{} `json:"params"`
	ID      uint64        `json:"id"`
}

type rpcResponse struct {
	JsonRpc string          `json:"jsonrpc"`
	ID      uint64          `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcErrEnvelope `json:"error,omitempty"`
}

type rpcErrEnvelope struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// rpcMethod is one fake handler. result=nil with err=nil answers JSON null.
type rpcMethod func(params []interface{}) (result interface{}, err *rpcErrEnvelope)

// fakeRpcServer dispatches JSON-RPC requests to a method table and records
// each call, its method in calls and "<method> <params>" in requests, in
// arrival order.
type fakeRpcServer struct {
	methods  map[string]rpcMethod
	mu       sync.Mutex
	calls    []string
	requests []string
}

func (f *fakeRpcServer) handler(w http.ResponseWriter, r *http.Request) {
	var req rpcRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	params, err := json.Marshal(req.Params)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.calls = append(f.calls, req.Method)
	f.requests = append(f.requests, req.Method+" "+string(params))
	f.mu.Unlock()
	resp := rpcResponse{JsonRpc: "2.0", ID: req.ID, Result: json.RawMessage("null")}
	if fn, ok := f.methods[req.Method]; !ok {
		resp.Error = &rpcErrEnvelope{Code: -32601, Message: "method not found: " + req.Method}
	} else {
		result, e := fn(req.Params)
		resp.Error = e
		if result != nil {
			b, err := json.Marshal(result)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			resp.Result = b
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// count is how often method was called.
func (f *fakeRpcServer) count(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, call := range f.calls {
		if call == method {
			n++
		}
	}
	return n
}

// newDiscovery returns an RPCDiscovery over a new RPC state reading endpoint.
func newDiscovery(endpoint string) (*RPCDiscovery, error) {
	state, err := network.NewRpcNetworkState(endpoint, network.RpcOptions{})
	if err != nil {
		return nil, err
	}
	return NewRPCDiscovery(state), nil
}

func newFakeRpc(t *testing.T, methods map[string]rpcMethod) (*RPCDiscovery, *fakeRpcServer) {
	t.Helper()
	fake := &fakeRpcServer{methods: methods}
	srv := httptest.NewServer(http.HandlerFunc(fake.handler))
	t.Cleanup(srv.Close)
	rpc, err := newDiscovery(srv.URL)
	if err != nil {
		t.Fatalf("newDiscovery: %v", err)
	}
	return rpc, fake
}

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

func bootstrapFor(t *testing.T, hostingPort uint16, extra map[string]rpcMethod) (*RPCDiscovery, *fakeRpcServer) {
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

// joined is f's recorded requests, one per line.
func (f *fakeRpcServer) joined() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.requests, "\n")
}
