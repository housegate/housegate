package sinetwork

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/storageintegrity"
)

// The RPC reference pins every JSON-RPC request the storage-integrity calls
// and the replica failover policy send (HTTP method, endpoint, body, which of
// the two HTTP clients, whether the context carries a deadline), in order, and
// what the caller gets back. testdata/rpc_reference.json was captured from the
// code as it was before these calls left pkg/network and pkg/plugins/agent
// (internal design doc 2026-12-16-repo-consolidation), with the same cases and
// the same serialization, so a difference here is a change of what an indexer
// is asked or of what the agent concludes, not of this test.
//
// To record a deliberate change, write the file again with
//
//	HOUSEGATE_WRITE_RPC_REFERENCE=<absolute path of the json file>
//
// and review its diff.
const rpcReferenceFile = "testdata/rpc_reference.json"

// rpcReferenceEntry is one case: its steps in order.
type rpcReferenceEntry struct {
	Name  string             `json:"name"`
	Steps []rpcReferenceStep `json:"steps"`
}

// rpcReferenceStep is one call by the agent and the requests it caused.
type rpcReferenceStep struct {
	Call     string             `json:"call"`
	Requests []rpcReferenceCall `json:"requests"`
	Result   json.RawMessage    `json:"result"`
	Error    string             `json:"error"`
}

// rpcReferenceCall is one HTTP request as the client's transport saw it.
type rpcReferenceCall struct {
	Client      string `json:"client"` // "source" or "indexer"
	HTTP        string `json:"http"`   // method and URL
	ContentType string `json:"content_type"`
	Deadline    bool   `json:"deadline"` // the request context carries one
	Body        string `json:"body"`
}

// rpcReferenceSubject is the code under test, behind function values so the
// same cases run whichever package it lives in. advance moves the clock of the
// replica-hosts cache.
type rpcReferenceSubject struct {
	status     func(ctx context.Context, database, table string) (any, error)
	info       func(ctx context.Context, database string) (any, error)
	writer     func(ctx context.Context, database, account string) (any, error)
	hosts      func(ctx context.Context, database string, owner uint64) (any, error)
	candidates func(ctx context.Context, database string) (any, error)
	reason     func(phase plugin.FailoverPhase, cause error, exc *chproto.Exception) (string, bool)
	advance    func(d time.Duration)
}

// refNode is one storage node: JSON-RPC method, or method and parameter list
// as in "sentio_getIndexerInfoById[2]", to response body. The longer key wins;
// a method in neither form answers "method not found".
type refNode map[string]string

// refCase is one network and the steps run against it. An endpoint that nodes
// does not name refuses the connection.
type refCase struct {
	name  string
	nodes map[string]refNode // "host:port" to node
	// indexerClient gives calls to advertised endpoints their own HTTP client;
	// scheme is RpcOptions.IndexerScheme.
	indexerClient bool
	scheme        string
	steps         []refStep
}

type refStep struct {
	name string
	run  func(ctx context.Context, s rpcReferenceSubject) (any, error)
	// before changes the network or the clock ahead of the step.
	before func(nodes map[string]refNode, s rpcReferenceSubject)
	// deadline gives the step's context a (distant) deadline; canceled ends it
	// before the call; cancelAfter ends it once an answer to that method has
	// been read.
	deadline    bool
	canceled    bool
	cancelAfter string
}

const (
	refSource = "source.example:10003"
	refOwner  = "one.example:10101" // indexer 1 hosts database "shop"
	refZero   = "zero.example:10100"
	refTwo    = "two.example:10102"
	refThree  = "three.example:10103"

	refAccount = "0x00000000000000000000000000000000000000b1"
)

func refResult(v string) string { return `{"jsonrpc":"2.0","id":1,"result":` + v + `}` }

const (
	refDown      = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"node is down"}}`
	refMalformed = `{"jsonrpc":"2.0","id":1,"result":`
	refHTTP500   = "HTTP500 upstream failure"

	mDB       = "sentio_getDatabaseInfoById"
	mIndexer  = "sentio_getIndexerInfoById"
	mIndexers = "sentio_getIndexerInfos"
	mStatus   = "sentio_getStorageIntegrityTableStatus"
	mInfo     = "sentio_getStorageIntegrityInfo"
	mWriter   = "sentio_isDatabaseWriter"
)

func refIndexer(id int, url string, storage, proxyPort int) string {
	return fmt.Sprintf(`{"indexerId":%d,"indexerUrl":%q,"storageNodeRpcPort":%d,"clickhouseProxyPort":%d,"computeNodeRpcPort":0,"signer":""}`, id, url, storage, proxyPort)
}

// refNetwork is a source that knows database "shop" on indexer 1, and that
// indexer answering hosted. extra overrides methods of the source.
func refNetwork(hosted refNode, extra refNode) map[string]refNode {
	source := refNode{
		mDB:      refResult(`{"databaseId":"shop","indexerId":1}`),
		mIndexer: refResult(refIndexer(1, "one.example", 10101, 9001)),
	}
	for method, body := range extra {
		source[method] = body
	}
	nodes := map[string]refNode{refSource: source}
	if hosted != nil {
		nodes[refOwner] = hosted
	}
	return nodes
}

func refStatus(ctx context.Context, s rpcReferenceSubject) (any, error) {
	return s.status(ctx, "shop", "orders")
}
func refInfo(ctx context.Context, s rpcReferenceSubject) (any, error) { return s.info(ctx, "shop") }
func refWriter(ctx context.Context, s rpcReferenceSubject) (any, error) {
	return s.writer(ctx, "shop", refAccount)
}
func refHosts(database string, owner uint64) func(context.Context, rpcReferenceSubject) (any, error) {
	return func(ctx context.Context, s rpcReferenceSubject) (any, error) { return s.hosts(ctx, database, owner) }
}
func refCandidates(database string) func(context.Context, rpcReferenceSubject) (any, error) {
	return func(ctx context.Context, s rpcReferenceSubject) (any, error) { return s.candidates(ctx, database) }
}

func refAdvance(d time.Duration) func(map[string]refNode, rpcReferenceSubject) {
	return func(_ map[string]refNode, s rpcReferenceSubject) { s.advance(d) }
}

func refSet(node, method, body string) func(map[string]refNode, rpcReferenceSubject) {
	return func(nodes map[string]refNode, _ rpcReferenceSubject) { nodes[node][method] = body }
}

func rpcReferenceCases() []refCase {
	var cases []refCase
	one := func(name string, nodes map[string]refNode, run func(context.Context, rpcReferenceSubject) (any, error)) {
		cases = append(cases, refCase{name: name, nodes: nodes, steps: []refStep{{name: "call", run: run}}})
	}

	// The three calls answered by the hosting indexer.
	const (
		active  = `{"status":"active","refused_code":"","refused_reason":"","schema_json":"{\"table_id\":\"shop.orders\"}","schema_hash":"0xabc","registry_version":42}`
		replica = `{"status":"replica","refused_code":"","refused_reason":"","schema_json":"{}","schema_hash":"0xabc","registry_version":42,"replica_of":0,"served_from":"0x5e1f","owner_entry":{"indexer_id":0,"safe_block_seq":812,"applied_promotion_seq":77},"frozen_since":1760500000000}`
		info    = `{"enabled":true,"network_id":"example-net","keeper_shard_id":3,"si_indexer_id":1,"self_indexer_id":1,"enrolled":true,"client_lanes_enabled":true,"ingress_max_payload_bytes":1024,"max_token_age_seconds":60,"default_read_mode":"safe","registry_version":7,"server_unix_time":1760000000,"replica_databases":["shop"],"replica_hosts":{"shop":[2]}}`
	)
	for _, call := range []struct {
		name, method, ok string
		run              func(context.Context, rpcReferenceSubject) (any, error)
	}{
		{"status", mStatus, active, refStatus},
		{"info", mInfo, info, refInfo},
		{"writer", mWriter, "true", refWriter},
	} {
		one(call.name+"/success", refNetwork(refNode{call.method: refResult(call.ok)}, nil), call.run)
		one(call.name+"/json-rpc error", refNetwork(refNode{call.method: refDown}, nil), call.run)
		one(call.name+"/method not found", refNetwork(refNode{}, nil), call.run)
		one(call.name+"/null", refNetwork(refNode{call.method: refResult("null")}, nil), call.run)
		one(call.name+"/malformed envelope", refNetwork(refNode{call.method: refMalformed}, nil), call.run)
		one(call.name+"/result of another shape", refNetwork(refNode{call.method: refResult(`["x"]`)}, nil), call.run)
		one(call.name+"/http 500", refNetwork(refNode{call.method: refHTTP500}, nil), call.run)
		one(call.name+"/unknown database", refNetwork(refNode{}, refNode{mDB: refResult("null"), call.method: refResult(call.ok)}), call.run)
		one(call.name+"/pending-delete database", refNetwork(refNode{call.method: refResult(call.ok)}, refNode{mDB: refResult(`{"databaseId":"shop","indexerId":1,"pendingDelete":true}`)}), call.run)
		one(call.name+"/database lookup fails", refNetwork(refNode{}, refNode{mDB: refDown}), call.run)
		one(call.name+"/indexer lookup fails", refNetwork(refNode{}, refNode{mIndexer: refDown}), call.run)
		one(call.name+"/unknown indexer", refNetwork(refNode{}, refNode{mIndexer: refResult("null")}), call.run)
		one(call.name+"/indexer without a storage port", refNetwork(refNode{}, refNode{mIndexer: refResult(refIndexer(1, "one.example", 0, 9001))}), call.run)
		one(call.name+"/indexer advertises a url", refNetwork(refNode{call.method: refResult(call.ok)}, refNode{mIndexer: refResult(refIndexer(1, "https://one.example:443/x", 10101, 9001))}), call.run)
		one(call.name+"/source unreachable", map[string]refNode{}, call.run)
		// An unreachable hosting indexer drops its resolution: the second call
		// resolves the database again.
		cases = append(cases, refCase{name: call.name + "/hosting indexer unreachable, twice", nodes: refNetwork(nil, nil), steps: []refStep{
			{name: "first", run: call.run}, {name: "second", run: call.run},
		}})
		cases = append(cases, refCase{name: call.name + "/contexts", nodes: refNetwork(refNode{call.method: refResult(call.ok)}, nil), steps: []refStep{
			{name: "canceled", run: call.run, canceled: true}, {name: "deadline", run: call.run, deadline: true},
		}})
		cases = append(cases, refCase{name: call.name + "/indexer client and scheme", nodes: refNetwork(refNode{call.method: refResult(call.ok)}, nil), indexerClient: true, scheme: "https", steps: []refStep{
			{name: "call", run: call.run},
		}})
	}
	one("writer/false", refNetwork(refNode{mWriter: refResult("false")}, nil), refWriter)
	one("status/replica", refNetwork(refNode{mStatus: refResult(replica)}, nil), refStatus)
	one("status/unknown name", refNetwork(refNode{mStatus: refResult(`{"status":"retiring"}`)}, nil), refStatus)
	for _, name := range []string{"ordinary", "pending", "refused", "gone"} {
		one("status/"+name, refNetwork(refNode{mStatus: refResult(`{"status":"` + name + `"}`)}, nil), refStatus)
	}

	// Replica hosts: the source, then the peers in ascending id.
	hostsOf := func(ids string) string { return refResult(`{"replica_hosts":{"shop":` + ids + `}}`) }
	peers := refResult("[" + strings.Join([]string{
		refIndexer(3, "three.example", 10103, 9003), refIndexer(2, "two.example", 10102, 9002),
		refIndexer(1, "one.example", 10101, 9001), refIndexer(0, "zero.example", 10100, 9000),
	}, ",") + "]")
	hosts := refHosts("shop", 1)
	one("hosts/source answers", map[string]refNode{refSource: {mInfo: hostsOf("[2,0]")}}, hosts)
	one("hosts/source answers without the database", map[string]refNode{refSource: {mInfo: refResult(`{"enabled":true}`)}}, hosts)
	for name, body := range map[string]string{"json-rpc error": refDown, "null": refResult("null"), "malformed": refMalformed, "http 500": refHTTP500, "another shape": refResult(`[]`)} {
		one("hosts/source "+name+", a peer answers", map[string]refNode{
			refSource: {mInfo: body, mIndexers: peers}, refOwner: {mInfo: hostsOf("[9]")},
			refZero: {mInfo: refDown}, refTwo: {mInfo: hostsOf("[0,2]")}, refThree: {mInfo: hostsOf("[7]")},
		}, hosts)
	}
	one("hosts/a peer is unreachable, the next answers", map[string]refNode{
		refSource: {mInfo: refDown, mIndexers: peers}, refThree: {mInfo: hostsOf("[0,3]")},
	}, hosts)
	one("hosts/another owner is skipped", map[string]refNode{
		refSource: {mInfo: refDown, mIndexers: peers}, refOwner: {mInfo: hostsOf("[2]")},
	}, refHosts("shop", 0))
	one("hosts/nobody answers", map[string]refNode{refSource: {mInfo: refDown, mIndexers: peers}}, hosts)
	one("hosts/source unreachable", map[string]refNode{refTwo: {mInfo: hostsOf("[2]")}}, hosts)
	one("hosts/indexer list fails", map[string]refNode{refSource: {mInfo: refDown, mIndexers: refDown}}, hosts)
	one("hosts/indexer list is null", map[string]refNode{refSource: {mInfo: refDown, mIndexers: refResult("null")}}, hosts)
	one("hosts/peers without an endpoint, at the source, repeated or listed twice", map[string]refNode{
		refSource: {mInfo: refDown, mIndexers: refResult("[" + strings.Join([]string{
			refIndexer(0, "", 10100, 9000), refIndexer(2, "two.example", 0, 9002), refIndexer(3, "source.example", 10003, 9003),
			refIndexer(4, "zero.example", 10100, 9004), refIndexer(5, "zero.example", 10100, 9005),
			refIndexer(6, "three.example", 10103, 9006), refIndexer(6, "two.example", 10102, 9006),
		}, ",") + "]")},
		refZero: {mInfo: refDown}, refTwo: {mInfo: hostsOf("[6]")}, refThree: {mInfo: hostsOf("[3]")},
	}, hosts)
	cases = append(cases,
		refCase{name: "hosts/indexer client and scheme", indexerClient: true, scheme: "https",
			nodes: map[string]refNode{refSource: {mInfo: refDown, mIndexers: peers}, refZero: {mInfo: hostsOf("[0]")}},
			steps: []refStep{{name: "call", run: hosts}}},
		refCase{name: "hosts/contexts", nodes: map[string]refNode{refSource: {mInfo: refDown, mIndexers: peers}, refZero: {mInfo: hostsOf("[0]")}},
			steps: []refStep{{name: "canceled", run: hosts, canceled: true}, {name: "deadline", run: hosts, deadline: true}}},
		refCase{name: "hosts/cache", nodes: map[string]refNode{refSource: {mInfo: refResult(`{"replica_hosts":{"shop":[0,2],"other":[3]}}`)}},
			steps: []refStep{
				{name: "first", run: hosts},
				{name: "changed answer, still cached", run: hosts, before: refSet(refSource, mInfo, hostsOf("[5]"))},
				{name: "another owner shares the entry", run: refHosts("shop", 2)},
				{name: "another database asks", run: refHosts("other", 1)},
				{name: "one second before the TTL", run: hosts, before: refAdvance(29 * time.Second)},
				{name: "at the TTL", run: hosts, before: refAdvance(time.Second)},
				{name: "expired, the source fails", run: hosts, before: func(nodes map[string]refNode, s rpcReferenceSubject) {
					nodes[refSource][mInfo] = refDown
					s.advance(30 * time.Second)
				}},
				{name: "a failure is not cached", run: hosts},
				{name: "recovered", run: hosts, before: refSet(refSource, mInfo, hostsOf("[4]"))},
			}},
	)

	// The failover policy, over a source that knows indexers 0, 2 and 3.
	policy := func(hosts string, extra refNode) map[string]refNode {
		source := refNode{
			mDB:              refResult(`{"databaseId":"shop","indexerId":1}`),
			mIndexer + "[0]": refResult(refIndexer(0, "zero.example", 10100, 9000)),
			mIndexer + "[2]": refResult(refIndexer(2, "two.example", 10102, 9002)),
			mIndexer + "[3]": refResult(refIndexer(3, "three.example", 10103, 9003)),
			mInfo:            hostsOf(hosts),
		}
		for method, body := range extra {
			source[method] = body
		}
		return map[string]refNode{refSource: source}
	}
	shop := refCandidates("shop")
	one("policy/candidates", policy("[3,0,1,3,2]", nil), shop)
	one("policy/no database name", policy("[0]", nil), refCandidates(""))
	one("policy/unknown database", policy("[0]", refNode{mDB: refResult("null")}), shop)
	one("policy/database lookup fails", policy("[0]", refNode{mDB: refDown}), shop)
	one("policy/no host", policy("[]", nil), shop)
	one("policy/only the owner", policy("[1]", nil), shop)
	one("policy/hosts lookup fails", policy("[0]", refNode{mInfo: refDown, mIndexers: refResult("[]")}), shop)
	one("policy/unknown host", policy("[0,3]", refNode{mIndexer + "[0]": refResult("null")}), shop)
	one("policy/host lookup fails", policy("[0,2]", refNode{mIndexer + "[0]": refDown}), shop)
	one("policy/host without a proxy port", policy("[0,3]", refNode{mIndexer + "[0]": refResult(refIndexer(0, "zero.example", 10100, 0))}), shop)
	one("policy/host without an address", policy("[0,3]", refNode{mIndexer + "[0]": refResult(refIndexer(0, "", 10100, 9000))}), shop)
	one("policy/source unreachable", map[string]refNode{}, shop)
	cases = append(cases,
		refCase{name: "policy/contexts", nodes: policy("[0,2]", nil), steps: []refStep{
			{name: "canceled", run: shop, canceled: true},
			{name: "deadline", run: shop, deadline: true},
			{name: "canceled between two hosts", run: shop, cancelAfter: mIndexer},
		}},
		refCase{name: "policy/stale hosts", nodes: policy("[0]", nil), steps: []refStep{
			{name: "first", run: shop},
			{name: "hosts cached, owner and addresses asked again", run: shop, before: refSet(refSource, mInfo, hostsOf("[0,2]"))},
			{name: "hosts expired", run: shop, before: refAdvance(30 * time.Second)},
			{name: "owner moved to the cached host", run: shop, before: refSet(refSource, mDB, refResult(`{"databaseId":"shop","indexerId":0}`))},
		}},
	)

	// The classification. A quarantined owner refuses the read; the hosts then
	// come from Candidates as above.
	quarantined := storageintegrity.TableRefusedMessage("shop.orders", "indexer_quarantined", "storage-integrity indexer 1 is quarantined")
	var reasons []refStep
	for _, phase := range []struct {
		name  string
		phase plugin.FailoverPhase
	}{{"hello", plugin.FailoverAtHello}, {"read", plugin.FailoverAtRead}} {
		for _, cause := range []struct {
			name string
			err  error
		}{{"no cause", nil}, {"eof", io.EOF}} {
			for _, exc := range []struct {
				name string
				exc  *chproto.Exception
			}{
				{"no exception", nil},
				{"quarantined", &chproto.Exception{Code: proto.Error(392), Message: quarantined}},
				{"quarantined, seq unspent", &chproto.Exception{Code: proto.Error(392), Message: quarantined + chproto.SeqUnspentSuffix}},
				{"write-side quarantine", &chproto.Exception{Code: proto.Error(392), Message: storageintegrity.IndexerQuarantinedMessage("shop.orders")}},
				{"another refusal", &chproto.Exception{Code: proto.Error(392), Message: storageintegrity.TableRefusedMessage("shop.orders", "column_type", "column b")}},
				{"unknown table", &chproto.Exception{Code: proto.Error(60), Message: "Table shop.orders does not exist"}},
			} {
				reasons = append(reasons, refStep{name: phase.name + ", " + cause.name + ", " + exc.name, run: func(_ context.Context, s rpcReferenceSubject) (any, error) {
					reason, ok := s.reason(phase.phase, cause.err, exc.exc)
					return map[string]any{"reason": reason, "failover": ok}, nil
				}})
			}
		}
	}
	cases = append(cases, refCase{name: "policy/reasons", nodes: map[string]refNode{}, steps: reasons},
		refCase{name: "policy/quarantined owner", nodes: policy("[0,2]", nil), steps: []refStep{
			{name: "reason", run: func(_ context.Context, s rpcReferenceSubject) (any, error) {
				reason, ok := s.reason(plugin.FailoverAtRead, nil, &chproto.Exception{Code: proto.Error(392), Message: quarantined})
				return map[string]any{"reason": reason, "failover": ok}, nil
			}},
			{name: "candidates", run: shop},
		}})
	return cases
}

// refWire is the network of one case. Its transports record each request and
// carry it to the httptest server of the endpoint it names, so the recorded
// endpoints and error texts contain no port of this machine.
type refWire struct {
	t       *testing.T
	nodes   map[string]refNode
	servers map[string]*httptest.Server
	calls   []rpcReferenceCall
	// cancel, when set, runs once an answer to cancelAfter was read.
	cancelAfter string
	cancel      context.CancelFunc
}

type refTransport struct {
	wire   *refWire
	client string
}

func (tr refTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	w := tr.wire
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	_, deadline := r.Context().Deadline()
	w.calls = append(w.calls, rpcReferenceCall{
		Client: tr.client, HTTP: r.Method + " " + r.URL.String(), ContentType: r.Header.Get("Content-Type"), Deadline: deadline, Body: string(body),
	})
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	if _, ok := w.nodes[r.URL.Host]; !ok {
		return nil, errors.New("dial tcp: connect: connection refused")
	}
	srv := w.servers[r.URL.Host]
	if srv == nil {
		host := r.URL.Host
		srv = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) { w.serve(host, rw, req) }))
		w.t.Cleanup(srv.Close)
		w.servers[host] = srv
	}
	out, err := http.NewRequest(r.Method, srv.URL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	out.Header = r.Header.Clone()
	resp, err := http.DefaultTransport.RoundTrip(out)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(answer))
	if w.cancel != nil && strings.Contains(string(body), `"`+w.cancelAfter+`"`) {
		w.cancel()
	}
	return resp, nil
}

func (w *refWire) serve(host string, rw http.ResponseWriter, r *http.Request) {
	var req struct {
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(rw, err.Error(), http.StatusBadRequest)
		return
	}
	body, ok := w.nodes[host][req.Method+string(req.Params)]
	if !ok {
		body, ok = w.nodes[host][req.Method]
	}
	switch {
	case !ok:
		_, _ = fmt.Fprintf(rw, `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"method not found: %s"}}`, req.Method)
	case body == refHTTP500:
		http.Error(rw, body, http.StatusInternalServerError)
	default:
		_, _ = io.WriteString(rw, body)
	}
}

func runRefCase(t *testing.T, tc refCase) rpcReferenceEntry {
	t.Helper()
	wire := &refWire{t: t, nodes: tc.nodes, servers: map[string]*httptest.Server{}}
	rpc, err := network.NewRpcNetworkState("http://"+refSource, network.RpcOptions{
		HTTPClient: &http.Client{Transport: refTransport{wire, "source"}}, IndexerScheme: tc.scheme,
	})
	if err != nil {
		t.Fatal(err)
	}
	if tc.indexerClient {
		rpc.SetIndexerHTTPClient(&http.Client{Transport: refTransport{wire, "indexer"}})
	}
	subject := newRPCReferenceSubject(rpc)
	entry := rpcReferenceEntry{Name: tc.name}
	for _, step := range tc.steps {
		if step.before != nil {
			step.before(wire.nodes, subject)
		}
		ctx, cancel := context.WithCancel(context.Background())
		if step.deadline {
			cancel()
			ctx, cancel = context.WithTimeout(context.Background(), time.Hour)
		}
		if step.canceled {
			cancel()
		}
		wire.calls, wire.cancelAfter, wire.cancel = []rpcReferenceCall{}, step.cancelAfter, nil
		if step.cancelAfter != "" {
			wire.cancel = cancel
		}
		result, err := step.run(ctx, subject)
		cancel()
		got := rpcReferenceStep{Call: step.name, Requests: wire.calls}
		if err != nil {
			got.Error = err.Error()
		}
		if got.Result, err = json.Marshal(result); err != nil {
			t.Fatal(err)
		}
		entry.Steps = append(entry.Steps, got)
	}
	return entry
}

// TestRPCReference compares the storage-integrity calls and the failover
// policy with the reference file, byte for byte.
func TestRPCReference(t *testing.T) {
	entries := map[string]rpcReferenceEntry{}
	for _, tc := range rpcReferenceCases() {
		if _, dup := entries[tc.name]; dup {
			t.Fatalf("two cases are named %q", tc.name)
		}
		entries[tc.name] = runRefCase(t, tc)
	}
	encode := func(v any) []byte {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", " ")
		if err := enc.Encode(v); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	if path := os.Getenv("HOUSEGATE_WRITE_RPC_REFERENCE"); path != "" {
		if err := os.WriteFile(path, encode(entries), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Skipf("wrote %d cases to %s", len(entries), path)
	}
	raw, err := os.ReadFile(rpcReferenceFile)
	if err != nil {
		t.Fatal(err)
	}
	// Two texts differ from the capture: encoding/json names the Go type an
	// answer of another shape does not fit, and TableStatus and
	// StorageIntegrityInfo changed their package.
	raw = bytes.ReplaceAll(raw, []byte("Go value of type registry."), []byte("Go value of type sinetwork."))
	var want map[string]rpcReferenceEntry
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	for name, entry := range entries {
		w, ok := want[name]
		if !ok {
			t.Errorf("%s: not in the reference file", name)
			continue
		}
		if g, w := encode(entry), encode(w); !bytes.Equal(g, w) {
			t.Errorf("%s: differs from the reference\n got %s\nwant %s", name, g, w)
		}
	}
	for name := range want {
		if _, ok := entries[name]; !ok {
			t.Errorf("%s: in the reference file but not a case", name)
		}
	}
	if !t.Failed() && !bytes.Equal(encode(entries), raw) {
		t.Error("the reference file is not the encoding of its own entries")
	}
}
