package network

// rpc.go — JSON-RPC-backed read-only registry.Registry for agent
// mode. Hits a sentio storage-node JSON-RPC endpoint (e.g.
// http://node.example.com:10003) and translates sentio_* methods to the
// registry.Registry methods agent.Selector consults:
//
//   sentio_getIndexerInfos          -> AllIndexers
//   sentio_getIndexerInfoById       -> ProxyByIndexerId
//   sentio_getDatabaseInfoById      -> Get
//   sentio_getDatabaseInfoByAccount -> PermissionsFor
//
// Packages that add JSON-RPC methods of their own build them on the exported
// call and endpoint helpers (Call, CallAt, CallHosting, StorageEndpointFor,
// HostingStorageEndpoint, StorageEndpoint, SourceEndpoint), which share this
// state's clients, request ids and hosting cache.
//
// Methods that have no JSON-RPC counterpart (All, HasPermission)
// return zero-value/error responses. This backend is intentionally
// restricted to agent use; config validation rejects it in server
// mode where the missing methods would be exercised.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/registry"
)

// RpcNetworkState is a read-only registry.Registry backed by a sentio
// storage-node JSON-RPC endpoint. Concurrency-safe: nextID is atomic;
// the http client is goroutine-safe; the only state held between calls
// is the hosting cache, guarded by hostingMu.
type RpcNetworkState struct {
	endpoint string
	client   *http.Client
	// indexerClient, when set, reaches the storage RPC endpoints indexers
	// advertise; nil uses client. The source keeps client: it is the
	// bootstrap entry, verified by host name, while an advertised indexer
	// may be verified by its registered signer.
	indexerClient atomic.Pointer[http.Client]
	nextID        atomic.Uint64
	// indexerScheme is the scheme of the storage RPC endpoints indexers
	// advertise; empty means the scheme of endpoint.
	indexerScheme string

	// now is the hosting cache's clock; nil means time.Now.
	now          func() time.Time
	hostingMu    sync.Mutex
	hosting      map[string]hostingEntry
	hostingSeq   uint64 // orders hosting lookups and failures; see hostingEntry.seq
	hostingSwept uint64 // the newest seq swept from hosting
}

// HostingTTL is how long RpcNetworkState reuses the answer to "which indexer
// hosts this database". An agent asks it for the table status, the SI info,
// the writer pre-check and the upstream switch of every SI INSERT, and each
// answer costs two sequential round trips to the source.
const HostingTTL = 5 * time.Second

// hostingSweepSize is the cache size at which an insert first drops the
// expired entries.
const hostingSweepSize = 256

// hostingEntry is the outcome of the newest lookup of a database: the database
// and the indexer hosting it, reusable before until. An outcome that is not
// reused (not hosted, or its indexer proved unreachable) has a zero until and
// only keeps its place in the order.
type hostingEntry struct {
	// seq is when the lookup started, or the failure was seen. A lookup that
	// started earlier never replaces the entry, however late it finishes.
	seq   uint64
	db    DatabaseInfo
	info  IndexerInfo
	until time.Time
}

// RpcOptions tunes the RpcNetworkState http client. Zero values pick
// safe defaults (5 s timeout, default transport).
type RpcOptions struct {
	// Timeout caps each JSON-RPC call. Ignored when HTTPClient is set.
	Timeout time.Duration
	// HTTPClient overrides the internal http.Client. Useful for tests
	// that want to inject httptest.Server's RoundTripper or an
	// instrumented transport.
	HTTPClient *http.Client
	// IndexerScheme is the scheme ("http" or "https") used for the
	// storage-node RPC endpoints an indexer advertises (url + storage RPC
	// port). Empty keeps the legacy behaviour: the scheme of the
	// network-state source. Set it when the source and the advertised
	// endpoints differ, e.g. a plaintext loopback source in an indexer pod
	// while every advertised endpoint is behind a TLS listener.
	IndexerScheme string
}

// NewRpcNetworkState returns a registry.Registry reading from the
// given JSON-RPC endpoint. The endpoint must be a full URL, e.g.
// http://host:port .
func NewRpcNetworkState(endpoint string, opts RpcOptions) (*RpcNetworkState, error) {
	if endpoint == "" {
		return nil, fmt.Errorf("rpc network state: endpoint is required")
	}
	client := opts.HTTPClient
	if client == nil {
		t := opts.Timeout
		if t <= 0 {
			t = 5 * time.Second
		}
		client = &http.Client{Timeout: t}
	}
	switch opts.IndexerScheme {
	case "", "http", "https":
	default:
		return nil, fmt.Errorf("rpc network state: indexer scheme must be http or https, got %q", opts.IndexerScheme)
	}
	return &RpcNetworkState{endpoint: endpoint, client: client, indexerScheme: opts.IndexerScheme}, nil
}

// jsonrpcRequest mirrors the JSON-RPC 2.0 request envelope.
type jsonrpcRequest struct {
	JsonRpc string        `json:"jsonrpc"`
	Method  string        `json:"method"`
	Params  []interface{} `json:"params"`
	ID      uint64        `json:"id"`
}

// jsonrpcResponse mirrors the JSON-RPC 2.0 response envelope. Result is
// kept as RawMessage so callers decode into whatever shape the method
// returns (single object, list, null).
type jsonrpcResponse struct {
	JsonRpc string          `json:"jsonrpc"`
	ID      uint64          `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *jsonrpcError   `json:"error,omitempty"`
}

type jsonrpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *jsonrpcError) Error() string {
	return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message)
}

// Call sends one JSON-RPC request to the source endpoint. result must be a
// pointer to the shape the method returns; pass nil if the caller doesn't need
// it. Returns ok=false when the response.result is JSON null — distinguishes
// "method succeeded but returned no record" from a transport error. It does
// not retry and caches nothing.
func (r *RpcNetworkState) Call(ctx context.Context, method string, params []interface{}, result interface{}) (bool, error) {
	return r.CallAt(ctx, r.endpoint, method, params, result)
}

// CallAt is Call against an explicit endpoint, a full URL such as
// StorageEndpoint returns. An endpoint other than the source is reached with
// the client of SetIndexerHTTPClient when one is set.
func (r *RpcNetworkState) CallAt(ctx context.Context, endpoint, method string, params []interface{}, result interface{}) (bool, error) {
	if params == nil {
		params = []interface{}{}
	}
	body, err := json.Marshal(jsonrpcRequest{
		JsonRpc: "2.0",
		Method:  method,
		Params:  params,
		ID:      r.nextID.Add(1),
	})
	if err != nil {
		return false, fmt.Errorf("marshal request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return false, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	client := r.client
	if endpoint != r.endpoint {
		if c := r.indexerClient.Load(); c != nil {
			client = c
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, fmt.Errorf("post: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		raw, _ := io.ReadAll(resp.Body)
		return false, fmt.Errorf("rpc http %d: %s", resp.StatusCode, raw)
	}
	var envelope jsonrpcResponse
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
		return false, fmt.Errorf("decode response: %w", err)
	}
	if envelope.Error != nil {
		return false, envelope.Error
	}
	if len(envelope.Result) == 0 || string(envelope.Result) == "null" {
		return false, nil
	}
	if result != nil {
		if err := json.Unmarshal(envelope.Result, result); err != nil {
			return false, fmt.Errorf("decode result: %w", err)
		}
	}
	return true, nil
}

// RpcState returns r. A struct that embeds *RpcNetworkState has this method by
// promotion, so a package that builds on the helpers above can recognise such a
// host registry and reach the state inside it.
func (r *RpcNetworkState) RpcState() *RpcNetworkState { return r }

// SetIndexerHTTPClient sets the client for calls to the storage RPC
// endpoints indexers advertise (every call but those to the source); nil
// restores the source's client. It may be built on r itself, since signer
// lookups only read the source.
func (r *RpcNetworkState) SetIndexerHTTPClient(c *http.Client) { r.indexerClient.Store(c) }

// --- registry.Topology

// AllIndexers calls sentio_getIndexerInfos. Returns a non-nil
// (possibly empty) map on success; nil signals the call itself
// failed so callers can distinguish "no indexers" from "lookup
// error".
func (r *RpcNetworkState) AllIndexers() map[uint64]registry.ProxyAddress {
	var infos []IndexerInfo
	ok, err := r.Call(context.Background(), "sentio_getIndexerInfos", nil, &infos)
	if err != nil {
		log.Warnfe(err, "rpc: getIndexerInfos failed")
		return nil
	}
	out := make(map[uint64]registry.ProxyAddress, len(infos))
	if !ok {
		return out
	}
	for _, info := range infos {
		out[info.IndexerId] = info.proxyAddress()
	}
	return out
}

// IsIndexerSigner denies privileged peer logins. Permissionless RPC
// topology is useful for routing and endpoint verification only.
func (*RpcNetworkState) IsIndexerSigner(string) bool { return false }

// ProxyByIndexerId calls sentio_getIndexerInfoById. ok=false signals
// either a network-level error (logged) or a JSON-null result.
func (r *RpcNetworkState) ProxyByIndexerId(indexerId uint64) (registry.ProxyAddress, bool) {
	return r.ProxyByIndexerIdContext(context.Background(), indexerId)
}

// ProxyByIndexerIdContext is the caller-context form used by replica failover.
func (r *RpcNetworkState) ProxyByIndexerIdContext(ctx context.Context, indexerId uint64) (registry.ProxyAddress, bool) {
	var info IndexerInfo
	ok, err := r.Call(ctx, "sentio_getIndexerInfoById", []interface{}{indexerId}, &info)
	if err != nil {
		log.Warnfe(err, "rpc: getIndexerInfoById id=%v failed", indexerId)
		return registry.ProxyAddress{}, false
	}
	if !ok {
		return registry.ProxyAddress{}, false
	}
	return info.proxyAddress(), true
}

// --- registry.Databases

// Get calls sentio_getDatabaseInfoById.
func (r *RpcNetworkState) Get(database string) (registry.Database, bool) {
	return r.GetContext(context.Background(), database)
}

// GetContext is the caller-context form used by replica failover.
func (r *RpcNetworkState) GetContext(ctx context.Context, database string) (registry.Database, bool) {
	var info DatabaseInfo
	ok, err := r.Call(ctx, "sentio_getDatabaseInfoById", []interface{}{database}, &info)
	if err != nil {
		log.Warnfe(err, "rpc: getDatabaseInfoById id=%v failed", database)
		return registry.Database{}, false
	}
	if !ok {
		return registry.Database{}, false
	}
	return convertDatabase(info), true
}

// All has no JSON-RPC counterpart (no enumeration method); returns an
// empty map so callers that range over it stay safe.
func (r *RpcNetworkState) All() map[string]registry.Database {
	return map[string]registry.Database{}
}

// --- registry.Access

// PermissionsFor calls sentio_getDatabaseInfoByAccount and returns a
// map granting DbAuthOwner on every database the account owns. The
// RPC returns a list (an account can own multiple databases across
// indexers); the schema does not yet model a per-account permission
// bitmap, so agent.Selector only needs "which databases is this
// account allowed to query at all", which is satisfied by mapping
// each owned database to DbAuthOwner (Owner implies all capabilities).
// Unlike the registry.Access contract asks, it cannot see grants to other
// accounts or to the public address (the RPC has no permission query): a
// server on an RPC network_state therefore maps and admits only the
// account's own databases, consistently in the rewriter's database_map and
// the permission observer.
//
// An account with no database returns (empty-but-non-nil map, true) —
// matches the registry.Access contract: ok=false is reserved for
// lookup failure.
func (r *RpcNetworkState) PermissionsFor(account string) (map[string]registry.DbAuth, bool) {
	var infos []DatabaseInfo
	ok, err := r.Call(context.Background(), "sentio_getDatabaseInfoByAccount", []interface{}{account}, &infos)
	if err != nil {
		log.Warnfe(err, "rpc: getDatabaseInfoByAccount account=%v failed", account)
		return nil, false
	}
	out := make(map[string]registry.DbAuth, len(infos))
	if !ok {
		return out, true
	}
	for _, info := range infos {
		if info.DatabaseId == "" {
			continue
		}
		out[info.DatabaseId] = registry.DbAuthOwner
	}
	return out, true
}

// HasPermission has no JSON-RPC counterpart in the agent mode this
// backend serves; server-side gates run against the redis-statemirror
// path instead. Always returns an error.
func (r *RpcNetworkState) HasPermission(account, database string, action registry.Action) (bool, error) {
	return false, fmt.Errorf("rpc network state: HasPermission not supported")
}

// IsOperator has no JSON-RPC counterpart. Returns true only for the
// trivial owner==signer case; the server-side
// PermissionCommitGateObserver runs against the redis-mirror path
// (sentio-node's adapter) where IsOperator is fully supported.
func (r *RpcNetworkState) IsOperator(owner, signer string) bool {
	return owner != "" && owner == signer
}

// --- the storage RPC of the indexer hosting a database

// SourceEndpoint is the endpoint this state was constructed with: the
// network-state source, the bootstrap of every lookup.
func (r *RpcNetworkState) SourceEndpoint() string { return r.endpoint }

// StorageEndpointFor returns the storage RPC endpoint of the indexer hosting
// database, falling back to the bootstrap endpoint only when the database is
// unknown (spec 2026-10-09 §6.4 step 2). A failed lookup is an error, not the
// bootstrap. The answer may come from the hosting cache (HostingTTL).
func (r *RpcNetworkState) StorageEndpointFor(ctx context.Context, database string) (string, error) {
	endpoint, hosted, err := r.HostingStorageEndpoint(ctx, database)
	if err != nil {
		return "", err
	}
	if !hosted {
		return r.endpoint, nil
	}
	return endpoint, nil
}

// clock is the hosting cache's current time.
func (r *RpcNetworkState) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

// resolveHosting returns database and the indexer hosting it. dbOK=false
// means the registry does not know the database, infoOK=false that it does not
// know the indexer. Only a complete answer for a live database is reused, for
// HostingTTL: an unknown or PendingDelete database, an unknown indexer and a
// failed lookup are asked again.
func (r *RpcNetworkState) resolveHosting(ctx context.Context, database string) (db DatabaseInfo, dbOK bool, info IndexerInfo, infoOK bool, err error) {
	now := r.clock()
	r.hostingMu.Lock()
	if e := r.hosting[database]; now.Before(e.until) {
		r.hostingMu.Unlock()
		return e.db, true, e.info, true, nil
	}
	r.hostingSeq++
	seq := r.hostingSeq
	r.hostingMu.Unlock()
	dbOK, err = r.Call(ctx, "sentio_getDatabaseInfoById", []interface{}{database}, &db)
	if err != nil {
		return db, false, info, false, fmt.Errorf("rpc: database %s lookup: %w", database, err)
	}
	if !dbOK {
		r.storeHosting(database, hostingEntry{seq: seq})
		return db, false, info, false, nil
	}
	infoOK, err = r.Call(ctx, "sentio_getIndexerInfoById", []interface{}{db.IndexerId}, &info)
	if err != nil {
		return db, true, info, false, fmt.Errorf("rpc: indexer %d hosting %s: %w", db.IndexerId, database, err)
	}
	e := hostingEntry{seq: seq}
	if infoOK && !db.PendingDelete {
		e.db, e.info, e.until = db, info, r.clock().Add(HostingTTL)
	}
	r.storeHosting(database, e)
	return db, true, info, infoOK, nil
}

// storeHosting records e unless a newer outcome is already recorded, or may
// have been: a sweep forgets which databases it dropped, so for a database with
// no entry, a lookup older than anything swept is not recorded. That costs at
// most another lookup. An entry is newer than anything swept for its database,
// so it alone decides.
func (r *RpcNetworkState) storeHosting(database string, e hostingEntry) {
	now := r.clock()
	r.hostingMu.Lock()
	defer r.hostingMu.Unlock()
	newest := r.hostingSwept
	if recorded, ok := r.hosting[database]; ok {
		newest = recorded.seq
	}
	if e.seq < newest {
		return
	}
	if r.hosting == nil {
		r.hosting = map[string]hostingEntry{}
	}
	if len(r.hosting) >= hostingSweepSize {
		for k, old := range r.hosting {
			if !now.Before(old.until) {
				r.hostingSwept = max(r.hostingSwept, old.seq)
				delete(r.hosting, k)
			}
		}
	}
	r.hosting[database] = e
}

// CallHosting is CallAt against the endpoint StorageEndpointFor or
// HostingStorageEndpoint resolved for database. When the indexer gives no
// JSON-RPC answer the resolution is dropped, in case the database or the
// indexer moved, together with any lookup already in flight; the call itself is
// not repeated. A resolution that has since changed to another endpoint is
// kept.
func (r *RpcNetworkState) CallHosting(ctx context.Context, database, endpoint, method string, params []interface{}, result interface{}) (bool, error) {
	ok, err := r.CallAt(ctx, endpoint, method, params, result)
	var answered *jsonrpcError
	if err != nil && !errors.As(err, &answered) {
		r.hostingMu.Lock()
		if e, recorded := r.hosting[database]; recorded && r.StorageEndpoint(e.info.IndexerUrl, e.info.StorageNodeRpcPort) == endpoint {
			r.hostingSeq++
			r.hosting[database] = hostingEntry{seq: r.hostingSeq}
		}
		r.hostingMu.Unlock()
	}
	return ok, err
}

// HostingStorageEndpoint returns the storage RPC endpoint of the indexer
// hosting database; hosted=false (and no error) means the database is
// unknown to the registry. A failed lookup, and a hosting indexer that is
// unknown or advertises no storage RPC endpoint, is an error. Unlike
// DatabaseHosting it does not treat a PendingDelete database as not hosted.
// The answer may come from the hosting cache (HostingTTL).
func (r *RpcNetworkState) HostingStorageEndpoint(ctx context.Context, database string) (endpoint string, hosted bool, err error) {
	db, dbOK, info, infoOK, err := r.resolveHosting(ctx, database)
	if err != nil {
		// Not "unknown": the bootstrap may not host the database, so its
		// answer could be wrong. The caller treats the error as a failed
		// lookup (status: unsigned pass-through, the server answers 733).
		return "", false, err
	}
	if !dbOK {
		return "", false, nil
	}
	if !infoOK || info.IndexerUrl == "" || info.StorageNodeRpcPort == 0 {
		return "", false, fmt.Errorf("rpc: indexer %d hosting %s advertises no storage RPC endpoint", db.IndexerId, database)
	}
	return r.StorageEndpoint(info.IndexerUrl, info.StorageNodeRpcPort), true, nil
}

// StorageEndpoint is the storage-node JSON-RPC endpoint an indexer
// advertises, with the configured indexer scheme, else the scheme of the
// network-state source. It only builds the URL; nothing is looked up.
func (r *RpcNetworkState) StorageEndpoint(indexerURL string, port uint16) string {
	scheme := r.indexerScheme
	if scheme == "" {
		scheme = "http"
		if u, err := url.Parse(r.endpoint); err == nil && u.Scheme != "" {
			scheme = u.Scheme
		}
	}
	host := indexerURL
	if u, err := url.Parse(host); err == nil && u.Host != "" {
		host = u.Hostname() // tolerate a full URL in indexerUrl
	}
	return scheme + "://" + net.JoinHostPort(host, strconv.Itoa(int(port)))
}

// DatabaseHosting implements registry.DatabaseHosting with the separation
// HostingStorageEndpoint uses: an RPC error is an error, never "not hosted";
// a JSON-null or PendingDelete database is not hosted; a hosted database
// whose indexer is unknown or advertises no housegate address is an error.
func (r *RpcNetworkState) DatabaseHosting(ctx context.Context, database string) (registry.ProxyAddress, uint64, bool, error) {
	db, dbOK, info, infoOK, err := r.resolveHosting(ctx, database)
	if dbOK && db.PendingDelete {
		return registry.ProxyAddress{}, 0, false, nil
	}
	if err != nil {
		return registry.ProxyAddress{}, 0, false, err
	}
	if !dbOK {
		return registry.ProxyAddress{}, 0, false, nil
	}
	if !infoOK {
		return registry.ProxyAddress{}, 0, false, fmt.Errorf("rpc: indexer %d hosting %s is unknown", db.IndexerId, database)
	}
	return hostingProxyAddress(database, db.IndexerId, info)
}

// Compile-time check the rpc backend satisfies registry.Registry.
var _ registry.Registry = (*RpcNetworkState)(nil)
var _ registry.IndexerSigners = (*RpcNetworkState)(nil)
