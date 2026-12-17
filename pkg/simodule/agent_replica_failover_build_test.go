package simodule

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/network"
)

// TestBuildAgentWiresReplicaFailoverOnlyForAnUnpinnedRPCNetworkState: the
// agent's server gets the replica failover policy (Plan S3-C4 K46) exactly when it
// discovers its upstreams through an RPC network state; a pinned
// agent.upstream, a YAML file and a host-injected in-memory state keep every
// relay as before.
func TestBuildAgentWiresReplicaFailoverOnlyForAnUnpinnedRPCNetworkState(t *testing.T) {
	yamlState := filepath.Join(t.TempDir(), "network.yaml")
	if err := os.WriteFile(yamlState, []byte("indexer_infos: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	buildAgent := func(t *testing.T, mutate func(*config.Config, *housegate.Options)) *process {
		t.Helper()
		cfg := config.Default()
		cfg.Listen = "127.0.0.1:0"
		cfg.MetricsListen = ""
		cfg.Agent.Mode = true
		cfg.Agent.PrivateKeyHex = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		opts := housegate.Options{Config: &cfg}
		mutate(&cfg, &opts)
		bs, err := build(opts, Options{})
		if err != nil {
			t.Fatalf("buildAgent: %v", err)
		}
		t.Cleanup(bs.teardown)
		return bs
	}

	srv := buildAgent(t, func(cfg *config.Config, _ *housegate.Options) { cfg.NetworkState.Source = "http://127.0.0.1:9" })
	requireReplicaFailover(t, srv)

	for name, mutate := range map[string]func(*config.Config, *housegate.Options){
		"pinned upstream": func(cfg *config.Config, _ *housegate.Options) {
			cfg.Agent.Upstream = "127.0.0.1:9000"
			cfg.NetworkState.Source = "http://127.0.0.1:9"
		},
		"yaml network state": func(cfg *config.Config, _ *housegate.Options) { cfg.NetworkState.Source = yamlState },
		"host-injected in-memory state": func(_ *config.Config, opts *housegate.Options) {
			opts.NetworkState = network.NewInMemoryNetworkState()
		},
	} {
		t.Run(name, func(t *testing.T) {
			if srv := buildAgent(t, mutate); srv.agent.UpstreamFailover != nil {
				t.Fatalf("UpstreamFailover = %T, want nil", srv.agent.UpstreamFailover)
			}
		})
	}
}

// TestBuildAgentReplicaFailoverKeepsItsReplicaHosts: the failover policy a
// built agent uses holds one replica-hosts cache for the life of the agent, so
// a burst of failovers asks for the hosts once, while the owner and the
// addresses are asked each time.
func TestBuildAgentReplicaFailoverKeepsItsReplicaHosts(t *testing.T) {
	var mu sync.Mutex
	calls := map[string]int{}
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Method string `json:"method"`
			ID     uint64 `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		calls[req.Method]++
		mu.Unlock()
		answers := map[string]any{
			"sentio_getDatabaseInfoById":     network.DatabaseInfo{DatabaseId: "shop", IndexerId: 1},
			"sentio_getIndexerInfoById":      network.IndexerInfo{IndexerId: 2, IndexerUrl: "two.example", ClickhouseProxyPort: 9002},
			"sentio_getStorageIntegrityInfo": map[string]any{"replica_hosts": map[string]any{"shop": []uint64{2}}},
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": answers[req.Method]})
	}))
	t.Cleanup(source.Close)

	cfg := config.Default()
	cfg.Listen = "127.0.0.1:0"
	cfg.MetricsListen = ""
	cfg.Agent.Mode = true
	cfg.Agent.PrivateKeyHex = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	cfg.NetworkState.Source = source.URL
	bs, err := build(housegate.Options{Config: &cfg}, Options{})
	if err != nil {
		t.Fatalf("buildAgent: %v", err)
	}
	t.Cleanup(bs.teardown)
	failover := requireReplicaFailover(t, bs)

	const lookups = 3
	started := time.Now()
	for range lookups {
		got, err := failover.Candidates(context.Background(), "shop")
		if err != nil || !slices.Equal(got, []string{"two.example:9002"}) {
			t.Fatalf("Candidates = %v, %v; want indexer 2", got, err)
		}
	}
	if time.Since(started) >= 30*time.Second {
		t.Skip("the lookups outlasted the cache's TTL")
	}
	mu.Lock()
	defer mu.Unlock()
	if calls["sentio_getStorageIntegrityInfo"] != 1 || calls["sentio_getDatabaseInfoById"] != lookups || calls["sentio_getIndexerInfoById"] != lookups {
		t.Fatalf("calls = %v, want the replica hosts once and the owner and the address %d times each", calls, lookups)
	}
}

// rpcStateHost and memoryStateHost are registries a host builds by embedding
// one of the exported network states.
type (
	rpcStateHost    struct{ *network.RpcNetworkState }
	memoryStateHost struct{ *network.InMemoryNetworkState }
)

// TestBuildKeepsThePortsOfAnEmbeddingHostRegistry: an injected registry that
// embeds a network state is wired like the state itself, by the agent and by
// the server.
func TestBuildKeepsThePortsOfAnEmbeddingHostRegistry(t *testing.T) {
	rpc, err := network.NewRpcNetworkState("http://source.example:10003", network.RpcOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cfg := agentSIConfig(t)
	cfg.Agent.Upstream = ""
	opts := housegate.Options{Config: cfg, NetworkState: rpcStateHost{rpc}}
	env := agentEnv(t, opts)
	failover, err := buildAgentReplicaFailover(cfg, env)
	if err != nil || failover == nil {
		t.Fatalf("replica failover = %v, %v; want one", failover, err)
	}
	if _, fromRegistry, err := resolveAgentTableStatuses(nil, opts.NetworkState); err != nil || !fromRegistry {
		t.Fatalf("statuses: fromRegistry=%v err=%v; want the host's own answers", fromRegistry, err)
	}
	siOpts, _, err := agentStatementOptions(cfg, Options{}, env, opts.NetworkState, agentSignerAddress(t, cfg))
	if err != nil {
		t.Fatal(err)
	}
	if siOpts.Seq != nil {
		t.Cleanup(func() { _ = siOpts.Seq.Close() })
	}
	if siOpts.Discovery == nil || siOpts.Hosting == nil {
		t.Fatalf("discovery = %v, hosting = %v; want both", siOpts.Discovery, siOpts.Hosting)
	}

	ns := network.NewInMemoryNetworkState()
	ns.TableSchemas["shop/orders@1"] = network.TableSchemaInfo{DatabaseId: "shop", TableId: "orders", Version: 1, SchemaHash: "0x1", SchemaJson: "{}"}
	schemas, err := resolveTableSchemas(nil, memoryStateHost{ns}, "storage_integrity.ingress")
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := schemas.LatestTableSchema("shop", "orders"); !ok || got.SchemaHash != "0x1" {
		t.Fatalf("LatestTableSchema = %+v, %v; want the declared schema", got, ok)
	}
}
