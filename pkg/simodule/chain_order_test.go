package simodule

import (
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/cluster"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/siconfig"
	"github.com/housegate/housegate/pkg/sitable"
)

// chainEvents names the event of every field of plugin.PluginChain.
var chainEvents = map[string]string{
	"ConnLifecyclePlugins":            "conn",
	"HelloPlugins":                    "hello",
	"HandshakeCompletePlugins":        "handshake_complete",
	"QueryPlugins":                    "query",
	"StrictDataPlugins":               "strict_data",
	"DataPlugins":                     "data",
	"ExceptionPlugins":                "exception",
	"QueryInputCompleteStrictPlugins": "query_input_complete_strict",
	"QueryInputCompletePlugins":       "query_input_complete",
	"QueryAbortPlugins":               "query_abort",
	"QuerySuccessPlugins":             "query_success",
	"QueryCompletePlugins":            "query_complete",
	"ClosePlugins":                    "close",
}

// chainPlugins names every plugin type a chain may hold. The types are written
// as text, so that one table serves the plugins of core and of the module.
var chainPlugins = map[string]string{
	"pkg/plugins/agent.Plugin":                 "agent",
	"pkg/plugins/auth.Plugin":                  "auth",
	"pkg/plugins/commitgate.Plugin":            "commitgate",
	"pkg/plugins/concurrency.Plugin":           "concurrency",
	"pkg/plugins/credential.Plugin":            "credential",
	"pkg/plugins/forward.Plugin":               "forward",
	"pkg/plugins/indexing_usage.Plugin":        "indexing_usage",
	"pkg/plugins/lthash.Plugin":                "lthash",
	"pkg/plugins/materialize.Plugin":           "materialize",
	"pkg/plugins/metrics.Plugin":               "metrics",
	"pkg/plugins/querysettings.Plugin":         "querysettings",
	"pkg/plugins/rewrite.Plugin":               "rewrite",
	"pkg/plugins/route.Signer":                 "route_signer",
	"pkg/plugins/route.Stripper":               "route_stripper",
	"pkg/plugins/sessionstate.Plugin":          "sessionstate",
	"pkg/plugins/sipeerguard.Plugin":           "sipeerguard",
	"pkg/plugins/sireserved.Plugin":            "sireserved",
	"pkg/plugins/sistatement.Plugin":           "sistatement",
	"pkg/plugins/sistatement.ReadModeInjector": "si_read_mode",
	"pkg/plugins/sitablestate.Plugin":          "sitablestate",
	"pkg/plugins/storageintegrity.Plugin":      "si_ingress",
	"pkg/plugins/tablerefguard.Plugin":         "tablerefguard",
	"pkg/plugins/usage.Plugin":                 "usage",
}

// chainNames lists the plugins of each event by name, in order. The first
// instance of a plugin in the chain has the plain name and keeps it in every
// event; a second instance is "name#2" wherever it appears. A plugin held by
// value has no identity, so each of its places counts as an instance. A field,
// a plugin type or a nil plugin that the tables above do not cover fails the
// test.
func chainNames(t *testing.T, c *plugin.PluginChain) map[string][]string {
	t.Helper()
	names := map[string][]string{}
	instances := map[string][]uintptr{}
	chain := reflect.ValueOf(c).Elem()
	for i := range chain.NumField() {
		field := chain.Type().Field(i).Name
		event, ok := chainEvents[field]
		if !ok {
			t.Fatalf("plugin.PluginChain has a field %s that chainEvents does not name", field)
		}
		names[event] = nil
		for j := range chain.Field(i).Len() {
			p := chain.Field(i).Index(j).Elem()
			if !p.IsValid() || p.Kind() == reflect.Pointer && p.IsNil() {
				t.Fatalf("%s[%d] is nil", event, j)
			}
			typ, address := p.Type(), uintptr(0)
			if p.Kind() == reflect.Pointer {
				typ, address = typ.Elem(), p.Pointer()
			}
			path := strings.TrimPrefix(typ.PkgPath(), "github.com/housegate/housegate/") + "." + typ.Name()
			name, ok := chainPlugins[path]
			if !ok {
				t.Fatalf("%s[%d] is a plugin of type %s that chainPlugins does not name", event, j, path)
			}
			n := slices.Index(instances[name], address)
			if n < 0 || address == 0 {
				n = len(instances[name])
				instances[name] = append(instances[name], address)
			}
			if n > 0 {
				name = fmt.Sprintf("%s#%d", name, n+1)
			}
			names[event] = append(names[event], name)
		}
	}
	return names
}

// requireChain compares every event of c with want, which must list them all.
func requireChain(t *testing.T, c *plugin.PluginChain, want map[string][]string) {
	t.Helper()
	got := chainNames(t, c)
	if events := slices.Sorted(maps.Keys(got)); !slices.Equal(events, slices.Sorted(maps.Keys(want))) {
		t.Fatalf("the chain has the events %q, the expectation lists %q", events, slices.Sorted(maps.Keys(want)))
	}
	for _, event := range slices.Sorted(maps.Keys(want)) {
		if !slices.Equal(got[event], want[event]) {
			t.Errorf("%s\n got %q\nwant %q", event, got[event], want[event])
		}
	}
}

// without returns full with the names in absent taken out of the events they
// are listed for. A name that full does not have there fails the test.
func without(t *testing.T, full, absent map[string][]string) map[string][]string {
	t.Helper()
	out := maps.Clone(full)
	for event, names := range absent {
		out[event] = slices.Clone(out[event])
		for _, name := range names {
			i := slices.Index(out[event], name)
			if i < 0 {
				t.Fatalf("the full chain has no %s on %s to leave out", name, event)
			}
			out[event] = slices.Delete(out[event], i, i+1)
		}
	}
	return out
}

// ignoreHostConfig empties the environment variables that config.Default reads,
// so that the machine's own housegate configuration cannot change a chain or
// make a build dial.
func ignoreHostConfig(t *testing.T) {
	t.Helper()
	for _, entry := range os.Environ() {
		if name, _, _ := strings.Cut(entry, "="); strings.HasPrefix(name, "HOUSEGATE_") || name == "CKH_MANAGER_CONFIG" {
			t.Setenv(name, "")
		}
	}
}

// allPluginsServer returns the options of a server with every optional plugin.
// Nothing is dialed: the chain is built and inspected, not run.
func allPluginsServer(t *testing.T) processOptions {
	t.Helper()
	ignoreHostConfig(t)
	cfg := minimalServerCfg(t)
	cfg.Listen = "127.0.0.1:0"
	cfg.InternalListen = "127.0.0.1:0"
	cfg.Auth.Enabled = true
	cfg.Rewriter.PhysicalDatabase = "phys"
	cfg.ConcurrencyLimit.Enabled = true
	cfg.ConcurrencyLimit.RedisAddr = "redis.example:6379"
	siconfig.SetLtHash(cfg, siconfig.LtHashConfig{Enabled: true})
	cfg.IndexingUsage.Enabled = true

	enabled := true
	siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) {
		si.Enabled = &enabled
		si.Ingress.Enabled = true
		si.Ingress.NetworkID = "testnet-v2"
	})

	client := redis.NewClient(&redis.Options{Addr: cfg.ConcurrencyLimit.RedisAddr})
	t.Cleanup(func() { _ = client.Close() })
	return processOptions{housegate.Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Rewriter:     siProbeStubRewriterFactory{},
		RedisClients: map[string]*redis.Client{cfg.ConcurrencyLimit.RedisAddr: client},
	}, Options{
		TableState:        sitable.NewFake(sitable.Pending, sitable.Table{ID: "tenant.events", Status: sitable.Active}),
		AdmissionConsumer: &recordingAdmissionConsumer{},
		ReplicaReads:      sitable.NewReplicaReads(),
	}}
}

// disableStorageIntegrity turns storage integrity off but leaves the ingress,
// which has a switch of its own.
func disableStorageIntegrity(opts *processOptions) {
	disabled := false
	siconfig.Update(opts.Config, func(si *siconfig.StorageIntegrityConfig) { si.Enabled = &disabled })
	opts.SI.TableState = nil
	opts.SI.ReplicaReads = nil
}

// serverChainAllPlugins is the chain of allPluginsServer.
var serverChainAllPlugins = map[string][]string{
	"conn":               {"metrics", "rewrite"},
	"hello":              {"route_stripper", "credential", "forward", "sessionstate", "rewrite"},
	"handshake_complete": {"metrics"},
	"query": {
		"auth", "usage", "sireserved", "sipeerguard", "tablerefguard", "querysettings",
		"concurrency", "lthash", "forward", "rewrite", "sitablestate", "si_ingress",
		"indexing_usage", "commitgate", "route_signer", "metrics",
	},
	"strict_data":                 {"si_ingress"},
	"data":                        {"lthash"},
	"exception":                   {"rewrite", "commitgate", "metrics"},
	"query_input_complete_strict": {"si_ingress"},
	"query_input_complete":        {"si_ingress"},
	"query_abort":                 {"si_ingress"},
	"query_success":               {"forward", "commitgate"},
	"query_complete":              {"concurrency", "lthash", "forward", "sitablestate", "commitgate"},
	"close":                       {"concurrency", "lthash", "forward", "sitablestate", "si_ingress", "rewrite"},
}

func TestServerChainOrder_AllPluginsEnabled(t *testing.T) {
	requireChain(t, buildServerChain(t, allPluginsServer(t)), serverChainAllPlugins)
}

// TestServerChainOrder_ConditionalMembership changes one condition at a time of
// the server with every plugin. absent is all that may differ from
// serverChainAllPlugins: no condition moves a plugin that stays.
func TestServerChainOrder_ConditionalMembership(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*processOptions)
		absent map[string][]string
	}{
		{"no replica-reads counter",
			func(o *processOptions) { o.SI.ReplicaReads = nil },
			map[string][]string{"query_complete": {"sitablestate"}, "close": {"sitablestate"}}},
		{"configured tables instead of the host's table state",
			func(o *processOptions) {
				siconfig.Update(o.Config, func(si *siconfig.StorageIntegrityConfig) {
					si.Enabled = nil
					si.Tables = []string{"tenant.events"}
				})
				o.SI.TableState, o.SI.ReplicaReads = nil, nil
			},
			map[string][]string{"query_complete": {"sitablestate"}, "close": {"sitablestate"}}},
		{"no physical database",
			func(o *processOptions) { o.Config.Rewriter.PhysicalDatabase = "" },
			map[string][]string{"query": {"sipeerguard"}}},
		{"no concurrency limit",
			func(o *processOptions) { o.Config.ConcurrencyLimit.Enabled = false },
			map[string][]string{"query": {"concurrency"}, "query_complete": {"concurrency"}, "close": {"concurrency"}}},
		{"a concurrency limit without a Redis client",
			func(o *processOptions) { o.RedisClients[o.Config.ConcurrencyLimit.RedisAddr] = nil },
			map[string][]string{"query": {"concurrency"}, "query_complete": {"concurrency"}, "close": {"concurrency"}}},
		{"no lthash",
			func(o *processOptions) { siconfig.SetLtHash(o.Config, siconfig.LtHashConfig{Enabled: false}) },
			map[string][]string{"query": {"lthash"}, "data": {"lthash"}, "query_complete": {"lthash"}, "close": {"lthash"}}},
		{"no indexing usage",
			func(o *processOptions) { o.Config.IndexingUsage.Enabled = false },
			map[string][]string{"query": {"indexing_usage"}}},
		{"storage integrity without the ingress",
			func(o *processOptions) {
				siconfig.Update(o.Config, func(si *siconfig.StorageIntegrityConfig) { si.Ingress.Enabled = false })
			},
			map[string][]string{
				"query": {"si_ingress"}, "strict_data": {"si_ingress"}, "query_input_complete_strict": {"si_ingress"},
				"query_input_complete": {"si_ingress"}, "query_abort": {"si_ingress"}, "close": {"si_ingress"},
			}},
		{"the ingress without storage integrity",
			disableStorageIntegrity,
			map[string][]string{
				"query":          {"sireserved", "sipeerguard", "sitablestate"},
				"query_complete": {"sitablestate"}, "close": {"sitablestate"},
			}},
		// Storage integrity refuses to start without a rewriter, so both go.
		{"no rewriter",
			func(o *processOptions) {
				disableStorageIntegrity(o)
				o.Rewriter = nil
				withoutRewriter(o.Config)
			},
			map[string][]string{
				"conn": {"rewrite"}, "hello": {"rewrite"}, "exception": {"rewrite"},
				"query":          {"sireserved", "sipeerguard", "rewrite", "sitablestate"},
				"query_complete": {"sitablestate"}, "close": {"sitablestate", "rewrite"},
			}},
		// The table-reference and settings guards need a shard, an upstream or a
		// host cluster. An injected rewriter needs none of them.
		{"a shard, no upstream",
			func(o *processOptions) {
				o.Config.Upstream = ""
				o.Config.Shard = &cluster.ShardConfig{Name: "s", Replicas: []cluster.ReplicaConfig{{Host: "127.0.0.1", Port: 1, Weight: 1}}}
			}, nil},
		{"a host cluster, no upstream",
			func(o *processOptions) { o.Config.Upstream, o.Cluster = "", fakeCluster{} }, nil},
		{"an upstream that gets no cluster manager",
			func(o *processOptions) { o.Config.Upstream = "clickhouse.example" }, nil},
		{"an injected rewriter but nothing to forward to",
			func(o *processOptions) { o.Config.Upstream = "" },
			map[string][]string{"query": {"tablerefguard", "querysettings"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := allPluginsServer(t)
			tc.change(&opts)
			requireChain(t, buildServerChain(t, opts), without(t, serverChainAllPlugins, tc.absent))
		})
	}
}

// buildAgentChain builds an agent with materialization and the read mode on,
// changed by change.
func buildAgentChain(t *testing.T, change func(*config.Config)) *plugin.PluginChain {
	t.Helper()
	ignoreHostConfig(t)
	cfg := agentSIConfig(t)
	siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Agent.NetworkID = "test-net" })
	enableMaterializer(t, cfg)
	siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Agent.ReadMode = "safe" })
	if change != nil {
		change(cfg)
	}
	bs, err := build(housegate.Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState()}, Options{})
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	t.Cleanup(bs.teardown)
	return requireSharedChain(t, bs, "agent")
}

// requireSharedChain requires bs to have exactly the labelled listeners, all on
// one chain, and returns that chain.
func requireSharedChain(t *testing.T, bs *process, labels ...string) *plugin.PluginChain {
	t.Helper()
	if seen := slices.Sorted(maps.Keys(bs.chains)); !slices.Equal(seen, labels) {
		t.Fatalf("listeners = %q, want %q", seen, labels)
	}
	chain := bs.chains[labels[0]]
	for label, c := range bs.chains {
		if c != chain {
			t.Fatalf("listener %q has a chain of its own", label)
		}
	}
	return chain
}

// buildServerChain builds a server and returns the chain its listeners share.
func buildServerChain(t *testing.T, opts processOptions) *plugin.PluginChain {
	t.Helper()
	bs, err := opts.build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	t.Cleanup(bs.teardown)
	labels := []string{"external"}
	if opts.Config.InternalListen != "" {
		labels = append(labels, "internal")
	}
	return requireSharedChain(t, bs, labels...)
}

// TestServerChainOrder_ModuleWithNothingToDo: with storage integrity, the ingress
// and lthash off, the module adds no plugin to a server.
func TestServerChainOrder_ModuleWithNothingToDo(t *testing.T) {
	off := func(o *processOptions) {
		disableStorageIntegrity(o)
		o.SI = Options{}
		siconfig.Update(o.Config, func(si *siconfig.StorageIntegrityConfig) { si.Ingress.Enabled = false })
		siconfig.SetLtHash(o.Config, siconfig.LtHashConfig{Enabled: false})
	}
	opts := allPluginsServer(t)
	off(&opts)
	want := maps.Clone(serverChainAllPlugins)
	for event, names := range want {
		want[event] = slices.DeleteFunc(slices.Clone(names), func(name string) bool {
			return slices.Contains([]string{"sireserved", "sipeerguard", "lthash", "sitablestate", "si_ingress"}, name)
		})
	}
	requireChain(t, buildServerChain(t, opts), want)

	router := processOptions{Options: housegate.Options{Config: minimalRouterOnlyCfg(t), NetworkState: network.NewInMemoryNetworkState()}}
	for event, names := range chainNames(t, buildServerChain(t, router)) {
		for _, name := range names {
			if !slices.Contains(want[event], name) {
				t.Errorf("a router-only server has %s on %s", name, event)
			}
		}
	}
}

func TestAgentChainOrder_StorageIntegrityOn(t *testing.T) {
	all := map[string][]string{
		"conn":                        {"metrics"},
		"hello":                       {"sessionstate"},
		"handshake_complete":          {"sistatement", "metrics"},
		"query":                       {"materialize", "si_read_mode", "sistatement", "agent", "metrics"},
		"strict_data":                 {"sistatement"},
		"data":                        nil,
		"exception":                   {"sistatement", "metrics"},
		"query_input_complete_strict": {"sistatement", "agent"},
		"query_input_complete":        nil,
		"query_abort":                 {"sistatement"},
		"query_success":               {"sistatement"},
		"query_complete":              {"sistatement"},
		"close":                       {"sistatement"},
	}
	for _, tc := range []struct {
		name   string
		change func(*config.Config)
		absent map[string][]string
	}{
		{name: "every plugin"},
		{name: "no materialization",
			change: func(c *config.Config) { c.Materialize.Enabled = false },
			absent: map[string][]string{"query": {"materialize"}}},
		{name: "optional materialization without its engine",
			change: func(c *config.Config) {
				c.Materialize.Optional, c.Materialize.Engine = true, rewriter.EngineNative
				c.Materialize.NativeLibraryPath = "/nonexistent/library"
			},
			absent: map[string][]string{"query": {"materialize"}}},
		{name: "no read mode",
			change: func(c *config.Config) {
				siconfig.Update(c, func(si *siconfig.StorageIntegrityConfig) { si.Agent.ReadMode = "" })
			},
			absent: map[string][]string{"query": {"si_read_mode"}}},
		// The read mode and the scope of materialization do not need the statement
		// plugin.
		{name: "no statement plugin",
			change: func(c *config.Config) {
				siconfig.Update(c, func(si *siconfig.StorageIntegrityConfig) { si.Agent.Enabled = false })
			},
			absent: map[string][]string{
				"hello": {"sessionstate"}, "handshake_complete": {"sistatement"}, "query": {"sistatement"},
				"strict_data": {"sistatement"}, "exception": {"sistatement"},
				"query_input_complete_strict": {"sistatement", "agent"}, "query_abort": {"sistatement"},
				"query_success": {"sistatement"}, "query_complete": {"sistatement"}, "close": {"sistatement"},
			}},
		{name: "the other read mode",
			change: func(c *config.Config) {
				siconfig.Update(c, func(si *siconfig.StorageIntegrityConfig) { si.Agent.ReadMode = "unsafe_latest" })
			}},
		{name: "nothing of the module",
			change: func(c *config.Config) {
				siconfig.Update(c, func(si *siconfig.StorageIntegrityConfig) { si.Agent.Enabled, si.Agent.ReadMode = false, "" })
			},
			absent: map[string][]string{
				"hello": {"sessionstate"}, "handshake_complete": {"sistatement"}, "query": {"si_read_mode", "sistatement"},
				"strict_data": {"sistatement"}, "exception": {"sistatement"},
				"query_input_complete_strict": {"sistatement", "agent"}, "query_abort": {"sistatement"},
				"query_success": {"sistatement"}, "query_complete": {"sistatement"}, "close": {"sistatement"},
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireChain(t, buildAgentChain(t, tc.change), without(t, all, tc.absent))
		})
	}
}
