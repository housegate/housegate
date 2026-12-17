package housegate

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/housegate/housegate/pkg/cluster"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/rewriter"
)

// The order of the plugins is a security property: a guard that runs after the
// plugin it protects protects nothing. These tests pin, for every event, which
// plugins run, in which order, and that one instance serves all the events a
// plugin joins (internal design doc 2026-12-16-repo-consolidation). A refactor
// of the chain assembly must pass them unedited.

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
// as text, not as a type switch, because tools/importrule forbids this package
// new imports of storage-integrity packages.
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

// requireListenersShareChain requires bs to have exactly the labelled
// listeners, all on one chain, and returns that chain.
func requireListenersShareChain(t *testing.T, bs *builtServer, labels ...string) *plugin.PluginChain {
	t.Helper()
	var chain *plugin.PluginChain
	var seen []string
	for _, listener := range bs.listeners {
		c, ok := requireProxyServer(t, listener).Hooks.(*plugin.PluginChain)
		if !ok || c == nil {
			t.Fatalf("listener %q has no plugin chain", listener.Label)
		}
		if chain != nil && c != chain {
			t.Fatalf("listener %q has a chain of its own", listener.Label)
		}
		chain, seen = c, append(seen, listener.Label)
	}
	if !slices.Equal(seen, labels) {
		t.Fatalf("listeners = %q, want %q", seen, labels)
	}
	return chain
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

// newPointee returns a pointer to a zero value of the type p points to. It
// makes a value of a storage-integrity type without importing its package.
func newPointee[T any](*T) *T { return new(T) }

// allPluginsServer returns the options of a server with every optional plugin.
// Nothing is dialed: the chain is built and inspected, not run.
func allPluginsServer(t *testing.T) Options {
	t.Helper()
	ignoreHostConfig(t)
	cfg := minimalServerCfg(t)
	cfg.Listen = "127.0.0.1:0"
	cfg.InternalListen = "127.0.0.1:0"
	cfg.Auth.Enabled = true
	cfg.Rewriter.PhysicalDatabase = "phys"
	cfg.ConcurrencyLimit.Enabled = true
	cfg.ConcurrencyLimit.RedisAddr = "redis.example:6379"
	cfg.LtHash.Enabled = true
	cfg.IndexingUsage.Enabled = true

	// The table state of a configured table stands in for the host's own.
	static := minimalServerCfg(t)
	static.StorageIntegrity.Tables = []string{"tenant.events"}
	state, _, err := resolveStorageIntegrityTableState(Options{Config: static}, nil)
	if err != nil {
		t.Fatal(err)
	}
	enabled := true
	cfg.StorageIntegrity.Enabled = &enabled
	cfg.StorageIntegrity.Ingress.Enabled = true

	client := redis.NewClient(&redis.Options{Addr: cfg.ConcurrencyLimit.RedisAddr})
	t.Cleanup(func() { _ = client.Close() })
	opts := Options{
		Config:                            cfg,
		NetworkState:                      network.NewInMemoryNetworkState(),
		Rewriter:                          siProbeStubRewriterFactory{},
		RedisClients:                      map[string]*redis.Client{cfg.ConcurrencyLimit.RedisAddr: client},
		StorageIntegrityTableState:        state,
		StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
	}
	opts.StorageIntegrityReplicaReads = newPointee(opts.StorageIntegrityReplicaReads)
	return opts
}

// disableStorageIntegrity turns storage integrity off but leaves the ingress,
// which has a switch of its own.
func disableStorageIntegrity(opts *Options) {
	disabled := false
	opts.Config.StorageIntegrity.Enabled = &disabled
	opts.StorageIntegrityTableState = nil
	opts.StorageIntegrityReplicaReads = nil
}

// buildServerChain builds a server and returns the chain its listeners share.
func buildServerChain(t *testing.T, opts Options) *plugin.PluginChain {
	t.Helper()
	bs, err := buildServer(opts, newRedisFactory(opts.Config, opts.RedisClients))
	if err != nil {
		t.Fatalf("buildServer: %v", err)
	}
	t.Cleanup(bs.teardown)
	labels := []string{"external"}
	if opts.Config.InternalListen != "" {
		labels = append(labels, "internal")
	}
	return requireListenersShareChain(t, bs, labels...)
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

func TestServerChainOrder_StorageIntegrityOff(t *testing.T) {
	opts := allPluginsServer(t)
	disableStorageIntegrity(&opts)
	opts.Config.StorageIntegrity.Ingress.Enabled = false
	opts.Config.LtHash.Enabled = false

	requireChain(t, buildServerChain(t, opts), map[string][]string{
		"conn":               {"metrics", "rewrite"},
		"hello":              {"route_stripper", "credential", "forward", "sessionstate", "rewrite"},
		"handshake_complete": {"metrics"},
		"query": {
			"auth", "usage", "tablerefguard", "querysettings", "concurrency", "forward",
			"rewrite", "indexing_usage", "commitgate", "route_signer", "metrics",
		},
		"strict_data":                 nil,
		"data":                        nil,
		"exception":                   {"rewrite", "commitgate", "metrics"},
		"query_input_complete_strict": nil,
		"query_input_complete":        nil,
		"query_abort":                 nil,
		"query_success":               {"forward", "commitgate"},
		"query_complete":              {"concurrency", "forward", "commitgate"},
		"close":                       {"concurrency", "forward", "rewrite"},
	})
}

// TestServerChainOrder_ConditionalMembership changes one condition at a time of
// the server with every plugin. absent is all that may differ from
// serverChainAllPlugins: no condition moves a plugin that stays.
func TestServerChainOrder_ConditionalMembership(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Options)
		absent map[string][]string
	}{
		{"no replica-reads counter",
			func(o *Options) { o.StorageIntegrityReplicaReads = nil },
			map[string][]string{"query_complete": {"sitablestate"}, "close": {"sitablestate"}}},
		{"configured tables instead of the host's table state",
			func(o *Options) {
				o.Config.StorageIntegrity.Enabled = nil
				o.Config.StorageIntegrity.Tables = []string{"tenant.events"}
				o.StorageIntegrityTableState, o.StorageIntegrityReplicaReads = nil, nil
			},
			map[string][]string{"query_complete": {"sitablestate"}, "close": {"sitablestate"}}},
		{"no physical database",
			func(o *Options) { o.Config.Rewriter.PhysicalDatabase = "" },
			map[string][]string{"query": {"sipeerguard"}}},
		{"no concurrency limit",
			func(o *Options) { o.Config.ConcurrencyLimit.Enabled = false },
			map[string][]string{"query": {"concurrency"}, "query_complete": {"concurrency"}, "close": {"concurrency"}}},
		{"a concurrency limit without a Redis client",
			func(o *Options) { o.RedisClients[o.Config.ConcurrencyLimit.RedisAddr] = nil },
			map[string][]string{"query": {"concurrency"}, "query_complete": {"concurrency"}, "close": {"concurrency"}}},
		{"no lthash",
			func(o *Options) { o.Config.LtHash.Enabled = false },
			map[string][]string{"query": {"lthash"}, "data": {"lthash"}, "query_complete": {"lthash"}, "close": {"lthash"}}},
		{"no indexing usage",
			func(o *Options) { o.Config.IndexingUsage.Enabled = false },
			map[string][]string{"query": {"indexing_usage"}}},
		{"storage integrity without the ingress",
			func(o *Options) { o.Config.StorageIntegrity.Ingress.Enabled = false },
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
			func(o *Options) {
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
			func(o *Options) {
				o.Config.Upstream = ""
				o.Config.Shard = &cluster.ShardConfig{Name: "s", Replicas: []cluster.ReplicaConfig{{Host: "127.0.0.1", Port: 1, Weight: 1}}}
			}, nil},
		{"a host cluster, no upstream",
			func(o *Options) { o.Config.Upstream, o.Cluster = "", fakeCluster{} }, nil},
		{"an upstream that gets no cluster manager",
			func(o *Options) { o.Config.Upstream = "clickhouse.example" }, nil},
		{"an injected rewriter but nothing to forward to",
			func(o *Options) { o.Config.Upstream = "" },
			map[string][]string{"query": {"tablerefguard", "querysettings"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := allPluginsServer(t)
			tc.change(&opts)
			requireChain(t, buildServerChain(t, opts), without(t, serverChainAllPlugins, tc.absent))
		})
	}
}

// TestServerChainOrder_RouterOnly also has auth off and a registry that adds no
// commitgate observer: auth, usage and commitgate are in the chain all the same.
func TestServerChainOrder_RouterOnly(t *testing.T) {
	ignoreHostConfig(t)
	chain := buildServerChain(t, Options{Config: minimalRouterOnlyCfg(t), NetworkState: registryOnly{network.NewInMemoryNetworkState()}})
	requireChain(t, chain, map[string][]string{
		"conn":                        {"metrics"},
		"hello":                       {"route_stripper", "credential", "forward", "sessionstate"},
		"handshake_complete":          {"metrics"},
		"query":                       {"auth", "usage", "forward", "commitgate", "route_signer", "metrics"},
		"strict_data":                 nil,
		"data":                        nil,
		"exception":                   {"commitgate", "metrics"},
		"query_input_complete_strict": nil,
		"query_input_complete":        nil,
		"query_abort":                 nil,
		"query_success":               {"forward", "commitgate"},
		"query_complete":              {"forward", "commitgate"},
		"close":                       {"forward"},
	})
}

// buildAgentChain builds an agent with materialization and the read mode on,
// changed by change. The materializer is a fake, or fails with engineErr.
func buildAgentChain(t *testing.T, change func(*config.Config), engineErr error) *plugin.PluginChain {
	t.Helper()
	ignoreHostConfig(t)
	cfg := agentSIConfig(t)
	cfg.StorageIntegrity.Agent.NetworkID = "test-net"
	cfg.Materialize.Enabled = true
	cfg.StorageIntegrity.Agent.ReadMode = "safe"
	if change != nil {
		change(cfg)
	}
	bs, err := buildAgentWithMaterializerBuilder(
		Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState()}, nil,
		func(*config.Config) (rewriter.Materializer, error) {
			if engineErr != nil {
				return nil, engineErr
			}
			return &recordingAgentMaterializer{}, nil
		})
	if err != nil {
		t.Fatalf("buildAgent: %v", err)
	}
	t.Cleanup(bs.teardown)
	return requireListenersShareChain(t, bs, "agent")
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
		name      string
		change    func(*config.Config)
		engineErr error
		absent    map[string][]string
	}{
		{name: "every plugin"},
		{name: "no materialization",
			change: func(c *config.Config) { c.Materialize.Enabled = false },
			absent: map[string][]string{"query": {"materialize"}}},
		{name: "optional materialization without its engine",
			change:    func(c *config.Config) { c.Materialize.Optional = true },
			engineErr: errors.New("no engine"),
			absent:    map[string][]string{"query": {"materialize"}}},
		{name: "no read mode",
			change: func(c *config.Config) { c.StorageIntegrity.Agent.ReadMode = "" },
			absent: map[string][]string{"query": {"si_read_mode"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireChain(t, buildAgentChain(t, tc.change, tc.engineErr), without(t, all, tc.absent))
		})
	}
}

// TestAgentChainOrder_StorageIntegrityOff turns the statement plugin off.
// Materialization and the read mode do not depend on it.
func TestAgentChainOrder_StorageIntegrityOff(t *testing.T) {
	all := map[string][]string{
		"conn":                        {"metrics"},
		"hello":                       nil,
		"handshake_complete":          {"metrics"},
		"query":                       {"materialize", "si_read_mode", "agent", "metrics"},
		"strict_data":                 nil,
		"data":                        nil,
		"exception":                   {"metrics"},
		"query_input_complete_strict": nil,
		"query_input_complete":        nil,
		"query_abort":                 nil,
		"query_success":               nil,
		"query_complete":              nil,
		"close":                       nil,
	}
	for _, tc := range []struct {
		name   string
		change func(*config.Config)
		absent map[string][]string
	}{
		{name: "materialization and read mode"},
		{name: "read mode only, with the other mode",
			change: func(c *config.Config) {
				c.Materialize.Enabled, c.StorageIntegrity.Agent.ReadMode = false, "unsafe_latest"
			},
			absent: map[string][]string{"query": {"materialize"}}},
		{name: "materialization only",
			change: func(c *config.Config) { c.StorageIntegrity.Agent.ReadMode = "" },
			absent: map[string][]string{"query": {"si_read_mode"}}},
		{name: "signer only",
			change: func(c *config.Config) { c.Materialize.Enabled, c.StorageIntegrity.Agent.ReadMode = false, "" },
			absent: map[string][]string{"query": {"materialize", "si_read_mode"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain := buildAgentChain(t, func(c *config.Config) {
				c.StorageIntegrity.Agent.Enabled = false
				if tc.change != nil {
					tc.change(c)
				}
			}, nil)
			requireChain(t, chain, without(t, all, tc.absent))
		})
	}
}
