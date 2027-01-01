package housegate

import (
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"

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

// chainPlugins names every plugin type of core that a chain may hold. The places
// of the modules hold a slotPlugin here.
var chainPlugins = map[string]string{
	"pkg/plugins/tablepolicy.BeforeRewrite":     "physical_table_policy",
	"pkg/plugins/tablepolicy.AfterRewrite":      "table_policy",
	"pkg/plugins/agent.Plugin":                  "agent",
	"pkg/plugins/agent.Rehomer":                 "rehome",
	"pkg/plugins/auth.Plugin":                   "auth",
	"pkg/plugins/commitgate.AuthorizationGuard": "database_authorization",
	"pkg/plugins/commitgate.Plugin":             "commitgate",
	"pkg/plugins/concurrency.Plugin":            "concurrency",
	"pkg/plugins/credential.Plugin":             "credential",
	"pkg/plugins/forward.Plugin":                "forward",
	"pkg/plugins/indexing_usage.Plugin":         "indexing_usage",
	"pkg/plugins/materialize.Plugin":            "materialize",
	"pkg/plugins/metrics.Plugin":                "metrics",
	"pkg/plugins/querysettings.Plugin":          "querysettings",
	"pkg/plugins/rewrite.Plugin":                "rewrite",
	"pkg/plugins/route.Signer":                  "route_signer",
	"pkg/plugins/route.Stripper":                "route_stripper",
	"pkg/plugins/sessionstate.Plugin":           "sessionstate",
	"pkg/plugins/tablerefguard.Plugin":          "tablerefguard",
	"pkg/plugins/usage.Plugin":                  "usage",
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
			if slot, isSlot := chain.Field(i).Index(j).Interface().(*slotPlugin); isSlot {
				name, ok = slot.name, true
			}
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

// fullServer returns the options of a server with every optional plugin of core.
// Nothing is dialed: the chain is built and inspected, not run.
func fullServer(t *testing.T) Options {
	t.Helper()
	ignoreHostConfig(t)
	cfg := minimalServerCfg(t)
	cfg.Listen = "127.0.0.1:0"
	cfg.InternalListen = "127.0.0.1:0"
	cfg.Auth.Enabled = true
	cfg.Rewriter.PhysicalDatabase = "phys"
	cfg.ConcurrencyLimit.Enabled = true
	cfg.ConcurrencyLimit.RedisAddr = "redis.example:6379"
	cfg.IndexingUsage.Enabled = true

	client := redis.NewClient(&redis.Options{Addr: cfg.ConcurrencyLimit.RedisAddr})
	t.Cleanup(func() { _ = client.Close() })
	return Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Rewriter:     siProbeStubRewriterFactory{},
		RedisClients: map[string]*redis.Client{cfg.ConcurrencyLimit.RedisAddr: client},
	}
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

func TestServerChainOrder_StorageIntegrityOff(t *testing.T) {
	requireChain(t, buildServerChain(t, fullServer(t)), map[string][]string{
		"conn":               {"metrics", "rewrite"},
		"hello":              {"route_stripper", "credential", "forward", "sessionstate", "rewrite"},
		"handshake_complete": {"metrics"},
		"query": {
			"auth", "usage", "tablerefguard", "querysettings", "concurrency", "forward", "database_authorization",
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

// TestServerChainOrder_RouterOnly also has auth off and a registry that adds no
// commitgate observer: auth, usage and commitgate are in the chain all the same.
func TestServerChainOrder_RouterOnly(t *testing.T) {
	ignoreHostConfig(t)
	chain := buildServerChain(t, Options{Config: minimalRouterOnlyCfg(t), NetworkState: registryWithoutWriters{network.NewInMemoryNetworkState()}})
	requireChain(t, chain, map[string][]string{
		"conn":                        {"metrics"},
		"hello":                       {"route_stripper", "credential", "forward", "sessionstate"},
		"handshake_complete":          {"metrics"},
		"query":                       {"auth", "usage", "forward", "database_authorization", "commitgate", "route_signer", "metrics"},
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

// buildAgentChain builds an agent with a fake materializer and the read mode on,
// changed by change. A stub module registers the plugin of the read mode.
func buildAgentChain(t *testing.T, change func(*config.Config)) *plugin.PluginChain {
	t.Helper()
	ignoreHostConfig(t)
	cfg := minimalAgentConfig(t)
	cfg.Materialize.Enabled = true
	setReadMode(cfg, "safe")
	if change != nil {
		change(cfg)
	}
	m := &stubModule{name: "storage-integrity"}
	if cfg.StorageIntegrity.Value().(siSection).ReadMode != "" {
		m.agent.Plugins = stubPlugins("si_read_mode")
	}
	bs, err := buildAgentWithMaterializerBuilder(
		Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Modules: []Module{m}}, nil,
		func(*config.Config) (rewriter.Materializer, error) { return &recordingAgentMaterializer{}, nil })
	if err != nil {
		t.Fatalf("buildAgent: %v", err)
	}
	t.Cleanup(bs.teardown)
	return requireListenersShareChain(t, bs, "agent")
}

// TestAgentChainOrder_StorageIntegrityOff has no statement plugin.
// Materialization and the read mode do not depend on it. The agent has
// agent.upstream, so its sessions stay on that server: no rehome.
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
				c.Materialize.Enabled = false
				setReadMode(c, "unsafe_latest")
			},
			absent: map[string][]string{"query": {"materialize"}}},
		{name: "materialization only",
			change: func(c *config.Config) { setReadMode(c, "") },
			absent: map[string][]string{"query": {"si_read_mode"}}},
		{name: "signer only",
			change: func(c *config.Config) { c.Materialize.Enabled = false; setReadMode(c, "") },
			absent: map[string][]string{"query": {"materialize", "si_read_mode"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireChain(t, buildAgentChain(t, tc.change), without(t, all, tc.absent))
		})
	}
}

// TestAgentChainOrder_DiscoveredUpstream has no agent.upstream: sessionstate
// records the database the dialer chooses the indexer by, and rehome moves the
// session when a USE names a database of another indexer.
func TestAgentChainOrder_DiscoveredUpstream(t *testing.T) {
	requireChain(t, buildAgentChain(t, func(c *config.Config) { c.Agent.Upstream = "" }), map[string][]string{
		"conn":                        {"metrics"},
		"hello":                       {"sessionstate"},
		"handshake_complete":          {"metrics"},
		"query":                       {"materialize", "si_read_mode", "rehome", "agent", "metrics"},
		"strict_data":                 nil,
		"data":                        nil,
		"exception":                   {"rehome", "metrics"},
		"query_input_complete_strict": nil,
		"query_input_complete":        nil,
		"query_abort":                 {"rehome"},
		"query_success":               {"rehome"},
		"query_complete":              nil,
		"close":                       {"rehome"},
	})
}
