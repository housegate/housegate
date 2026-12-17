package housegate

import (
	"context"
	"fmt"
	"net"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/rewriter"
)

// TestManifest_SecurityOrderInvariants states why the order of the manifests
// matters. chain_order_test.go pins the whole order; a failure here names the
// rule that a reorder breaks.
func TestManifest_SecurityOrderInvariants(t *testing.T) {
	server, agent := ServerManifest(), AgentManifest()
	for _, first := range []struct {
		chain    string
		manifest plugin.Manifest
		event    plugin.Event
		name     string
		why      string
	}{
		{"server", server, plugin.EventHello, "route_stripper",
			"a routed session skips credential replacement and auth, so the route is validated and marked before any other hello plugin runs"},
		{"server", server, plugin.EventQuery, "auth",
			"later plugins read the identity and the session flags that auth sets"},
		{"agent", agent, plugin.EventException, "sistatement",
			"it matches the unspent marker as a suffix of the server's text, and the hints it adds are part of the text later plugins see"},
	} {
		if names := first.manifest[first.event]; len(names) == 0 || names[0] != first.name {
			t.Errorf("%s %s = %q, want %s first: %s", first.chain, first.event, names, first.name, first.why)
		}
	}

	for _, rule := range []struct {
		chain    string
		manifest plugin.Manifest
		event    plugin.Event
		before   string
		after    string
		why      string
	}{
		{"server", server, plugin.EventHello, "credential", "forward",
			"forward leaves a peer login alone, and credential is what authenticates one"},
		{"server", server, plugin.EventHello, "forward", "rewrite",
			"forward looks up the database the client named; rewrite replaces it with the physical one, which forward takes for local"},
		{"server", server, plugin.EventHello, "sessionstate", "rewrite",
			"sessionstate records the database the client named; rewrite replaces it with the physical one"},

		{"server", server, plugin.EventQuery, "sireserved", "tablerefguard",
			"maintenance, platform-operator and non-forwarded peer sessions skip the table-reference guard and rewrite, so their own guard comes first"},
		{"server", server, plugin.EventQuery, "sipeerguard", "tablerefguard",
			"non-forwarded peer sessions skip the table-reference guard and rewrite, so their own guard comes first"},
		{"server", server, plugin.EventQuery, "tablerefguard", "forward",
			"the guard checks the client's original SQL before a USE can move the session to a peer"},
		{"server", server, plugin.EventQuery, "querysettings", "forward",
			"no rewriter checks the refused settings in the native Query packet, so they are refused before the session can move to a peer"},
		{"server", server, plugin.EventQuery, "concurrency", "lthash",
			"a query that gets no permit must not start a commitment"},
		{"server", server, plugin.EventQuery, "concurrency", "rewrite",
			"a query that its quota refuses must not cost a rewrite call"},
		{"server", server, plugin.EventQuery, "forward", "rewrite",
			"a USE that moves the session to a peer must not be rewritten here: the peer owns its SQL"},
		{"server", server, plugin.EventQuery, "rewrite", "sitablestate",
			"the table-state gate reads the classification and the snapshot that rewrite attaches to the query"},
		{"server", server, plugin.EventQuery, "sitablestate", "si_ingress",
			"the ingress must not admit a write to a table whose state refuses it"},
		{"server", server, plugin.EventQuery, "si_ingress", "commitgate",
			"commitgate observers change host state, so they see only statements that every gate before them accepted"},
		{"server", server, plugin.EventQuery, "rewrite", "indexing_usage",
			"indexing_usage reads the statement type and the accessed tables that rewrite fills in"},
		{"server", server, plugin.EventQuery, "route_signer", "metrics",
			"metrics counts the queries that passed every other plugin"},

		{"agent", agent, plugin.EventQuery, "materialize", "si_read_mode",
			"materialize fixes the SQL text before any plugin reads or signs it"},
		{"agent", agent, plugin.EventQuery, "si_read_mode", "sistatement",
			"the signers see the query with the settings it is sent with"},
		{"agent", agent, plugin.EventQuery, "sistatement", "agent",
			"the statement token and the query token bind the same SQL"},
		{"agent", agent, plugin.EventQueryInputCompleteStrict, "sistatement", "agent",
			"the query token is refreshed last, because collecting the payload can outlive it"},
	} {
		names := rule.manifest[rule.event]
		before, after := slices.Index(names, rule.before), slices.Index(names, rule.after)
		if before < 0 || after < 0 || before > after {
			t.Errorf("%s %s = %q, want %s before %s: %s", rule.chain, rule.event, names, rule.before, rule.after, rule.why)
		}
	}
}

// TestManifest_FullChainMissesNoEvent makes a forgotten event visible, which
// the chain itself cannot: a plugin that is not registered for an event is
// simply not called. A server and an agent with every plugin must fill every
// place of their manifest, and a plugin that implements the interface of an
// event must join it or be listed here with the reason why it does not.
//
// Two plugins join fewer events under some configurations; chain_order_test.go
// pins those: sitablestate without a replica-reads counter, and agent without
// the statement plugin.
func TestManifest_FullChainMissesNoEvent(t *testing.T) {
	for _, tc := range []struct {
		name       string
		chain      *plugin.PluginChain
		manifest   plugin.Manifest
		deliberate map[string][]string
	}{
		{"server", buildServerChain(t, allPluginsServer(t)), ServerManifest(), map[string][]string{
			// Both methods do nothing: the ingress captures the payload on
			// strict_data and admits it on query_input_complete_strict.
			"si_ingress": {"data", "query_complete"},
		}},
		{"agent", buildAgentChain(t, nil, nil), AgentManifest(), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := chainNames(t, tc.chain)
			for event := range tc.manifest {
				if _, ok := got[string(event)]; !ok {
					t.Errorf("the manifest has the event %q, the chain does not", event)
				}
			}
			joined := map[string][]string{}
			for event, names := range got {
				if want := tc.manifest[plugin.Event(event)]; !slices.Equal(names, want) {
					t.Errorf("%s: the full chain has %q, the manifest lists %q", event, names, want)
				}
				for _, name := range names {
					joined[name] = append(joined[name], event)
				}
			}

			missed := map[string][]string{}
			for name, p := range chainPluginTypes(tc.chain) {
				fields := reflect.TypeFor[plugin.PluginChain]()
				for i := range fields.NumField() {
					event := chainEvents[fields.Field(i).Name]
					if p.Implements(fields.Field(i).Type.Elem()) && !slices.Contains(joined[name], event) {
						missed[name] = append(missed[name], event)
					}
				}
			}
			for name, events := range missed {
				slices.Sort(events)
				if !slices.Equal(events, slices.Sorted(slices.Values(tc.deliberate[name]))) {
					t.Errorf("%s implements the events %q but does not join them (deliberate: %q): add the event to the manifest and to its registration in build.go, or list it here with a reason", name, events, tc.deliberate[name])
				}
			}
			for name, events := range tc.deliberate {
				if missed[name] == nil {
					t.Errorf("%s no longer misses %q: remove it from the list", name, events)
				}
			}
		})
	}
}

// chainPluginTypes returns the type of every plugin of c by its name.
func chainPluginTypes(c *plugin.PluginChain) map[string]reflect.Type {
	types := map[string]reflect.Type{}
	chain := reflect.ValueOf(c).Elem()
	for i := range chain.NumField() {
		for j := range chain.Field(i).Len() {
			p := chain.Field(i).Index(j).Elem().Type()
			typ := p
			if typ.Kind() == reflect.Pointer {
				typ = typ.Elem()
			}
			types[chainPlugins[strings.TrimPrefix(typ.PkgPath(), "github.com/housegate/housegate/")+"."+typ.Name()]] = p
		}
	}
	return types
}

func TestManifest_ReturnsCopies(t *testing.T) {
	for name, get := range map[string]func() plugin.Manifest{"server": ServerManifest, "agent": AgentManifest} {
		t.Run(name, func(t *testing.T) {
			want := fmt.Sprint(get()) // text: a manifest could share the changed memory
			changed := get()
			changed[plugin.EventQuery][0] = "changed"
			changed[plugin.EventException] = append(changed[plugin.EventException][:0], "changed")
			delete(changed, plugin.EventConn)
			if got := fmt.Sprint(get()); got != want {
				t.Errorf("after a caller changed its copy the manifest is %s, want %s", got, want)
			}
		})
	}
}

// TestBuild_RefusedChainRunsCleanup makes plugin.Assemble refuse the chain and
// requires the build to close what it had opened. No configuration does this:
// it takes a registration that the manifest does not know. The test replaces the
// package's manifests, so no test of this package may run in parallel with it.
func TestBuild_RefusedChainRunsCleanup(t *testing.T) {
	refuse := func(t *testing.T, m *plugin.Manifest) {
		full := *m
		*m = plugin.Manifest{}
		t.Cleanup(func() { *m = full })
	}

	t.Run("server", func(t *testing.T) {
		refuse(t, &serverManifest)
		capture := &infoCapture{}
		previous := log.Default()
		log.SetDefault(log.New(capture))
		t.Cleanup(func() { log.SetDefault(previous) })

		opts := allPluginsServer(t)
		bs, err := buildServer(opts, newRedisFactory(opts.Config, opts.RedisClients))
		if err == nil {
			bs.teardown()
			t.Fatal("buildServer accepted a chain that its manifest does not list")
		}
		if !strings.Contains(err.Error(), "server plugin chain: plugin ") {
			t.Errorf("err = %v, want it to name the chain and the plugin", err)
		}
		if !capture.has("pool for replica closed") {
			t.Errorf("the cluster manager of the refused build was not closed; log: %q", capture.msgs)
		}
	})

	t.Run("agent", func(t *testing.T) {
		ignoreHostConfig(t)
		cfg := agentSIConfig(t)
		cfg.StorageIntegrity.Agent.NetworkID = "test-net"
		cfg.StorageIntegrity.Agent.InlineValues.Enabled = true
		cfg.Materialize.Enabled = true
		m, e := &recordingAgentMaterializer{}, &recordingInlineEvaluator{}
		build := func() (*builtServer, error) {
			return buildAgentWithBuilders(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState()}, nil,
				func(*config.Config) (rewriter.Materializer, error) { return m, nil },
				func(func(context.Context, string) (net.Conn, error), auth.Signer) inlineValuesEvaluator { return e })
		}

		t.Run("refused", func(t *testing.T) {
			refuse(t, &agentManifest)
			bs, err := build()
			if err == nil {
				bs.teardown()
				t.Fatal("buildAgent accepted a chain that its manifest does not list")
			}
			if !strings.Contains(err.Error(), "agent plugin chain: plugin ") {
				t.Errorf("err = %v, want it to name the chain and the plugin", err)
			}
			if m.closeCalls != 1 || e.closeCalls != 1 {
				t.Errorf("close calls materializer=%d evaluator=%d, want 1/1", m.closeCalls, e.closeCalls)
			}
		})
		// The client_seq counter holds a file lock on the state directory.
		bs, err := build()
		if err != nil {
			t.Fatalf("a second build on the same state directory: %v", err)
		}
		bs.teardown()
	})
}
