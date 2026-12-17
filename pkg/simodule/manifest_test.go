package simodule

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/plugin"
)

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
		{"server", buildServerChain(t, allPluginsServer(t)), housegate.ServerManifest(), map[string][]string{
			// Both methods do nothing: the ingress captures the payload on
			// strict_data and admits it on query_input_complete_strict.
			"si_ingress": {"data", "query_complete"},
		}},
		{"agent", buildAgentChain(t, nil), housegate.AgentManifest(), nil},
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
					t.Errorf("%s implements the events %q but does not join them (deliberate: %q): add the event to the manifest and to its registration in the module or in build.go, or list it here with a reason", name, events, tc.deliberate[name])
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
