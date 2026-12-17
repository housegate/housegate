package housegate

import (
	"errors"
	"slices"
	"testing"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/module"
	"github.com/housegate/housegate/pkg/network"
)

// TestBuild_EveryServerCarriesRefusalHooks: a proxy.Server without its refusal
// hooks reports nothing; it closes the session on every late refusal and never
// marks one unspent. So every server the builders return must carry both hooks
// of the modules.
func TestBuild_EveryServerCarriesRefusalHooks(t *testing.T) {
	const kept = "the host keeps this"
	keeps := func(exc *chproto.Exception) bool { return exc.Message == kept }
	marked := errors.New("marked by the host")
	mark := func(*chproto.Query, error) error { return marked }
	host := &stubModule{name: "host",
		server: module.ServerContribution{KeepsSessionOnException: keeps, MarkPreInputRefusal: mark},
		agent:  module.AgentContribution{KeepsSessionOnException: keeps, MarkPreInputRefusal: mark}}
	for _, tc := range []struct {
		name  string
		build func(t *testing.T) (*builtServer, error)
		want  []string
	}{
		{"server", func(t *testing.T) (*builtServer, error) {
			cfg := withoutRewriter(minimalServerCfg(t))
			cfg.Listen = "127.0.0.1:0"
			cfg.InternalListen = "127.0.0.1:0"
			return buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Modules: []Module{host}}, nil)
		}, []string{"external", "internal"}},
		{"agent", func(t *testing.T) (*builtServer, error) {
			return buildAgent(Options{Config: minimalAgentConfig(t), Modules: []Module{host}}, nil)
		}, []string{"agent"}},
		{"server of New with another module", func(t *testing.T) (*builtServer, error) {
			cfg := minimalRouterOnlyConfig(t)
			cfg.InternalListen = "127.0.0.1:0"
			return newBuilt(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Modules: []Module{&stubModule{name: "other"}, host}})
		}, []string{"external", "internal"}},
		{"agent of New with another module", func(t *testing.T) (*builtServer, error) {
			return newBuilt(Options{Config: minimalAgentConfig(t), Modules: []Module{host, &stubModule{name: "other"}}})
		}, []string{"agent"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bs, err := tc.build(t)
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			t.Cleanup(bs.teardown)
			var seen []string
			for _, listener := range bs.listeners {
				seen = append(seen, listener.Label)
				srv := requireProxyServer(t, listener)
				if srv.KeepsSessionOnException == nil || srv.MarkPreInputRefusal == nil {
					t.Errorf("listener %q: KeepsSessionOnException set = %v, MarkPreInputRefusal set = %v; want both", listener.Label, srv.KeepsSessionOnException != nil, srv.MarkPreInputRefusal != nil)
					continue
				}
				if !srv.KeepsSessionOnException(&chproto.Exception{Message: kept}) || srv.KeepsSessionOnException(&chproto.Exception{Message: "another"}) {
					t.Errorf("listener %q: KeepsSessionOnException is not the module's", listener.Label)
				}
				if got := srv.MarkPreInputRefusal(&chproto.Query{}, errors.New("refused")); got != marked {
					t.Errorf("listener %q: MarkPreInputRefusal returned %v, want the module's", listener.Label, got)
				}
			}
			if !slices.Equal(seen, tc.want) {
				t.Fatalf("proxy listeners = %q, want %q", seen, tc.want)
			}
		})
	}
}

// newBuilt returns what New built.
func newBuilt(opts Options) (*builtServer, error) {
	p, err := New(opts)
	if err != nil {
		return nil, err
	}
	return p.(*proxyImpl).built, nil
}
