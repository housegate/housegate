package housegate

import (
	"errors"
	"slices"
	"testing"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/module"
	"github.com/housegate/housegate/pkg/network"
)

// TestBuild_EveryServerCarriesRefusalHooks: a proxy.Server without its refusal
// hooks reports nothing; it closes the session on every late refusal and never
// marks one unspent. So every server the builders return must carry both, with
// storage integrity on or off, and they must be the storage-integrity ones. They
// come from the storage-integrity module, which New adds to every process.
func TestBuild_EveryServerCarriesRefusalHooks(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(t *testing.T) (*builtServer, error)
		want  []string
	}{
		{"server", func(t *testing.T) (*builtServer, error) {
			cfg := withoutRewriter(minimalServerCfg(t))
			cfg.Listen = "127.0.0.1:0"
			cfg.InternalListen = "127.0.0.1:0"
			return buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState()}, nil)
		}, []string{"external", "internal"}},
		{"agent", func(t *testing.T) (*builtServer, error) {
			cfg := config.Default()
			cfg.Listen = "127.0.0.1:0"
			cfg.MetricsListen = ""
			cfg.Agent.Mode = true
			cfg.Agent.PrivateKeyHex = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			cfg.Agent.Upstream = "127.0.0.1:1"
			return buildAgent(Options{Config: &cfg}, nil)
		}, []string{"agent"}},
		{"agent with storage integrity", func(t *testing.T) (*builtServer, error) {
			return buildAgent(Options{Config: agentSIConfig(t), NetworkState: newDiscoveringState("itest-net")}, nil)
		}, []string{"agent"}},
		{"server of New with another module", func(t *testing.T) (*builtServer, error) {
			cfg := minimalRouterOnlyConfig(t)
			cfg.InternalListen = "127.0.0.1:0"
			return newBuilt(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Modules: []Module{&stubModule{name: "host"}}})
		}, []string{"external", "internal"}},
		{"agent of New with another module", func(t *testing.T) (*builtServer, error) {
			return newBuilt(Options{Config: minimalAgentConfig(t), Modules: []Module{&stubModule{name: "host"}}})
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
				if _, ok := listener.Runner.(*proxyServerRunner); !ok {
					continue
				}
				seen = append(seen, listener.Label)
				srv := requireProxyServer(t, listener)
				if srv.KeepsSessionOnException == nil || srv.MarkPreInputRefusal == nil {
					t.Errorf("listener %q: KeepsSessionOnException set = %v, MarkPreInputRefusal set = %v; want both", listener.Label, srv.KeepsSessionOnException != nil, srv.MarkPreInputRefusal != nil)
					continue
				}
				backpressure := &chproto.Exception{Code: proto.Error(chproto.CodeTooManyParts), Message: "storage_integrity: back-pressure: retry later"}
				native := &chproto.Exception{Code: proto.Error(chproto.CodeTooManyParts), Message: "Too many parts (300)"}
				if !srv.KeepsSessionOnException(backpressure) || srv.KeepsSessionOnException(native) {
					t.Errorf("listener %q: KeepsSessionOnException does not tell an ingress refusal from a ClickHouse one", listener.Label)
				}
				refusal := errors.New("refused")
				signed := &chproto.Query{Settings: []proto.Setting{{Key: auth.StatementTokenSettingKey, Value: "'tok'", Custom: true}}}
				if !chproto.IsSeqUnspent(srv.MarkPreInputRefusal(signed, refusal)) || chproto.IsSeqUnspent(srv.MarkPreInputRefusal(&chproto.Query{}, refusal)) {
					t.Errorf("listener %q: MarkPreInputRefusal must mark the refusals of signed statements and only those", listener.Label)
				}
			}
			if !slices.Equal(seen, tc.want) {
				t.Fatalf("proxy listeners = %q, want %q", seen, tc.want)
			}
		})
	}
	// A module of the host that takes the place of the built-in one brings its
	// own hooks to every listener, and nothing of the built-in ones stays.
	keeps := func(exc *chproto.Exception) bool { return exc.Message == "the host keeps this" }
	marked := errors.New("marked by the host")
	mark := func(*chproto.Query, error) error { return marked }
	host := &stubModule{name: "storage-integrity",
		server: module.ServerContribution{KeepsSessionOnException: keeps, MarkPreInputRefusal: mark},
		agent:  module.AgentContribution{KeepsSessionOnException: keeps, MarkPreInputRefusal: mark}}
	serverCfg := minimalRouterOnlyConfig(t)
	serverCfg.InternalListen = "127.0.0.1:0"
	var seen []string
	for _, opts := range []Options{
		{Config: serverCfg, NetworkState: network.NewInMemoryNetworkState(), Modules: []Module{host}},
		{Config: minimalAgentConfig(t), Modules: []Module{host}},
	} {
		bs, err := newBuilt(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(bs.teardown)
		for _, listener := range bs.listeners {
			seen = append(seen, listener.Label)
			srv := requireProxyServer(t, listener)
			if srv.KeepsSessionOnException == nil || srv.MarkPreInputRefusal == nil {
				t.Fatalf("listener %q has no hooks", listener.Label)
			}
			if !srv.KeepsSessionOnException(&chproto.Exception{Message: "the host keeps this"}) ||
				srv.KeepsSessionOnException(&chproto.Exception{Code: proto.Error(chproto.CodeTooManyParts), Message: "storage_integrity: back-pressure: retry later"}) {
				t.Errorf("listener %q: KeepsSessionOnException is not the module's", listener.Label)
			}
			if got := srv.MarkPreInputRefusal(&chproto.Query{}, errors.New("refused")); got != marked {
				t.Errorf("listener %q: MarkPreInputRefusal returned %v, want the module's", listener.Label, got)
			}
		}
	}
	if !slices.Equal(seen, []string{"external", "internal", "agent"}) {
		t.Fatalf("listeners = %q", seen)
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
