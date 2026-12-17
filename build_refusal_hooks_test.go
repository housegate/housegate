package housegate

import (
	"errors"
	"slices"
	"testing"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/network"
)

// TestBuild_EveryServerCarriesRefusalHooks: a proxy.Server without its refusal
// hooks reports nothing; it closes the session on every late refusal and never
// marks one unspent. So every server the builders return must carry both, with
// storage integrity on or off, and they must be the storage-integrity ones.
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
}
