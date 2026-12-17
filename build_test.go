package housegate

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	authplugin "github.com/housegate/housegate/pkg/plugins/auth"
	"github.com/housegate/housegate/pkg/plugins/forward"
	"github.com/housegate/housegate/pkg/plugins/querysettings"
	"github.com/housegate/housegate/pkg/plugins/rewrite"
	"github.com/housegate/housegate/pkg/plugins/tablerefguard"
	"github.com/housegate/housegate/pkg/proxy"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/reservedns"
	"github.com/housegate/housegate/pkg/rewriter"
	rewriterpb "github.com/housegate/rewriter-proto/gen/pb"
)

// stubRewriterFactory is a no-op rewriter.Factory that never dials any
// external service. Injected via Options.Rewriter to force rewritePlug
// into the chain without needing a running gRPC server.
type stubRewriterFactory struct{}

func (stubRewriterFactory) NewRewriter(_ rewriter.Session) rewriter.Rewriter {
	return stubRewriter{}
}
func (stubRewriterFactory) Close() error { return nil }

type siCapableStubRewriterFactory struct{ stubRewriterFactory }

func (siCapableStubRewriterFactory) StorageIntegrityContractVersion() rewriterpb.StorageIntegrityContractVersion {
	return rewriter.StorageIntegrityContractV2
}

// siV1OnlyStubRewriterFactory implements rewriter.StorageIntegrityCapableFactory
// but reports the retired V1 contract. HouseGate never falls back to V1, so
// buildServer must refuse startup for it exactly as it does for a factory
// that doesn't implement the capability marker at all.
type siV1OnlyStubRewriterFactory struct{ stubRewriterFactory }

func (siV1OnlyStubRewriterFactory) StorageIntegrityContractVersion() rewriterpb.StorageIntegrityContractVersion {
	return rewriter.StorageIntegrityContractV1
}

type siProbeStubRewriterFactory struct {
	siCapableStubRewriterFactory
	err              error
	deadlineObserved *bool
}

func (f siProbeStubRewriterFactory) ProbeStorageIntegrityBuild(ctx context.Context) error {
	if f.deadlineObserved != nil {
		_, ok := ctx.Deadline()
		*f.deadlineObserved = ok
	}
	return f.err
}

func (stubRewriterFactory) ProbeTableReferencePolicy(context.Context) error { return nil }

// unprobedRewriterFactory is a Factory that cannot prove the table-reference
// policy; buildServer must refuse it with or without storage integrity.
type unprobedRewriterFactory struct{}

func (unprobedRewriterFactory) NewRewriter(rewriter.Session) rewriter.Rewriter { return stubRewriter{} }
func (unprobedRewriterFactory) Close() error                                   { return nil }

// policyProbeStubRewriterFactory overrides the policy probe of the SI-capable
// stub so tests can fail it or observe its context.
type policyProbeStubRewriterFactory struct {
	siProbeStubRewriterFactory
	policyErr        error
	calls            *int
	deadlineObserved *bool
}

func (f policyProbeStubRewriterFactory) ProbeTableReferencePolicy(ctx context.Context) error {
	if f.calls != nil {
		*f.calls++
	}
	if f.deadlineObserved != nil {
		_, ok := ctx.Deadline()
		*f.deadlineObserved = ok
	}
	return f.policyErr
}

type stubRewriter struct{}

func (stubRewriter) Rewrite(_ context.Context, sql, _ string) (rewriter.RewriteResult, error) {
	return rewriter.RewriteResult{SQL: sql}, nil
}
func (stubRewriter) RewriteErrorMessage(_ context.Context, msg string) (string, error) {
	return msg, nil
}
func (stubRewriter) Close() error { return nil }

// minimalServerCfg returns a server-mode Config sufficient for buildServer
// unit tests. It deliberately omits fields that Config.Validate requires
// (RedisDefaultAddr, CkhManagerConfigPath) and does not call Validate.
// Tests that exercise validation should use pkg/config's helper instead.
func minimalServerCfg(t *testing.T) *config.Config {
	t.Helper()
	cfg := config.Default()
	cfg.Upstream = "127.0.0.1:1" // not dialed; satisfies Mode() == ModeServer
	return &cfg
}

// withoutRewriter makes cfg a server that runs without a SQL rewriter: no
// backend is configured, so its factory cannot be built, and
// rewriter.fail_open_on_unavailable lets startup continue without the rewrite
// plugin (spec 2026-09-26 T8). For tests that exercise wiring unrelated to
// rewriting; it also avoids a 5s dial to the default service address.
func withoutRewriter(cfg *config.Config) *config.Config {
	cfg.Rewriter.Engine = rewriter.EngineGRPC
	cfg.Rewriter.ServiceAddr = ""
	cfg.Rewriter.FailOpenOnUnavailable = true
	return cfg
}

// minimalRouterOnlyCfg returns a server-mode Config with neither shard
// nor upstream — the router-only deployment that Phase 5 collapses
// forwarding-only into.
func minimalRouterOnlyCfg(t *testing.T) *config.Config {
	t.Helper()
	cfg := config.Default()
	cfg.Listen = "127.0.0.1:0"
	return &cfg
}

// TestBuildServer_RewriteFailOpenOnUnavailableWiring pins spec 2026-09-26 T8's
// wiring: rejections are always closed, the transport switch reaches the
// rewrite plugin only without storage integrity, and an undecodable Query is
// refused whenever the rewrite plugin runs.
func TestBuildServer_RewriteFailOpenOnUnavailableWiring(t *testing.T) {
	rewritePluginOf := func(t *testing.T, bs *builtServer) *rewrite.Plugin {
		t.Helper()
		for _, candidate := range requireExternalChain(t, bs).QueryPlugins {
			if p, ok := candidate.(*rewrite.Plugin); ok {
				return p
			}
		}
		t.Fatal("rewrite plugin not wired")
		return nil
	}
	for _, tc := range []struct {
		name     string
		switchOn bool
		si       bool
		want     bool
	}{
		{"default without storage integrity", false, false, false},
		{"switch without storage integrity", true, false, true},
		{"switch with storage integrity is ignored", true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := minimalServerCfg(t)
			cfg.Rewriter.FailOpenOnUnavailable = tc.switchOn
			var factory rewriter.Factory = stubRewriterFactory{}
			var mods []Module
			if tc.si {
				cfg.StorageIntegrity.Tables = []string{"tenant.events"}
				factory, mods = siProbeStubRewriterFactory{}, []Module{storageIntegrityStub()}
			}
			bs, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Rewriter: factory, Modules: mods}, nil)
			if err != nil {
				t.Fatalf("buildServer: %v", err)
			}
			defer bs.teardown()
			p := rewritePluginOf(t, bs)
			if p.FailOpenOnUnavailable != tc.want {
				t.Fatalf("FailOpenOnUnavailable = %v, want %v", p.FailOpenOnUnavailable, tc.want)
			}
			if !p.RejectUndecodableQuery() {
				t.Fatal("the rewrite plugin must refuse undecodable Query packets")
			}
		})
	}
}

func TestBuildServer_ConfiguredSISurfaceRejectsUnawareInjectedFactory(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"tenant.events"}

	_, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Modules:      []Module{storageIntegrityStub()},
		Rewriter:     stubRewriterFactory{},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "storage-integrity contract V2") {
		t.Fatalf("err = %v, want unaware injected factory rejection", err)
	}
}

// TestBuildServer_ConfiguredSISurfaceRejectsV1OnlyFactory pins the "V1-only
// rewriter refuses startup" rule (spec 2026-09-24 §14 "Mixed rewriter
// versions") at the buildServer gate itself, not just in the rewriter
// package's own probe tests. A factory that implements
// rewriter.StorageIntegrityCapableFactory but reports the retired V1
// contract must be refused exactly like a factory unaware of the marker.
func TestBuildServer_ConfiguredSISurfaceRejectsV1OnlyFactory(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"tenant.events"}

	_, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Modules:      []Module{storageIntegrityStub()},
		Rewriter:     siV1OnlyStubRewriterFactory{},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "storage-integrity contract V2") {
		t.Fatalf("err = %v, want V1-only factory refused for lacking contract V2", err)
	}
}

func TestBuildServer_ConfiguredSISurfaceRejectsUnprobedCapableInjectedFactory(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"tenant.events"}

	bs, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Modules:      []Module{storageIntegrityStub()},
		Rewriter:     siCapableStubRewriterFactory{},
	}, nil)
	if bs != nil {
		defer bs.teardown()
	}
	if err == nil || !strings.Contains(err.Error(), "StorageIntegrityProbeFactory") {
		t.Fatalf("err = %v, want unprobed capable factory rejection", err)
	}
}

func TestBuildServer_RefusesStartupOnStorageIntegrityProbeMismatch(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"tenant.events"}

	_, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Modules:      []Module{storageIntegrityStub()},
		Rewriter: siProbeStubRewriterFactory{
			err: errors.New("storage-integrity engine probe (engine=native): unexpected build"),
		},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "storage-integrity engine probe") {
		t.Fatalf("err = %v, want the probe refusal", err)
	}

	deadlineObserved := false
	bs, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Modules:      []Module{storageIntegrityStub()},
		Rewriter:     siProbeStubRewriterFactory{deadlineObserved: &deadlineObserved},
	}, nil)
	if err != nil {
		t.Fatalf("a passing probe must start: %v", err)
	}
	if !deadlineObserved {
		t.Fatal("the startup gate must give injected probers a bounded context")
	}
	bs.teardown()
}

func TestBuildServer_ConfiguredSISurfaceRejectsTypedNilInjectedFactory(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"tenant.events"}
	// A typed-nil injection builds the configured rewriter instead; an empty
	// address makes that build fail fast.
	cfg.Rewriter.ServiceAddr = ""
	var typedNil *rewriter.SentioNetworkFactory

	_, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Modules:      []Module{storageIntegrityStub()},
		Rewriter:     typedNil,
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "storage_integrity.enabled requires an available SQL rewriter") {
		t.Fatalf("err = %v, want typed-nil factory rejection", err)
	}
}

func TestBuildServer_ConfiguredSISurfaceRequiresAvailableRewriter(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"tenant.events"}
	cfg.Shard = nil
	cfg.Upstream = ""

	_, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Modules:      []Module{storageIntegrityStub()},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "storage_integrity.enabled requires an available SQL rewriter") {
		t.Fatalf("err = %v", err)
	}
}

func TestDialRawPreservesConfiguredAddress(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("split listener address: %v", err)
	}
	configuredAddress := net.JoinHostPort("localhost", port)
	codec, err := dialRaw(context.Background(), configuredAddress, time.Second)
	if err != nil {
		t.Fatalf("dialRaw: %v", err)
	}
	clientConn, ok := codec.Conn().(net.Conn)
	if !ok {
		t.Fatalf("codec connection type = %T, want net.Conn", codec.Conn())
	}
	t.Cleanup(func() { _ = clientConn.Close() })

	serverConn, err := listener.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	t.Cleanup(func() { _ = serverConn.Close() })

	provider, ok := codec.Conn().(interface{ UpstreamAddress() string })
	if !ok {
		t.Fatalf("codec connection type = %T, want UpstreamAddress provider", codec.Conn())
	}
	if got := provider.UpstreamAddress(); got != configuredAddress {
		t.Fatalf("UpstreamAddress() = %q, want %q", got, configuredAddress)
	}
	if got := clientConn.RemoteAddr().String(); got == configuredAddress {
		t.Fatalf("RemoteAddr() unexpectedly retained configured hostname %q", got)
	}
}

func requireProxyServer(t *testing.T, listener serverListener) *proxy.Server {
	t.Helper()
	runner, ok := listener.Runner.(*proxyServerRunner)
	if !ok {
		t.Fatalf("listener %q runner type = %T, want *proxyServerRunner", listener.Label, listener.Runner)
	}
	return runner.server
}

func requireExternalChain(t *testing.T, bs *builtServer) *plugin.PluginChain {
	t.Helper()
	for i := range bs.listeners {
		if bs.listeners[i].Label != "external" {
			continue
		}
		server := requireProxyServer(t, bs.listeners[i])
		chain, ok := server.Hooks.(*plugin.PluginChain)
		if !ok {
			t.Fatalf("Server.Hooks is not *plugin.PluginChain: %T", server.Hooks)
		}
		return chain
	}
	t.Fatal("external listener missing")
	return nil
}

func TestBuildAgentClosesMaterializerOnBuildFailureAndTeardown(t *testing.T) {
	t.Run("build failure", func(t *testing.T) {
		cfg := minimalAgentConfig(t)
		cfg.Materialize.Enabled = true
		materializer := &recordingAgentMaterializer{}
		_, err := buildAgentWithMaterializerBuilder(Options{
			Config:       cfg,
			NetworkState: network.NewInMemoryNetworkState(),
			Modules:      []Module{&stubModule{name: "host", contributeErr: errors.New("contribute refused")}},
		}, nil, func(*config.Config) (rewriter.Materializer, error) {
			return materializer, nil
		})
		if err == nil || !strings.Contains(err.Error(), "contribute refused") {
			t.Fatalf("expected the module's refusal, got %v", err)
		}
		if materializer.closeCalls != 1 {
			t.Fatalf("materializer Close calls = %d, want 1 on build failure", materializer.closeCalls)
		}
	})

	t.Run("successful teardown", func(t *testing.T) {
		cfg := minimalAgentConfig(t)
		cfg.Materialize.Enabled = true
		materializer := &recordingAgentMaterializer{}
		bs, err := buildAgentWithMaterializerBuilder(Options{
			Config:       cfg,
			NetworkState: network.NewInMemoryNetworkState(),
		}, nil, func(*config.Config) (rewriter.Materializer, error) {
			return materializer, nil
		})
		if err != nil {
			t.Fatalf("buildAgentWithMaterializerBuilder: %v", err)
		}
		if materializer.closeCalls != 0 {
			t.Fatalf("materializer closed before teardown: %d", materializer.closeCalls)
		}
		bs.teardown()
		if materializer.closeCalls != 1 {
			t.Fatalf("materializer Close calls = %d, want 1 after teardown", materializer.closeCalls)
		}
	})
}

type recordingAgentMaterializer struct {
	closeCalls int
}

func (*recordingAgentMaterializer) Materialize(_ context.Context, sql string) (rewriter.MaterializeOutcome, error) {
	return rewriter.MaterializeOutcome{SQL: sql}, nil
}

func (m *recordingAgentMaterializer) Close() error {
	m.closeCalls++
	return nil
}

func TestBuildServer_TwoListenersWhenInternalListenSet(t *testing.T) {
	cfg := withoutRewriter(minimalServerCfg(t))
	cfg.Listen = "127.0.0.1:0"
	cfg.InternalListen = "127.0.0.1:0"

	bs, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
	}, nil)
	if err != nil {
		t.Fatalf("buildServer: %v", err)
	}
	defer bs.teardown()

	if got, want := len(bs.listeners), 2; got != want {
		t.Fatalf("listeners: got %d want %d", got, want)
	}

	var external, internal *serverListener
	for i := range bs.listeners {
		switch bs.listeners[i].Label {
		case "external":
			external = &bs.listeners[i]
		case "internal":
			internal = &bs.listeners[i]
		}
	}
	if external == nil || internal == nil {
		t.Fatalf("missing labelled listener: ext=%v int=%v", external, internal)
	}

	externalServer := requireProxyServer(t, *external)
	internalServer := requireProxyServer(t, *internal)
	if externalServer.PreflagSession != nil {
		t.Errorf("external listener must not preflag")
	}
	if internalServer.PreflagSession == nil {
		t.Fatalf("internal listener must preflag IsInternalPort")
	}
	var st chsession.SessionState
	internalServer.PreflagSession(&st)
	if !st.IsInternalPort {
		t.Errorf("internal preflag missed IsInternalPort")
	}
	// Trust comes only from a validated __peer__ login (housegate audit
	// F-b0baf16c3b): the listener must not pre-grant it.
	if st.IsPeerTrusted {
		t.Errorf("internal preflag must not set IsPeerTrusted")
	}
}

func TestBuildServer_OneListenerWhenInternalListenEmpty(t *testing.T) {
	cfg := withoutRewriter(minimalServerCfg(t))
	cfg.Listen = "127.0.0.1:0"
	cfg.InternalListen = ""

	bs, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
	}, nil)
	if err != nil {
		t.Fatalf("buildServer: %v", err)
	}
	defer bs.teardown()

	if got, want := len(bs.listeners), 1; got != want {
		t.Fatalf("listeners: got %d want %d", got, want)
	}
	if bs.listeners[0].Label != "external" {
		t.Errorf("single listener should be labeled external; got %q", bs.listeners[0].Label)
	}
}

// TestBuildServer_RouterOnly_NoShardNoUpstream proves Phase 5.1 + 5.2:
// a server config with neither Shard nor Upstream still produces a
// usable *builtServer. The rewriter is intentionally NOT wired (no
// CkhManagerConfigPath, no Upstream, no Shard) and the dialer falls
// through to the NetworkState peer-pick path the moment a session
// without a route target hits it.
func TestBuildServer_RouterOnly_NoShardNoUpstream(t *testing.T) {
	cfg := minimalRouterOnlyCfg(t)

	bs, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
	}, nil)
	if err != nil {
		t.Fatalf("buildServer router-only: %v", err)
	}
	defer bs.teardown()

	if got := len(bs.listeners); got != 1 {
		t.Fatalf("listeners: got %d want 1", got)
	}
	if bs.listeners[0].Label != "external" {
		t.Errorf("router-only listener label: got %q want external", bs.listeners[0].Label)
	}

	// The chain must NOT contain a rewrite plugin — router-only sessions
	// never see SQL the proxy rewrites locally.
	server := requireProxyServer(t, bs.listeners[0])
	chain, ok := server.Hooks.(*plugin.PluginChain)
	if !ok {
		t.Fatalf("Server.Hooks: %T", server.Hooks)
	}
	for _, p := range chain.HelloPlugins {
		if _, ok := p.(*rewrite.Plugin); ok {
			t.Error("router-only mode must not wire rewrite.Plugin (no rewriter factory)")
		}
	}
}

func TestBuildServer_ForwardPluginInsertedBeforeRewrite(t *testing.T) {
	cfg := minimalServerCfg(t)
	// Inject a stub rewriter factory so rewritePlug is unconditionally wired
	// into HelloPlugins. Without this, rwIdx stays -1 and the ordering
	// assertion is never exercised.
	bs, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Rewriter:     stubRewriterFactory{},
	}, nil)
	if err != nil {
		t.Fatalf("buildServer: %v", err)
	}
	defer bs.teardown()

	var external *serverListener
	for i := range bs.listeners {
		if bs.listeners[i].Label == "external" {
			external = &bs.listeners[i]
		}
	}
	if external == nil {
		t.Fatal("external listener missing")
	}

	server := requireProxyServer(t, *external)
	chain, ok := server.Hooks.(*plugin.PluginChain)
	if !ok {
		t.Fatalf("Server.Hooks is not *plugin.PluginChain: %T", server.Hooks)
	}

	var fwdIdx, rwIdx int = -1, -1
	for i, p := range chain.HelloPlugins {
		switch p.(type) {
		case *forward.Plugin:
			fwdIdx = i
		case *rewrite.Plugin:
			rwIdx = i
		}
	}
	if fwdIdx < 0 {
		t.Fatal("forward plugin not in HelloPlugins chain")
	}
	if rwIdx < 0 {
		t.Fatal("rewrite plugin not in HelloPlugins chain (stub rewriter was injected — this is a wiring bug)")
	}
	if fwdIdx >= rwIdx {
		t.Fatalf("forward plugin (idx=%d) must run before rewrite (idx=%d)", fwdIdx, rwIdx)
	}

	// Also verify QueryPlugins ordering: forward must precede rewrite.
	var qFwdIdx, qRwIdx int = -1, -1
	for i, p := range chain.QueryPlugins {
		switch p.(type) {
		case *forward.Plugin:
			qFwdIdx = i
		case *rewrite.Plugin:
			qRwIdx = i
		}
	}
	if qFwdIdx < 0 {
		t.Fatal("forward plugin not in QueryPlugins chain")
	}
	if qRwIdx < 0 {
		t.Fatal("rewrite plugin not in QueryPlugins chain (stub rewriter was injected — this is a wiring bug)")
	}
	if qFwdIdx >= qRwIdx {
		t.Fatalf("forward (qIdx=%d) must run before rewrite (qIdx=%d) in QueryPlugins", qFwdIdx, qRwIdx)
	}
}

// registryWithoutWriters hides InMemoryNetworkState's WriterAccess.
type registryWithoutWriters struct{ registry.Registry }

func TestBuildServer_TableRefGuardWiring(t *testing.T) {
	for _, si := range []bool{false, true} {
		cfg := minimalServerCfg(t)
		cfg.Rewriter.PhysicalDatabase = "phys"
		cfg.TableRefGuard.Mode = "observe"
		var factory rewriter.Factory = stubRewriterFactory{}
		var mods []Module
		if si {
			cfg.StorageIntegrity.Tables = []string{"tenant.events"}
			factory, mods = siProbeStubRewriterFactory{}, []Module{storageIntegrityStub()}
		}
		bs, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Rewriter: factory, Modules: mods}, nil)
		if err != nil {
			t.Fatalf("si=%v: buildServer: %v", si, err)
		}
		guardIndex, reservedIndex, forwardIndex, rewriteIndex := -1, -1, -1, -1
		var guard *tablerefguard.Plugin
		for i, candidate := range requireExternalChain(t, bs).QueryPlugins {
			switch typed := candidate.(type) {
			case *tablerefguard.Plugin:
				guard, guardIndex = typed, i
			case *slotPlugin:
				if typed.name == "sireserved" {
					reservedIndex = i
				}
			case *forward.Plugin:
				forwardIndex = i
			case *rewrite.Plugin:
				rewriteIndex = i
			}
		}
		bs.teardown()
		if guard == nil {
			t.Fatalf("si=%v: tablerefguard not wired", si)
		}
		if guardIndex >= forwardIndex || guardIndex >= rewriteIndex || (si && guardIndex <= reservedIndex) {
			t.Fatalf("si=%v: guard=%d sireserved=%d forward=%d rewrite=%d", si, guardIndex, reservedIndex, forwardIndex, rewriteIndex)
		}
		if guard.PhysicalDatabase != "phys" || guard.Mode != tablerefguard.ModeObserve || !reflect.DeepEqual(guard.ReservedDatabases, reservedns.Databases()) {
			t.Fatalf("si=%v: guard = %+v", si, guard)
		}
	}

	defaultMode := minimalServerCfg(t)
	bs, err := buildServer(Options{Config: defaultMode, NetworkState: network.NewInMemoryNetworkState(), Rewriter: stubRewriterFactory{}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, candidate := range requireExternalChain(t, bs).QueryPlugins {
		if g, ok := candidate.(*tablerefguard.Plugin); ok {
			found = true
			// The plugin treats the empty mode as enforce.
			if g.Mode != "" && g.Mode != tablerefguard.ModeEnforce {
				t.Fatalf("default mode = %q, want enforce", g.Mode)
			}
		}
	}
	bs.teardown()
	if !found {
		t.Fatal("default-mode server must wire the guard")
	}

	routerOnly, err := buildServer(Options{Config: minimalRouterOnlyCfg(t), NetworkState: network.NewInMemoryNetworkState()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer routerOnly.teardown()
	for _, candidate := range requireExternalChain(t, routerOnly).QueryPlugins {
		if _, ok := candidate.(*tablerefguard.Plugin); ok {
			t.Fatal("a router-only server has no rewriter and must not wire the guard")
		}
	}
}

// With rewriter.fail_open_on_unavailable no rewriter is built at startup, and
// the guard is then the only policy layer, so it must still be wired on every
// server that forwards to ClickHouse (shard, upstream or host-injected
// cluster) while a router-only server keeps none.
func TestBuildServer_TableRefGuardWiredWithoutARewriter(t *testing.T) {
	guardOf := func(t *testing.T, bs *builtServer) *tablerefguard.Plugin {
		t.Helper()
		for _, candidate := range requireExternalChain(t, bs).QueryPlugins {
			if g, ok := candidate.(*tablerefguard.Plugin); ok {
				return g
			}
		}
		return nil
	}

	cfg := withoutRewriter(minimalServerCfg(t))
	cfg.Rewriter.PhysicalDatabase = "phys"
	bs, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState()}, nil)
	if err != nil {
		t.Fatalf("upstream, fail-open: %v", err)
	}
	for _, candidate := range requireExternalChain(t, bs).QueryPlugins {
		if _, ok := candidate.(*rewrite.Plugin); ok {
			t.Fatal("test premise broken: a rewrite plugin was wired")
		}
	}
	if g := guardOf(t, bs); g == nil || g.PhysicalDatabase != "phys" {
		t.Fatalf("upstream server without a rewriter: guard = %+v", g)
	}
	bs.teardown()

	hostCluster := withoutRewriter(minimalRouterOnlyCfg(t))
	bs, err = buildServer(Options{Config: hostCluster, NetworkState: network.NewInMemoryNetworkState(), Cluster: &fakeCluster{}}, nil)
	if err != nil {
		t.Fatalf("host cluster, fail-open: %v", err)
	}
	if g := guardOf(t, bs); g == nil {
		t.Fatal("host-injected cluster without a rewriter: guard not wired")
	}
	bs.teardown()

	routerOnly := withoutRewriter(minimalRouterOnlyCfg(t))
	bs, err = buildServer(Options{Config: routerOnly, NetworkState: network.NewInMemoryNetworkState()}, nil)
	if err != nil {
		t.Fatalf("router-only: %v", err)
	}
	defer bs.teardown()
	if g := guardOf(t, bs); g != nil {
		t.Fatal("router-only server must not wire the guard")
	}
}

func TestBuildAgent_NeverWiresTableRefGuard(t *testing.T) {
	cfg := minimalAgentConfig(t)
	bs, err := buildAgent(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState()}, nil)
	if err != nil {
		t.Fatalf("buildAgent: %v", err)
	}
	defer bs.teardown()
	chain := requireProxyServer(t, bs.listeners[0]).Hooks.(*plugin.PluginChain)
	for _, candidate := range chain.QueryPlugins {
		if _, ok := candidate.(*tablerefguard.Plugin); ok {
			t.Fatal("agent mode must not wire the table-reference guard")
		}
	}
}

func TestNew_RejectsAnInvalidTableRefGuardMode(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.TableRefGuard.Mode = "audit"
	_, err := New(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Rewriter: stubRewriterFactory{}})
	if err == nil || !strings.Contains(err.Error(), `tableref_guard.mode "audit" is invalid`) {
		t.Fatalf("New err = %v", err)
	}
}

func TestTableRefGuardPhysicalDatabaseWarning(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.Rewriter.PhysicalDatabase = ""
	if got := tableRefGuardPhysicalDatabaseWarning(cfg); !strings.Contains(got, "G2") || !strings.Contains(got, "rewriter.physical_database") {
		t.Fatalf("warning = %q", got)
	}
	cfg.Rewriter.PhysicalDatabase = "phys"
	if got := tableRefGuardPhysicalDatabaseWarning(cfg); got != "" {
		t.Fatalf("warning with a physical database = %q", got)
	}
}

func querySettingsIndex(t *testing.T, chain *plugin.PluginChain) int {
	t.Helper()
	index := -1
	for i, candidate := range chain.QueryPlugins {
		if _, ok := candidate.(*querysettings.Plugin); ok {
			if index >= 0 {
				t.Fatalf("querysettings wired twice (%d, %d)", index, i)
			}
			index = i
		}
	}
	return index
}

// Spec 2026-09-26 §9.7: the Query-packet settings check runs after auth (which
// sets the maintenance / operator flags it reads) and before forward and
// rewrite, with or without storage integrity.
func TestBuildServer_QuerySettingsWiring(t *testing.T) {
	for _, si := range []bool{false, true} {
		cfg := minimalServerCfg(t)
		var factory rewriter.Factory = stubRewriterFactory{}
		var mods []Module
		if si {
			cfg.StorageIntegrity.Tables = []string{"tenant.events"}
			factory, mods = siProbeStubRewriterFactory{}, []Module{storageIntegrityStub()}
		}
		bs, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Rewriter: factory, Modules: mods}, nil)
		if err != nil {
			t.Fatalf("si=%v: buildServer: %v", si, err)
		}
		chain := requireExternalChain(t, bs)
		authIndex, forwardIndex, rewriteIndex := -1, -1, -1
		for i, candidate := range chain.QueryPlugins {
			switch candidate.(type) {
			case *authplugin.Plugin:
				authIndex = i
			case *forward.Plugin:
				forwardIndex = i
			case *rewrite.Plugin:
				rewriteIndex = i
			}
		}
		settingsIndex := querySettingsIndex(t, chain)
		bs.teardown()
		if authIndex < 0 || settingsIndex < 0 || settingsIndex <= authIndex || settingsIndex >= forwardIndex || settingsIndex >= rewriteIndex {
			t.Fatalf("si=%v: auth=%d querysettings=%d forward=%d rewrite=%d", si, authIndex, settingsIndex, forwardIndex, rewriteIndex)
		}
	}
}

// Like the table-reference guard, the check is wired on every server that
// forwards to ClickHouse, also when rewriter.fail_open_on_unavailable left it
// without a rewriter; a router-only server and an agent never wire it.
func TestBuildServer_QuerySettingsWiredWithoutARewriter(t *testing.T) {
	bs, err := buildServer(Options{Config: withoutRewriter(minimalServerCfg(t)), NetworkState: network.NewInMemoryNetworkState()}, nil)
	if err != nil {
		t.Fatalf("upstream, fail-open: %v", err)
	}
	if querySettingsIndex(t, requireExternalChain(t, bs)) < 0 {
		t.Fatal("upstream server without a rewriter: querysettings not wired")
	}
	bs.teardown()

	routerOnly, err := buildServer(Options{Config: withoutRewriter(minimalRouterOnlyCfg(t)), NetworkState: network.NewInMemoryNetworkState()}, nil)
	if err != nil {
		t.Fatalf("router-only: %v", err)
	}
	defer routerOnly.teardown()
	if querySettingsIndex(t, requireExternalChain(t, routerOnly)) >= 0 {
		t.Fatal("router-only server must not wire querysettings")
	}

	agentBS, err := buildAgent(Options{Config: minimalAgentConfig(t), NetworkState: network.NewInMemoryNetworkState()}, nil)
	if err != nil {
		t.Fatalf("buildAgent: %v", err)
	}
	defer agentBS.teardown()
	if querySettingsIndex(t, requireProxyServer(t, agentBS.listeners[0]).Hooks.(*plugin.PluginChain)) >= 0 {
		t.Fatal("agent mode must not wire querysettings")
	}
}

func TestBuildServer_TableReferenceProbeRunsForEveryRewriter(t *testing.T) {
	t.Run("an unprobed factory is refused without storage integrity", func(t *testing.T) {
		_, err := buildServer(Options{Config: minimalServerCfg(t), NetworkState: network.NewInMemoryNetworkState(), Rewriter: unprobedRewriterFactory{}}, nil)
		if err == nil || !strings.Contains(err.Error(), "TableReferenceProbeFactory") {
			t.Fatalf("err = %v", err)
		}
	})
	for _, si := range []bool{false, true} {
		t.Run(fmt.Sprintf("a failing probe refuses startup (si=%v)", si), func(t *testing.T) {
			cfg := minimalServerCfg(t)
			var mods []Module
			if si {
				cfg.StorageIntegrity.Tables = []string{"tenant.events"}
				mods = []Module{storageIntegrityStub()}
			}
			_, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Modules: mods,
				Rewriter: policyProbeStubRewriterFactory{policyErr: errors.New("rewriter table-reference probe (engine=grpc probe=x): code=Success")}}, nil)
			if err == nil || !strings.Contains(err.Error(), "rewriter table-reference probe") {
				t.Fatalf("err = %v", err)
			}
		})
	}
	t.Run("a passing probe runs once with a bounded context", func(t *testing.T) {
		calls, deadline := 0, false
		bs, err := buildServer(Options{Config: minimalServerCfg(t), NetworkState: network.NewInMemoryNetworkState(),
			Rewriter: policyProbeStubRewriterFactory{calls: &calls, deadlineObserved: &deadline}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		bs.teardown()
		if calls != 1 || !deadline {
			t.Fatalf("calls = %d, deadline = %v", calls, deadline)
		}
	})
}

func TestBuildServer_WriterPredicateRequiresWriterAccess(t *testing.T) {
	cfg := withoutRewriter(minimalServerCfg(t))
	cfg.Auth.Enabled = true
	_, err := buildServer(Options{Config: cfg, NetworkState: registryWithoutWriters{Registry: network.NewInMemoryNetworkState()}}, nil)
	if err == nil || !strings.Contains(err.Error(), "auth.writer_predicate: bitmap") {
		t.Fatalf("buildServer err = %v, want the writer-predicate startup refusal naming the escape hatch", err)
	}
	cfg.Auth.WriterPredicate = "bitmap"
	bs, err := buildServer(Options{Config: cfg, NetworkState: registryWithoutWriters{Registry: network.NewInMemoryNetworkState()}}, nil)
	if err != nil {
		t.Fatalf("bitmap escape hatch must start without WriterAccess: %v", err)
	}
	bs.teardown()
}
