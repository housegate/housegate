package housegate

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/lthash"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/plugins/agent"
	authplugin "github.com/housegate/housegate/pkg/plugins/auth"
	"github.com/housegate/housegate/pkg/plugins/forward"
	"github.com/housegate/housegate/pkg/plugins/querysettings"
	"github.com/housegate/housegate/pkg/plugins/rewrite"
	"github.com/housegate/housegate/pkg/plugins/sessionstate"
	"github.com/housegate/housegate/pkg/plugins/sipeerguard"
	"github.com/housegate/housegate/pkg/plugins/sireserved"
	"github.com/housegate/housegate/pkg/plugins/sistatement"
	"github.com/housegate/housegate/pkg/plugins/storageintegrity"
	"github.com/housegate/housegate/pkg/plugins/tablerefguard"
	"github.com/housegate/housegate/pkg/proxy"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/replay"
	"github.com/housegate/housegate/pkg/replay/payloadexec"
	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/siauth"
	"github.com/housegate/housegate/pkg/sitable"
	"github.com/housegate/housegate/pkg/sqlmeta"
	sicore "github.com/housegate/housegate/pkg/storageintegrity"
	rewriterpb "github.com/housegate/rewriter-proto/gen/pb"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"google.golang.org/grpc"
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

type buildFakeReadState struct{}

func (buildFakeReadState) PromotedUnsafeParts(string) ([]string, error) { return nil, nil }

// buildRecordingReadState records the table ids it is asked for.
type buildRecordingReadState struct{ calls []string }

func (r *buildRecordingReadState) PromotedUnsafeParts(tableID string) ([]string, error) {
	r.calls = append(r.calls, tableID)
	return nil, nil
}

func TestStorageIntegrityRewriterOptions_CarriesTheTableState(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"tenant.events", "db1.t"}
	cfg.StorageIntegrity.Read.DefaultMode = "unsafe_latest"
	cfg.StorageIntegrity.Ingress.Enabled = false
	rs := &buildRecordingReadState{}
	state := sitable.NewStatic(cfg.StorageIntegrity.Tables, nil, "")

	got := storageIntegrityRewriterOptions(cfg, rs, state)
	if !got.Enabled || got.Args == nil {
		t.Fatalf("opts = %+v, want enabled with an args source", got)
	}
	if got.DefaultReadMode != rewriter.ReadModeUnsafeLatest || got.InsertLaneEnabled {
		t.Fatalf("opts = %+v", got)
	}
	// The source reads the given state and the given read-state port.
	pass, err := got.Args.Begin(context.Background(), "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	block, err := pass.First(got.DefaultReadMode)
	if err != nil {
		t.Fatal(err)
	}
	if tables := block.GetTables(); len(tables) != 2 || tables["tenant.events"] == nil || tables["db1.t"] == nil {
		t.Fatalf("block tables = %v, want the two tables of the given state", tables)
	}
	if _, err := pass.Second(got.DefaultReadMode, []string{"db1.t"}); err != nil || len(rs.calls) != 1 || rs.calls[0] != "db1.t" {
		t.Fatalf("read-state port calls = %v, err = %v; want the given port asked for db1.t", rs.calls, err)
	}
	disabled := storageIntegrityRewriterOptions(cfg, rs, nil)
	if disabled.Enabled {
		t.Fatal("no table state means storage integrity is disabled")
	}
	pass, err = disabled.Args.Begin(context.Background(), "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	if block, err := pass.First(rewriter.ReadModeSafe); block != nil || err != nil {
		t.Fatalf("disabled block = %v, %v; want none", block, err)
	}

	cfg.StorageIntegrity.Ingress.Enabled = true
	if !storageIntegrityRewriterOptions(cfg, nil, state).InsertLaneEnabled {
		t.Fatal("ingress enabled must enable the insert lane")
	}
}

func TestStorageIntegrityInternalListenWarning(t *testing.T) {
	cfg := minimalServerCfg(t)
	if got := storageIntegrityInternalListenWarning(cfg); got != "" {
		t.Fatalf("no SI tables, no internal port: got %q, want no warning", got)
	}

	cfg.StorageIntegrity.Tables = []string{"tenant.events"}
	if got := storageIntegrityInternalListenWarning(cfg); got != "" {
		t.Fatalf("SI tables without an internal port: got %q, want no warning", got)
	}

	cfg.InternalListen = "0.0.0.0:9001"
	got := storageIntegrityInternalListenWarning(cfg)
	// Spec 2026-10-14 §14 and Plan S3-C4 K48: the peer rules refuse every
	// literal mention of a reserved name and every object-carrier callable
	// with a computed argument; they stay a lexical guard, so the network
	// control stays.
	for _, want := range []string{
		"peer-trusted", "internal_listen",
		"the reserved-name guard refuses any mention of the hg_safe / hg_unsafe / hg_promote / hg_member_unsafe / hg_replica / hg_rstage / hg_xfer databases and of _hg_row_id",
		"every object-carrier table function called with a computed argument", "lexical guard", "trusted peer subnets",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("warning = %q, want %q", got, want)
		}
	}
	if strings.Contains(got, "can address the") {
		t.Fatalf("warning = %q still claims peers can address the reserved namespaces directly", got)
	}

	cfg.InternalListen = ""
	cfg.Auth.PlatformOperatorAddresses = []string{"0x1", "0x2"}
	got = storageIntegrityInternalListenWarning(cfg)
	for _, want := range []string{"2 platform-operator", "ordinary columns", "string literals", "Identifier placeholders", "backslash-bearing", "object-carrier", "regardless of arguments", "direct ClickHouse"} {
		if !strings.Contains(got, want) {
			t.Fatalf("operator warning = %q, want %q from the conservative false-positive boundary", got, want)
		}
	}
}

func TestBuildServer_StorageIntegrityReservedGuardWiring(t *testing.T) {
	withoutSI := minimalServerCfg(t)
	plain, err := buildServer(Options{
		Config:       withoutSI,
		NetworkState: network.NewInMemoryNetworkState(),
		Rewriter:     stubRewriterFactory{},
	}, nil)
	if err != nil {
		t.Fatalf("build without SI: %v", err)
	}
	for _, candidate := range requireExternalChain(t, plain).QueryPlugins {
		if _, ok := candidate.(*sireserved.Plugin); ok {
			t.Fatal("reserved-name guard must not be wired without SI tables")
		}
	}
	plain.teardown()

	withSI := minimalServerCfg(t)
	withSI.StorageIntegrity.Tables = []string{"tenant.events"}
	guarded, err := buildServer(Options{
		Config:       withSI,
		NetworkState: network.NewInMemoryNetworkState(),
		Rewriter:     siProbeStubRewriterFactory{},
	}, nil)
	if err != nil {
		t.Fatalf("build with SI: %v", err)
	}
	defer guarded.teardown()

	guardIndex, forwardIndex := -1, -1
	var guard *sireserved.Plugin
	for i, candidate := range requireExternalChain(t, guarded).QueryPlugins {
		switch typed := candidate.(type) {
		case *sireserved.Plugin:
			guard = typed
			guardIndex = i
		case *forward.Plugin:
			forwardIndex = i
		}
	}
	if guard == nil {
		t.Fatal("configured SI surface did not wire the reserved-name guard")
	}
	if guardIndex >= forwardIndex || forwardIndex < 0 {
		t.Fatalf("guard index=%d forward index=%d, want guard before forward", guardIndex, forwardIndex)
	}
	if !reflect.DeepEqual(guard.ReservedDatabases, sitable.ReservedDatabases()) ||
		guard.ReservedRowIDColumn != rewriter.DefaultReservedRowIDColumn {
		t.Fatalf("guard config = %+v", guard)
	}
}

func TestBuildServer_UnsafeLatestDefaultRequiresReadState(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"tenant.events"}
	cfg.StorageIntegrity.Read.DefaultMode = "unsafe_latest"

	_, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Rewriter:     stubRewriterFactory{},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "storage_integrity.read.default_mode unsafe_latest requires Options.StorageIntegrityReadState") {
		t.Fatalf("err = %v", err)
	}

	bs, err := buildServer(Options{
		Config:                    cfg,
		NetworkState:              network.NewInMemoryNetworkState(),
		Rewriter:                  siProbeStubRewriterFactory{},
		StorageIntegrityReadState: &buildFakeReadState{},
	}, nil)
	if err != nil {
		t.Fatalf("with a port wired: %v", err)
	}
	defer bs.teardown()

	var rewritePlugin *rewrite.Plugin
	for _, candidate := range requireExternalChain(t, bs).QueryPlugins {
		if p, ok := candidate.(*rewrite.Plugin); ok {
			rewritePlugin = p
			break
		}
	}
	if rewritePlugin == nil {
		t.Fatal("configured SI surface did not wire rewrite plugin")
	}
	if rewritePlugin.FailOpenOnUnavailable || !rewritePlugin.RejectUndecodableQuery() || rewritePlugin.RequiredStorageIntegrityContractVersion != rewriter.StorageIntegrityContractV2 || rewritePlugin.Extension == nil {
		t.Fatalf("SI rewrite plugin safety fields = fail_open_on_unavailable:%v contract:%s",
			rewritePlugin.FailOpenOnUnavailable, rewritePlugin.RequiredStorageIntegrityContractVersion)
	}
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
			if tc.si {
				cfg.StorageIntegrity.Tables = []string{"tenant.events"}
				factory = siProbeStubRewriterFactory{}
			}
			bs, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Rewriter: factory}, nil)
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

func TestBuildServer_UnsafeLatestDefaultRejectsTypedNilReadState(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"tenant.events"}
	cfg.StorageIntegrity.Read.DefaultMode = "unsafe_latest"
	var typedNil *buildFakeReadState

	bs, err := buildServer(Options{
		Config:                    cfg,
		NetworkState:              network.NewInMemoryNetworkState(),
		Rewriter:                  siCapableStubRewriterFactory{},
		StorageIntegrityReadState: typedNil,
	}, nil)
	if bs != nil {
		defer bs.teardown()
	}
	if err == nil || !strings.Contains(err.Error(), "storage_integrity.read.default_mode unsafe_latest requires Options.StorageIntegrityReadState") {
		t.Fatalf("err = %v, want typed-nil read-state rejection", err)
	}
}

func TestBuildServer_ConfiguredSISurfaceRejectsUnawareInjectedFactory(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"tenant.events"}

	_, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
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

func agentSICfg(t *testing.T) *config.Config {
	t.Helper()
	cfg := config.Default()
	cfg.Listen = "127.0.0.1:0"
	cfg.MetricsListen = ""
	cfg.Agent.Mode = true
	cfg.Agent.PrivateKeyHex = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	cfg.Agent.Upstream = "127.0.0.1:9000"
	cfg.StorageIntegrity.Agent.Enabled = true
	cfg.StorageIntegrity.Agent.NetworkID = "testnet-v2"
	cfg.StorageIntegrity.Agent.StateDir = t.TempDir()
	cfg.StorageIntegrity.Agent.RequireNetworkState = false
	return &cfg
}

func TestBuildAgent_StorageIntegrityAgentWiresPluginChain(t *testing.T) {
	cfg := agentSICfg(t)
	bs, err := buildAgent(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState()}, nil)
	if err != nil {
		t.Fatalf("buildAgent: %v", err)
	}
	defer bs.teardown()
	srv := requireProxyServer(t, bs.listeners[0])
	chain, ok := srv.Hooks.(*plugin.PluginChain)
	if !ok {
		t.Fatalf("Hooks type %T", srv.Hooks)
	}

	// sistatement runs after materialization and before the agent signer. The
	// same signer instance must refresh SQL_x_auth_token after deferred input.
	var (
		siPlug    *sistatement.Plugin
		agentPlug *agent.Plugin
		siIdx     = -1
		signerIdx = -1
	)
	for i, candidate := range chain.QueryPlugins {
		switch p := candidate.(type) {
		case *sistatement.Plugin:
			siPlug, siIdx = p, i
		case *agent.Plugin:
			agentPlug, signerIdx = p, i
		}
	}
	if siPlug == nil || agentPlug == nil || siIdx > signerIdx {
		t.Fatalf("query plugin order sistatement=%d signer=%d", siIdx, signerIdx)
	}
	if len(chain.HelloPlugins) != 1 {
		t.Fatalf("agent SI hello plugins = %d, want sessionstate only", len(chain.HelloPlugins))
	}
	if _, ok := chain.HelloPlugins[0].(*sessionstate.Plugin); !ok {
		t.Fatalf("agent SI hello plugin type = %T, want *sessionstate.Plugin", chain.HelloPlugins[0])
	}
	if len(chain.StrictDataPlugins) != 1 || chain.StrictDataPlugins[0] != siPlug {
		t.Fatalf("strict-data plugins = %#v, want sistatement instance", chain.StrictDataPlugins)
	}
	if len(chain.QueryInputCompleteStrictPlugins) != 2 ||
		chain.QueryInputCompleteStrictPlugins[0] != siPlug ||
		chain.QueryInputCompleteStrictPlugins[1] != agentPlug {
		t.Fatalf("input-complete-strict plugins = %#v, want [sistatement agent] instances", chain.QueryInputCompleteStrictPlugins)
	}
	if len(chain.QueryAbortPlugins) != 1 || chain.QueryAbortPlugins[0] != siPlug {
		t.Fatalf("abort plugins = %#v, want sistatement instance", chain.QueryAbortPlugins)
	}
	if len(chain.QuerySuccessPlugins) != 1 || chain.QuerySuccessPlugins[0] != siPlug {
		t.Fatalf("success plugins = %#v, want sistatement instance", chain.QuerySuccessPlugins)
	}
	if len(chain.QueryCompletePlugins) != 1 || chain.QueryCompletePlugins[0] != siPlug {
		t.Fatalf("complete plugins = %#v, want sistatement instance", chain.QueryCompletePlugins)
	}
	if len(chain.ClosePlugins) != 1 || chain.ClosePlugins[0] != siPlug {
		t.Fatalf("close plugins = %#v, want sistatement instance", chain.ClosePlugins)
	}
	// sistatement recycles a seq the server proved unspent (spec 2026-10-09
	// D16 (b)); metrics keeps observing the same Exceptions.
	if len(chain.ExceptionPlugins) != 2 || chain.ExceptionPlugins[0] != siPlug {
		t.Fatalf("exception plugins = %#v, want [sistatement metrics]", chain.ExceptionPlugins)
	}
}

func TestBuildAgent_StorageIntegrityAgentRequiresTableSchemas(t *testing.T) {
	cfg := agentSICfg(t)
	withoutSchemas := registryWithoutSchemas{network.NewInMemoryNetworkState()}
	_, err := buildAgent(Options{Config: cfg, NetworkState: withoutSchemas}, nil)
	if err == nil || !strings.Contains(err.Error(), "TableSchemas") {
		t.Fatalf("expected TableSchemas requirement error, got %v", err)
	}

	bs, err := buildAgent(Options{
		Config:                       cfg,
		NetworkState:                 withoutSchemas,
		StorageIntegrityTableSchemas: network.NewInMemoryNetworkState(),
	}, nil)
	if err != nil {
		t.Fatalf("explicit TableSchemas override: %v", err)
	}
	bs.teardown()
}

func TestBuildAgent_StorageIntegrityAgentPinnedUpstreamUsesExplicitTableSchemasWithoutNetworkState(t *testing.T) {
	cfg := agentSICfg(t)
	bs, err := buildAgent(Options{
		Config:                       cfg,
		StorageIntegrityTableSchemas: network.NewInMemoryNetworkState(),
	}, nil)
	if err != nil {
		t.Fatalf("pinned upstream with explicit TableSchemas: %v", err)
	}
	bs.teardown()
}

func TestBuildAgentClosesMaterializerOnBuildFailureAndTeardown(t *testing.T) {
	t.Run("build failure", func(t *testing.T) {
		cfg := agentSICfg(t)
		cfg.Materialize.Enabled = true
		materializer := &recordingAgentMaterializer{}
		_, err := buildAgentWithMaterializerBuilder(Options{
			Config:       cfg,
			NetworkState: registryWithoutSchemas{network.NewInMemoryNetworkState()},
		}, nil, func(*config.Config) (rewriter.Materializer, error) {
			return materializer, nil
		})
		if err == nil || !strings.Contains(err.Error(), "TableSchemas") {
			t.Fatalf("expected TableSchemas build failure, got %v", err)
		}
		if materializer.closeCalls != 1 {
			t.Fatalf("materializer Close calls = %d, want 1 on build failure", materializer.closeCalls)
		}
	})

	t.Run("successful teardown", func(t *testing.T) {
		cfg := agentSICfg(t)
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

// registryWithoutSchemas preserves routing/permission Registry methods while
// deliberately hiding the embedded state's TableSchemas method signatures.
type registryWithoutSchemas struct{ *network.InMemoryNetworkState }

func (registryWithoutSchemas) TableSchema(string, string, uint32) {}
func (registryWithoutSchemas) LatestTableSchema(string, string)   {}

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

func TestBuildServer_StorageIntegrityIngressEnabledWiresRuntimeHooks(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	cfg.StorageIntegrity.Ingress.Enabled = true
	cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"
	cfg.StorageIntegrity.Ingress.AllowedAddresses = []string{signer.Address()}
	cfg.StorageIntegrity.Ingress.MaxTokenAge.Duration = time.Minute
	cfg.StorageIntegrity.Ingress.RequestTimeout.Duration = 50 * time.Millisecond
	cfg.StorageIntegrity.Ingress.MaxPayloadBytes = 7
	consumer := &recordingAdmissionConsumer{}
	ns := buildTestStorageIntegrityNetworkState()

	bs, err := buildServer(Options{
		Config:                            cfg,
		NetworkState:                      ns,
		StorageIntegrityAdmissionConsumer: consumer,
	}, nil)
	if err != nil {
		t.Fatalf("buildServer: %v", err)
	}
	defer bs.teardown()

	chain := requireExternalChain(t, bs)
	ingress := requireStorageIntegrityQueryPlugin(t, chain)
	requireStorageIntegrityStrictDataPlugin(t, chain, ingress)
	requireStorageIntegrityInputCompleteStrictPlugin(t, chain, ingress)
	requireStorageIntegrityInputCompletePlugin(t, chain, ingress)
	requireStorageIntegrityAbortPlugin(t, chain, ingress)
	requireStorageIntegrityClosePlugin(t, chain, ingress)

	qctx := signedStorageIntegrityQuery(t, signer)
	if !chain.RejectUndecodableQuery(qctx.Session) {
		t.Fatal("enabled storage-integrity ingress did not require strict query decoding")
	}
	if err := chain.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}
	if !qctx.SuppressUpstreamExecution {
		t.Fatal("storage-integrity ingress must suppress ordinary upstream payload rows when admission consumer is wired")
	}
	limit, enforce := chain.ClientDataReadLimit(qctx)
	if !enforce || limit != cfg.StorageIntegrity.Ingress.MaxPayloadBytes {
		t.Fatalf("ClientDataReadLimit = %d/%v, want %d/true", limit, enforce, cfg.StorageIntegrity.Ingress.MaxPayloadBytes)
	}
	if err := chain.OnClientDataStrict(context.Background(), qctx, []byte{byte(chproto.ClientDataCode), 1}); err != nil {
		t.Fatalf("OnClientDataStrict: %v", err)
	}
	// The consumer is driven at the strict end-of-input boundary. Because
	// OnQuery set SuppressUpstreamExecution, success lets Relay forward only
	// the terminating empty block, not the captured payload rows.
	if err := chain.OnQueryInputCompleteStrict(context.Background(), qctx); err != nil {
		t.Fatalf("OnQueryInputCompleteStrict: %v", err)
	}
	chain.OnQueryInputComplete(context.Background(), qctx)
	admission := consumer.requireOne(t)
	if admission.TableID != "tenant.events" || admission.Signer != signer.Address() {
		t.Fatalf("admission table/signer = %s/%s, want tenant.events/%s", admission.TableID, admission.Signer, signer.Address())
	}

	next := signedStorageIntegrityQuery(t, signer)
	next.Session = qctx.Session
	next.Query.ID = buildTestStatementID(signer, 2)
	if err := chain.OnQuery(context.Background(), next); err != nil {
		t.Fatalf("second storage write blocked after consumer consumed admission: %v", err)
	}
}

func TestBuildServer_StorageIntegrityIngressAdmitsTheCoLocatedDriver(t *testing.T) {
	// The agent sidecar in front of a co-located indexer runs with
	// -agent-driver, so every query it signs carries SQL_sentio_driver. That
	// traffic is what the ingress exists to admit: the driver writes the
	// logical table names the rewriter translates. An ingress validator built
	// without the indexer address refuses the marker outright and the signed
	// INSERT never reaches the lane.
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	cfg.StorageIntegrity.Ingress.Enabled = true
	cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"
	cfg.StorageIntegrity.Ingress.AllowedAddresses = []string{signer.Address()}
	cfg.StorageIntegrity.Ingress.MaxTokenAge.Duration = time.Minute
	cfg.StorageIntegrity.Ingress.RequestTimeout.Duration = 50 * time.Millisecond
	cfg.StorageIntegrity.Ingress.MaxPayloadBytes = 7

	bs, err := buildServer(Options{
		Config:                            cfg,
		NetworkState:                      buildTestStorageIntegrityNetworkState(),
		StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
		Signer:                            signer,
	}, nil)
	if err != nil {
		t.Fatalf("buildServer: %v", err)
	}
	defer bs.teardown()

	chain := requireExternalChain(t, bs)
	qctx := signedStorageIntegrityQuery(t, signer)
	qctx.Query.Settings = append(qctx.Query.Settings, chproto.Setting{
		Key: auth.DriverSettingKey, Value: "1", Custom: true,
	})
	if err := chain.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("ingress refused the co-located indexer's driver traffic: %v", err)
	}
}

func TestBuildServer_StorageIntegrityIngressRefusesTheDriverMarkerFromAnotherSigner(t *testing.T) {
	// The marker stays a claim only the co-located indexer may make. Being on
	// the ingress allow-list is not enough: that list carries every signer the
	// lane accepts statements from, while the driver bypass is tied to one
	// host-attested identity.
	indexer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	other, err := auth.NewRelaySigner("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	cfg.StorageIntegrity.Ingress.Enabled = true
	cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"
	cfg.StorageIntegrity.Ingress.AllowedAddresses = []string{indexer.Address(), other.Address()}
	cfg.StorageIntegrity.Ingress.MaxTokenAge.Duration = time.Minute
	cfg.StorageIntegrity.Ingress.RequestTimeout.Duration = 50 * time.Millisecond
	cfg.StorageIntegrity.Ingress.MaxPayloadBytes = 7

	bs, err := buildServer(Options{
		Config:                            cfg,
		NetworkState:                      buildTestStorageIntegrityNetworkState(),
		StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
		Signer:                            indexer,
	}, nil)
	if err != nil {
		t.Fatalf("buildServer: %v", err)
	}
	defer bs.teardown()

	chain := requireExternalChain(t, bs)
	qctx := signedStorageIntegrityQuery(t, other)
	qctx.Query.Settings = append(qctx.Query.Settings, chproto.Setting{
		Key: auth.DriverSettingKey, Value: "1", Custom: true,
	})
	err = chain.OnQuery(context.Background(), qctx)
	if err == nil {
		t.Fatal("ingress admitted a driver marker from a signer that is not the co-located indexer")
	}
	if !strings.Contains(err.Error(), "reserved for the co-located indexer") {
		t.Fatalf("rejection did not name the rule: %v", err)
	}
}

func TestBuildServer_StorageIntegrityIngressRequiresAdmissionConsumer(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	cfg.StorageIntegrity.Ingress.Enabled = true
	cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"
	cfg.StorageIntegrity.Ingress.AllowedAddresses = []string{signer.Address()}

	_, err = buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "storage_integrity.ingress admission consumer is required") {
		t.Fatalf("buildServer err = %v, want missing admission consumer rejection", err)
	}
}

func TestBuildServer_StorageIntegrityIngressRequiresTableSchemas(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	cfg.StorageIntegrity.Ingress.Enabled = true
	cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"
	cfg.StorageIntegrity.Ingress.AllowedAddresses = []string{signer.Address()}
	cfg.StorageIntegrity.Ingress.MaxTokenAge.Duration = time.Minute
	cfg.StorageIntegrity.Ingress.RequestTimeout.Duration = time.Second
	cfg.StorageIntegrity.Ingress.MaxPayloadBytes = 1 << 20

	_, err = buildServer(Options{
		Config:                            cfg,
		NetworkState:                      registryWithoutSchemas{network.NewInMemoryNetworkState()},
		StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "TableSchemas") {
		t.Fatalf("expected TableSchemas requirement, got %v", err)
	}

	bs, err := buildServer(Options{
		Config:                            cfg,
		NetworkState:                      network.NewInMemoryNetworkState(),
		StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
	}, nil)
	if err != nil {
		t.Fatalf("buildServer with in-memory TableSchemas: %v", err)
	}
	bs.teardown()
}

func TestBuildStorageIntegrityRuntimeRequiresPorts(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)

	_, _, err = buildStaticRuntimeConsumer(cfg.StorageIntegrity.Runtime, cfg.StorageIntegrity.Tables, StorageIntegrityRuntimeOptions{})
	if err == nil {
		t.Fatal("runtime assembly succeeded without storage-integrity runtime ports")
	}
	for _, want := range []string{
		"storage_integrity.runtime.statement_submitter is required",
		"storage_integrity.runtime.source_preparer is required",
		"storage_integrity.runtime.status_querier is required",
		"storage_integrity.runtime.payload_writer is required",
		"storage_integrity.runtime.merge_guard or merge_conn is required",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("runtime assembly err = %v, missing %q", err, want)
		}
	}
}

func TestBuildStorageIntegrityRuntimeBackpressureRequiresConnAndUsesValidatedSchemas(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	cfg.StorageIntegrity.Runtime.Backpressure.Enabled = true
	base := StorageIntegrityRuntimeOptions{
		StatementSubmitter: &rootRecordingSubmitter{}, SourcePreparer: &rootRecordingPreparer{},
		StatusQuerier: rootRecordingStatusQuerier{}, PayloadWriter: &rootRecordingPayloadWriter{},
		MergeGuard:   &recordingBuildMergeGuard{},
		TableSchemas: bpSchemas(),
	}
	if _, _, err := buildStaticRuntimeConsumer(cfg.StorageIntegrity.Runtime, cfg.StorageIntegrity.Tables, base); err == nil || !strings.Contains(err.Error(), "backpressure") {
		t.Fatalf("enabled backpressure without merge_conn must fail: %v", err)
	}
	withPorts := base
	withPorts.MergeConn = &recordingBuildMergeConn{}
	ingress, _, err := buildStaticRuntimeConsumer(cfg.StorageIntegrity.Runtime, cfg.StorageIntegrity.Tables, withPorts)
	if err != nil {
		t.Fatalf("buildStorageIntegrityRuntimeConsumer: %v", err)
	}
	if ingress.pressure == nil || ingress.pressureRunner == nil {
		t.Fatal("runtime must construct the parts-pressure guard and its supervisor")
	}
}

func TestBuildStorageIntegrityRuntimeInjectedPressureRequiresLifecycle(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	cfg.StorageIntegrity.Runtime.Backpressure.Enabled = true
	_, _, err = buildStaticRuntimeConsumer(cfg.StorageIntegrity.Runtime, cfg.StorageIntegrity.Tables, StorageIntegrityRuntimeOptions{
		StatementSubmitter: &rootRecordingSubmitter{},
		SourcePreparer:     &rootRecordingPreparer{},
		StatusQuerier:      rootRecordingStatusQuerier{},
		PayloadWriter:      &rootRecordingPayloadWriter{},
		MergeGuard:         &recordingBuildMergeGuard{},
		TableSchemas:       bpSchemas(),
		PartsPressure:      &fakePartsPressure{},
	})
	if err == nil || !strings.Contains(err.Error(), "parts pressure lifecycle") {
		t.Fatalf("injected pressure without lifecycle err = %v", err)
	}
}

func TestBuildStorageIntegrityRuntimeRejectsPhysicalTableNameCollision(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	cfg.StorageIntegrity.Runtime.Backpressure.Enabled = true
	_, _, err = buildStaticRuntimeConsumer(cfg.StorageIntegrity.Runtime, cfg.StorageIntegrity.Tables, StorageIntegrityRuntimeOptions{
		StatementSubmitter: &rootRecordingSubmitter{},
		SourcePreparer:     &rootRecordingPreparer{},
		StatusQuerier:      rootRecordingStatusQuerier{},
		PayloadWriter:      &rootRecordingPayloadWriter{},
		MergeGuard:         &recordingBuildMergeGuard{},
		TableSchemas: []payloadexec.TableSchema{
			{TableID: "a.b__c"},
			{TableID: "a__b.c"},
		},
		PartsPressure: newBlockingPressureLifecycle(),
	})
	if !errors.Is(err, sicore.ErrPhysicalTableNameCollision) {
		t.Fatalf("colliding physical table outputs err = %v", err)
	}
}

func TestBuildStorageIntegrityRuntimeRejectsPhysicalTableNameCollisionWhenBackpressureDisabled(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	cfg.StorageIntegrity.Runtime.Backpressure.Enabled = false
	_, _, err = buildStaticRuntimeConsumer(cfg.StorageIntegrity.Runtime, cfg.StorageIntegrity.Tables, StorageIntegrityRuntimeOptions{
		StatementSubmitter: &rootRecordingSubmitter{},
		SourcePreparer:     &rootRecordingPreparer{},
		StatusQuerier:      rootRecordingStatusQuerier{},
		PayloadWriter:      &rootRecordingPayloadWriter{},
		MergeGuard:         &recordingBuildMergeGuard{},
		TableSchemas: []payloadexec.TableSchema{
			{TableID: "a.b__c"},
			{TableID: "a__b.c"},
		},
	})
	if !errors.Is(err, sicore.ErrPhysicalTableNameCollision) {
		t.Fatalf("colliding physical table outputs with backpressure disabled err = %v", err)
	}
}

func TestBuildStorageIntegrityRuntimeRejectsTableSchemaMembershipMismatch(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	cfg.StorageIntegrity.Runtime.Backpressure.Enabled = false
	_, _, err = buildStaticRuntimeConsumer(cfg.StorageIntegrity.Runtime, []string{"tenant.events"}, StorageIntegrityRuntimeOptions{
		StatementSubmitter: &rootRecordingSubmitter{},
		SourcePreparer:     &rootRecordingPreparer{},
		StatusQuerier:      rootRecordingStatusQuerier{},
		PayloadWriter:      &rootRecordingPayloadWriter{},
		MergeGuard:         &recordingBuildMergeGuard{},
		TableSchemas:       bpSchemas(),
	})
	if err == nil {
		t.Fatal("mismatched storage_integrity.tables and runtime schemas unexpectedly succeeded")
	}
	for _, want := range []string{"tenant.events", "net1.events", "storage_integrity.tables"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("membership mismatch err = %v, missing %q", err, want)
		}
	}
}

func TestBuildStorageIntegrityRuntimeBackpressureDisabledStillBindsTouchedPartitions(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	cfg.StorageIntegrity.Runtime.Backpressure.Enabled = false
	journal := &countingIntakeJournal{}
	ingress, mergeGuard, err := buildStaticRuntimeConsumer(cfg.StorageIntegrity.Runtime, cfg.StorageIntegrity.Tables, StorageIntegrityRuntimeOptions{
		StatementSubmitter: &rootRecordingSubmitter{outcome: sicore.SubmitOutcome{Category: sicore.OutcomeAccepted}},
		SourcePreparer: &rootRecordingPreparer{
			source:     "snode-A",
			claim:      sicore.ClaimOutcome{Category: sicore.OutcomeAccepted, BoundSource: "snode-A"},
			candidates: bpPreparedCandidates(),
		},
		StatusQuerier: rootRecordingStatusQuerier{},
		PayloadWriter: &rootRecordingPayloadWriter{result: sicore.PayloadPutResult{
			PayloadRef: "payload://store/disabled-pressure", State: sicore.PayloadStateAvailable,
		}},
		Journal:      journal,
		MergeGuard:   &recordingBuildMergeGuard{},
		TableSchemas: bpSchemas(),
	})
	if err != nil {
		t.Fatalf("buildStorageIntegrityRuntimeConsumer: %v", err)
	}
	defer ingress.Close()
	if ingress.pressure != nil {
		t.Fatal("disabled backpressure unexpectedly installed a pressure guard")
	}
	if err := startStorageIntegrityRuntime(context.Background(), ingress, mergeGuard, true, nil); err != nil {
		t.Fatalf("startStorageIntegrityRuntime: %v", err)
	}
	adm := bpAdmission()
	// The table-state-backed runtime requires the query snapshot's schema,
	// which the ingress plugin binds in production.
	schema := bpSchemas()[0]
	adm.TableSchema = &schema
	if err := ingress.ConsumeStorageIntegrityAdmission(context.Background(), adm); err != nil {
		t.Fatalf("ConsumeStorageIntegrityAdmission: %v", err)
	}
	persisted, ok, err := journal.LoadIntakeRecord(context.Background(), adm.StatementID)
	if err != nil || !ok {
		t.Fatalf("LoadIntakeRecord=(%+v, %v, %v)", persisted, ok, err)
	}
	if !persisted.IsTerminal || !persisted.TerminalResult.Ack2 {
		t.Fatalf("terminal result=(terminal=%v ack2=%v), want ACK2", persisted.IsTerminal, persisted.TerminalResult.Ack2)
	}
	if !reflect.DeepEqual(persisted.Admission.TouchedPartitionIDs, []string{"p_eu", "p_us"}) {
		t.Fatalf("touched partitions=%v, want authoritative payload-derived set", persisted.Admission.TouchedPartitionIDs)
	}
	if persisted.JournalVersion == 0 {
		t.Fatal("complete disabled-pressure terminal record retained legacy journal version")
	}
}

func TestBuildStorageIntegrityRuntimeInjectedPressureRefreshesAndPolls(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	cfg.StorageIntegrity.Runtime.Backpressure.Enabled = true
	runner := newBlockingPressureLifecycle()
	ingress, mergeGuard, err := buildStaticRuntimeConsumer(cfg.StorageIntegrity.Runtime, cfg.StorageIntegrity.Tables, StorageIntegrityRuntimeOptions{
		StatementSubmitter: &rootRecordingSubmitter{},
		SourcePreparer:     &rootRecordingPreparer{},
		StatusQuerier:      rootRecordingStatusQuerier{},
		PayloadWriter:      &rootRecordingPayloadWriter{},
		MergeGuard:         &recordingBuildMergeGuard{},
		TableSchemas:       bpSchemas(),
		PartsPressure:      runner,
	})
	if err != nil {
		t.Fatalf("buildStorageIntegrityRuntimeConsumer: %v", err)
	}
	if ingress.pressureRunner != runner {
		t.Fatalf("pressure runner = %T, want injected lifecycle", ingress.pressureRunner)
	}
	if err := startStorageIntegrityRuntime(context.Background(), ingress, mergeGuard, true, nil); err != nil {
		t.Fatalf("startStorageIntegrityRuntime: %v", err)
	}
	select {
	case <-runner.started:
	case <-time.After(time.Second):
		t.Fatal("injected pressure Run did not start")
	}
	if got := runner.refreshes.Load(); got != 2 {
		t.Fatalf("startup/recovery refreshes = %d want 2", got)
	}
	close(runner.release)
	ingress.Close()
}

func TestBuildStorageIntegrityRuntimeRequiresPreparedLookup(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)

	_, _, err = buildStaticRuntimeConsumer(
		cfg.StorageIntegrity.Runtime,
		cfg.StorageIntegrity.Tables,
		StorageIntegrityRuntimeOptions{
			StatementSubmitter: &rootRecordingSubmitter{},
			SourcePreparer:     &rootPreparerWithoutLookup{},
			StatusQuerier:      rootRecordingStatusQuerier{},
			PayloadWriter:      &rootRecordingPayloadWriter{},
			MergeGuard:         &recordingBuildMergeGuard{},
		},
	)
	if err == nil || !strings.Contains(err.Error(), "source_preparer must implement prepared statement lookup") {
		t.Fatalf("runtime assembly err = %v, want missing prepared lookup rejection", err)
	}
}

func TestBuildStorageIntegrityRuntimeRequiresStatusQuerier(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)

	_, _, err = buildStaticRuntimeConsumer(
		cfg.StorageIntegrity.Runtime,
		cfg.StorageIntegrity.Tables,
		StorageIntegrityRuntimeOptions{
			StatementSubmitter: &rootRecordingSubmitter{},
			SourcePreparer:     &rootRecordingPreparer{},
			PayloadWriter:      &rootRecordingPayloadWriter{},
			MergeGuard:         &recordingBuildMergeGuard{},
		},
	)
	if err == nil || !strings.Contains(err.Error(), "storage_integrity.runtime.status_querier is required") {
		t.Fatalf("runtime assembly err = %v, want missing status querier rejection", err)
	}
}

func TestBuildServer_StorageIntegrityRuntimeAutoWiresArbiterStatusQuerier(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)

	bs, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Rewriter:     siProbeStubRewriterFactory{},
		StorageIntegrityRuntime: StorageIntegrityRuntimeOptions{
			ArbiterIngressClient: &rootArbiterIngressClient{},
			SourcePreparer:       &rootRecordingPreparer{},
			PayloadWriter:        &rootRecordingPayloadWriter{},
			MergeGuard:           &recordingBuildMergeGuard{},
			TableSchemas:         bpSchemas(),
		},
	}, nil)
	if err != nil {
		t.Fatalf("buildServer: %v", err)
	}
	defer bs.teardown()
}

func TestBuildServer_StorageIntegrityRuntimeRejectsManualConsumer(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)

	_, err = buildServer(Options{
		Config:                            cfg,
		NetworkState:                      network.NewInMemoryNetworkState(),
		Rewriter:                          siProbeStubRewriterFactory{},
		StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
		StorageIntegrityRuntime: StorageIntegrityRuntimeOptions{
			StatementSubmitter: &rootRecordingSubmitter{},
			SourcePreparer:     &rootRecordingPreparer{},
			PayloadWriter:      &rootRecordingPayloadWriter{},
			MergeGuard:         &recordingBuildMergeGuard{},
		},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "storage_integrity.runtime.enabled cannot be combined with StorageIntegrityAdmissionConsumer") {
		t.Fatalf("buildServer err = %v, want manual-consumer rejection", err)
	}
}

func TestBuildStorageIntegrityRuntimeBuildsConsumerAndRunsMergeGuard(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	cfg.StorageIntegrity.Runtime.ExpectedSource = "  snode-A  "

	guard := &recordingBuildMergeGuard{}
	writer := &rootRecordingPayloadWriter{
		result: sicore.PayloadPutResult{
			PayloadRef:         "payload://store/ref-1",
			State:              sicore.PayloadStateAvailable,
			LeaseExpiresUnixMS: uint64(time.Now().Add(time.Hour).UnixMilli()),
		},
	}
	submitter := &rootRecordingSubmitter{
		outcome: sicore.SubmitOutcome{Category: sicore.OutcomeAccepted},
	}
	preparer := &rootRecordingPreparer{
		source: "snode-A",
		claim:  sicore.ClaimOutcome{Category: sicore.OutcomeAccepted, BoundSource: "snode-A"},
		candidates: []sicore.CandidatePart{{
			TableID: "net1.events", PartitionID: "p_eu", PartName: "eu_part_1",
		}},
	}

	ingress, mergeGuard, err := buildStaticRuntimeConsumer(
		cfg.StorageIntegrity.Runtime,
		cfg.StorageIntegrity.Tables,
		StorageIntegrityRuntimeOptions{
			StatementSubmitter: submitter,
			SourcePreparer:     preparer,
			StatusQuerier:      rootRecordingStatusQuerier{},
			PayloadWriter:      writer,
			MergeGuard:         guard,
			TableSchemas:       bpSchemas(),
		},
	)
	if err != nil {
		t.Fatalf("buildStorageIntegrityRuntimeConsumer: %v", err)
	}
	if ingress.matKind != sicore.MaterializerNative {
		t.Fatalf("runtime materializer = %v, want Native", ingress.matKind)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer ingress.Close()
	if err := startStorageIntegrityRuntime(ctx, ingress, mergeGuard, true, nil); err != nil {
		t.Fatalf("startStorageIntegrityRuntime: %v", err)
	}
	if guard.calls != 1 {
		t.Fatalf("merge guard calls = %d, want 1", guard.calls)
	}
	payload := bpNativePayload([]uint64{1}, []string{"eu"})
	sql := "INSERT INTO events FORMAT Native"
	if err := ingress.ConsumeStorageIntegrityAdmission(ctx, storageintegrity.Admission{
		StatementID:     strings.ToLower(signer.Address()) + ":1:n1",
		Kind:            storageintegrity.KindInsert,
		TableID:         "net1.events",
		SQL:             sql,
		SQLHash:         replay.DigestString(sql),
		Signer:          strings.ToLower(signer.Address()),
		UserJWS:         "jws",
		EnvelopeVersion: sicore.EnvelopeVersionV2,
		NetworkID:       "testnet-v2",
		SettingsHash:    sicore.EmptySettingsHash,
		SchemaHash:      payloadexec.TableSchemaHash("testnet-v2", bpSchemas()[0]),
		RowIDProfileID:  payloadexec.RowIDProfileID,
		TableSchema:     &bpSchemas()[0],
		Payload: storageintegrity.CapturedPayload{
			Bytes:    payload,
			Length:   uint64(len(payload)),
			Encoding: sicore.PayloadEncodingClickHouseNativeData,
			Revision: 54465,
			Complete: true,
		},
	}); err != nil {
		t.Fatalf("ConsumeStorageIntegrityAdmission: %v", err)
	}

	if writer.calls != 1 {
		t.Fatalf("payload writer calls = %d, want 1", writer.calls)
	}
	if submitter.calls != 1 {
		t.Fatalf("submitter calls = %d, want 1", submitter.calls)
	}
	if preparer.prepareCalls != 1 {
		t.Fatalf("preparer prepare calls = %d, want 1", preparer.prepareCalls)
	}
	if submitter.env.PayloadRef != writer.result.PayloadRef || preparer.env.PayloadRef != writer.result.PayloadRef {
		t.Fatalf("payload_ref submit/prepare = %q/%q, want %q", submitter.env.PayloadRef, preparer.env.PayloadRef, writer.result.PayloadRef)
	}
	requireDirHasFiles(t, cfg.StorageIntegrity.Runtime.PayloadSpoolDir, "payload spool", 2)
	requireDirHasFiles(t, cfg.StorageIntegrity.Runtime.JournalDir, "intake journal", 1)
}

func TestBuildStorageIntegrityRuntimePinsNativeMaterializer(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	ingress, _, err := buildStaticRuntimeConsumer(
		cfg.StorageIntegrity.Runtime,
		cfg.StorageIntegrity.Tables,
		StorageIntegrityRuntimeOptions{
			StatementSubmitter: &rootRecordingSubmitter{},
			SourcePreparer:     &rootRecordingPreparer{},
			StatusQuerier:      rootRecordingStatusQuerier{},
			PayloadWriter:      &rootRecordingPayloadWriter{},
			MergeGuard:         &recordingBuildMergeGuard{},
			TableSchemas:       bpSchemas(),
		},
	)
	if err != nil {
		t.Fatalf("buildStorageIntegrityRuntimeConsumer: %v", err)
	}
	defer ingress.Close()
	if ingress.matKind != sicore.MaterializerNative {
		t.Fatalf("runtime materializer = %v, want Native", ingress.matKind)
	}
}

func TestBuildStorageIntegrityRuntimeBuildsMergeGuardFromConnAndConfig(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)

	mergeConn := &recordingBuildMergeConn{}
	ingress, guard, err := buildStaticRuntimeConsumer(
		cfg.StorageIntegrity.Runtime,
		cfg.StorageIntegrity.Tables,
		StorageIntegrityRuntimeOptions{
			StatementSubmitter: &rootRecordingSubmitter{outcome: sicore.SubmitOutcome{Category: sicore.OutcomeAccepted}},
			SourcePreparer:     &rootRecordingPreparer{source: "snode-A", claim: sicore.ClaimOutcome{Category: sicore.OutcomeAccepted, BoundSource: "snode-A"}},
			StatusQuerier:      rootRecordingStatusQuerier{},
			PayloadWriter:      &rootRecordingPayloadWriter{result: sicore.PayloadPutResult{PayloadRef: "payload://store/ref-1", State: sicore.PayloadStateAvailable}},
			MergeConn:          mergeConn,
			TableSchemas:       bpSchemas(),
		},
	)
	if err != nil {
		t.Fatalf("buildStorageIntegrityRuntimeConsumer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer ingress.Close()
	if err := startStorageIntegrityRuntime(ctx, ingress, guard, true, nil); err != nil {
		t.Fatalf("startStorageIntegrityRuntime: %v", err)
	}
	wantExecs := []string{
		"SYSTEM START MERGES `hg_safe`.`net1__events`",
		"SYSTEM START MERGES `hg_unsafe`.`net1__events`",
	}
	if strings.Join(mergeConn.execs, "\n") != strings.Join(wantExecs, "\n") {
		t.Fatalf("merge guard execs = %v, want %v", mergeConn.execs, wantExecs)
	}
	if !mergeConn.settingsProbed {
		t.Fatal("merge guard did not verify the pinned merge setting")
	}
	if !mergeConn.queryRan {
		t.Fatal("merge guard did not run verify query")
	}
	if mergeConn.queriedAt != len(wantExecs) {
		t.Fatalf("verify query ran after %d execs, want %d", mergeConn.queriedAt, len(wantExecs))
	}
}

func TestBuildStorageIntegrityRuntimeWrapsMergeSupervisor(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	rawGuard := &recordingBuildMergeGuard{}

	ingress, guard, err := buildStaticRuntimeConsumer(
		cfg.StorageIntegrity.Runtime,
		cfg.StorageIntegrity.Tables,
		StorageIntegrityRuntimeOptions{
			StatementSubmitter: &rootRecordingSubmitter{outcome: sicore.SubmitOutcome{Category: sicore.OutcomeAccepted}},
			SourcePreparer: &rootRecordingPreparer{
				source: "snode-A",
				claim:  sicore.ClaimOutcome{Category: sicore.OutcomeAccepted, BoundSource: "snode-A"},
			},
			StatusQuerier: rootRecordingStatusQuerier{},
			PayloadWriter: &rootRecordingPayloadWriter{result: sicore.PayloadPutResult{
				PayloadRef:         "payload://store/ref-1",
				State:              sicore.PayloadStateAvailable,
				LeaseExpiresUnixMS: uint64(time.Now().Add(time.Hour).UnixMilli()),
			}},
			MergeGuard:   rawGuard,
			TableSchemas: bpSchemas(),
		},
	)
	if err != nil {
		t.Fatalf("buildStorageIntegrityRuntimeConsumer: %v", err)
	}
	supervisor := guard
	if supervisor == nil {
		t.Fatal("runtime must return its merge supervisor")
	}
	if ingress.guard != supervisor {
		t.Fatal("ingress and preServe must share the same merge supervisor")
	}
}

func TestStartStorageIntegrityRuntimeFailsClosedOnMergeGuardError(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)

	guard := &recordingBuildMergeGuard{err: errors.New("native merge still active")}
	ingress, mergeGuard, err := buildStaticRuntimeConsumer(
		cfg.StorageIntegrity.Runtime,
		cfg.StorageIntegrity.Tables,
		StorageIntegrityRuntimeOptions{
			StatementSubmitter: &rootRecordingSubmitter{outcome: sicore.SubmitOutcome{Category: sicore.OutcomeAccepted}},
			SourcePreparer:     &rootRecordingPreparer{source: "snode-A", claim: sicore.ClaimOutcome{Category: sicore.OutcomeAccepted, BoundSource: "snode-A"}},
			StatusQuerier:      rootRecordingStatusQuerier{},
			PayloadWriter:      &rootRecordingPayloadWriter{result: sicore.PayloadPutResult{PayloadRef: "payload://store/ref-1", State: sicore.PayloadStateAvailable}},
			MergeGuard:         guard,
			TableSchemas:       bpSchemas(),
		},
	)
	if err != nil {
		t.Fatalf("buildStorageIntegrityRuntimeConsumer: %v", err)
	}
	defer ingress.Close()

	err = startStorageIntegrityRuntime(context.Background(), ingress, mergeGuard, true, nil)
	if err == nil || !strings.Contains(err.Error(), "storage_integrity.merge_guard") {
		t.Fatalf("startStorageIntegrityRuntime err = %v, want merge guard failure", err)
	}
}

func TestStartStorageIntegrityRuntimeFailsClosedOnInitialPartsSnapshot(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	cfg.StorageIntegrity.Runtime.Backpressure.Enabled = true
	partsErr := errors.New("system.parts unavailable")
	ingress, mergeGuard, err := buildStaticRuntimeConsumer(
		cfg.StorageIntegrity.Runtime,
		cfg.StorageIntegrity.Tables,
		StorageIntegrityRuntimeOptions{
			StatementSubmitter: &rootRecordingSubmitter{outcome: sicore.SubmitOutcome{Category: sicore.OutcomeAccepted}},
			SourcePreparer:     &rootRecordingPreparer{source: "snode-A", claim: sicore.ClaimOutcome{Category: sicore.OutcomeAccepted, BoundSource: "snode-A"}},
			StatusQuerier:      rootRecordingStatusQuerier{},
			PayloadWriter:      &rootRecordingPayloadWriter{result: sicore.PayloadPutResult{PayloadRef: "payload://store/ref-1", State: sicore.PayloadStateAvailable}},
			MergeGuard:         &recordingBuildMergeGuard{},
			MergeConn:          &rootPartsConn{err: partsErr},
			TableSchemas:       bpSchemas(),
		},
	)
	if err != nil {
		t.Fatalf("buildStorageIntegrityRuntimeConsumer: %v", err)
	}
	defer ingress.Close()

	err = startStorageIntegrityRuntime(context.Background(), ingress, mergeGuard, true, nil)
	if err == nil || !errors.Is(err, partsErr) || !strings.Contains(err.Error(), "initial parts snapshot") {
		t.Fatalf("startStorageIntegrityRuntime err = %v, want initial parts snapshot failure", err)
	}
}

type preServeOrderRecorder struct {
	mu     sync.Mutex
	events []string
}

func (r *preServeOrderRecorder) add(event string) {
	r.mu.Lock()
	r.events = append(r.events, event)
	r.mu.Unlock()
}

func (r *preServeOrderRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

type orderedBuildMergeGuard struct {
	order *preServeOrderRecorder
}

func (g *orderedBuildMergeGuard) AssertTables(_ context.Context, ids []string) (sicore.MergeGuardReport, error) {
	g.order.add("merge")
	report := sicore.MergeGuardReport{Tables: map[string]error{}}
	for _, id := range ids {
		report.Tables[id] = nil
	}
	return report, nil
}

type orderedBuildSubmitter struct {
	order *preServeOrderRecorder
}

type orderedBuildPartsPressure struct {
	order *preServeOrderRecorder
}

func (p *orderedBuildPartsPressure) ReserveStatement(context.Context, string, string, []string) (sicore.PartsReservation, error) {
	return noopPartsReservation{}, nil
}

func (p *orderedBuildPartsPressure) RestoreBatch(_ context.Context, records []sicore.PartsRestoreRecord) (map[string]sicore.PartsReservation, error) {
	p.order.add("pressure-restore")
	restored := make(map[string]sicore.PartsReservation, len(records))
	for _, record := range records {
		if !record.Finalized {
			restored[record.StatementID] = noopPartsReservation{}
		}
	}
	return restored, nil
}

func (p *orderedBuildPartsPressure) SetCandidateObservedHook(func(context.Context, string, sicore.CandidatePart) error) {
}

func (p *orderedBuildPartsPressure) Refresh(context.Context) error {
	p.order.add("pressure-refresh")
	return nil
}

func (p *orderedBuildPartsPressure) Invalidate() { p.order.add("pressure-invalidate") }

func (p *orderedBuildPartsPressure) Run(ctx context.Context) { <-ctx.Done() }

func (s *orderedBuildSubmitter) SubmitStatement(context.Context, sicore.StatementEnvelope) (sicore.SubmitOutcome, error) {
	s.order.add("recover")
	return sicore.SubmitOutcome{Category: sicore.OutcomeAccepted}, nil
}

func TestStartStorageIntegrityRuntimeRecoversAfterInitialMergeAssert(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg := minimalRouterOnlyCfg(t)
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	cfg.StorageIntegrity.Runtime.Backpressure.Enabled = true

	journal, err := sicore.NewFileIntakeJournal(cfg.StorageIntegrity.Runtime.JournalDir)
	if err != nil {
		t.Fatalf("NewFileIntakeJournal: %v", err)
	}
	payload := bpNativePayload([]uint64{1}, []string{"eu"})
	sql := "INSERT INTO events FORMAT Native"
	adm := sicore.AdmissionRecord{
		StatementID:     "0xabc:1:n1",
		Kind:            sicore.KindInsert,
		TableID:         "net1.events",
		SQL:             sql,
		SQLHash:         replay.DigestString(sql),
		Signer:          "0xabc",
		UserJWS:         "jws",
		Payload:         payload,
		PayloadLength:   uint64(len(payload)),
		PayloadHash:     replay.DigestBytes(payload),
		PayloadEncoding: sicore.PayloadEncodingClickHouseNativeData,
		Revision:        54465,
		EnvelopeVersion: sicore.EnvelopeVersionV2,
		NetworkID:       "testnet-v2",
		SettingsHash:    sicore.EmptySettingsHash,
		SchemaHash:      payloadexec.TableSchemaHash("testnet-v2", bpSchemas()[0]),
		RowIDProfileID:  payloadexec.RowIDProfileID,
	}
	env, err := sicore.EnvelopeFromAdmission(adm)
	if err != nil {
		t.Fatalf("EnvelopeFromAdmission: %v", err)
	}
	prepared := sicore.PreparedLocalResult{
		StatementID:     adm.StatementID,
		SourceNode:      "snode-A",
		PayloadRef:      env.PayloadRef,
		PayloadHash:     env.PayloadHash,
		PayloadLength:   env.PayloadLength,
		PayloadEncoding: env.PayloadEncoding,
		Revision:        env.Revision,
		Lifecycle:       sicore.LifecycleUnsafeWritten,
		CandidateParts: []sicore.CandidatePart{{
			TableID: adm.TableID, PartitionID: "p_eu", PartName: "eu_part_1",
		}},
	}
	if err := journal.SaveIntakeRecord(context.Background(), sicore.IntakeJournalRecord{
		StatementID:     adm.StatementID,
		Source:          "snode-A",
		FrontierOrdinal: 1,
		Env:             env,
		Admission:       adm,
		Stage:           sicore.LifecycleUnsafeWritten,
		Prepared:        prepared,
		HasPrepared:     true,
	}); err != nil {
		t.Fatalf("SaveIntakeRecord: %v", err)
	}

	order := &preServeOrderRecorder{}
	pressure := &orderedBuildPartsPressure{order: order}
	payloadWriter := &rootRecordingPayloadWriter{
		result: sicore.PayloadPutResult{
			PayloadRef:         env.PayloadRef,
			State:              sicore.PayloadStateAvailable,
			LeaseExpiresUnixMS: uint64(time.Now().Add(time.Hour).UnixMilli()),
		},
	}
	ingress, mergeGuard, err := buildStaticRuntimeConsumer(
		cfg.StorageIntegrity.Runtime,
		cfg.StorageIntegrity.Tables,
		StorageIntegrityRuntimeOptions{
			StatementSubmitter: &orderedBuildSubmitter{order: order},
			SourcePreparer: &rootRecordingPreparer{
				source: "snode-A",
				claim:  sicore.ClaimOutcome{Category: sicore.OutcomeAccepted, BoundSource: "snode-A"},
			},
			StatusQuerier: rootRecordingStatusQuerier{},
			PayloadWriter: payloadWriter,
			MergeGuard:    &orderedBuildMergeGuard{order: order},
			TableSchemas:  bpSchemas(),
			PartsPressure: pressure,
		},
	)
	if err != nil {
		t.Fatalf("buildStorageIntegrityRuntimeConsumer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer ingress.Close()
	if err := startStorageIntegrityRuntime(ctx, ingress, mergeGuard, true, nil); err != nil {
		t.Fatalf("startStorageIntegrityRuntime: %v", err)
	}
	events := order.snapshot()
	wantPrefix := []string{"merge", "pressure-refresh", "pressure-restore", "recover", "pressure-invalidate", "pressure-refresh"}
	if len(events) < len(wantPrefix) || strings.Join(events[:len(wantPrefix)], ",") != strings.Join(wantPrefix, ",") {
		t.Fatalf("preServe events = %v, want prefix %v", events, wantPrefix)
	}
	if payloadWriter.calls != 1 {
		t.Fatalf("recovery payload lease puts = %d, want 1", payloadWriter.calls)
	}
}

func requireStorageIntegrityQueryPlugin(t *testing.T, chain *plugin.PluginChain) *storageintegrity.Plugin {
	t.Helper()
	var found *storageintegrity.Plugin
	for _, p := range chain.QueryPlugins {
		ingress, ok := p.(*storageintegrity.Plugin)
		if !ok {
			continue
		}
		if found != nil {
			t.Fatal("storage-integrity ingress wired multiple times in QueryPlugins")
		}
		found = ingress
	}
	if found == nil {
		t.Fatal("storage-integrity ingress missing from QueryPlugins")
	}
	return found
}

func requireDirHasFiles(t *testing.T, dir, label string, minFiles int) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s dir %s: %v", label, dir, err)
	}
	if len(entries) < minFiles {
		t.Fatalf("%s dir %s has %d files, want at least %d", label, dir, len(entries), minFiles)
	}
}

func requireStorageIntegrityStrictDataPlugin(t *testing.T, chain *plugin.PluginChain, want *storageintegrity.Plugin) {
	t.Helper()
	for _, p := range chain.StrictDataPlugins {
		if p == want {
			return
		}
	}
	t.Fatal("storage-integrity ingress missing from StrictDataPlugins")
}

func requireStorageIntegrityInputCompletePlugin(t *testing.T, chain *plugin.PluginChain, want *storageintegrity.Plugin) {
	t.Helper()
	for _, p := range chain.QueryInputCompletePlugins {
		if p == want {
			return
		}
	}
	t.Fatal("storage-integrity ingress missing from QueryInputCompletePlugins")
}

func requireStorageIntegrityInputCompleteStrictPlugin(t *testing.T, chain *plugin.PluginChain, want *storageintegrity.Plugin) {
	t.Helper()
	for _, p := range chain.QueryInputCompleteStrictPlugins {
		if p == want {
			return
		}
	}
	t.Fatal("storage-integrity ingress missing from QueryInputCompleteStrictPlugins")
}

func requireStorageIntegrityAbortPlugin(t *testing.T, chain *plugin.PluginChain, want *storageintegrity.Plugin) {
	t.Helper()
	for _, p := range chain.QueryAbortPlugins {
		if p == want {
			return
		}
	}
	t.Fatal("storage-integrity ingress missing from QueryAbortPlugins")
}

func requireStorageIntegrityClosePlugin(t *testing.T, chain *plugin.PluginChain, want *storageintegrity.Plugin) {
	t.Helper()
	for _, p := range chain.ClosePlugins {
		if p == want {
			return
		}
	}
	t.Fatal("storage-integrity ingress missing from ClosePlugins")
}

func signedStorageIntegrityQuery(t *testing.T, signer *auth.RelaySigner) *plugin.QueryContext {
	return signedStorageIntegrityQuerySQL(t, signer, "INSERT INTO tenant.events FORMAT Native")
}

func signedStorageIntegrityQuerySQL(t *testing.T, signer *auth.RelaySigner, sql string) *plugin.QueryContext {
	t.Helper()
	token, err := signer.SignToken(sql)
	if err != nil {
		t.Fatalf("SignToken: %v", err)
	}
	state := chsession.NewSessionState()
	state.ClientRevision = 54453
	statementID := buildTestStatementID(signer, 1)
	payload := []byte{byte(chproto.ClientDataCode), 1}
	statementToken, err := siauth.NewSigner(signer).SignStatementV2(siauth.JWSStatementPayloadV2{
		NetworkID:      "testnet-v2",
		StatementID:    statementID,
		SQLHash:        replay.DigestString(sql),
		SettingsHash:   sicore.EmptySettingsHash,
		SchemaHash:     payloadexec.TableSchemaHash("testnet-v2", buildTestStorageIntegritySchema()),
		PayloadHash:    replay.DigestBytes(payload),
		PayloadLength:  uint64(len(payload)),
		PayloadFormat:  sicore.PayloadEncodingClickHouseNativeData,
		ClientRevision: uint32(state.ClientRevision),
		TargetTableID:  "tenant.events",
		RowIDProfileID: payloadexec.RowIDProfileID,
		StatementKind:  sicore.StatementKindCodeInsert,
	})
	if err != nil {
		t.Fatalf("SignStatementV2: %v", err)
	}
	return &plugin.QueryContext{
		Session: &buildTestSession{
			id:    1001,
			state: state,
		},
		OriginalSQL: sql,
		Query: &chproto.Query{
			ID:   statementID,
			Body: sql,
			Settings: []chproto.Setting{
				{Key: auth.AuthTokenSettingKey, Value: "'" + token + "'", Custom: true},
				{Key: auth.StatementTokenSettingKey, Value: "'" + statementToken + "'", Custom: true},
			},
		},
		StatementType: sqlmeta.StatementTypeInsert,
		AccessedTables: []sqlmeta.AccessedTable{{
			OriginalDatabase:   "tenant",
			OriginalTable:      "events",
			LogicalDatabase:    "tenant",
			IsStorageIntegrity: true,
		}},
	}
}

func buildTestStorageIntegritySchema() payloadexec.TableSchema {
	return payloadexec.TableSchema{
		TableID: "tenant.events",
		Columns: []lthash.Column{
			{Name: "id", Type: "UInt64"},
			{Name: "region", Type: "String"},
		},
	}
}

// buildTestStorageIntegrityKey is the key the root SI ingress tests sign with.
const buildTestStorageIntegrityKey = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func buildTestStorageIntegrityNetworkState() *network.InMemoryNetworkState {
	ns := network.NewInMemoryNetworkState()
	schema := buildTestStorageIntegritySchema()
	ns.TableSchemas["tenant/events@1"] = network.TableSchemaInfo{
		DatabaseId: "tenant",
		TableId:    "events",
		Version:    1,
		SchemaHash: payloadexec.TableSchemaHash("testnet-v2", schema),
		SchemaJson: `{"table_id":"tenant.events","columns":[{"name":"id","type":"UInt64"},{"name":"region","type":"String"}]}`,
	}
	// Spec 2026-10-09 D2: the ingress admits only database writers.
	ns.DatabaseInfos["tenant"] = network.DatabaseInfo{DatabaseId: "tenant"}
	signer, err := auth.NewRelaySigner(buildTestStorageIntegrityKey)
	if err != nil {
		panic(err)
	}
	ns.DatabasePermissions[network.AccountAddress(strings.ToLower(signer.Address()))] = network.DatabasePermissions{"tenant": registry.DbAuthWrite}
	return ns
}

// registryWithoutWriters hides InMemoryNetworkState's WriterAccess.
type registryWithoutWriters struct{ registry.Registry }

func TestBuildServer_StorageIntegrityIngressRequiresWriterAccess(t *testing.T) {
	cfg := minimalRouterOnlyCfg(t)
	cfg.StorageIntegrity.Ingress.Enabled = true
	cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"
	cfg.StorageIntegrity.Ingress.MaxTokenAge.Duration = time.Minute
	cfg.StorageIntegrity.Ingress.RequestTimeout.Duration = 50 * time.Millisecond
	cfg.StorageIntegrity.Ingress.MaxPayloadBytes = 7
	_, err := buildServer(Options{
		Config:                            cfg,
		NetworkState:                      registryWithoutWriters{Registry: buildTestStorageIntegrityNetworkState()},
		StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "storage_integrity.ingress requires a registry that implements WriterAccess (contract isDatabaseWriter)") {
		t.Fatalf("buildServer err = %v, want the WriterAccess startup refusal", err)
	}
}

func buildTestStatementID(signer *auth.RelaySigner, seq uint64) string {
	return strings.ToLower(signer.Address()) + ":" + strconv.FormatUint(seq, 10) + ":n" + strconv.FormatUint(seq, 10)
}

type buildTestSession struct {
	id    int64
	state *chsession.SessionState
}

func (s *buildTestSession) ID() int64                                          { return s.id }
func (s *buildTestSession) State() *chsession.SessionState                     { return s.state }
func (s *buildTestSession) Client() *chproto.Codec                             { return nil }
func (s *buildTestSession) Upstream() *chproto.Codec                           { return nil }
func (s *buildTestSession) RemoteAddr() net.Addr                               { return nil }
func (s *buildTestSession) Close() error                                       { return nil }
func (s *buildTestSession) BindUpstream(context.Context, *chproto.Codec) error { return nil }
func (s *buildTestSession) RebindUpstream(context.Context, *chproto.Codec, bool) error {
	return nil
}
func (s *buildTestSession) RebindToPeer(context.Context, *chproto.Codec, *chproto.ClientHello) error {
	return nil
}
func (s *buildTestSession) RebindToLocal(context.Context, *chproto.Codec, *chproto.ClientHello) error {
	return nil
}

func (s *buildTestSession) SwitchUpstream(context.Context, *chproto.Codec, *chproto.ClientHello) error {
	return nil
}

type recordingAdmissionConsumer struct {
	mu        sync.Mutex
	admission []storageintegrity.Admission
}

func (c *recordingAdmissionConsumer) ConsumeStorageIntegrityAdmission(_ context.Context, admission storageintegrity.Admission) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.admission = append(c.admission, admission)
	return nil
}

func (c *recordingAdmissionConsumer) requireOne(t *testing.T) storageintegrity.Admission {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.admission) != 1 {
		t.Fatalf("consumed admissions = %d, want 1", len(c.admission))
	}
	return c.admission[0]
}

type rootArbiterIngressClient struct {
	// The nil embed supplies the snapshot-query RPCs the statement submitter
	// never calls; reaching one panics the test.
	pb.ArbiterIngressClient
}

func (c *rootArbiterIngressClient) SubmitStatement(context.Context, *pb.StatementEnvelopeV2, ...grpc.CallOption) (*pb.SequencedAck, error) {
	return &pb.SequencedAck{Code: pb.AdmissionCode_ADMISSION_CODE_ACCEPTED, StatementSeq: 1}, nil
}

func (c *rootArbiterIngressClient) GetStatementStatus(context.Context, *pb.GetStatementStatusRequest, ...grpc.CallOption) (*pb.StatementStatus, error) {
	return &pb.StatementStatus{Found: false}, nil
}

func enableStorageIntegrityRuntimeTestConfig(t *testing.T, cfg *config.Config, signer *auth.RelaySigner) {
	t.Helper()
	cfg.StorageIntegrity.Ingress.Enabled = true
	cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"
	cfg.StorageIntegrity.Ingress.AllowedAddresses = []string{signer.Address()}
	cfg.StorageIntegrity.Ingress.MaxTokenAge.Duration = time.Minute
	cfg.StorageIntegrity.Ingress.RequestTimeout.Duration = 50 * time.Millisecond
	cfg.StorageIntegrity.Ingress.MaxPayloadBytes = 64
	cfg.StorageIntegrity.Runtime.Enabled = true
	cfg.StorageIntegrity.Runtime.Backpressure.Enabled = false
	cfg.StorageIntegrity.Runtime.ExpectedSource = "snode-A"
	runtimeDir := t.TempDir()
	cfg.StorageIntegrity.Runtime.JournalDir = filepath.Join(runtimeDir, "journal")
	cfg.StorageIntegrity.Runtime.PayloadSpoolDir = filepath.Join(runtimeDir, "payload-spool")
	cfg.StorageIntegrity.Tables = []string{"net1.events"}
}

type recordingBuildMergeGuard struct {
	calls int
	err   error
}

func (g *recordingBuildMergeGuard) AssertTables(_ context.Context, ids []string) (sicore.MergeGuardReport, error) {
	g.calls++
	report := sicore.MergeGuardReport{Tables: map[string]error{}}
	for _, id := range ids {
		report.Tables[id] = g.err
	}
	return report, nil
}

// buildStaticRuntimeConsumer builds the runtime over the configured table set,
// the way buildServer does for storage_integrity.tables.
func buildStaticRuntimeConsumer(runtimeCfg config.StorageIntegrityRuntimeConfig, tables []string, opts StorageIntegrityRuntimeOptions) (*StorageIntegrityIngress, *StorageIntegrityMergeSupervisor, error) {
	schemas := map[string]payloadexec.TableSchema{}
	for _, schema := range opts.TableSchemas {
		schemas[schema.TableID] = schema
	}
	static := sitable.NewStatic(tables, schemas, "")
	return buildStorageIntegrityRuntimeConsumer(runtimeCfg, static, static, opts)
}

type recordingBuildMergeConn struct {
	execs          []string
	queryRan       bool
	queriedAt      int
	settingsProbed bool
}

func (c *recordingBuildMergeConn) Exec(_ context.Context, query string, _ ...any) error {
	c.execs = append(c.execs, query)
	return nil
}

// Query answers the merge guard's engine settings probe with pinned engines
// for the runtime test tables and every other probe with no rows.
func (c *recordingBuildMergeConn) Query(_ context.Context, query string, _ ...any) (sicore.MergeRows, error) {
	if strings.Contains(query, "system.tables") {
		c.settingsProbed = true
		const engine = "MergeTree ORDER BY _hg_row_id SETTINGS max_bytes_to_merge_at_max_space_in_pool = 0"
		return &recordingBuildMergeRows{rows: [][]string{
			{"hg_safe", "net1__events", engine},
			{"hg_unsafe", "net1__events", engine},
		}}, nil
	}
	c.queryRan = true
	c.queriedAt = len(c.execs)
	return &recordingBuildMergeRows{}, nil
}

type recordingBuildMergeRows struct {
	rows [][]string
	i    int
}

func (r *recordingBuildMergeRows) Next() bool { return r.i < len(r.rows) }
func (r *recordingBuildMergeRows) Scan(dest ...any) error {
	row := r.rows[r.i]
	r.i++
	for i := range dest {
		*(dest[i].(*string)) = row[i]
	}
	return nil
}
func (r *recordingBuildMergeRows) Err() error   { return nil }
func (r *recordingBuildMergeRows) Close() error { return nil }

func TestBuildServer_TableRefGuardWiring(t *testing.T) {
	for _, si := range []bool{false, true} {
		cfg := minimalServerCfg(t)
		cfg.Rewriter.PhysicalDatabase = "phys"
		cfg.TableRefGuard.Mode = "observe"
		var factory rewriter.Factory = stubRewriterFactory{}
		if si {
			cfg.StorageIntegrity.Tables = []string{"tenant.events"}
			factory = siProbeStubRewriterFactory{}
		}
		bs, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Rewriter: factory}, nil)
		if err != nil {
			t.Fatalf("si=%v: buildServer: %v", si, err)
		}
		guardIndex, reservedIndex, forwardIndex, rewriteIndex := -1, -1, -1, -1
		var guard *tablerefguard.Plugin
		for i, candidate := range requireExternalChain(t, bs).QueryPlugins {
			switch typed := candidate.(type) {
			case *tablerefguard.Plugin:
				guard, guardIndex = typed, i
			case *sireserved.Plugin:
				reservedIndex = i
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
		if guard.PhysicalDatabase != "phys" || guard.Mode != tablerefguard.ModeObserve || !reflect.DeepEqual(guard.ReservedDatabases, sitable.ReservedDatabases()) {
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
	cfg := agentSICfg(t)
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
		if si {
			cfg.StorageIntegrity.Tables = []string{"tenant.events"}
			factory = siProbeStubRewriterFactory{}
		}
		bs, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Rewriter: factory}, nil)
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

	agentBS, err := buildAgent(Options{Config: agentSICfg(t), NetworkState: network.NewInMemoryNetworkState()}, nil)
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
			if si {
				cfg.StorageIntegrity.Tables = []string{"tenant.events"}
			}
			_, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(),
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

func TestBuildServer_StorageIntegrityPeerGuardWiring(t *testing.T) {
	peerGuards := func(bs *builtServer) (count, guardIndex, reservedIndex int) {
		guardIndex, reservedIndex = -1, -1
		for i, candidate := range requireExternalChain(t, bs).QueryPlugins {
			switch candidate.(type) {
			case *sipeerguard.Plugin:
				count++
				guardIndex = i
			case *sireserved.Plugin:
				reservedIndex = i
			}
		}
		return count, guardIndex, reservedIndex
	}
	for name, tc := range map[string]struct {
		tables   []string
		physical string
		want     int
	}{
		"SI with physical database": {tables: []string{"tenant.events"}, physical: "phys", want: 1},
		"SI without physical":       {tables: []string{"tenant.events"}, physical: "", want: 0},
		"no SI":                     {physical: "phys", want: 0},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := minimalServerCfg(t)
			cfg.StorageIntegrity.Tables = tc.tables
			cfg.Rewriter.PhysicalDatabase = tc.physical
			var factory rewriter.Factory = stubRewriterFactory{}
			if len(tc.tables) > 0 {
				factory = siProbeStubRewriterFactory{}
			}
			bs, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Rewriter: factory}, nil)
			if err != nil {
				t.Fatalf("buildServer: %v", err)
			}
			defer bs.teardown()
			count, guardIndex, reservedIndex := peerGuards(bs)
			if count != tc.want {
				t.Fatalf("peer guards = %d, want %d", count, tc.want)
			}
			if tc.want == 1 && guardIndex < reservedIndex {
				t.Fatalf("peer guard index %d before reserved guard %d", guardIndex, reservedIndex)
			}
		})
	}
}

// TestBuildServer_ForwardTableStateFollowsStorageIntegrity is spec 2026-10-14
// §11 (Plan S3-C4 Task 43): forward.Plugin gets a LocalServing port over the
// host's table state, the one rewrite and sitablestate read, exactly when
// storage integrity is enabled, so a server without it routes as before
// replica reads.
func TestBuildServer_ForwardTableStateFollowsStorageIntegrity(t *testing.T) {
	forwardOf := func(t *testing.T, bs *builtServer) *forward.Plugin {
		t.Helper()
		for _, candidate := range requireExternalChain(t, bs).QueryPlugins {
			if typed, ok := candidate.(*forward.Plugin); ok {
				return typed
			}
		}
		t.Fatal("forward plugin missing from the query chain")
		return nil
	}

	plain, err := buildServer(Options{Config: minimalServerCfg(t), NetworkState: network.NewInMemoryNetworkState(), Rewriter: stubRewriterFactory{}}, nil)
	if err != nil {
		t.Fatalf("build without SI: %v", err)
	}
	if fwd := forwardOf(t, plain); fwd.LocalServing != nil {
		t.Fatalf("forward.LocalServing = %v without storage integrity, want nil", fwd.LocalServing)
	}
	plain.teardown()

	cfg := minimalServerCfg(t)
	enabled := true
	cfg.StorageIntegrity.Enabled = &enabled
	state := sitable.NewFake(sitable.Ordinary, sitable.Table{ID: "rrdb.a", Status: sitable.Replica, CopyTable: "rrdb__a__i3", ReplicaOf: 2})
	withSI, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Rewriter: siProbeStubRewriterFactory{}, StorageIntegrityTableState: state}, nil)
	if err != nil {
		t.Fatalf("build with SI: %v", err)
	}
	defer withSI.teardown()
	fwd := forwardOf(t, withSI)
	if fwd.LocalServing != forward.LocalServing(sitable.Serving{State: state}) {
		t.Fatalf("forward.LocalServing = %v, want sitable.Serving over the injected table state", fwd.LocalServing)
	}
	if !fwd.LocalServing.ServesLocally("rrdb") || fwd.LocalServing.ServesLocally("other") {
		t.Fatal("forward.LocalServing must serve exactly the databases of the injected state's Replica tables")
	}
}
