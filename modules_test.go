package housegate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	rewriterpb "github.com/housegate/rewriter-proto/gen/pb"
	"google.golang.org/grpc"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/cluster"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/module"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/rewriter"
)

// eventLog records the startup log messages, and what else a test adds, in one
// order. No test that uses it may run in parallel with another one.
type eventLog struct {
	mu     sync.Mutex
	events []string
}

// captureEvents sends the default logger to the returned log until t ends.
func captureEvents(t *testing.T) *eventLog {
	t.Helper()
	l := &eventLog{}
	previous := log.Default()
	log.SetDefault(log.New(l))
	t.Cleanup(func() { log.SetDefault(previous) })
	return l
}

func (l *eventLog) add(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

// take returns the events since the last take.
func (l *eventLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	events := l.events
	l.events = nil
	return events
}

func (l *eventLog) Enabled(context.Context, slog.Level) bool { return true }

func (l *eventLog) Handle(_ context.Context, r slog.Record) error {
	l.add(r.Message)
	return nil
}

func (l *eventLog) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *eventLog) WithGroup(string) slog.Handler      { return l }

// only returns the events that start with one of prefixes.
func only(events []string, prefixes ...string) []string {
	var out []string
	for _, event := range events {
		if slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(event, p) }) {
			out = append(out, event)
		}
	}
	return out
}

// stubModule contributes what its fields say and adds "<name>.<step>" to log
// for every call it gets.
type stubModule struct {
	name string
	log  *eventLog

	beginErr      error
	options       *rewriter.StorageIntegrityOptions
	contributeErr error
	server        module.ServerContribution
	agent         module.AgentContribution

	serverEnv module.ServerEnv
	agentEnv  module.AgentChainEnv
}

func (m *stubModule) step(name string) {
	if m.log != nil {
		m.log.add(m.name + "." + name)
	}
}

func (m *stubModule) Name() string { return m.name }
func (m *stubModule) BeginServer(env module.ServerEnv) (module.ServerModule, error) {
	m.step("BeginServer")
	m.serverEnv = env
	return stubServer{m}, m.beginErr
}
func (m *stubModule) BeginAgent(module.AgentEnv) (module.AgentModule, error) {
	m.step("BeginAgent")
	return stubAgent{m}, m.beginErr
}

type stubServer struct{ *stubModule }

func (s stubServer) RewriterOptions() *rewriter.StorageIntegrityOptions {
	s.step("RewriterOptions")
	return s.options
}
func (s stubServer) Contribute() (module.ServerContribution, error) {
	s.step("Contribute")
	if s.contributeErr != nil {
		return module.ServerContribution{}, s.contributeErr
	}
	out, preServe := s.server, s.server.PreServe
	out.PreServe = func(ctx context.Context) error {
		s.step("PreServe")
		if preServe != nil {
			return preServe(ctx)
		}
		return nil
	}
	out.Teardown = func() { s.step("Teardown") }
	return out, nil
}

type stubAgent struct{ *stubModule }

func (a stubAgent) Contribute(env module.AgentChainEnv) (module.AgentContribution, error) {
	a.step("Contribute")
	a.agentEnv = env
	if a.contributeErr != nil {
		return module.AgentContribution{}, a.contributeErr
	}
	out := a.agent
	out.Teardown = func() { a.step("Teardown") }
	return out, nil
}

// loggingRewriter is an injected rewriter that logs its two startup probes.
type loggingRewriter struct {
	siProbeStubRewriterFactory
	log      *eventLog
	probeErr error
}

func (f loggingRewriter) ProbeTableReferencePolicy(context.Context) error {
	f.log.add("rewriter policy probe")
	return nil
}
func (f loggingRewriter) ProbeStorageIntegrityBuild(context.Context) error {
	f.log.add("rewriter storage-integrity probe")
	return f.probeErr
}

// closingMaterializer logs its Close.
type closingMaterializer struct {
	recordingAgentMaterializer
	log *eventLog
}

func (m *closingMaterializer) Close() error {
	m.log.add("materializer closed")
	return nil
}

// buildTestAgent builds an agent whose materializer adds its construction and
// its Close to events.
func buildTestAgent(opts Options, events *eventLog) (*builtServer, error) {
	return buildAgentWithMaterializerBuilder(opts, nil, func(*config.Config) (rewriter.Materializer, error) {
		events.add("materializer built")
		return &closingMaterializer{log: events}, nil
	})
}

// testAgentOptions are the options of an agent with an explicit materializer.
func testAgentOptions(t *testing.T, mods ...Module) Options {
	t.Helper()
	ignoreHostConfig(t)
	cfg := minimalAgentConfig(t)
	cfg.Materialize.Enabled = true
	return Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Modules: mods}
}

func TestBuildServer_ModuleCallOrder(t *testing.T) {
	events := captureEvents(t)
	opts := fullServer(t)
	opts.Config.UpstreamGrantsCheck.Mode = "off"
	opts.Config.Observability.Collector.Enabled = false
	opts.Rewriter = loggingRewriter{log: events}
	m := &stubModule{name: "host", log: events, options: &rewriter.StorageIntegrityOptions{Enabled: true, Args: stubArgs{}}}
	m.server.Plugins = stubPlugins("sireserved", "sipeerguard", "sitablestate")
	opts.Modules = []Module{m}

	bs, err := buildServer(opts, newRedisFactory(opts.Config, opts.RedisClients))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := bs.preServe(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	bs.teardown()
	// What core does in between says where each call belongs.
	got := only(events.take(), "host.", "rewriter ", "network state loaded", "cluster manager", "table-reference guard", "concurrency limiter", "commitgate", "pool for replica closed")
	want := []string{
		"network state loaded",
		"host.BeginServer", "host.RewriterOptions",
		"rewriter policy probe", "rewriter table-reference policy verified", "rewriter storage-integrity probe",
		"cluster manager built in single-replica mode",
		"table-reference guard enabled", "concurrency limiter enabled",
		"host.Contribute",
		"commitgate enabled",
		"host.PreServe",
		"cluster manager started in single-replica mode",
		"host.Teardown", "pool for replica closed",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("events\n got %q\nwant %q", got, want)
	}
}

func TestBuildAgent_ModuleCallOrder(t *testing.T) {
	events := captureEvents(t)
	m := &stubModule{name: "host", log: events}
	opts := testAgentOptions(t, m)
	bs, err := buildTestAgent(opts, events)
	if err != nil {
		t.Fatal(err)
	}
	if err := bs.preServe(context.Background()); err != nil {
		t.Fatal(err)
	}
	bs.teardown()
	got := only(events.take(), "host.", "materializer ", "agent proxy mode")
	want := []string{
		"host.BeginAgent", "materializer built", "agent proxy mode: signing queries", "host.Contribute",
		"materializer closed", "host.Teardown",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("events\n got %q\nwant %q", got, want)
	}

	// The build refuses a bad key only after the modules accepted the
	// configuration, and calls nothing further.
	opts.Config.Agent.PrivateKeyHex = "not a key"
	if _, err := buildTestAgent(opts, events); err == nil || !strings.Contains(err.Error(), "failed to create agent signer") {
		t.Fatalf("err = %v, want the signer refusal", err)
	}
	if got := only(events.take(), "host.", "materializer "); !slices.Equal(got, []string{"host.BeginAgent"}) {
		t.Fatalf("a build without a signer called %q, want BeginAgent only", got)
	}
	m.beginErr = errors.New("the module refuses the configuration")
	if _, err := buildTestAgent(opts, events); err != m.beginErr {
		t.Fatalf("err = %v, want the error of the module, unchanged and before the signer's", err)
	}
}

// TestBuildServer_ModuleTeardownRunsOnFailedBuild fails the build after each
// module call: a module whose Contribute returned is torn down once, before the
// cluster manager that was opened before it.
func TestBuildServer_ModuleTeardownRunsOnFailedBuild(t *testing.T) {
	events := captureEvents(t)
	all := []string{"host.BeginServer", "host.RewriterOptions", "host.Contribute"}
	const closed = "pool for replica closed"
	for _, tc := range []struct {
		name string
		fail func(*testing.T, *Options, *stubModule)
		want string // in the error
		seen []string
	}{
		{"BeginServer", func(_ *testing.T, _ *Options, m *stubModule) { m.beginErr = errors.New("begin refused") },
			"begin refused", all[:1]},
		{"a plugin name of core", func(_ *testing.T, _ *Options, m *stubModule) {
			m.server.Plugins = []plugin.Registration{{Name: "auth", Plugin: m, Events: []plugin.Event{plugin.EventQuery}}}
		}, `module "host" registers the plugin "auth"`, append(slices.Clone(all), "host.Teardown", closed)},
		{"Contribute", func(_ *testing.T, _ *Options, m *stubModule) { m.contributeErr = errors.New("contribute refused") },
			"contribute refused", append(slices.Clone(all), closed)},
		{"the module after it", func(_ *testing.T, o *Options, _ *stubModule) {
			o.Modules = append(o.Modules, &stubModule{name: "second", contributeErr: errors.New("second refused")})
		}, "second refused", append(slices.Clone(all), "host.Teardown", closed)},
		{"the chain", func(t *testing.T, _ *Options, _ *stubModule) {
			full := serverManifest
			serverManifest = plugin.Manifest{}
			t.Cleanup(func() { serverManifest = full })
		}, "server plugin chain", append(slices.Clone(all), "host.Teardown", closed)},
		{"the keeper listener", func(_ *testing.T, o *Options, _ *stubModule) { o.Config.ReplicationProxy.Keeper.Enabled = true },
			"build replication keeper listener", append(slices.Clone(all), "host.Teardown", closed)},
		{"the interserver peer auth", func(_ *testing.T, o *Options, _ *stubModule) { o.Config.ReplicationProxy.Interserver.Enabled = true },
			"build replication interserver peer auth", append(slices.Clone(all), "host.Teardown", closed)},
		{"the interserver routes", func(_ *testing.T, o *Options, _ *stubModule) {
			o.Config.ReplicationProxy.Interserver.Enabled = true
			o.Config.RelayPrivateKeyHex, o.Config.Auth.Enabled = testRelayKeyHex, true
			o.Config.ReplicationProxy.Interserver.Routes = []config.ReplicationProxyInterserverRoute{{Peer: "x"}}
		}, "must be a decimal target indexer id", append(slices.Clone(all), "host.Teardown", closed)},
		{"the interserver listener", func(_ *testing.T, o *Options, _ *stubModule) {
			o.Config.ReplicationProxy.Interserver.Enabled = true
			o.Config.RelayPrivateKeyHex, o.Config.Auth.Enabled = testRelayKeyHex, true
		}, "build replication interserver listener", append(slices.Clone(all), "host.Teardown", closed)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ignoreHostConfig(t)
			m := &stubModule{name: "host", log: events}
			opts := Options{Config: withoutRewriter(minimalServerCfg(t)), NetworkState: network.NewInMemoryNetworkState(), Modules: []Module{m}}
			tc.fail(t, &opts, m)
			events.take()
			bs, err := buildServer(opts, nil)
			if err == nil {
				bs.teardown()
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if got := only(events.take(), "host.", closed); !slices.Equal(got, tc.seen) {
				t.Fatalf("events\n got %q\nwant %q", got, tc.seen)
			}
		})
	}
}

// TestBuildServer_RefusalAfterTheProbesClosesWhatWasBuilt fails each step between
// the rewriter probes and the first module that can open something. The rewriter
// is built by the library, so its connection has to end.
func TestBuildServer_RefusalAfterTheProbesClosesWhatWasBuilt(t *testing.T) {
	ignoreHostConfig(t)
	events := captureEvents(t)
	for _, tc := range []struct {
		name    string
		fail    func(*config.Config)
		want    string
		cluster bool // built before the step
	}{
		{"cluster manager", func(c *config.Config) { c.Shard = &cluster.ShardConfig{Name: "empty"} }, "failed to create cluster manager", false},
		{"credential provider", func(c *config.Config) {
			c.CredentialReplaceEnabled, c.CkhManagerConfigPath = true, filepath.Join(t.TempDir(), "missing.yaml")
		}, "load credential provider", true},
		// No address: refused without a dial.
		{"concurrency Redis", func(c *config.Config) { c.ConcurrencyLimit.Enabled = true }, "concurrency limiter redis", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			ends := &connEndCounter{}
			service := grpc.NewServer(grpc.StatsHandler(ends))
			rewriterpb.RegisterRewriterServiceServer(service, stubRewriterService{})
			go func() { _ = service.Serve(lis) }()
			t.Cleanup(service.Stop)

			cfg := minimalServerCfg(t)
			cfg.Rewriter.Engine, cfg.Rewriter.ServiceAddr, cfg.Rewriter.PhysicalDatabase = "grpc", lis.Addr().String(), "phys"
			tc.fail(cfg)
			events.take()
			bs, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState()}, newRedisFactory(cfg, nil))
			if err == nil {
				bs.teardown()
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			closed := only(events.take(), "pool for replica closed")
			if want := map[bool]int{true: 1}[tc.cluster]; len(closed) != want {
				t.Errorf("closed %d cluster pools, want %d", len(closed), want)
			}
			for deadline := time.Now().Add(10 * time.Second); ends.count() == 0; time.Sleep(10 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the rewriter of the refused start was not closed")
				}
			}
		})
	}
}

// TestBuildAgent_ModuleTeardownRunsOnFailedBuild fails the build after each call
// of a module: a module whose Contribute returned is torn down once, after the
// materializer and before the module it follows.
func TestBuildAgent_ModuleTeardownRunsOnFailedBuild(t *testing.T) {
	events := captureEvents(t)
	for _, tc := range []struct {
		name string
		fail func(*testing.T, *Options, *stubModule)
		want string
		seen []string
	}{
		{"a plugin name of core", func(_ *testing.T, _ *Options, m *stubModule) {
			m.agent.Plugins = []plugin.Registration{{Name: "agent", Plugin: m, Events: []plugin.Event{plugin.EventQuery}}}
		}, `module "host" registers the plugin "agent"`, []string{"materializer closed", "host.Teardown", "first.Teardown"}},
		{"Contribute", func(_ *testing.T, _ *Options, m *stubModule) { m.contributeErr = errors.New("contribute refused") },
			"contribute refused", []string{"materializer closed", "first.Teardown"}},
		{"Contribute of the first module", func(_ *testing.T, o *Options, _ *stubModule) {
			o.Modules[0].(*stubModule).contributeErr = errors.New("first refused")
		}, "first refused", []string{"materializer closed"}},
		{"Enlist", func(_ *testing.T, _ *Options, m *stubModule) {
			m.agent.Enlist = map[string][]plugin.Event{"auth": {plugin.EventQuery}}
		}, `module "host" enlists the plugin "auth"`, []string{"materializer closed", "host.Teardown", "first.Teardown"}},
		{"the implicit materializer", func(_ *testing.T, o *Options, _ *stubModule) { o.Config.Materialize.Implicit = true },
			"an implicit materializer needs a module in Options.Modules that sets MaterializeScope", []string{"materializer closed", "host.Teardown", "first.Teardown"}},
		{"the chain", func(t *testing.T, _ *Options, _ *stubModule) {
			full := agentManifest
			agentManifest = plugin.Manifest{}
			t.Cleanup(func() { agentManifest = full })
		}, "agent plugin chain", []string{"materializer closed", "host.Teardown", "first.Teardown"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &stubModule{name: "host", log: events}
			opts := testAgentOptions(t, &stubModule{name: "first", log: events}, m)
			tc.fail(t, &opts, m)
			events.take()
			bs, err := buildTestAgent(opts, events)
			if err == nil {
				bs.teardown()
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			got := slices.DeleteFunc(events.take(), func(e string) bool {
				return e != "materializer closed" && !strings.HasSuffix(e, ".Teardown")
			})
			if !slices.Equal(got, tc.seen) {
				t.Fatalf("closed %q, want %q", got, tc.seen)
			}
		})
	}
}

func TestBuildAgent_EnlistAddsCorePluginsToChains(t *testing.T) {
	ignoreHostConfig(t)
	build := func(t *testing.T, wanted ...map[string][]plugin.Event) (map[string][]string, error) {
		opts := Options{Config: minimalAgentConfig(t)}
		for i, events := range wanted {
			opts.Modules = append(opts.Modules, &stubModule{name: fmt.Sprint("host", i), agent: module.AgentContribution{Enlist: events}})
		}
		bs, err := buildAgent(opts, nil)
		if err != nil {
			return nil, err
		}
		t.Cleanup(bs.teardown)
		return chainNames(t, requireListenersShareChain(t, bs, "agent")), nil
	}
	const hello, strict = "hello", "query_input_complete_strict"

	chain, err := build(t)
	if err != nil {
		t.Fatal(err)
	}
	if len(chain[hello]) != 0 || len(chain[strict]) != 0 {
		t.Fatalf("without a module that enlists them: hello = %q, strict = %q, want none", chain[hello], chain[strict])
	}

	// Two modules may ask for the same event; chainNames would show a second
	// instance of a plugin as "name#2".
	both := map[string][]plugin.Event{"sessionstate": {plugin.EventHello}, "agent": {plugin.EventQueryInputCompleteStrict}}
	chain, err = build(t, both, map[string][]plugin.Event{"agent": {plugin.EventQuery, plugin.EventQueryInputCompleteStrict}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(chain[hello], []string{"sessionstate"}) || !slices.Equal(chain[strict], []string{"agent"}) || !slices.Equal(chain["query"], []string{"agent", "metrics"}) {
		t.Fatalf("hello = %q, strict = %q, query = %q", chain[hello], chain[strict], chain["query"])
	}

	// materialize is a core plugin that this agent does not run.
	for _, name := range []string{"materialize", "sistatement", "no_such_plugin"} {
		_, err := build(t, both, map[string][]plugin.Event{name: {plugin.EventQuery}})
		if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("module \"host1\" enlists the plugin %q", name)) {
			t.Errorf("enlisting %s: err = %v, want it refused by module and plugin name", name, err)
		}
	}
}

// moduleNetworkState is an in-memory state behind a type of the host's own.
type moduleNetworkState struct {
	*network.InMemoryNetworkState
	id string
}

// TestBuild_ModuleGetsTheHostRegistry: a wrapper would hide the interfaces that
// a module looks for.
func TestBuild_ModuleGetsTheHostRegistry(t *testing.T) {
	ignoreHostConfig(t)
	host := &moduleNetworkState{network.NewInMemoryNetworkState(), "host"}
	signer, err := auth.NewRelaySigner(testRelayKeyHex)
	if err != nil {
		t.Fatal(err)
	}

	m := &stubModule{name: "host"}
	cfg := withoutRewriter(minimalServerCfg(t))
	bs, err := buildServer(Options{Config: cfg, NetworkState: host, Signer: signer, Modules: []Module{m}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	bs.teardown()
	if m.serverEnv.NetworkState != registry.Registry(host) || m.serverEnv.Config != cfg || m.serverEnv.IndexerAddress != signer.Address() {
		t.Errorf("server env = %+v, want the registry, the config and the signer's address of the host", m.serverEnv)
	}
	// A relay key of the configuration is not the identity of the indexer.
	cfg.RelayPrivateKeyHex = testRelayKeyHex
	bs, err = buildServer(Options{Config: cfg, NetworkState: host, Modules: []Module{m}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	bs.teardown()
	if m.serverEnv.IndexerAddress != "" {
		t.Errorf("IndexerAddress = %q without a signer of the host, want none", m.serverEnv.IndexerAddress)
	}

	opts := testAgentOptions(t, m)
	opts.NetworkState = host
	bs, err = buildTestAgent(opts, &eventLog{})
	if err != nil {
		t.Fatal(err)
	}
	bs.teardown()
	if reg, err := m.agentEnv.NetworkState(); err != nil || reg != registry.Registry(host) || !m.agentEnv.HostNetworkState {
		t.Errorf("agent registry = %v, %v, host = %v; want the host's", reg, err, m.agentEnv.HostNetworkState)
	}
}

// TestBuildAgent_ChainEnv checks what an agent without a registry of the host
// gives its modules.
func TestBuildAgent_ChainEnv(t *testing.T) {
	failover := &stubFailover{}
	m := &stubModule{name: "host", agent: module.AgentContribution{UpstreamFailover: failover}}
	opts := testAgentOptions(t, m)
	cfg := opts.Config
	cfg.Materialize.Optional = true
	opts.NetworkState = nil
	verify := true
	cfg.NetworkState.EndpointTLS = &verify
	cfg.NetworkState.EndpointVerify, cfg.NetworkState.EndpointChainID = config.EndpointVerifySigner, 5
	emptyStateFile := filepath.Join(t.TempDir(), "network.yaml")
	if err := os.WriteFile(emptyStateFile, []byte("indexer_infos: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.Agent.Upstream, cfg.NetworkState.Source = "", emptyStateFile

	bs, err := buildAgentWithMaterializerBuilder(opts, nil, func(*config.Config) (rewriter.Materializer, error) { return nil, errors.New("no engine") })
	if err != nil {
		t.Fatal(err)
	}
	defer bs.teardown()
	signer, err := auth.NewRelaySigner(cfg.Agent.PrivateKeyHex)
	if err != nil {
		t.Fatal(err)
	}
	env := m.agentEnv
	if !env.MaterializerDegraded || env.HostNetworkState || env.Signer.Address() != signer.Address() {
		t.Errorf("degraded = %v, host registry = %v, signer = %s", env.MaterializerDegraded, env.HostNetworkState, env.Signer.Address())
	}
	first, err := env.NetworkState()
	if err != nil {
		t.Fatal(err)
	}
	if second, err := env.NetworkState(); err != nil || second == first {
		t.Errorf("NetworkState returned the same registry twice (err %v), want each call to load one", err)
	}

	srv := requireProxyServer(t, bs.listeners[0])
	if !srv.FailoverTLS.SignerMode() {
		t.Error("a failover would not dial the way the agent dials its upstream")
	}
	if srv.UpstreamFailover != plugin.UpstreamFailover(failover) {
		t.Errorf("UpstreamFailover = %v, want the module's", srv.UpstreamFailover)
	}
}

// stubFailover never finds another host.
type stubFailover struct{ _ int }

func (*stubFailover) Candidates(context.Context, string) ([]string, error) { return nil, nil }
func (*stubFailover) Reason(plugin.FailoverPhase, error, *chproto.Exception) (string, bool) {
	return "", false
}

type stubServing struct{}

func (stubServing) ServesLocally(string) bool { return false }

type stubExtension struct{}

func (stubExtension) BeginQuery(ctx context.Context, _ *plugin.QueryContext) context.Context {
	return ctx
}
func (stubExtension) ScrubException(_ chsession.Session, message string) string { return message }
func (stubExtension) SessionClosed(chsession.Session)                           {}

// TestNew_RejectsTwoModulesClaimingTheRewriter also covers the other things
// that only one module may set. The error names both modules, and those that
// contributed are torn down.
func TestNew_RejectsTwoModulesClaimingTheRewriter(t *testing.T) {
	ignoreHostConfig(t)
	for _, tc := range []struct {
		what  string
		agent bool
		set   func(*stubModule)
		torn  bool
	}{
		{"RewriterOptions", false, func(m *stubModule) { m.options = &rewriter.StorageIntegrityOptions{} }, false},
		{"RewriteExtension", false, func(m *stubModule) { m.server.RewriteExtension = stubExtension{} }, true},
		{"LocalServing", false, func(m *stubModule) { m.server.LocalServing = stubServing{} }, true},
		{"MaterializeScope", true, func(m *stubModule) { m.agent.MaterializeScope = func(string) bool { return true } }, true},
		{"UpstreamFailover", true, func(m *stubModule) { m.agent.UpstreamFailover = &stubFailover{} }, true},
	} {
		t.Run(tc.what, func(t *testing.T) {
			events := &eventLog{}
			first, second := &stubModule{name: "first", log: events}, &stubModule{name: "second", log: events}
			tc.set(first)
			tc.set(second)
			opts := Options{Config: minimalRouterOnlyConfig(t), NetworkState: network.NewInMemoryNetworkState(), Modules: []Module{first, second}}
			if tc.agent {
				opts.Config = minimalAgentConfig(t)
			}
			_, err := New(opts)
			want := fmt.Sprintf(`the modules "first" and "second" both set %s`, tc.what)
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("err = %v, want %q", err, want)
			}
			var torn []string
			for _, event := range events.take() {
				if strings.HasSuffix(event, ".Teardown") {
					torn = append(torn, event)
				}
			}
			if want := []string{"second.Teardown", "first.Teardown"}; tc.torn && !slices.Equal(torn, want) || !tc.torn && torn != nil {
				t.Fatalf("torn down %q, want %q: %v", torn, want, tc.torn)
			}
		})
	}

	t.Run("one claims, the other does not need the rewriter", func(t *testing.T) {
		cfg := minimalRouterOnlyConfig(t)
		m := &stubModule{name: "host", options: &rewriter.StorageIntegrityOptions{DefaultReadMode: "host"}}
		_, got, err := beginServerModules([]Module{m, &stubModule{name: "other"}}, module.ServerEnv{Config: cfg, NetworkState: network.NewInMemoryNetworkState()})
		if err != nil || got.DefaultReadMode != "host" {
			t.Fatalf("options = %+v, %v; want those of the module that claims the rewriter", got, err)
		}
	})
}

// TestBuild_ModuleCannotTakeACorePluginName tries every name of the manifests.
// plugin.Assemble alone would accept a core plugin that the process does not
// run: the agent here has no sessionstate and no materialize.
func TestBuild_ModuleCannotTakeACorePluginName(t *testing.T) {
	ignoreHostConfig(t)
	for _, tc := range []struct {
		chain    string
		manifest plugin.Manifest
		slots    []string
		build    func(*stubModule) error
	}{
		// Spelled out, not read from manifest.go: a core guard added there by
		// mistake has to fail here.
		{"server", ServerManifest(), []string{"sireserved", "sipeerguard", "lthash", "sitablestate", "si_ingress"}, func(m *stubModule) error {
			_, err := New(Options{Config: minimalRouterOnlyConfig(t), NetworkState: network.NewInMemoryNetworkState(), Modules: []Module{m}})
			return err
		}},
		{"agent", AgentManifest(), []string{"si_read_mode", "sistatement"}, func(m *stubModule) error {
			_, err := New(Options{Config: minimalAgentConfig(t), Modules: []Module{m}})
			return err
		}},
	} {
		names := map[string]bool{}
		for _, listed := range tc.manifest {
			for _, name := range listed {
				names[name] = true
			}
		}
		for _, slot := range tc.slots {
			if !names[slot] {
				t.Errorf("%s: modules may register %q, which the manifest does not list", tc.chain, slot)
			}
		}
		for name := range names {
			regs := []plugin.Registration{{Name: name, Plugin: everyEventPlugin{}, Events: []plugin.Event{plugin.EventQuery}}}
			err := tc.build(&stubModule{name: "host", server: module.ServerContribution{Plugins: regs}, agent: module.AgentContribution{Plugins: regs}})
			refused := err != nil && strings.Contains(err.Error(), fmt.Sprintf(`module "host" registers the plugin %q, but a module can only fill`, name))
			if refused == slices.Contains(tc.slots, name) {
				t.Errorf("%s: registering %s: err = %v, module slots are %q", tc.chain, name, err, tc.slots)
			}
		}
	}
}

// everyEventPlugin joins every event and does nothing.
type everyEventPlugin struct{}

func (everyEventPlugin) OnConnect(context.Context, chsession.Session) error { return nil }
func (everyEventPlugin) OnDisconnect(chsession.Session)                     {}
func (everyEventPlugin) OnHello(context.Context, chsession.Session, *chproto.ClientHello) error {
	return nil
}
func (everyEventPlugin) OnHandshakeComplete(context.Context, chsession.Session, time.Duration) {}
func (everyEventPlugin) OnQuery(context.Context, *plugin.QueryContext) error                   { return nil }
func (everyEventPlugin) OnClientData(context.Context, *plugin.QueryContext, []byte) error      { return nil }
func (everyEventPlugin) OnClientDataStrict(context.Context, *plugin.QueryContext, []byte) error {
	return nil
}
func (everyEventPlugin) OnException(context.Context, chsession.Session, *chproto.Exception) error {
	return nil
}
func (everyEventPlugin) OnQueryInputCompleteStrict(context.Context, *plugin.QueryContext) error {
	return nil
}
func (everyEventPlugin) OnQueryInputComplete(context.Context, *plugin.QueryContext) {}
func (everyEventPlugin) OnQueryAbort(context.Context, *plugin.QueryContext)         {}
func (everyEventPlugin) OnQuerySuccess(context.Context, chsession.Session, string)  {}
func (everyEventPlugin) OnQueryComplete(context.Context, chsession.Session)         {}
func (everyEventPlugin) OnClose(chsession.Session)                                  {}

func TestNew_RejectsUnusableModules(t *testing.T) {
	ignoreHostConfig(t)
	var typedNil *stubModule
	for _, tc := range []struct {
		mods []Module
		want string
	}{
		{[]Module{&stubModule{name: "a"}, nil}, "Options.Modules[1] is nil"},
		{[]Module{typedNil}, "Options.Modules[0] is nil"},
		{[]Module{&stubModule{}}, "Options.Modules[0] (*housegate.stubModule) has no name"},
		{[]Module{&stubModule{name: "a"}, &stubModule{name: "a"}}, `Options.Modules has two modules named "a"`},
	} {
		for _, cfg := range []*config.Config{minimalRouterOnlyConfig(t), minimalAgentConfig(t)} {
			if _, err := New(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Modules: tc.mods}); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want %q", err, tc.want)
			}
		}
	}
}

// emptyModule adds nothing to a process: it returns nil for a server and for an
// agent.
type emptyModule struct{}

func (emptyModule) Name() string                                              { return "storage-integrity" }
func (emptyModule) BeginServer(module.ServerEnv) (module.ServerModule, error) { return nil, nil }
func (emptyModule) BeginAgent(module.AgentEnv) (module.AgentModule, error)    { return nil, nil }

// zeroModule adds nothing either: it returns the zero value of everything.
type zeroModule struct{ emptyModule }

func (zeroModule) BeginServer(module.ServerEnv) (module.ServerModule, error) {
	return zeroServer{}, nil
}
func (zeroModule) BeginAgent(module.AgentEnv) (module.AgentModule, error) { return zeroAgent{}, nil }

type zeroServer struct{}

func (zeroServer) RewriterOptions() (o *rewriter.StorageIntegrityOptions) { return }
func (zeroServer) Contribute() (c module.ServerContribution, _ error)     { return }

type zeroAgent struct{}

func (zeroAgent) Contribute(module.AgentChainEnv) (c module.AgentContribution, _ error) {
	return
}

// TestBuild_ModulesThatAddNothing runs a server and an agent through their whole
// life with modules that add nothing. Both have the chain of a process without
// storage integrity, and no refusal hook.
func TestBuild_ModulesThatAddNothing(t *testing.T) {
	for _, m := range []Module{emptyModule{}, zeroModule{}} {
		t.Run(fmt.Sprintf("%T", m), func(t *testing.T) {
			ignoreHostConfig(t)
			for _, build := range []func() (*builtServer, error){
				func() (*builtServer, error) {
					return buildServer(Options{Config: minimalRouterOnlyCfg(t), NetworkState: network.NewInMemoryNetworkState(), Modules: []Module{m}}, nil)
				},
				func() (*builtServer, error) {
					return buildAgent(Options{Config: minimalAgentConfig(t), Modules: []Module{m}}, nil)
				},
			} {
				bs, err := build()
				if err != nil {
					t.Fatal(err)
				}
				srv := requireProxyServer(t, bs.listeners[0])
				if srv.KeepsSessionOnException != nil || srv.MarkPreInputRefusal != nil || srv.UpstreamFailover != nil {
					t.Error("the server has a hook that no module set")
				}
				for event, names := range chainNames(t, srv.Hooks.(*plugin.PluginChain)) {
					for _, name := range names {
						if slices.Contains(slices.Concat(serverModuleSlots, agentModuleSlots), name) {
							t.Errorf("%s has %s, which no module registered", event, name)
						}
					}
				}
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				if err := bs.preServe(ctx); err != nil {
					t.Error(err)
				}
				bs.teardown()
			}
		})
	}
}

// TestBuild_JoinsTheContributionsOfSeveralModules covers what more than one
// module may set.
func TestBuild_JoinsTheContributionsOfSeveralModules(t *testing.T) {
	ignoreHostConfig(t)
	events := &eventLog{}
	stub := func(name string, code proto.Error, preServe error) *stubModule {
		keeps := func(exc *chproto.Exception) bool { return exc.Code == code }
		mark := func(_ *chproto.Query, err error) error { return fmt.Errorf("%s(%w)", name, err) }
		return &stubModule{name: name, log: events,
			server: module.ServerContribution{
				KeepsSessionOnException: keeps, MarkPreInputRefusal: mark, GrantsReadOnlyDatabases: []string{name},
				PreServe: func(context.Context) error { return preServe },
			},
			agent: module.AgentContribution{KeepsSessionOnException: keeps, MarkPreInputRefusal: mark},
		}
	}
	failed := errors.New("second does not serve")
	// The module in the middle sets no hook.
	mods := []Module{stub("storage-integrity", 1, nil), &stubModule{name: "none"}, stub("second", 2, failed), stub("third", 3, nil)}

	agentOpts := testAgentOptions(t, mods...)
	agentBS, err := buildTestAgent(agentOpts, &eventLog{})
	if err != nil {
		t.Fatal(err)
	}
	defer agentBS.teardown()
	serverBS, err := buildServer(Options{Config: minimalRouterOnlyCfg(t), NetworkState: network.NewInMemoryNetworkState(), Modules: mods}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, bs := range []*builtServer{serverBS, agentBS} {
		srv := requireProxyServer(t, bs.listeners[0])
		var kept []bool
		for code := range 5 {
			kept = append(kept, srv.KeepsSessionOnException(&chproto.Exception{Code: proto.Error(code)}))
		}
		if !slices.Equal(kept, []bool{false, true, true, true, false}) {
			t.Errorf("%s keeps the session for the codes 0 to 4: %v, want 1, 2 and 3", bs.listeners[0].Label, kept)
		}
		if got := srv.MarkPreInputRefusal(nil, errors.New("refused")).Error(); got != "third(second(storage-integrity(refused)))" {
			t.Errorf("%s marks %q, want the marks in the order of the modules", bs.listeners[0].Label, got)
		}
	}

	events.take()
	if err := serverBS.preServe(context.Background()); err != failed {
		t.Errorf("preServe = %v, want the error of the second module", err)
	}
	serverBS.teardown()
	want := []string{"storage-integrity.PreServe", "second.PreServe", "third.Teardown", "second.Teardown", "storage-integrity.Teardown"}
	if got := events.take(); !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}

	cfg := withoutRewriter(minimalServerCfg(t))
	forwarding, err := buildServer(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), CredProvider: fakeCreds{}, Modules: mods}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer forwarding.teardown()
	if c := forwarding.grantsChecker; c == nil || !slices.Equal(c.Policy.ReadOnlyDatabases, []string{"storage-integrity", "second", "third"}) {
		t.Errorf("grants checker = %+v, want the read-only databases of all modules", c)
	}
}

// stubArgs is an args source that builds nothing.
type stubArgs struct{}

func (stubArgs) Begin(context.Context, string) (rewriter.StorageIntegrityArgsPass, error) {
	return nil, nil
}

// pointerArgs is an args source whose nil pointer is not a nil interface.
type pointerArgs struct{ stubArgs }

// slotPlugin does nothing in the place name of a manifest.
type slotPlugin struct {
	everyEventPlugin
	name string
}

// storageIntegrityStub stands for the storage-integrity module in a server: it
// enables storage integrity in the rewriter and registers the guards that core
// then requires.
func storageIntegrityStub() *stubModule {
	m := &stubModule{name: "storage-integrity", options: &rewriter.StorageIntegrityOptions{Enabled: true, Args: stubArgs{}}}
	m.server.Plugins = stubPlugins("sireserved", "sipeerguard", "sitablestate")
	return m
}

// stubPlugins registers a plugin that does nothing under each name of a module
// slot, for every event of the manifest that lists it.
func stubPlugins(names ...string) (regs []plugin.Registration) {
	for _, name := range names {
		manifest := serverManifest
		if slices.Contains(agentModuleSlots, name) {
			manifest = agentManifest
		}
		reg := plugin.Registration{Name: name, Plugin: &slotPlugin{name: name}}
		for event, listed := range manifest {
			if slices.Contains(listed, name) {
				reg.Events = append(reg.Events, event)
			}
		}
		regs = append(regs, reg)
	}
	return regs
}

// TestBuild_ModulePluginJoinsItsEvents leaves out one event of one plugin at a
// time. plugin.Assemble accepts that, and a guard that misses an event passes
// what it should have refused.
func TestBuild_ModulePluginJoinsItsEvents(t *testing.T) {
	ignoreHostConfig(t)
	optional := []string{
		"sitablestate query_complete", "sitablestate close", "sitablestate exception", "sitablestate query_success", "sitablestate query_abort",
		"sipeerguard query_complete", "sipeerguard close", "sipeerguard exception", "sipeerguard query_success", "sipeerguard query_abort",
	}
	tried := 0
	for _, name := range []string{"sireserved", "sipeerguard", "lthash", "sitablestate", "si_ingress", "si_read_mode", "sistatement"} {
		full := stubPlugins(name)[0]
		for i, event := range full.Events {
			tried++
			reg := full
			reg.Events = slices.Delete(slices.Clone(full.Events), i, i+1)
			m := &stubModule{name: "host"}
			cfg := minimalRouterOnlyConfig(t)
			if slices.Contains(agentModuleSlots, name) {
				cfg = minimalAgentConfig(t)
				m.agent.Plugins = []plugin.Registration{reg}
			} else {
				m.server.Plugins = []plugin.Registration{reg}
			}
			_, err := New(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Modules: []Module{m}})
			if slices.Contains(optional, name+" "+string(event)) {
				if err != nil {
					t.Errorf("%s without %s: %v", name, event, err)
				}
			} else if want := fmt.Sprintf("registers the plugin %q without the event %q", name, event); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("err = %v, want %q", err, want)
			}
		}
	}
	if tried != 1+6+4+6+6+1+9 {
		t.Errorf("tried %d events", tried)
	}
}

// TestNew_RefusesConfigurationThatNoModuleHonours: a process whose configuration
// asks for a part of storage integrity does not start without it, whatever the
// module named storage-integrity leaves out. The last case of each setting shows
// that the missing part is all that stops it.
func TestNew_RefusesConfigurationThatNoModuleHonours(t *testing.T) {
	ignoreHostConfig(t)
	enabled := &rewriter.StorageIntegrityOptions{Enabled: true, Args: stubArgs{}}
	lane := &rewriter.StorageIntegrityOptions{InsertLaneEnabled: true}
	set := func(si siSection) func(*config.Config) {
		return func(c *config.Config) { c.StorageIntegrity.Set(si) }
	}
	enable, ingress := set(siSection{Enabled: true}), set(siSection{Ingress: true})
	lthash := func(c *config.Config) { c.LtHash.Set(lthashSection{Enabled: true}) }
	none := func(*config.Config) {}
	for _, tc := range []struct {
		name    string
		agent   bool
		set     func(*config.Config)
		options *rewriter.StorageIntegrityOptions
		plugins []string
		want    string // "" starts
	}{
		{"storage integrity, no options", false, enable, nil, []string{"sireserved", "sitablestate"}, "storage_integrity.enabled is set"},
		{"storage integrity, options that enable nothing", false, enable, lane, []string{"sireserved", "sitablestate", "si_ingress"}, "storage_integrity.enabled is set"},
		{"storage integrity, no reserved-name guard", false, enable, enabled, []string{"sitablestate"}, `with the plugin "sireserved"`},
		{"storage integrity, no table-state gate", false, enable, enabled, []string{"sireserved"}, `with the plugin "sitablestate"`},
		{"storage integrity", false, enable, enabled, []string{"sireserved", "sitablestate"}, ""},
		{"storage integrity, no peer guard", false, func(c *config.Config) { enable(c); c.Rewriter.PhysicalDatabase = "phys" }, enabled, []string{"sireserved", "sitablestate"}, `with the plugin "sipeerguard"`},
		{"storage integrity with a physical database", false, func(c *config.Config) { enable(c); c.Rewriter.PhysicalDatabase = "phys" }, enabled, []string{"sireserved", "sitablestate", "sipeerguard"}, ""},
		{"a module enables it by itself", false, none, enabled, nil, `with the plugin "sireserved"`},
		{"no args source", false, none, &rewriter.StorageIntegrityOptions{Enabled: true}, nil, "without RewriterOptions.Args"},
		{"typed-nil args source", false, none, &rewriter.StorageIntegrityOptions{Enabled: true, Args: (*pointerArgs)(nil)}, nil, "without RewriterOptions.Args"},
		{"insert lane, no ingress", false, none, lane, nil, `RewriterOptions.InsertLaneEnabled is set, but no module in Options.Modules provides it: it needs the module "storage-integrity" of the Go package github.com/sentioxyz/sentio-network/si/simodule, with the plugin "si_ingress"`},
		{"insert lane", false, none, lane, []string{"si_ingress"}, ""},
		{"ingress, no insert lane", false, ingress, nil, []string{"si_ingress"}, "storage_integrity.ingress.enabled is set"},
		{"ingress, no plugin", false, ingress, lane, nil, "storage_integrity.ingress.enabled is set"},
		{"lthash", false, lthash, nil, nil, "lthash.enabled is set"},
		{"lthash present", false, lthash, nil, []string{"lthash"}, ""},
		{"agent lane", true, set(siSection{Agent: true}), nil, []string{"si_read_mode"}, "storage_integrity.agent.enabled is set"},
		{"read mode", true, set(siSection{ReadMode: "safe"}), nil, []string{"sistatement"}, "storage_integrity.agent.read_mode is set"},
		{"read mode present", true, set(siSection{ReadMode: "safe"}), nil, []string{"si_read_mode"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := &eventLog{}
			m := &stubModule{name: "storage-integrity", log: events, options: tc.options}
			m.server.Plugins, m.agent.Plugins = stubPlugins(tc.plugins...), stubPlugins(tc.plugins...)
			opts := Options{Config: minimalRouterOnlyCfg(t), NetworkState: network.NewInMemoryNetworkState(), Rewriter: loggingRewriter{log: events}, Modules: []Module{m}}
			build := func() (*builtServer, error) { return buildServer(opts, nil) }
			if tc.agent {
				opts.Config = minimalAgentConfig(t)
				build = func() (*builtServer, error) { return buildAgent(opts, nil) }
			}
			tc.set(opts.Config)
			bs, err := build()
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				bs.teardown()
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if logged := events.take(); slices.Contains(logged, "storage-integrity.Contribute") != slices.Contains(logged, "storage-integrity.Teardown") {
				t.Errorf("events %q: what the module contributed has to be torn down", logged)
			}
		})
	}
}

// TestNew_RefusesStorageIntegrityConfigWithoutModule: a host that forgot the
// storage-integrity module gets no process at all for a configuration that needs
// it. Without the setting the same host starts.
func TestNew_RefusesStorageIntegrityConfigWithoutModule(t *testing.T) {
	ignoreHostConfig(t)
	for _, tc := range []struct {
		setting string
		agent   bool
		set     func(*config.Config)
		want    string
	}{
		{"storage_integrity.enabled", false, enableSI, "storage_integrity.enabled is set"},
		{"storage_integrity.ingress.enabled", false, func(c *config.Config) { c.StorageIntegrity.Set(siSection{Ingress: true}) }, "storage_integrity.ingress.enabled is set"},
		{"lthash.enabled", false, func(c *config.Config) { c.LtHash.Set(lthashSection{Enabled: true}) }, "lthash.enabled is set"},
		{"storage_integrity.agent.enabled", true, func(c *config.Config) { c.StorageIntegrity.Set(siSection{Agent: true}) }, "storage_integrity.agent.enabled is set"},
		{"storage_integrity.agent.read_mode", true, func(c *config.Config) { setReadMode(c, "safe") }, "storage_integrity.agent.read_mode is set"},
	} {
		t.Run(tc.setting, func(t *testing.T) {
			opts := Options{Config: minimalRouterOnlyConfig(t), NetworkState: network.NewInMemoryNetworkState()}
			if tc.agent {
				opts.Config = minimalAgentConfig(t)
			}
			bs, err := newBuilt(opts)
			if err != nil {
				t.Fatalf("without the setting: %v", err)
			}
			bs.teardown()
			tc.set(opts.Config)
			bs, err = newBuilt(opts)
			if err == nil {
				bs.teardown()
			}
			if want := tc.want + `, but no module in Options.Modules provides it: it needs the module "storage-integrity" of the Go package github.com/sentioxyz/sentio-network/si/simodule`; err == nil || !strings.HasPrefix(err.Error(), want) {
				t.Fatalf("err = %v, want %q", err, want)
			}
		})
	}
}

// TestBuildChains_IsTheProxyOfNew: the chains are those of the listeners that
// New builds, the configuration is validated as New does it, and teardown
// releases the build.
func TestBuildChains_IsTheProxyOfNew(t *testing.T) {
	ignoreHostConfig(t)
	events := &eventLog{}
	server := minimalRouterOnlyConfig(t)
	server.InternalListen = "127.0.0.1:0"
	server.ReplicationProxy.Keeper.Enabled = true // a listener without a chain
	server.ReplicationProxy.Keeper.Listen, server.ReplicationProxy.Keeper.Upstreams = "127.0.0.1:0", []string{"127.0.0.1:1"}
	for _, tc := range []struct {
		cfg  *config.Config
		want []string
	}{{server, []string{"external", "internal"}}, {minimalAgentConfig(t), []string{"agent"}}} {
		opts := Options{Config: tc.cfg, NetworkState: network.NewInMemoryNetworkState(), Modules: []Module{&stubModule{name: "host", log: events}}}
		chains, teardown, err := BuildChains(opts)
		if err != nil {
			t.Fatal(err)
		}
		if labels := slices.Sorted(maps.Keys(chains)); !slices.Equal(labels, tc.want) {
			t.Errorf("labels = %q, want %q", labels, tc.want)
		}
		bs, err := newBuilt(opts)
		if err != nil {
			t.Fatal(err)
		}
		for _, listener := range bs.listeners {
			if runner, ok := listener.Runner.(*proxyServerRunner); ok {
				requireChain(t, chains[listener.Label], chainNames(t, runner.server.Hooks.(*plugin.PluginChain)))
			}
		}
		bs.teardown()
		events.take()
		teardown()
		if got := events.take(); !slices.Equal(got, []string{"host.Teardown"}) {
			t.Errorf("teardown called %q, want the Teardown of the module", got)
		}
		tc.cfg.Listen = ""
		if chains, teardown, err := BuildChains(opts); err == nil || chains != nil || teardown != nil {
			t.Errorf("an invalid configuration: chains %v, teardown set = %v, err %v; want the refusal only", chains, teardown != nil, err)
		}
	}
}

// TestBeginServerModules_TypedNilArgs: the rewriter compares Args with nil, so
// a nil pointer in it would panic on the first statement.
func TestBeginServerModules_TypedNilArgs(t *testing.T) {
	m := &stubModule{name: "host", options: &rewriter.StorageIntegrityOptions{Args: (*pointerArgs)(nil)}}
	_, options, err := beginServerModules([]Module{m}, module.ServerEnv{Config: minimalRouterOnlyCfg(t)})
	if err != nil || options.Args != nil {
		t.Errorf("Args = %#v, %v; want nil", options.Args, err)
	}
}

// TestBuildAgent_PinnedUpstreamBoundsTheModules: the TLS settings of a pinned
// upstream are those of one address, so a module cannot use them for another
// one that the network state wants dialed over TLS.
func TestBuildAgent_PinnedUpstreamBoundsTheModules(t *testing.T) {
	m := &stubModule{name: "host"}
	opts := testAgentOptions(t, m)
	other, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	pinned, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Close()
	opts.Config.Agent.Upstream = pinned.Addr().String()

	bs, err := buildTestAgent(opts, &eventLog{})
	if err != nil {
		t.Fatal(err)
	}
	codec, err := m.agentEnv.DialUpstream(context.Background(), pinned.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	conn, ok := codec.Conn().(interface {
		net.Conn
		UpstreamAddress() string
	})
	if !ok || conn.UpstreamAddress() != pinned.Addr().String() {
		t.Errorf("the connection is a %T, want a net.Conn that remembers the pinned address", codec.Conn())
	} else {
		conn.Close()
	}
	if _, err := m.agentEnv.DialUpstream(context.Background(), other.Addr().String()); err == nil || !strings.Contains(err.Error(), "agent.upstream pins the agent") {
		t.Errorf("dialing another address: err = %v, want it refused", err)
	}

	bs.teardown() // frees the client_seq counter for the second build
	m.agent.UpstreamFailover = &stubFailover{}
	if _, err := buildTestAgent(opts, &eventLog{}); err == nil || !strings.Contains(err.Error(), "sets UpstreamFailover, but agent.upstream pins") {
		t.Errorf("a failover next to a pinned upstream: err = %v, want it refused", err)
	}
}

// TestProxy_EndsTheContextBeforeTeardown: a module may start goroutines in
// PreServe that live until ctx ends, and wait for them in Teardown. A proxy
// whose modules are torn down does not run again.
func TestProxy_EndsTheContextBeforeTeardown(t *testing.T) {
	ignoreHostConfig(t)
	for name, run := range map[string]func(Proxy, context.Context) error{
		"Run": Proxy.Run,
		"RunWith": func(p Proxy, ctx context.Context) error {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				return err
			}
			defer ln.Close()
			return p.RunWith(ctx, ln)
		},
	} {
		t.Run(name, func(t *testing.T) {
			events := &eventLog{}
			failed := errors.New("second module")
			var ctx context.Context
			waits := &waitingModule{started: &ctx, log: events}
			fails := &stubModule{name: "fails", log: events}
			fails.server.PreServe = func(context.Context) error { return failed }
			cfg := minimalRouterOnlyConfig(t)
			cfg.Listen = "127.0.0.1:0"
			p, err := New(Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Modules: []Module{waits, fails}})
			if err != nil {
				t.Fatal(err)
			}
			if err := run(p, context.Background()); !errors.Is(err, failed) {
				t.Fatalf("err = %v, want %v", err, failed)
			}
			if got := only(events.take(), "waits.", "fails.PreServe", "fails.Teardown"); !slices.Equal(got, []string{"waits.PreServe", "fails.PreServe", "fails.Teardown", "waits.Teardown"}) {
				t.Errorf("events %q", got)
			}
			if err := run(p, context.Background()); err == nil || !strings.Contains(err.Error(), "already called") {
				t.Errorf("a second call: err = %v, want it refused", err)
			}
			if got := events.take(); len(got) > 0 {
				t.Errorf("a second call reached the modules: %q", got)
			}
		})
	}
}

// waitingModule records in Teardown whether the context of PreServe had ended.
type waitingModule struct {
	started *context.Context
	log     *eventLog
}

func (*waitingModule) Name() string                                           { return "waits" }
func (*waitingModule) BeginAgent(module.AgentEnv) (module.AgentModule, error) { return nil, nil }
func (m *waitingModule) BeginServer(module.ServerEnv) (module.ServerModule, error) {
	return waitingServer{m}, nil
}

type waitingServer struct{ *waitingModule }

func (waitingServer) RewriterOptions() *rewriter.StorageIntegrityOptions { return nil }
func (m waitingServer) Contribute() (module.ServerContribution, error) {
	return module.ServerContribution{
		PreServe: func(ctx context.Context) error {
			m.log.add("waits.PreServe")
			*m.started = ctx
			return nil
		},
		Teardown: func() {
			if (*m.started).Err() == nil {
				m.log.add("waits.Teardown before its context ended")
				return
			}
			m.log.add("waits.Teardown")
		},
	}, nil
}

type hostTablePolicy struct {
	everyEventPlugin
	physical, logical, completed int
}

// Host preferences must never suppress permit release in the wrapper.
func (*hostTablePolicy) RunOnPeerTrust() bool               { return false }
func (*hostTablePolicy) RunOnForward() bool                 { return false }
func (*hostTablePolicy) RequiresTablePolicyLifecycle() bool { return true }
func (p *hostTablePolicy) OnQuery(context.Context, *plugin.QueryContext) error {
	p.logical++
	return nil
}
func (p *hostTablePolicy) OnPhysicalQuery(context.Context, *plugin.QueryContext) error {
	p.physical++
	return nil
}
func (p *hostTablePolicy) OnQueryComplete(context.Context, chsession.Session) { p.completed++ }

func TestPolicyExecutionAndTerminalEvents(t *testing.T) {
	opts := fullServer(t)
	host := &hostTablePolicy{}
	opts.TablePolicy = host
	c := buildServerChain(t, opts)
	names := chainNames(t, c)
	for _, event := range []string{"query", "exception", "query_abort", "query_complete", "query_success", "close"} {
		if !slices.Contains(names[event], "table_policy") {
			t.Fatalf("missing %s hook", event)
		}
	}
	var only plugin.PluginChain
	for i, name := range names["query"] {
		if name == "physical_table_policy" || name == "table_policy" {
			only.QueryPlugins = append(only.QueryPlugins, c.QueryPlugins[i])
		}
	}
	if len(only.QueryPlugins) != 2 {
		t.Fatal("missing table policy guard")
	}
	only.QueryCompletePlugins = []plugin.QueryCompletePlugin{c.QueryCompletePlugins[slices.Index(names["query_complete"], "table_policy")]}
	for _, mode := range []string{"local", "driver", "maintenance", "operator", "peer", "forwarded", "routed", "forwarding"} {
		t.Run(mode, func(t *testing.T) {
			left, right := net.Pipe()
			defer left.Close()
			defer right.Close()
			sess := chsession.New(1, left)
			s := sess.State()
			var physical, logical int
			switch mode {
			case "local":
				logical = 1
			case "driver":
				s.SetIsDriver(true)
				logical = 1
			case "maintenance":
				s.SetMaintenance(true)
				physical = 1
			case "operator":
				s.SetPlatformOperator(true)
				physical = 1
			case "peer":
				s.SetPeerTrust("a")
				physical = 1
			case "forwarded":
				s.SetPeerTrustForwarded("a", true)
				logical = 1
			case "routed":
				s.SetRouteTarget("a")
			case "forwarding":
				s.SetForwarding(true)
			}
			*host = hostTablePolicy{}
			if err := only.OnQuery(t.Context(), &plugin.QueryContext{Session: sess}); err != nil {
				t.Fatal(err)
			}
			only.OnQueryComplete(t.Context(), sess)
			if host.physical != physical || host.logical != logical || host.completed != 1 {
				t.Fatalf("dispatch %+v", host)
			}
		})
	}
	for _, name := range []string{"sitablestate", "sipeerguard"} {
		for _, evt := range []plugin.Event{plugin.EventQueryAbort, plugin.EventQuerySuccess, plugin.EventQueryComplete, plugin.EventException, plugin.EventClose} {
			regs := stubPlugins(name)
			regs[0].Plugin = host
			regs[0].Events = slices.DeleteFunc(regs[0].Events, func(e plugin.Event) bool { return e == evt })
			if err := checkModulePlugins("permits", regs, serverModuleSlots, serverManifest); err == nil {
				t.Errorf("guard %s missing %s admitted", name, evt)
			}
		}
	}
}
