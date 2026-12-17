package simodule

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"

	pb "github.com/housegate/rewriter-proto/gen/pb"
	"google.golang.org/grpc"

	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/module"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/siconfig"
)

// process is a server or an agent that housegate.New built with the module.
type process struct {
	chains   map[string]*plugin.PluginChain // by listener
	teardown func()
	// What the module contributed; the one of the other mode is empty.
	server module.ServerContribution
	agent  module.AgentContribution
}

// build builds the process of a host that passes New(si) as its first module.
func build(host housegate.Options, si Options) (*process, error) {
	return buildWith(host, New(si))
}

// processOptions are what a host sets for a process with storage integrity.
type processOptions struct {
	housegate.Options
	SI Options
}

func (o processOptions) build() (*process, error) { return build(o.Options, o.SI) }

// buildWithEvaluator is build with another evaluator of inline VALUES.
func buildWithEvaluator(host housegate.Options, si Options, newEvaluator inlineValuesEvaluatorBuilder) (*process, error) {
	m := New(si).(*storageIntegrityModule)
	m.newEvaluator = newEvaluator
	return buildWith(host, m)
}

func buildWith(host housegate.Options, m module.Module) (*process, error) {
	p := &process{}
	host.Modules = append([]housegate.Module{recordingModule{m, p}}, host.Modules...)
	var err error
	p.chains, p.teardown, err = housegate.BuildChains(host)
	if err != nil {
		return nil, err
	}
	return p, nil
}

// recordingModule keeps what a module contributes to p.
type recordingModule struct {
	module.Module
	p *process
}

func (m recordingModule) BeginServer(env module.ServerEnv) (module.ServerModule, error) {
	sm, err := m.Module.BeginServer(env)
	if err != nil {
		return nil, err
	}
	return recordingServer{sm, m.p}, nil
}

func (m recordingModule) BeginAgent(env module.AgentEnv) (module.AgentModule, error) {
	am, err := m.Module.BeginAgent(env)
	if err != nil {
		return nil, err
	}
	return recordingAgent{am, m.p}, nil
}

type recordingServer struct {
	module.ServerModule
	p *process
}

func (s recordingServer) Contribute() (module.ServerContribution, error) {
	var err error
	s.p.server, err = s.ServerModule.Contribute()
	return s.p.server, err
}

type recordingAgent struct {
	module.AgentModule
	p *process
}

func (a recordingAgent) Contribute(env module.AgentChainEnv) (module.AgentContribution, error) {
	var err error
	a.p.agent, err = a.AgentModule.Contribute(env)
	return a.p.agent, err
}

// refusingModule fails the build after the modules before it contributed, with
// err. An agent build hands it its environment first.
type refusingModule struct {
	err error
	env *module.AgentChainEnv
}

func (*refusingModule) Name() string { return "refusing" }
func (m *refusingModule) BeginServer(module.ServerEnv) (module.ServerModule, error) {
	return refusingServer{m}, nil
}
func (m *refusingModule) BeginAgent(module.AgentEnv) (module.AgentModule, error) { return m, nil }
func (m *refusingModule) Contribute(env module.AgentChainEnv) (module.AgentContribution, error) {
	m.env = &env
	return module.AgentContribution{}, m.err
}

type refusingServer struct{ m *refusingModule }

func (refusingServer) RewriterOptions() *rewriter.StorageIntegrityOptions { return nil }
func (s refusingServer) Contribute() (module.ServerContribution, error) {
	return module.ServerContribution{}, s.m.err
}

// agentEnv is what housegate gives the modules of an agent with host's
// configuration. Storage integrity is off in that build, so it opens no state.
func agentEnv(t *testing.T, host housegate.Options) module.AgentChainEnv {
	t.Helper()
	cfg := *host.Config
	siconfig.Update(&cfg, func(si *siconfig.StorageIntegrityConfig) { si.Agent = siconfig.StorageIntegrityAgentConfig{} })
	cfg.Materialize.Enabled = false
	host.Config = &cfg
	m := &refusingModule{err: errors.New("only the environment is wanted")}
	host.Modules = []housegate.Module{m}
	if _, _, err := housegate.BuildChains(host); !errors.Is(err, m.err) {
		t.Fatalf("BuildChains = %v, want the refusal of the module", err)
	}
	return *m.env
}

// namedConn is a connection that knows the address it was dialed with, like
// those that housegate dials.
type namedConn struct {
	net.Conn
	address string
}

func (c namedConn) UpstreamAddress() string { return c.address }

func captureAgentBuildLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := log.Default()
	log.SetDefault(log.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { log.SetDefault(previous) })
	return &buf
}

// testRelayKeyHex is the signing key of a test host.
const testRelayKeyHex = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

// stubRewriterService is a SQL rewriter that replaces every non-deterministic
// call of a materialized statement by one literal and records the statement.
type stubRewriterService struct {
	pb.UnimplementedRewriterServiceServer
	mu           sync.Mutex
	materialized []string
}

func (s *stubRewriterService) MaterializeSQL(_ context.Context, req *pb.MaterializeSQLRequest) (*pb.MaterializeSQLResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.materialized = append(s.materialized, req.GetSql())
	out := strings.NewReplacer("now()", "'2026-10-09 00:00:00'", "rand()", "42", "generateUUIDv4()", "'00000000-0000-0000-0000-000000000001'").Replace(req.GetSql())
	resp := &pb.MaterializeSQLResponse{Code: pb.MaterializeCode_MaterializeSuccess, SqlAfterMaterialization: out}
	if out != req.GetSql() {
		resp.Replacements = []*pb.MaterializedReplacement{{}} // its presence marks a change
	}
	return resp, nil
}

// statements returns the statements materialized so far.
func (s *stubRewriterService) statements() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.materialized)
}

// enableMaterializer gives the agent cfg a materializer that works.
func enableMaterializer(t *testing.T, cfg *config.Config) *stubRewriterService {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	service, gs := &stubRewriterService{}, grpc.NewServer()
	pb.RegisterRewriterServiceServer(gs, service)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	cfg.Materialize.Enabled, cfg.Materialize.Engine, cfg.Materialize.ServiceAddr = true, rewriter.EngineGRPC, lis.Addr().String()
	return service
}
