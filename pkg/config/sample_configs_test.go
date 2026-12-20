package config

import (
	"net"
	"path/filepath"
	"testing"

	"github.com/housegate/housegate/pkg/ffifetch"
	"github.com/housegate/housegate/pkg/rewriter"
)

// TestSampleServerConfigsNameARewriter: a server that rewrites refuses to
// start when its rewriter cannot be built, unless
// rewriter.fail_open_on_unavailable is set (spec 2026-09-26 T8). Every
// server sample under configs/ must therefore name a rewriter backend: the
// native engine, or the gRPC engine with a service address.
func TestSampleServerConfigsNameARewriter(t *testing.T) {
	for _, name := range []string{"local.server.json", "local.server.yaml", "local.server-mock-remote.yaml", "local.server-minimal.yaml"} {
		t.Run(name, func(t *testing.T) {
			path, err := filepath.Abs(filepath.Join("..", "..", "configs", name))
			if err != nil {
				t.Fatal(err)
			}
			cfg := Load(path)
			if cfg.Mode() != ModeServer {
				t.Fatalf("mode = %s, want server", cfg.Mode())
			}
			if cfg.Shard == nil && cfg.Upstream == "" {
				return // router-only: no rewriter by design
			}
			if cfg.Rewriter.FailOpenOnUnavailable {
				t.Fatal("a sample must not opt into fail_open_on_unavailable")
			}
			// A sample that names a release of the library names the one this
			// binary is built for, so that a bump of it cannot leave one behind.
			if release := cfg.Rewriter.NativeLibraryRelease; release != "" && release != ffifetch.DefaultRelease {
				t.Fatalf("rewriter.native_library_release = %q, the release of this binary is %q", release, ffifetch.DefaultRelease)
			}
			switch cfg.Rewriter.Engine {
			case rewriter.EngineNative:
			case "", rewriter.EngineGRPC:
				if cfg.Rewriter.ServiceAddr == "" {
					t.Fatal("grpc engine with an empty rewriter.service_addr cannot start")
				}
			default:
				t.Fatalf("unknown engine %q", cfg.Rewriter.Engine)
			}
		})
	}
}

// TestSampleMinimalServerIsWhereTheAgentDefaultGoes: configs/local.server-minimal.yaml
// is the server that an agent without a network and without an upstream
// reaches, on one machine with that agent. It listens where the agent forwards
// to, and neither its metrics listener nor its ClickHouse upstream is an address
// that the agent takes by default.
func TestSampleMinimalServerIsWhereTheAgentDefaultGoes(t *testing.T) {
	path, err := filepath.Abs(filepath.Join("..", "..", "configs", "local.server-minimal.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	server := Load(path)
	if err := server.Validate(); err != nil {
		t.Fatalf("Validate = %v", err)
	}
	agent := quickstartBase()
	if err := ApplyAgentQuickstart(agent, AgentQuickstart{}); err != nil {
		t.Fatal(err)
	}
	if server.Mode() != ModeServer || server.Listen != agent.Agent.Upstream {
		t.Errorf("the server listens on %q, the agent forwards to %q", server.Listen, agent.Agent.Upstream)
	}
	port := func(addr string) string {
		_, p, err := net.SplitHostPort(addr)
		if err != nil {
			t.Fatalf("%q: %v", addr, err)
		}
		return p
	}
	taken := map[string]string{port(agent.Listen): "the agent's listener", port(agent.MetricsListen): "the agent's metrics listener", port(server.Listen): "the server's listener"}
	for _, own := range []struct{ setting, addr string }{{"metrics_listen", server.MetricsListen}, {"upstream", server.Upstream}} {
		if who, ok := taken[port(own.addr)]; ok {
			t.Errorf("%s %q has the port of %s", own.setting, own.addr, who)
		}
		taken[port(own.addr)] = "the server's " + own.setting
	}
	// A reader connects with a client that names the database "default": the
	// sample has a physical database, so that such a session is admitted and a
	// statement on a logical database has somewhere to go.
	if server.Rewriter.PhysicalDatabase == "" {
		t.Error("rewriter.physical_database is empty")
	}
}
