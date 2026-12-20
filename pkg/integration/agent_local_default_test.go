package integration

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/integration/testenv"
)

// TestAgent_WithoutNetworkReachesTheLocalServer runs the two programs of
// configs/local.server-minimal.yaml on this machine: a server at the address of
// that sample, and an agent that was given a key and nothing else. The agent's
// upstream is the default of the quickstart, not a value of this test, so the
// query below arrives only when that default is where the sample listens.
//
// The sample's own upstream and fixtures are for a ClickHouse the reader starts;
// the server here keeps the test's ClickHouse and takes the listen address from
// the sample. That address is fixed, so the two ClickHouse versions of CI can
// meet on it: testenv waits for a port that is in use.
func TestAgent_WithoutNetworkReachesTheLocalServer(t *testing.T) {
	// config.Default reads the HOUSEGATE_ variables; those of the developer's
	// shell (a key, an upstream, a source) are not part of this test. The two
	// that the suite itself reads stay.
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(name, "HOUSEGATE_") && name != "HOUSEGATE_CH_IMAGE" && name != "HOUSEGATE_REQUIRE_NATIVE_FFI" {
			t.Setenv(name, "")
		}
	}
	sample, err := filepath.Abs(filepath.Join("..", "..", "configs", "local.server-minimal.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	listen := config.Load(sample).Listen

	testenv.StartServerProxy(t, chEnv.Addr, testenv.WithConfigMutator(func(c *config.Config) { c.Listen = listen }))

	// What `HOUSEGATE_AGENT_KEY=<key> housegate` makes of a key: only the
	// listener differs, which is a port the system chooses.
	agentCfg := config.Default()
	agentCfg.Agent.PrivateKeyHex = testenv.AuthTestKey1
	agentCfg.Listen = "127.0.0.1:0"
	if err := config.ApplyAgentQuickstart(&agentCfg, config.AgentQuickstart{ListenSet: true}); err != nil {
		t.Fatalf("ApplyAgentQuickstart: %v", err)
	}
	if err := agentCfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if agentCfg.Agent.Upstream != listen {
		t.Fatalf("the agent forwards to %q, the sample server listens on %q", agentCfg.Agent.Upstream, listen)
	}
	// testenv starts the agent with exactly that upstream.
	agent := testenv.StartAgentProxy(t, agentCfg.Agent.PrivateKeyHex, agentCfg.Agent.Upstream)

	conn := testenv.OpenConn(t, agent.Addr)
	var v uint8
	if err := conn.QueryRow(context.Background(), "SELECT 1").Scan(&v); err != nil || v != 1 {
		t.Fatalf("SELECT 1 through the agent and the local server = %d, %v", v, err)
	}
}
