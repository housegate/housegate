package testenv

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	housegate "github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/cfgtypes"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/network"
	authplugin "github.com/housegate/housegate/pkg/plugins/auth"
)

// StartServerWithInternal starts a server-mode proxy configured with
// both an external listener (ephemeral port) and an internal listener
// (specific port). The internal listener marks every session
// IsInternalPort via PreflagSession; trust comes only from a validated
// __peer__ login.
//
// Returns the external address (via proxy.Addr()) and the internal
// address. The proxy is registered for cleanup via t.Cleanup.
func StartServerWithInternal(t *testing.T, chAddr string, opts ...ProxyOption) (extAddr, intAddr string) {
	t.Helper()

	// Reserve a specific port for the internal listener so we can
	// return it to the caller. It is held until just before proxy.Run binds
	// it, because other test processes take ports at the same time.
	intLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve internal port: %v", err)
	}
	defer intLn.Close() // for a build that fails
	intAddr = intLn.Addr().String()

	// Write the ckh_manager YAML so the credential provider can
	// replace envelope users with real CH credentials.
	tempDir := t.TempDir()
	ckhManagerPath := filepath.Join(tempDir, "ckh_manager.yaml")
	ckhManagerYAML := fmt.Sprintf(`
credential:
  subgraph:
    username: %q
    password: %q
shards:
  - index: 0
    name: "test-shard"
    allow_tiers: [0]
    addresses:
      external_tcp_proxy: %q
`, chUser, chPassword, chAddr)
	if err := os.WriteFile(ckhManagerPath, []byte(ckhManagerYAML), 0o644); err != nil {
		t.Fatalf("write ckh_manager.yaml: %v", err)
	}

	cfgVal := config.Default()
	cfg := &cfgVal
	cfg.Listen = "127.0.0.1:0"   // ephemeral — captured via proxy.Addr()
	cfg.InternalListen = intAddr // specific — returned to caller
	cfg.MetricsListen = ""
	cfg.Upstream = chAddr
	cfg.CkhManagerConfigPath = ckhManagerPath
	cfg.Auth = authplugin.Config{
		Enabled:     true,
		AllowNoAuth: false,
		MaxTokenAge: cfgtypes.Duration{Duration: 5 * time.Minute},
	}
	cfg.Rewriter.ServiceAddr = ""
	cfg.Rewriter.PhysicalDatabase = ""
	// No rewriter in this test: opt into running without one (spec
	// 2026-09-26 T8 makes an unbuildable rewriter fatal otherwise).
	cfg.Rewriter.FailOpenOnUnavailable = true

	ns := network.NewInMemoryNetworkState()
	ns.DatabaseInfos[network.Database(chDatabase)] = network.DatabaseInfo{IndexerId: 0}

	hgOpts := housegate.Options{
		Config:       cfg,
		NetworkState: ns,
	}
	for _, o := range opts {
		o(cfg, &hgOpts)
	}

	proxy, err := housegate.New(hgOpts)
	if err != nil {
		t.Fatalf("housegate.New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	doneCh := make(chan error, 1)
	intLn.Close()
	go func() { doneCh <- proxy.Run(ctx) }()

	// Wait for the external listener to bind.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && proxy.Addr() == nil {
		select {
		case err := <-doneCh:
			cancel()
			t.Fatalf("proxy.Run: %v", err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	if proxy.Addr() == nil {
		cancel()
		t.Fatal("proxy did not bind external listener within 5s")
	}

	t.Cleanup(func() {
		cancel()
		select {
		case <-doneCh:
		case <-time.After(10 * time.Second):
			t.Log("proxy.Run did not finish within 10s")
		}
	})

	return proxy.Addr().String(), intAddr
}
