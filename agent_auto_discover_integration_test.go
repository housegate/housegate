package housegate

// agent_auto_discover_integration_test.go — end-to-end test for agent
// upstream auto-discovery (permissioned tier + bootstrap fallback).
//
// Origin: internal design doc 2026-04-28-two-port-server-mode
//
// Exercises buildAgentDialer with two fake indexer-proxy listeners
// and an InMemoryNetworkState. Confirms:
//
//   1. Permissioned tier — when the agent's account has perms on a
//      database hosted by indexer A, every Pick lands on A's port.
//   2. Bootstrap tier — when the account has no perms, picks distribute
//      across every bound indexer (no permissioned filter applies).
//   3. Explicit Agent.Upstream wins — even when NetworkState is
//      configured, an explicit address overrides the Selector path.

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/config"
	housegatelog "github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/network"
	agentcfg "github.com/housegate/housegate/pkg/plugins/agent"
	"github.com/housegate/housegate/pkg/registry"
)

// startFakeIndexerProxy stands up a TCP listener that accepts a
// ClientHello and writes a minimal ServerHello back. The returned
// "host:port" is what NetworkState should advertise as the indexer's
// ClickhouseProxyPort target.
func startFakeIndexerProxy(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("fake indexer proxy listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))

				// We do not read from c here — the dialer test only
				// exercises the dial path, not the handshake. Drain
				// outbound bytes so the kernel doesn't refuse SYN-ACK.
				_, _ = io.Copy(io.Discard, c)
			}(conn)
		}
	}()

	return ln.Addr().String()
}

// indexerInfoForAddr converts a host:port produced by
// startFakeIndexerProxy into the IndexerInfo shape the production
// dialer code expects.
func indexerInfoForAddr(t *testing.T, id uint64, addr string) network.IndexerInfo {
	t.Helper()
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("SplitHostPort(%q): %v", addr, err)
	}
	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		t.Fatalf("port parse: %v", err)
	}
	return network.IndexerInfo{
		IndexerId:           id,
		IndexerUrl:          host,
		ClickhouseProxyPort: uint16(port),
	}
}

// minimalAgentCfgAutoDiscover returns a Config in agent-mode with
// an empty Upstream — Selector path is the one under test.
func minimalAgentCfgAutoDiscover(t *testing.T) *config.Config {
	t.Helper()
	cfg := config.Default()
	cfg.Listen = "127.0.0.1:0"
	cfg.Agent = agentcfg.Config{
		Mode:          true,
		PrivateKeyHex: testRelayKeyHex,
	}
	// IsConfigured (yaml suffix) — the path is not actually loaded
	// because we'll inject NetworkState directly via Options.
	cfg.NetworkState.Source = "configs/local.network_state.yaml"
	return &cfg
}

// closeCodec returns the underlying connection of a Codec (which may
// be a *net.TCPConn) so the test can pull RemoteAddr out for assertion.
func codecRemoteAddr(c *chproto.Codec) string {
	if conn, ok := c.Conn().(net.Conn); ok {
		return conn.RemoteAddr().String()
	}
	return ""
}

func agentBootstrapFallbackCount(t *testing.T) float64 {
	t.Helper()
	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("prometheus.Gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "clickhouse_proxy_agent_bootstrap_fallback_total" {
			continue
		}
		var sum float64
		for _, metric := range mf.GetMetric() {
			if counter := metric.GetCounter(); counter != nil {
				sum += counter.GetValue()
			}
		}
		return sum
	}
	return 0
}

func captureAgentBuildLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := housegatelog.Default()
	housegatelog.SetDefault(housegatelog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { housegatelog.SetDefault(previous) })
	return &buf
}

func TestAgentAutoDiscover_PermissionedTier(t *testing.T) {
	addrA := startFakeIndexerProxy(t)
	addrB := startFakeIndexerProxy(t)

	signer, err := auth.NewRelaySigner(testRelayKeyHex)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	account := signer.Address()

	ns := network.NewInMemoryNetworkState()
	ns.IndexerInfos[1] = indexerInfoForAddr(t, 1, addrA)
	ns.IndexerInfos[2] = indexerInfoForAddr(t, 2, addrB)
	ns.DatabaseInfos["dbOnA"] = network.DatabaseInfo{DatabaseId: "dbOnA", IndexerId: 1}
	ns.DatabaseInfos["dbOnB"] = network.DatabaseInfo{DatabaseId: "dbOnB", IndexerId: 2}
	ns.DatabasePermissions[network.AccountAddress(account)] = network.DatabasePermissions{
		"dbOnA": registry.DbAuthRead, // perms only on dbOnA → indexer 1
	}

	cfg := minimalAgentCfgAutoDiscover(t)
	bs, err := buildAgent(Options{
		Config:       cfg,
		NetworkState: ns,
		Signer:       signer,
	}, nil)
	if err != nil {
		t.Fatalf("buildAgent: %v", err)
	}
	defer bs.teardown()
	if len(bs.listeners) != 1 {
		t.Fatalf("expected 1 listener, got %d", len(bs.listeners))
	}

	// Exercise the dialer installed by buildAgent so this also locks the
	// empty-owner fallback to the signer account.
	dialer := requireProxyServer(t, bs.listeners[0]).UpstreamDialer

	const trials = 30
	hits := map[string]int{}
	ctx := context.Background()
	for i := 0; i < trials; i++ {
		c, err := dialer(ctx, nil)
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		hits[codecRemoteAddr(c)]++
		if conn, ok := c.Conn().(net.Conn); ok {
			_ = conn.Close()
		}
	}

	// All trials must land on addrA — only addrA hosts a database the
	// account has perms on.
	if hits[addrA] != trials {
		t.Errorf("expected %d hits on addrA=%s, got hits=%v", trials, addrA, hits)
	}
	if hits[addrB] != 0 {
		t.Errorf("expected 0 hits on non-permissioned addrB=%s, got %d", addrB, hits[addrB])
	}
}

func TestAgentAutoDiscover_OwnerAccountWinsOverSigner(t *testing.T) {
	addrOwner := startFakeIndexerProxy(t)
	addrSigner := startFakeIndexerProxy(t)

	signer, err := auth.NewRelaySigner(testRelayKeyHex)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	const (
		owner                  = "0xaAaAaAaaAaAaAaaAaAAAAAAAAaaaAaAaAaaAaaAa"
		ownerRegistryLookupKey = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)

	ns := network.NewInMemoryNetworkState()
	ns.IndexerInfos[1] = indexerInfoForAddr(t, 1, addrOwner)
	ns.IndexerInfos[2] = indexerInfoForAddr(t, 2, addrSigner)
	ns.DatabaseInfos["ownerDB"] = network.DatabaseInfo{DatabaseId: "ownerDB", IndexerId: 1}
	ns.DatabaseInfos["signerDB"] = network.DatabaseInfo{DatabaseId: "signerDB", IndexerId: 2}
	ns.DatabasePermissions[network.AccountAddress(ownerRegistryLookupKey)] = network.DatabasePermissions{
		"ownerDB": registry.DbAuthRead,
	}
	ns.DatabasePermissions[network.AccountAddress(signer.Address())] = network.DatabasePermissions{
		"signerDB": registry.DbAuthRead,
	}

	cfg := minimalAgentCfgAutoDiscover(t)
	cfg.Agent.Owner = owner
	logs := captureAgentBuildLogs(t)
	bs, err := buildAgent(Options{
		Config:       cfg,
		NetworkState: ns,
		Signer:       signer,
	}, nil)
	if err != nil {
		t.Fatalf("buildAgent: %v", err)
	}
	defer bs.teardown()

	dialer := requireProxyServer(t, bs.listeners[0]).UpstreamDialer
	bootstrapBefore := agentBootstrapFallbackCount(t)
	codec, err := dialer(context.Background(), nil)
	if err != nil {
		t.Fatalf("dial owner-permissioned upstream: %v", err)
	}
	defer func() {
		if conn, ok := codec.Conn().(net.Conn); ok {
			_ = conn.Close()
		}
	}()

	if got := codecRemoteAddr(codec); got != addrOwner {
		t.Fatalf("owner routing account selected %s, want owner-permissioned %s (signer-permissioned %s)", got, addrOwner, addrSigner)
	}
	if delta := agentBootstrapFallbackCount(t) - bootstrapBefore; delta != 0 {
		t.Fatalf("owner routing fell back to bootstrap; counter delta=%v", delta)
	}
	if out := logs.String(); !strings.Contains(out, "signer_address="+signer.Address()) ||
		!strings.Contains(out, "routing_account="+ownerRegistryLookupKey) {
		t.Fatalf("auto-discovery log does not distinguish signer and routing account: %s", out)
	}
}

func TestAgentAutoDiscover_BootstrapTier_NoPerms(t *testing.T) {
	addrA := startFakeIndexerProxy(t)
	addrB := startFakeIndexerProxy(t)

	signer, err := auth.NewRelaySigner(testRelayKeyHex)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	ns := network.NewInMemoryNetworkState()
	ns.IndexerInfos[1] = indexerInfoForAddr(t, 1, addrA)
	ns.IndexerInfos[2] = indexerInfoForAddr(t, 2, addrB)
	// No DatabaseInfos and no DatabasePermissions — brand-new account.

	cfg := minimalAgentCfgAutoDiscover(t)
	bs, err := buildAgent(Options{
		Config:       cfg,
		NetworkState: ns,
		Signer:       signer,
	}, nil)
	if err != nil {
		t.Fatalf("buildAgent: %v", err)
	}
	defer bs.teardown()

	dialer := requireProxyServer(t, bs.listeners[0]).UpstreamDialer

	// Use a fairly high trial count so randomness almost certainly hits
	// both indexers at least once. Probability of skipping either over
	// 50 trials is 2 * (1/2)^50 — vanishingly small.
	const trials = 50
	hits := map[string]int{}
	ctx := context.Background()
	for i := 0; i < trials; i++ {
		c, err := dialer(ctx, nil)
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		hits[codecRemoteAddr(c)]++
		if conn, ok := c.Conn().(net.Conn); ok {
			_ = conn.Close()
		}
	}

	if hits[addrA] == 0 || hits[addrB] == 0 {
		t.Errorf("bootstrap tier did not distribute across both bound indexers: hits=%v", hits)
	}
	if hits[addrA]+hits[addrB] != trials {
		t.Errorf("hits do not sum to trials: hits=%v", hits)
	}
}

func TestAgentAutoDiscover_ExplicitUpstreamOverride(t *testing.T) {
	// When cfg.Agent.Upstream is set, the Selector path is skipped.
	// We verify by setting Upstream to a port we control and providing
	// a NetworkState pointing at a DIFFERENT port — every dial should
	// land on Upstream.
	addrUpstream := startFakeIndexerProxy(t)
	addrIndexer := startFakeIndexerProxy(t)

	signer, err := auth.NewRelaySigner(testRelayKeyHex)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	ns := network.NewInMemoryNetworkState()
	ns.IndexerInfos[1] = indexerInfoForAddr(t, 1, addrIndexer)

	cfg := minimalAgentCfgAutoDiscover(t)
	cfg.Agent.Upstream = addrUpstream
	cfg.Agent.Owner = "0xaAaAaAaaAaAaAaaAaAAAAAAAAaaaAaAaAaaAaaAa"
	logs := captureAgentBuildLogs(t)

	bs, err := buildAgent(Options{
		Config:       cfg,
		NetworkState: ns,
		Signer:       signer,
	}, nil)
	if err != nil {
		t.Fatalf("buildAgent: %v", err)
	}
	defer bs.teardown()

	dialer := requireProxyServer(t, bs.listeners[0]).UpstreamDialer

	const trials = 10
	hits := map[string]int{}
	ctx := context.Background()
	for i := 0; i < trials; i++ {
		c, err := dialer(ctx, nil)
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		hits[codecRemoteAddr(c)]++
		if conn, ok := c.Conn().(net.Conn); ok {
			_ = conn.Close()
		}
	}

	if hits[addrUpstream] != trials {
		t.Errorf("expected all %d dials on explicit upstream %s, got %v", trials, addrUpstream, hits)
	}
	out := logs.String()
	if !strings.Contains(out, "signer_address="+signer.Address()) {
		t.Fatalf("explicit-upstream log omits signer identity: %s", out)
	}
	if strings.Contains(out, "routing_account=") {
		t.Fatalf("explicit-upstream log reports unused routing identity: %s", out)
	}
}

// silenceUnusedImports references everything imported but only used
// when the dialer happens to actually round-trip a handshake. Keeps
// goimports happy without bloating the active test code.
var _ = proto.ServerCodeHello

// A session that opened with a database is dialed to the indexer that hosts
// it. An account whose databases are on several indexers would otherwise
// reach the right one only by chance, and a server that takes no relayed
// session cannot move it there. The agent has no module: the core chain
// alone records the database of the hello.
func TestAgentAutoDiscover_SessionDatabaseDecidesTheUpstream(t *testing.T) {
	addrA := startFakeIndexerProxy(t)
	addrB := startFakeIndexerProxy(t)
	addrC := startFakeIndexerProxy(t)

	signer, err := auth.NewRelaySigner(testRelayKeyHex)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	ns := network.NewInMemoryNetworkState()
	ns.IndexerInfos[1] = indexerInfoForAddr(t, 1, addrA)
	ns.IndexerInfos[2] = indexerInfoForAddr(t, 2, addrB)
	ns.IndexerInfos[3] = indexerInfoForAddr(t, 3, addrC)
	ns.DatabaseInfos["dbOnA"] = network.DatabaseInfo{DatabaseId: "dbOnA", IndexerId: 1}
	ns.DatabaseInfos["dbOnB"] = network.DatabaseInfo{DatabaseId: "dbOnB", IndexerId: 2}
	ns.DatabaseInfos["publicOnC"] = network.DatabaseInfo{DatabaseId: "publicOnC", IndexerId: 3}
	ns.DatabasePermissions[network.AccountAddress(signer.Address())] = network.DatabasePermissions{
		"dbOnA": registry.DbAuthOwner, "dbOnB": registry.DbAuthOwner,
	}

	bs, err := buildAgent(Options{Config: minimalAgentCfgAutoDiscover(t), NetworkState: ns, Signer: signer}, nil)
	if err != nil {
		t.Fatalf("buildAgent: %v", err)
	}
	defer bs.teardown()
	srv := requireProxyServer(t, bs.listeners[0])
	dialer := srv.UpstreamDialer

	hits := func(database string) map[string]int {
		t.Helper()
		got := map[string]int{}
		for i := 0; i < 40; i++ {
			// What the relay does with a client's hello: the hooks of the
			// chain this agent was built with, then the dialer. Nothing here
			// writes the database into the session but those hooks.
			client, server := net.Pipe()
			sess := chsession.New(int64(i+1), server)
			hello := &chproto.ClientHello{Database: database}
			if err := srv.Hooks.OnHello(context.Background(), sess, hello); err != nil {
				t.Fatalf("OnHello for %q: %v", database, err)
			}
			_ = client.Close()
			_ = server.Close()
			c, err := dialer(context.Background(), sess)
			if err != nil {
				t.Fatalf("dial for %q: %v", database, err)
			}
			got[codecRemoteAddr(c)]++
			if conn, ok := c.Conn().(net.Conn); ok {
				_ = conn.Close()
			}
		}
		return got
	}

	for database, want := range map[string]string{
		"dbOnA": addrA,
		"dbOnB": addrB,
		// A database the account holds nothing on: its host decides, not the agent.
		"publicOnC": addrC,
	} {
		if got := hits(database); len(got) != 1 || got[want] != 40 {
			t.Errorf("sessions on %s went to %v, want all on %s", database, got, want)
		}
	}
	// Without a database, or with a name the registry does not know, the
	// choice is among the indexers the account has databases on, as before.
	for _, database := range []string{"", "nosuchdb"} {
		got := hits(database)
		if got[addrA] == 0 || got[addrB] == 0 || got[addrC] != 0 || got[addrA]+got[addrB] != 40 {
			t.Errorf("sessions on %q went to %v, want both of %s and %s and no other", database, got, addrA, addrB)
		}
	}
}
