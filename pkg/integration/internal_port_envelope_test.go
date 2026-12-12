package integration

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/cfgtypes"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/integration/testenv"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/peer"
	authplugin "github.com/housegate/housegate/pkg/plugins/auth"
	"github.com/housegate/housegate/pkg/route"
)

// startServerWithInternal starts a server-mode proxy configured with
// both an external listener (ephemeral port) and an internal listener
// (specific port). The internal listener marks every session
// IsInternalPort via PreflagSession; trust comes only from a validated
// __peer__ login.
//
// Returns the external address (via proxy.Addr()) and the internal
// address. The proxy is registered for cleanup via t.Cleanup.
func startServerWithInternal(t *testing.T, chAddr string, opts ...testenv.ProxyOption) (extAddr, intAddr string) {
	t.Helper()

	// Reserve a specific port for the internal listener so we can
	// return it to the caller. Released before proxy.Run binds it.
	intLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve internal port: %v", err)
	}
	intAddr = intLn.Addr().String()
	intLn.Close()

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
`, chEnv.User, chEnv.Password, chAddr)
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
	ns.DatabaseInfos[network.Database(chEnv.Database)] = network.DatabaseInfo{IndexerId: 0}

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
	go func() { doneCh <- proxy.Run(ctx) }()

	// Wait for the external listener to bind.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && proxy.Addr() == nil {
		time.Sleep(5 * time.Millisecond)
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

// TestInternalPort_RequiresPeerLogin pins housegate audit F-b0baf16c3b:
// reaching the internal port grants nothing by itself.
//
//	client ──→ internal port, plain credentials       → refused
//	client ──→ internal port, unregistered peer login → refused
//	client ──→ internal port, registered peer login   → auth + commitgate skipped
//
// The proxy runs with auth on and no rewriter, so a session that is not
// peer-trusted cannot run even SELECT 1; success therefore proves the
// validated peer login, and only it, made the session trusted.
func TestInternalPort_RequiresPeerLogin(t *testing.T) {
	const (
		serverIndexer uint64 = 42
		peerIndexer   uint64 = 7
	)
	indexerSigner, err := auth.NewRelaySigner(authTestKey1)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	stranger, err := auth.NewRelaySigner(authTestKey2)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	_, intAddr := startServerWithInternal(t, chEnv.Addr, func(cfg *config.Config, opts *housegate.Options) {
		cfg.IndexerID = serverIndexer
		ns := opts.NetworkState.(*network.InMemoryNetworkState)
		ns.IndexerInfos[peerIndexer] = network.IndexerInfo{IndexerId: peerIndexer, Signer: indexerSigner.Address()}
	})

	selectOnInternal := func(user, password string) error {
		conn, err := clickhouse.Open(&clickhouse.Options{
			Addr:     []string{intAddr},
			Auth:     clickhouse.Auth{Database: chEnv.Database, Username: user, Password: password},
			Protocol: clickhouse.Native,
		})
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		var v uint8
		return conn.QueryRow(context.Background(), "SELECT 1").Scan(&v)
	}
	peerLogin := func(signer *auth.RelaySigner) (string, string) {
		token, err := signer.SignPeerLogin(strconv.FormatUint(serverIndexer, 10), 30*time.Second)
		if err != nil {
			t.Fatalf("SignPeerLogin: %v", err)
		}
		return peer.FormatUser(signer.Address()), token
	}

	if err := selectOnInternal(chEnv.User, chEnv.Password); err == nil {
		t.Fatal("plain credentials on the internal port ran a statement")
	}
	if err := selectOnInternal(peerLogin(stranger)); err == nil {
		t.Fatal("unregistered peer login on the internal port ran a statement")
	}
	if err := selectOnInternal(peerLogin(indexerSigner)); err != nil {
		t.Fatalf("registered peer login on the internal port: %v", err)
	}
}

// TestInternalPort_RejectsRouteEnvelope verifies that the Stripper
// plugin hard-rejects a __route__ envelope arriving on the internal
// port. This prevents forwarding loops when peer proxies accidentally
// route traffic back to the internal port.
//
// The rejection happens during OnHello, before any upstream dial or
// query processing, so this test succeeds regardless of auth config.
func TestInternalPort_RejectsRouteEnvelope(t *testing.T) {
	_, intAddr := startServerWithInternal(t, chEnv.Addr)

	// Build a route envelope. The target is irrelevant — the Stripper
	// rejects based on IsInternalPort before processing the target.
	envelopeUser := route.FormatRouteUser("127.0.0.1:1", chEnv.User)

	intConn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{intAddr},
		Auth: clickhouse.Auth{
			Database: chEnv.Database,
			Username: envelopeUser,
			Password: chEnv.Password,
		},
		Protocol: clickhouse.Native,
	})
	if err != nil {
		t.Fatalf("internal clickhouse.Open with route envelope: %v", err)
	}
	t.Cleanup(func() { _ = intConn.Close() })

	// The Stripper rejects the route envelope during OnHello, so the
	// handshake fails and the first query returns an error.
	if err := intConn.QueryRow(context.Background(), "SELECT 1").Scan(new(uint8)); err == nil {
		t.Fatal("route envelope on internal port succeeded; expected rejection")
	}
}

// peerTestServerIndexer is the indexer id asPeerTestServer gives a server; a
// peer login opened by openPeerConnDB is signed for it.
const peerTestServerIndexer uint64 = 42

// asPeerTestServer makes a server accept openPeerConnDB's peer logins: it
// runs as indexer peerTestServerIndexer and registers the authTestKey1 signer
// as an indexer signer. The internal listener grants no trust by itself, so a
// test that needs a peer-trusted, non-forwarded session (the shape of a
// rewriter remote() leg) must log in as a peer.
func asPeerTestServer(t *testing.T) testenv.ProxyOption {
	t.Helper()
	signer, err := auth.NewRelaySigner(authTestKey1)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	return func(cfg *config.Config, opts *housegate.Options) {
		cfg.IndexerID = peerTestServerIndexer
		registerPeerSigner(signer.Address())(cfg, opts)
	}
}

// openPeerConnDB opens a peer-trusted, non-forwarded session on addr (an
// asPeerTestServer server) with database db.
func openPeerConnDB(t *testing.T, addr, db string) clickhouse.Conn {
	t.Helper()
	signer, err := auth.NewRelaySigner(authTestKey1)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	token, err := signer.SignPeerLogin(strconv.FormatUint(peerTestServerIndexer, 10), 10*time.Minute)
	if err != nil {
		t.Fatalf("SignPeerLogin: %v", err)
	}
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr:     []string{addr},
		Auth:     clickhouse.Auth{Database: db, Username: peer.FormatUser(signer.Address()), Password: token},
		Protocol: clickhouse.Native,
	})
	if err != nil {
		t.Fatalf("open peer connection: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
