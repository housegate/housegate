package integration

import (
	"context"
	"strconv"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/integration/testenv"
	peerenv "github.com/housegate/housegate/pkg/peer"
	"github.com/housegate/housegate/pkg/route"
)

// TestCombinedRouteAndPeerEnvelope pins the nesting of __route__ and
// __peer__ envelopes in the ClientHello user field — the exact pattern
// the rewriter emits onto loopback remote() clauses for cross-indexer
// routing.
//
// Topology:
//
//	client → router (Stripper extracts __route__|<peer.Addr>|...,
//	                 pivots to peer.Addr)
//	       → peer (credential plugin validates __peer__ JWS,
//	               marks IsPeerTrusted, replaces credentials)
//	       → CH
//
// What this catches that the separate route_envelope_test.go and
// peer_envelope_test.go do not:
//
//   - TestRouteEnvelope_StripsAndPivots only tests __route__ alone —
//     the pivoted connection arrives at the peer as a plain CH client,
//     not as a peer-trusted proxy.
//   - TestPeerEnvelope_BypassesAuthAndCommitgate only tests __peer__
//     alone — the envelope is parsed directly, not after a route
//     stripping.
//   - This test exercises the COMBINED path: the route Stripper peels
//     the outer __route__ layer, leaving __peer__|<addr> as the user,
//     and the peer's credential plugin then processes the inner peer
//     envelope. A regression in either plugin or in their ordering
//     (Stripper before credential) would break this.
//
// The peer has auth enabled (so PeerValidator is wired) and credential
// replacement on (so the __peer__ envelope gets replaced with CH creds
// after validation). The router is a plain server-mode proxy — its
// Stripper sets RouteTarget and the dialer pivots to peer.Addr.
// PluginChain on the router skips every non-RouteAware plugin.
func TestCombinedRouteAndPeerEnvelope(t *testing.T) {
	peerSigner, err := auth.NewRelaySigner(testenv.AuthTestKey1)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}

	const peerIndexer uint64 = 42

	// Peer proxy: auth on + credential replace + indexer ID so it
	// validates the peer-relay JWS and swaps in real CH credentials.
	peerProxy := testenv.StartServerProxy(t, chEnv.Addr,
		testenv.AuthProxyConfig([]string{peerSigner.Address()}, false),
		testenv.RegisterPeerSigner(peerSigner.Address()),
		testenv.WithCredentialReplace(),
		testenv.WithIndexerID(peerIndexer),
	)

	// Router proxy: normal server-mode with upstream CH. The Stripper
	// is always in the HelloPlugin chain; it will extract the route
	// envelope and pivot — the peer must be advertised in the router's
	// network state, or Stripper refuses the route.
	// The router admits a __peer__ login inside a route only when its own
	// peer signer minted it (housegate audit F-6bbe40d449), as the
	// rewriter's remote() loopback does, so it runs with that key.
	router := testenv.StartServerProxy(t, chEnv.Addr,
		testenv.WithPeerAt(peerIndexer, peerProxy),
		testenv.WithConfigMutator(func(cfg *config.Config) { cfg.RelayPrivateKeyHex = testenv.AuthTestKey1 }),
	)

	// Sign a peer-relay JWS with audience = peer's indexer ID so the
	// peer's credential plugin (PeerValidator) validates it.
	token, err := peerSigner.SignPeerLogin(strconv.FormatUint(peerIndexer, 10), 30*time.Second)
	if err != nil {
		t.Fatalf("SignPeerLogin: %v", err)
	}

	// Build the combined envelope:
	//   user     = "__route__|<peerProxy.Addr>|__peer__|<signerAddr>"
	//   password = peer-relay JWS
	//
	// The route Stripper on the router extracts the target and restores
	// hello.User = "__peer__|<signerAddr>" before forwarding to the peer.
	envelopeUser := route.FormatRouteUser(peerProxy.Addr, peerenv.FormatUser(peerSigner.Address()))

	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{router.Addr},
		Auth: clickhouse.Auth{
			Database: chEnv.Database,
			Username: envelopeUser,
			Password: token,
		},
		Protocol: clickhouse.Native,
	})
	if err != nil {
		t.Fatalf("clickhouse.Open with combined envelope: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	var v uint8
	if err := conn.QueryRow(context.Background(), "SELECT 1").Scan(&v); err != nil {
		t.Fatalf("SELECT 1 via combined envelope: %v", err)
	}
	if v != 1 {
		t.Errorf("SELECT 1 = %d, want 1", v)
	}
}

// TestCombinedRouteRefusesForeignPeerLogin pins housegate audit
// F-6bbe40d449 / F-8a027a4db0: a route is not a relay for logins this proxy
// did not mint. A peer login signed by another key, even one the target
// trusts, is refused at the router, so a remote caller cannot borrow the
// router's relay signature.
func TestCombinedRouteRefusesForeignPeerLogin(t *testing.T) {
	foreign, err := auth.NewRelaySigner(testenv.AuthTestKey2)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	const peerIndexer uint64 = 42
	peerProxy := testenv.StartServerProxy(t, chEnv.Addr,
		testenv.AuthProxyConfig(nil, false),
		testenv.RegisterPeerSigner(foreign.Address()),
		testenv.WithCredentialReplace(),
		testenv.WithIndexerID(peerIndexer),
	)
	router := testenv.StartServerProxy(t, chEnv.Addr,
		testenv.WithPeerAt(peerIndexer, peerProxy),
		testenv.WithConfigMutator(func(cfg *config.Config) { cfg.RelayPrivateKeyHex = testenv.AuthTestKey1 }),
	)
	token, err := foreign.SignPeerLogin(strconv.FormatUint(peerIndexer, 10), 30*time.Second)
	if err != nil {
		t.Fatalf("SignPeerLogin: %v", err)
	}
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{router.Addr},
		Auth: clickhouse.Auth{
			Database: chEnv.Database,
			Username: route.FormatRouteUser(peerProxy.Addr, peerenv.FormatUser(foreign.Address())),
			Password: token,
		},
		Protocol: clickhouse.Native,
	})
	if err != nil {
		t.Fatalf("clickhouse.Open: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.QueryRow(context.Background(), "SELECT 1").Scan(new(uint8)); err == nil {
		t.Fatal("router relayed a peer login it did not mint")
	}
}
