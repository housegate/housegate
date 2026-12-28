package integration

import (
	"context"
	"strconv"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"

	housegate "github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/integration/testenv"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/peer"
)

// TestPeerEnvelope_EmptyAllowlistAdmitsOnlyRegisteredIndexerSigners is the
// open-network shape: auth.allowed_addresses is empty so that every account
// may sign queries. A peer login skips auth and commitgate, so it must stay
// closed to accounts: the server admits it only from the registered signer of
// an indexer in its network state.
//
// The server has auth on and no rewriter, the fail-closed posture in which the
// permission observer rejects every ordinary statement. A SELECT that returns
// therefore ran peer-trusted, and a stranger's envelope must not get that far.
func TestPeerEnvelope_EmptyAllowlistAdmitsOnlyRegisteredIndexerSigners(t *testing.T) {
	indexerSigner, err := auth.NewRelaySigner(testenv.AuthTestKey1)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	stranger, err := auth.NewRelaySigner(testenv.AuthTestKey2)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}

	const (
		serverIndexer uint64 = 42
		peerIndexer   uint64 = 7
	)
	server := testenv.StartServerProxy(t, chEnv.Addr,
		testenv.AuthProxyConfig(nil, false),
		testenv.WithCredentialReplace(),
		testenv.WithConfigMutator(func(cfg *config.Config) {
			cfg.IndexerID = serverIndexer
		}),
		func(_ *config.Config, opts *housegate.Options) {
			ns := opts.NetworkState.(*network.InMemoryNetworkState)
			ns.IndexerInfos[peerIndexer] = network.IndexerInfo{IndexerId: peerIndexer, Signer: indexerSigner.Address()}
		},
	)

	loopbackLogin := func(signer *auth.RelaySigner) (string, error) {
		return signer.SignPeerLogin(strconv.FormatUint(serverIndexer, 10), 30*time.Second)
	}
	forwardLogin := func(signer *auth.RelaySigner) (string, error) {
		return auth.SignPeerForwardLogin(signer, strconv.FormatUint(serverIndexer, 10), 30*time.Second)
	}
	selectAsPeer := func(signer *auth.RelaySigner, login func(*auth.RelaySigner) (string, error)) error {
		token, err := login(signer)
		if err != nil {
			t.Fatalf("SignPeerLogin: %v", err)
		}
		conn, err := clickhouse.Open(&clickhouse.Options{
			Addr: []string{server.Addr},
			Auth: clickhouse.Auth{
				Database: chEnv.Database,
				Username: peer.FormatUser(signer.Address()),
				Password: token,
			},
			Protocol: clickhouse.Native,
		})
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		var v uint8
		return conn.QueryRow(context.Background(), "SELECT 1").Scan(&v)
	}

	if err := selectAsPeer(indexerSigner, loopbackLogin); err != nil {
		t.Fatalf("peer login from a registered indexer signer: %v", err)
	}
	if err := selectAsPeer(stranger, loopbackLogin); err == nil {
		t.Fatal("peer login from an unregistered signer ran a statement")
	}
	if err := selectAsPeer(indexerSigner, forwardLogin); err == nil {
		t.Fatal("forward-pivot login without its marker ran a statement as a loopback session")
	}
}

// TestPeerEnvelope_BypassesAuthAndCommitgate pins the inbound side of
// the __peer__|<addr> envelope contract: when a connecting client
// presents a valid peer-relay JWS in the password and a __peer__
// envelope in the user field, the receiving proxy's credential plugin
// marks the session IsPeerTrusted and the chain's peer-trust filter
// skips auth, rewrite, and commitgate for the rest of the connection.
//
// We exploit this to prove the filter is wired:
//
//   - Server has Auth.Enabled = true (so PermissionCommitGateObserver
//     is auto-wired) and NO rewriter. With a normal client this is the
//     fail-closed posture from TestAuth_RejectsWithoutRewriter — every
//     statement is Unspecified and the observer rejects it.
//   - The peer envelope flips IsPeerTrusted. Auth (PeerTrustAware
//     opt-out) skips. Commitgate (PeerTrustAware opt-out) skips.
//     Without the filter respecting RunOnPeerTrust=false the SELECT
//     would still be rejected by the observer.
//
// If this test starts failing with "requires authenticated account" or
// similar, the peer-trust filter no longer fires on auth/commitgate —
// a regression in PluginChain that would silently break every
// cross-indexer rewriter remote() emission.
//
// We connect to the *external* port (not internal_listen) on purpose:
// the external port is where a plain client lands, so success there is
// the load-bearing signal that the credential plugin's __peer__ branch
// actually fired.
func TestPeerEnvelope_BypassesAuthAndCommitgate(t *testing.T) {
	// The peer signer must be a registered indexer signer (and, with an
	// allowlist configured, also on it) for ValidatePeerLogin to clear it.
	peerSigner, err := auth.NewRelaySigner(testenv.AuthTestKey1)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}

	// SelfIndexerID = 42 — picked arbitrarily; the only invariant is
	// that the token's `aud` matches expectedAudience (which is the
	// server's own indexer id, stringified). Hardcoded to 42 here
	// instead of 0 so a regression that defaults expectedAud to "" no
	// longer matches by accident.
	const serverIndexer uint64 = 42

	server := testenv.StartServerProxy(t, chEnv.Addr,
		testenv.AuthProxyConfig([]string{peerSigner.Address()}, false),
		testenv.RegisterPeerSigner(peerSigner.Address()),
		// Credential replace path: after the credential plugin strips
		// the __peer__ envelope it sets hello.User = "" so the
		// envelope cannot leak through to CH. The provider then
		// fills in the real CH creds the local upstream expects.
		// Without this, CH receives an empty username and rejects
		// the handshake.
		testenv.WithCredentialReplace(),
		testenv.WithConfigMutator(func(cfg *config.Config) {
			cfg.IndexerID = serverIndexer
		}),
	)

	token, err := peerSigner.SignPeerLogin(strconv.FormatUint(serverIndexer, 10), 30*time.Second)
	if err != nil {
		t.Fatalf("SignPeerLogin: %v", err)
	}

	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{server.Addr},
		Auth: clickhouse.Auth{
			Database: chEnv.Database,
			Username: peer.FormatUser(peerSigner.Address()),
			Password: token,
		},
		Protocol: clickhouse.Native,
	})
	if err != nil {
		t.Fatalf("clickhouse.Open with __peer__ envelope: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	var v uint8
	if err := conn.QueryRow(context.Background(), "SELECT 1").Scan(&v); err != nil {
		t.Fatalf("SELECT 1 via __peer__ envelope: %v", err)
	}
	if v != 1 {
		t.Errorf("SELECT 1 = %d, want 1", v)
	}
}
