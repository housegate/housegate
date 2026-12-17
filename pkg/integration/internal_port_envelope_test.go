package integration

import (
	"context"
	"strconv"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/integration/testenv"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/peer"
	"github.com/housegate/housegate/pkg/route"
)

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
	indexerSigner, err := auth.NewRelaySigner(testenv.AuthTestKey1)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	stranger, err := auth.NewRelaySigner(testenv.AuthTestKey2)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	_, intAddr := testenv.StartServerWithInternal(t, chEnv.Addr, func(cfg *config.Config, opts *housegate.Options) {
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
	_, intAddr := testenv.StartServerWithInternal(t, chEnv.Addr)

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
