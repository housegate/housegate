package siintegration

import (
	"strconv"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"

	housegate "github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/integration/testenv"
	"github.com/housegate/housegate/pkg/peer"
)

// peerTestServerIndexer is the indexer id asPeerTestServer gives a server; a
// peer login opened by openPeerConnDB is signed for it.
const peerTestServerIndexer uint64 = 42

// asPeerTestServer makes a server accept openPeerConnDB's peer logins: it
// runs as indexer peerTestServerIndexer and registers the testenv.AuthTestKey1
// signer as an indexer signer. The internal listener grants no trust by itself,
// so a test that needs a peer-trusted, non-forwarded session (the shape of a
// rewriter remote() leg) must log in as a peer.
func asPeerTestServer(t *testing.T) testenv.ProxyOption {
	t.Helper()
	signer, err := auth.NewRelaySigner(testenv.AuthTestKey1)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	return func(cfg *config.Config, opts *housegate.Options) {
		cfg.IndexerID = peerTestServerIndexer
		testenv.RegisterPeerSigner(signer.Address())(cfg, opts)
	}
}

// openPeerConnDB opens a peer-trusted, non-forwarded session on addr (an
// asPeerTestServer server) with database db.
func openPeerConnDB(t *testing.T, addr, db string) clickhouse.Conn {
	t.Helper()
	signer, err := auth.NewRelaySigner(testenv.AuthTestKey1)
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
