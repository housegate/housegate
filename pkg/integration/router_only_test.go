package integration

import (
	"context"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/databaseauth"
	"github.com/housegate/housegate/pkg/plugins/commitgate"
	"github.com/housegate/housegate/pkg/sqlmeta"
	"testing"

	"github.com/housegate/housegate/pkg/integration/testenv"
)

// TestRouterOnly_ForwardsToPeer verifies the router-only deployment
// role: a proxy with NO Shard and NO Upstream forwards every client
// session through to a peer proxy chosen from NetworkState's bound
// indexers.
//
// Topology:
//
//	client → router (no upstream) → peer (server-mode → CH)
//
// build.go::pickRandomBoundProxy is what selects `peer`; with only
// one IndexerInfo registered (via withPeerIndexer in testenv), every
// session lands on it. The router chooses the peer when dialing, so
// any working query through `peer`
// proves the router→peer hop is intact.
func TestRouterOnly_ForwardsToPeer(t *testing.T) {
	// 1) server-mode proxy connected to the real CH. The router below
	// will splice client TCP into this proxy.
	peer := testenv.StartServerProxy(t, chEnv.Addr)

	// 2) router-only proxy with no upstream of its own. Its
	// NetworkState gets exactly one IndexerInfo pointing at `peer`,
	// so pickRandomBoundProxy has a deterministic choice.
	router := testenv.StartRouterOnlyProxy(t, peer)

	// 3) client query through the router. SELECT 1 round-trips the
	// full chain; anything broken between router and peer surfaces
	// as a dial / EOF / handshake error.
	conn := testenv.OpenConn(t, router.Addr)
	var v uint8
	if err := conn.QueryRow(context.Background(), "SELECT 1").Scan(&v); err != nil {
		t.Fatalf("SELECT 1 through router-only proxy: %v", err)
	}
	if v != 1 {
		t.Errorf("SELECT 1 = %d, want 1", v)
	}
}

type routerNonce struct{}

func (routerNonce) ChainID(context.Context) (*big.Int, error) { return big.NewInt(31337), nil }
func (routerNonce) CallContract(context.Context, ethereum.CallMsg, *big.Int) ([]byte, error) {
	return make([]byte, 32), nil
}

type routerAuthorizer struct{ *capturingObserver }

func (*routerAuthorizer) HandlesDatabaseAuthorization() {}
func (o *routerAuthorizer) BeforeStatement(ctx context.Context, e *commitgate.Event) error {
	if err := o.capturingObserver.BeforeStatement(ctx, e); err != nil {
		return err
	}
	return commitgate.ErrAbortWithSuccess
}

// With no hello database, no USE pivot ever sets IsForwarding. Only the
// chosen execution host may strip and consume the signed CREATE DATABASE.
func TestRouterOnly_SignedCreateWithoutHelloDatabase(t *testing.T) {
	signer, err := auth.NewRelaySigner(testenv.AuthTestKey1)
	if err != nil {
		t.Fatal(err)
	}
	key, err := crypto.HexToECDSA(testenv.AuthTestKey1)
	if err != nil {
		t.Fatal(err)
	}
	authn := testenv.AuthProxyConfig([]string{signer.Address()}, false)
	obs := &routerAuthorizer{&capturingObserver{subscribed: []sqlmeta.StatementType{sqlmeta.StatementTypeCreateDatabase}}}
	lib := testenv.RequireNativeLib(t)
	peer := testenv.StartServerProxy(t, chEnv.Addr, authn, withCommitGateObserver(obs), testenv.WithConfigMutator(func(c *config.Config) {
		c.Rewriter.NativeLibraryPath = lib
		c.Rewriter.Engine = "native"
		c.Rewriter.PhysicalDatabase = "default"
	}))
	router := testenv.StartRouterOnlyProxy(t, peer, authn)
	conn := testenv.OpenSignedConnPinnedDB(t, router.Addr, signer, "")
	req := databaseauth.Request{ChainID: 31337, Contract: common.HexToAddress("0x01"), Database: "routeddb", Action: databaseauth.CreateDatabase, Deadline: time.Now().Add(time.Minute), MaxFee: big.NewInt(0)}
	prefix, err := req.SignPrefix(t.Context(), routerNonce{}, key)
	if err != nil {
		t.Fatal(err)
	}
	sql := prefix + "CREATE DATABASE routeddb"
	if err = conn.Exec(t.Context(), sql); err != nil {
		t.Fatalf("signed CREATE through router: %v", err)
	}
	events := obs.snapshot()
	if len(events) != 1 || events[0].OriginalSQL != sql || events[0].RewrittenSQL == sql || events[0].User == "" {
		t.Fatalf("execution host did not receive the exact authenticated statement (%d events)", len(events))
	}
}
