package housegate

import (
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/network"
)

func TestBuildServer_ReplicationProxyKeeperAddsListenerRunner(t *testing.T) {
	cfg := withoutRewriter(minimalServerCfg(t))
	cfg.Listen = "127.0.0.1:9000"
	cfg.ReplicationProxy.Keeper.Enabled = true
	cfg.ReplicationProxy.Keeper.Listen = "127.0.0.1:9181"
	cfg.ReplicationProxy.Keeper.Upstreams = []string{"127.0.0.1:2181"}

	bs, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
	}, nil)
	if err != nil {
		t.Fatalf("buildServer: %v", err)
	}
	defer bs.teardown()

	if got, want := len(bs.listeners), 2; got != want {
		t.Fatalf("listeners: got %d want %d", got, want)
	}

	got := map[string]string{}
	for _, listener := range bs.listeners {
		got[listener.Label] = listener.ListenAddr
	}
	if got["external"] != "127.0.0.1:9000" {
		t.Fatalf("external listen addr: got %q", got["external"])
	}
	if got["replication-keeper"] != "127.0.0.1:9181" {
		t.Fatalf("replication keeper listen addr: got %q", got["replication-keeper"])
	}
}

func TestBuildServer_ReplicationProxyInterserverAddsListenerRunner(t *testing.T) {
	cfg := withoutRewriter(minimalServerCfg(t))
	cfg.Listen = "127.0.0.1:9000"
	cfg.IndexerID = 1000
	cfg.RelayPrivateKeyHex = "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	cfg.PeerTokenTTL = config.Duration{Duration: time.Minute}
	signer, err := auth.NewRelaySigner(cfg.RelayPrivateKeyHex)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	cfg.Auth.Enabled = true
	cfg.Auth.AllowedAddresses = []string{signer.Address()}
	cfg.ReplicationProxy.Interserver.Enabled = true
	cfg.ReplicationProxy.Interserver.Listen = "127.0.0.1:9010"
	cfg.ReplicationProxy.Interserver.LocalUpstream = "127.0.0.1:9009"
	cfg.ReplicationProxy.Interserver.Routes = []config.ReplicationProxyInterserverRoute{
		{Peer: "1001", Upstream: "127.0.0.1:9011"},
	}

	bs, err := buildServer(Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
	}, nil)
	if err != nil {
		t.Fatalf("buildServer: %v", err)
	}
	defer bs.teardown()

	if got, want := len(bs.listeners), 2; got != want {
		t.Fatalf("listeners: got %d want %d", got, want)
	}

	got := map[string]string{}
	for _, listener := range bs.listeners {
		got[listener.Label] = listener.ListenAddr
	}
	if got["external"] != "127.0.0.1:9000" {
		t.Fatalf("external listen addr: got %q", got["external"])
	}
	if got["replication-interserver"] != "127.0.0.1:9010" {
		t.Fatalf("replication interserver listen addr: got %q", got["replication-interserver"])
	}
}

// compactOnlySigner signs queries and compact tokens but no peer login: what
// a host's own signer may look like.
type compactOnlySigner struct{ inner *auth.RelaySigner }

func (s compactOnlySigner) Address() string                      { return s.inner.Address() }
func (s compactOnlySigner) SignToken(sql string) (string, error) { return s.inner.SignToken(sql) }
func (s compactOnlySigner) SignCompactJWS(payload any) (string, error) {
	return s.inner.SignCompactJWS(payload)
}

// queryOnlySigner signs queries and nothing else.
type queryOnlySigner struct{ inner *auth.RelaySigner }

func (s queryOnlySigner) Address() string                      { return s.inner.Address() }
func (s queryOnlySigner) SignToken(sql string) (string, error) { return s.inner.SignToken(sql) }

// The interserver proxy asks of the build's signer and validator what its
// own token lane needs, not what a peer login needs: a signer that mints
// compact tokens is enough, and one that cannot, or a validator that cannot
// check the lane, is refused by the name of the interface it lacks.
func TestBuildReplicationInterserverPeerAuth_AsksForItsOwnInterfaces(t *testing.T) {
	relay, err := auth.NewRelaySigner("cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc")
	if err != nil {
		t.Fatal(err)
	}
	validator := auth.NewEthValidator(nil, time.Minute, true, false, "", nil)
	defaults := config.Default()
	cfg := &defaults

	if _, ok := any(compactOnlySigner{relay}).(auth.PeerSigner); ok {
		t.Fatal("the test signer signs peer logins; it must not")
	}
	if _, err := buildReplicationInterserverPeerAuth(cfg, compactOnlySigner{relay}, validator); err != nil {
		t.Fatalf("a signer of compact tokens that signs no peer login: %v", err)
	}
	if _, err := buildReplicationInterserverPeerAuth(cfg, queryOnlySigner{relay}, validator); err == nil || !strings.Contains(err.Error(), "auth.CompactSigner") {
		t.Fatalf("a signer of queries only: err = %v, want the missing interface named", err)
	}
	if _, err := buildReplicationInterserverPeerAuth(cfg, relay, auth.NoopValidator{}); err == nil || !strings.Contains(err.Error(), "auth.InterserverValidator") {
		t.Fatalf("a validator of queries only: err = %v, want the missing interface named", err)
	}
	if _, err := buildReplicationInterserverPeerAuth(cfg, nil, validator); err == nil {
		t.Fatal("no signer at all was accepted")
	}
}
