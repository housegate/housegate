package agent

import (
	"context"
	"errors"
	"math/rand"
	"strings"
	"testing"

	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/registry"
)

// buildNS assembles an InMemoryNetworkState and returns it wrapped as a
// registry.Registry — the narrow view Selector consumes.
func buildNS(t *testing.T,
	indexers map[uint64]network.IndexerInfo,
	databases map[network.Database]network.DatabaseInfo,
	perms map[network.AccountAddress]network.DatabasePermissions,
) registry.Registry {
	t.Helper()
	ns := network.NewInMemoryNetworkState()
	for k, v := range indexers {
		ns.IndexerInfos[k] = v
	}
	for k, v := range databases {
		ns.DatabaseInfos[k] = v
	}
	for k, v := range perms {
		ns.DatabasePermissions[k] = v
	}
	return ns
}

// fixedRand returns a *rand.Rand seeded with `seed` so picks are
// deterministic across runs.
func fixedRand(seed int64) *rand.Rand { return rand.New(rand.NewSource(seed)) }

func TestSelector_Pick_PermissionedTier(t *testing.T) {
	ns := buildNS(t,
		map[uint64]network.IndexerInfo{
			1: {IndexerId: 1, IndexerUrl: "a.example.com", ClickhouseProxyPort: 9000},
			2: {IndexerId: 2, IndexerUrl: "b.example.com", ClickhouseProxyPort: 9000},
			3: {IndexerId: 3, IndexerUrl: "c.example.com", ClickhouseProxyPort: 9000},
		},
		map[network.Database]network.DatabaseInfo{
			"tenantA": {DatabaseId: "tenantA", IndexerId: 1},
			"tenantB": {DatabaseId: "tenantB", IndexerId: 2},
		},
		map[network.AccountAddress]network.DatabasePermissions{
			// alice has perms only on tenantA → indexer 1 is the only
			// permissioned target.
			"0xalice": {"tenantA": registry.DbAuthRead},
		},
	)

	sel := &Selector{Topology: ns, Databases: ns, Access: ns, Account: "0xalice"}
	chosen, err := sel.Pick(fixedRand(1))
	if err != nil {
		t.Fatalf("Pick() unexpected error: %v", err)
	}
	if chosen.IsBootstrap {
		t.Fatalf("Pick() returned bootstrap=true for permissioned account")
	}
	if got, want := chosen.IndexerId, uint64(1); got != want {
		t.Errorf("Pick() chose indexer %d, want %d", got, want)
	}
	if got, want := chosen.Addr(), "a.example.com:9000"; got != want {
		t.Errorf("Pick() Addr=%q, want %q", got, want)
	}
}

func TestSelector_Pick_BootstrapFallback_NoPerms(t *testing.T) {
	ns := buildNS(t,
		map[uint64]network.IndexerInfo{
			1: {IndexerId: 1, IndexerUrl: "a.example.com", ClickhouseProxyPort: 9000},
		},
		nil,
		// 0xnewuser has no permissions on record.
		nil,
	)

	sel := &Selector{Topology: ns, Databases: ns, Access: ns, Account: "0xnewuser"}
	chosen, err := sel.Pick(fixedRand(0))
	if err != nil {
		t.Fatalf("Pick() unexpected error: %v", err)
	}
	if !chosen.IsBootstrap {
		t.Fatalf("Pick() bootstrap=false; new accounts must take fallback path")
	}
	if got := chosen.IndexerId; got != 1 {
		t.Errorf("Pick() indexer=%d, want 1", got)
	}
}

func TestSelector_Pick_BootstrapFallback_PermsButNoBoundIndexer(t *testing.T) {
	// alice has perms on tenantC, but tenantC's indexer (id=99) is not
	// in the bound list. Selector must fall back to any other bound
	// indexer rather than erroring.
	ns := buildNS(t,
		map[uint64]network.IndexerInfo{
			7: {IndexerId: 7, IndexerUrl: "z.example.com", ClickhouseProxyPort: 9100},
		},
		map[network.Database]network.DatabaseInfo{
			"tenantC": {DatabaseId: "tenantC", IndexerId: 99},
		},
		map[network.AccountAddress]network.DatabasePermissions{
			"0xalice": {"tenantC": registry.DbAuthRead},
		},
	)

	sel := &Selector{Topology: ns, Databases: ns, Access: ns, Account: "0xalice"}
	chosen, err := sel.Pick(fixedRand(0))
	if err != nil {
		t.Fatalf("Pick() unexpected error: %v", err)
	}
	if !chosen.IsBootstrap {
		t.Fatalf("Pick() bootstrap=false; permissioned indexer was unbound")
	}
	if got := chosen.IndexerId; got != 7 {
		t.Errorf("Pick() indexer=%d, want 7 (the only bound indexer)", got)
	}
}

func TestSelector_Pick_NoBoundIndexers_Errors(t *testing.T) {
	// Two indexers in NetworkState, neither has ClickhouseProxyPort
	// set — i.e. they exist but their proxy is unbound.
	ns := buildNS(t,
		map[uint64]network.IndexerInfo{
			1: {IndexerId: 1, IndexerUrl: "a.example.com", ClickhouseProxyPort: 0},
			2: {IndexerId: 2, IndexerUrl: "b.example.com"},
		},
		nil,
		nil,
	)

	sel := &Selector{Topology: ns, Databases: ns, Access: ns, Account: "0xalice"}
	_, err := sel.Pick(fixedRand(0))
	if err == nil {
		t.Fatalf("Pick() returned nil error; want a no-bound-indexers error")
	}
	if !strings.Contains(err.Error(), "no bound indexers") {
		t.Errorf("Pick() error %q missing 'no bound indexers'", err)
	}
}

func TestSelector_Pick_EmptyState_Errors(t *testing.T) {
	reg := network.NewInMemoryNetworkState()
	sel := &Selector{Topology: reg, Databases: reg, Access: reg, Account: "0xalice"}
	_, err := sel.Pick(fixedRand(0))
	if err == nil {
		t.Fatalf("Pick() returned nil error on empty state; want error")
	}
}

func TestSelector_Pick_NilState_Errors(t *testing.T) {
	sel := &Selector{Account: "0xalice"}
	_, err := sel.Pick(fixedRand(0))
	if !errors.Is(err, ErrNoNetworkState) {
		t.Fatalf("Pick() with nil deps = %v, want ErrNoNetworkState", err)
	}
}

// A session that opened with a database goes to the indexer that hosts it,
// whatever else the account may reach and whatever its permissions are.
func TestSelector_PickFor_HostOfTheSessionDatabase(t *testing.T) {
	ns := buildNS(t,
		map[uint64]network.IndexerInfo{
			1: {IndexerId: 1, IndexerUrl: "a.example.com", ClickhouseProxyPort: 9000},
			2: {IndexerId: 2, IndexerUrl: "b.example.com", ClickhouseProxyPort: 9000},
			3: {IndexerId: 3, IndexerUrl: "c.example.com", ClickhouseProxyPort: 9000},
			4: {IndexerId: 4, IndexerUrl: "unbound.example.com"}, // advertises no housegate port
		},
		map[network.Database]network.DatabaseInfo{
			"onA":       {DatabaseId: "onA", IndexerId: 1},
			"onB":       {DatabaseId: "onB", IndexerId: 2},
			"onC":       {DatabaseId: "onC", IndexerId: 3},
			"onUnbound": {DatabaseId: "onUnbound", IndexerId: 4},
			"onGone":    {DatabaseId: "onGone", IndexerId: 9}, // an indexer the topology does not list
		},
		map[network.AccountAddress]network.DatabasePermissions{
			// alice's databases are on two indexers; she holds nothing on onC.
			"0xalice": {"onA": registry.DbAuthOwner, "onB": registry.DbAuthRead},
		},
	)
	for _, account := range []string{"0xalice", "0xnobody"} {
		sel := &Selector{Topology: ns, Databases: ns, Access: ns, Account: account}
		hosts := map[uint64]string{1: "a.example.com:9000", 2: "b.example.com:9000", 3: "c.example.com:9000"}
		for database, want := range map[string]uint64{"onA": 1, "onB": 2, "onC": 3} {
			// Every seed: the choice does not depend on the draw.
			for seed := int64(0); seed < 20; seed++ {
				got, err := sel.PickFor(context.Background(), database, fixedRand(seed))
				if err != nil {
					t.Fatalf("%s, %s: %v", account, database, err)
				}
				if got.IndexerId != want || !got.IsHost || got.IsBootstrap || got.Addr() != hosts[want] {
					t.Fatalf("%s, %s, seed %d: %+v, want the host %d", account, database, seed, got, want)
				}
			}
		}
	}
}

// Without a database, or with one the registry does not host, PickFor is
// Pick: the two tiers decide.
func TestSelector_PickFor_FallsBackToPick(t *testing.T) {
	ns := buildNS(t,
		map[uint64]network.IndexerInfo{
			1: {IndexerId: 1, IndexerUrl: "a.example.com", ClickhouseProxyPort: 9000},
			2: {IndexerId: 2, IndexerUrl: "b.example.com", ClickhouseProxyPort: 9000},
			3: {IndexerId: 3, IndexerUrl: "c.example.com", ClickhouseProxyPort: 9000},
			4: {IndexerId: 4, IndexerUrl: "unbound.example.com"},
		},
		map[network.Database]network.DatabaseInfo{
			"onA":       {DatabaseId: "onA", IndexerId: 1},
			"onB":       {DatabaseId: "onB", IndexerId: 2},
			"onUnbound": {DatabaseId: "onUnbound", IndexerId: 4},
			"onGone":    {DatabaseId: "onGone", IndexerId: 9},
		},
		map[network.AccountAddress]network.DatabasePermissions{
			"0xalice": {"onA": registry.DbAuthOwner, "onB": registry.DbAuthRead},
		},
	)
	for account, tier := range map[string]struct {
		bootstrap bool
		indexers  map[uint64]bool
	}{
		"0xalice":  {false, map[uint64]bool{1: true, 2: true}},         // the indexers of her databases
		"0xnobody": {true, map[uint64]bool{1: true, 2: true, 3: true}}, // every bound indexer
	} {
		sel := &Selector{Topology: ns, Databases: ns, Access: ns, Account: account}
		for _, database := range []string{"", "default", "system", "unknown", "ONA"} {
			seen := map[uint64]bool{}
			for seed := int64(0); seed < 60; seed++ {
				got, err := sel.PickFor(context.Background(), database, fixedRand(seed))
				if err != nil {
					t.Fatalf("%s, %q: %v", account, database, err)
				}
				if got.IsHost || got.IsBootstrap != tier.bootstrap || !tier.indexers[got.IndexerId] {
					t.Fatalf("%s, %q, seed %d: %+v is not a choice of the tier", account, database, seed, got)
				}
				seen[got.IndexerId] = true
			}
			if len(seen) != len(tier.indexers) {
				t.Errorf("%s, %q: reached %v of %v", account, database, seen, tier.indexers)
			}
		}
	}
	// A selector without a registry answers as Pick does.
	if _, err := (&Selector{}).PickFor(context.Background(), "onA", fixedRand(1)); !errors.Is(err, ErrNoNetworkState) {
		t.Fatalf("PickFor without a registry: %v", err)
	}
}

// A database on its way out is not routed to, and a host without a name is
// never picked: it would be dialed on this machine.
func TestSelector_PickFor_SkipsWhatCannotBeRoutedTo(t *testing.T) {
	ns := buildNS(t,
		map[uint64]network.IndexerInfo{
			1: {IndexerId: 1, IndexerUrl: "a.example.com", ClickhouseProxyPort: 9000},
			2: {IndexerId: 2, IndexerUrl: "", ClickhouseProxyPort: 9000}, // a port and no host
		},
		map[network.Database]network.DatabaseInfo{
			"onA":      {DatabaseId: "onA", IndexerId: 1},
			"deleting": {DatabaseId: "deleting", IndexerId: 1, PendingDelete: true},
			"onNoHost": {DatabaseId: "onNoHost", IndexerId: 2},
		},
		map[network.AccountAddress]network.DatabasePermissions{
			"0xalice": {"onA": registry.DbAuthOwner, "onNoHost": registry.DbAuthOwner},
		},
	)
	sel := &Selector{Topology: ns, Databases: ns, Access: ns, Account: "0xalice"}
	for _, database := range []string{"deleting", ""} {
		for seed := int64(0); seed < 20; seed++ {
			got, err := sel.PickFor(context.Background(), database, fixedRand(seed))
			// The only host that can be dialed, chosen by the tiers.
			if err != nil || got.IsHost || got.IndexerId != 1 || got.Addr() != "a.example.com:9000" {
				t.Fatalf("%q, seed %d: %+v (%v)", database, seed, got, err)
			}
		}
	}
	// No dialable host at all is an error, not a dial of ":9000".
	only := buildNS(t, map[uint64]network.IndexerInfo{2: {IndexerId: 2, ClickhouseProxyPort: 9000}}, nil, nil)
	if got, err := (&Selector{Topology: only, Databases: only, Access: only, Account: "0xalice"}).PickFor(context.Background(), "", fixedRand(1)); err == nil {
		t.Fatalf("picked %+v from a topology without a dialable host", got)
	}
}

// A lookup that fails, or a database whose host cannot be dialed, is an error
// of the dial and not a random pick: the session named a database that no
// other indexer can serve.
func TestSelector_PickFor_AFailedLookupIsAnError(t *testing.T) {
	ns := buildNS(t,
		map[uint64]network.IndexerInfo{
			1: {IndexerId: 1, IndexerUrl: "a.example.com", ClickhouseProxyPort: 9000},
			2: {IndexerId: 2, IndexerUrl: "", ClickhouseProxyPort: 9000},
			4: {IndexerId: 4, IndexerUrl: "unbound.example.com"},
		},
		map[network.Database]network.DatabaseInfo{
			"onA":       {DatabaseId: "onA", IndexerId: 1},
			"onNoHost":  {DatabaseId: "onNoHost", IndexerId: 2},
			"onUnbound": {DatabaseId: "onUnbound", IndexerId: 4},
			"onGone":    {DatabaseId: "onGone", IndexerId: 9},
		},
		map[network.AccountAddress]network.DatabasePermissions{"0xalice": {"onA": registry.DbAuthOwner}},
	)
	sel := &Selector{Topology: ns, Databases: ns, Access: ns, Account: "0xalice"}
	for database, want := range map[string]string{
		"onNoHost":  "indexer 2 hosting onNoHost advertises no housegate address",
		"onUnbound": "indexer 4 hosting onUnbound advertises no housegate address",
		"onGone":    "indexer 9 hosting onGone is unknown",
	} {
		got, err := sel.PickFor(context.Background(), database, fixedRand(1))
		if err == nil || !strings.Contains(err.Error(), "resolve the indexer hosting database "+database) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %+v, %v", database, got, err)
		}
	}

	// A registry whose lookup fails: the error, with its cause, and the
	// caller's context.
	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "handshake")
	down := errors.New("network state unreachable")
	failing := &failingHosting{Registry: ns, err: down}
	got, err := (&Selector{Topology: ns, Databases: failing, Access: ns, Account: "0xalice"}).PickFor(ctx, "onA", fixedRand(1))
	if !errors.Is(err, down) || !errors.Is(err, plugin.ErrUpstreamNotResolved) || got != (Choice{}) || failing.ctx.Value(ctxKey{}) != "handshake" {
		t.Fatalf("a failed lookup gave %+v, %v", got, err)
	}
	// Without a database nothing is looked up.
	failing.ctx = nil
	if got, err := (&Selector{Topology: ns, Databases: failing, Access: ns, Account: "0xalice"}).PickFor(ctx, "", fixedRand(1)); err != nil || got.IndexerId != 1 || failing.ctx != nil {
		t.Fatalf("no database: %+v, %v", got, err)
	}
}

// failingHosting is a registry whose hosting lookup fails.
type failingHosting struct {
	registry.Registry
	err error
	ctx context.Context
}

func (f *failingHosting) DatabaseHosting(ctx context.Context, _ string) (registry.ProxyAddress, uint64, bool, error) {
	f.ctx = ctx
	return registry.ProxyAddress{}, 0, false, f.err
}

// getOnly hides DatabaseHosting: a registry that cannot tell a failed lookup
// from a miss.
type getOnly struct{ registry.Databases }

// Such a registry is asked with Get, and what it cannot place falls back to
// the tiers.
func TestSelector_PickFor_RegistryWithoutHostingLookup(t *testing.T) {
	ns := buildNS(t,
		map[uint64]network.IndexerInfo{
			1: {IndexerId: 1, IndexerUrl: "a.example.com", ClickhouseProxyPort: 9000},
			2: {IndexerId: 2, IndexerUrl: "b.example.com", ClickhouseProxyPort: 9000},
			4: {IndexerId: 4, IndexerUrl: "unbound.example.com"},
		},
		map[network.Database]network.DatabaseInfo{
			"onA":       {DatabaseId: "onA", IndexerId: 1},
			"onB":       {DatabaseId: "onB", IndexerId: 2},
			"onUnbound": {DatabaseId: "onUnbound", IndexerId: 4},
			"onGone":    {DatabaseId: "onGone", IndexerId: 9},
			"deleting":  {DatabaseId: "deleting", IndexerId: 2, PendingDelete: true},
		},
		map[network.AccountAddress]network.DatabasePermissions{"0xalice": {"onA": registry.DbAuthOwner}},
	)
	sel := &Selector{Topology: ns, Databases: getOnly{ns}, Access: ns, Account: "0xalice"}
	if got, err := sel.PickFor(context.Background(), "onB", fixedRand(1)); err != nil || got.IndexerId != 2 || !got.IsHost {
		t.Fatalf("onB: %+v, %v", got, err)
	}
	for _, database := range []string{"onUnbound", "onGone", "deleting", "unknown"} {
		// alice's only database is on indexer 1: the permissioned tier.
		if got, err := sel.PickFor(context.Background(), database, fixedRand(1)); err != nil || got.IndexerId != 1 || got.IsHost || got.IsBootstrap {
			t.Fatalf("%s: %+v, %v", database, got, err)
		}
	}
}

// HostOf finds the host as PickFor does, but chooses no other indexer: a
// database the registry does not host has none, and that is no error.
func TestSelector_HostOf(t *testing.T) {
	ns := buildNS(t,
		map[uint64]network.IndexerInfo{
			1: {IndexerId: 1, IndexerUrl: "a.example.com", ClickhouseProxyPort: 9000},
			2: {IndexerId: 2, IndexerUrl: "b.example.com", ClickhouseProxyPort: 9000},
		},
		map[network.Database]network.DatabaseInfo{
			"onA":      {DatabaseId: "onA", IndexerId: 1},
			"onB":      {DatabaseId: "onB", IndexerId: 2},
			"onGone":   {DatabaseId: "onGone", IndexerId: 9},
			"deleting": {DatabaseId: "deleting", IndexerId: 2, PendingDelete: true},
		},
		map[network.AccountAddress]network.DatabasePermissions{"0xalice": {"onA": registry.DbAuthOwner}},
	)
	host := Choice{IndexerId: 2, Address: registry.ProxyAddress{Url: "b.example.com", HousegatePort: 9000}, IsHost: true}
	for name, sel := range map[string]*Selector{
		"with a hosting lookup":    {Topology: ns, Databases: ns, Access: ns, Account: "0xalice"},
		"without a hosting lookup": {Topology: ns, Databases: getOnly{ns}, Access: ns, Account: "0xalice"},
	} {
		for database, want := range map[string]Choice{"onB": host, "": {}, "unknown": {}, "ONB": {}, "deleting": {}} {
			if got, err := sel.HostOf(context.Background(), database); err != nil || got != want {
				t.Errorf("%s, %q: %+v, %v; want %+v", name, database, got, err, want)
			}
		}
	}
	sel := &Selector{Topology: ns, Databases: ns, Access: ns, Account: "0xalice"}
	if got, err := sel.HostOf(context.Background(), "onGone"); !errors.Is(err, plugin.ErrUpstreamNotResolved) || got != (Choice{}) {
		t.Errorf("onGone: %+v, %v; want an error", got, err)
	}
	if got, err := (&Selector{}).HostOf(context.Background(), "onB"); err != nil || got != (Choice{}) {
		t.Errorf("without a registry: %+v, %v", got, err)
	}
}
