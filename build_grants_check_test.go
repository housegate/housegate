package housegate

import (
	"errors"
	"slices"
	"testing"

	"github.com/housegate/housegate/pkg/chgrants"
	"github.com/housegate/housegate/pkg/cluster"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/module"
	"github.com/housegate/housegate/pkg/network"
)

type fakeCreds struct{ err error }

func (f fakeCreds) GetDefaultCredential() (string, string, error)          { return "gw", "pw", f.err }
func (f fakeCreds) GetCredentialForIndexer(uint64) (string, string, error) { return "gw", "pw", f.err }

// contributedGrants returns the read-only databases that the modules of a server
// with cfg contribute to the check.
func contributedGrants(t *testing.T, cfg *config.Config) []string {
	t.Helper()
	mods, err := buildModules(Options{Config: cfg}, nil)
	if err != nil {
		t.Fatal(err)
	}
	started, _, err := beginServerModules(mods, module.ServerEnv{Config: cfg, NetworkState: network.NewInMemoryNetworkState()})
	if err != nil {
		t.Fatal(err)
	}
	contributed, err := contributeServer(started, t.Cleanup)
	if err != nil {
		t.Fatal(err)
	}
	return contributed.GrantsReadOnlyDatabases
}

// TestBuildGrantsChecker pins when the upstream grants check
// (housegate/housegate#341) runs and which policy it applies.
func TestBuildGrantsChecker(t *testing.T) {
	base := func() *config.Config {
		c := config.Default()
		c.Upstream = "ch:9000"
		c.Rewriter.PhysicalDatabase = "phys"
		return &c
	}
	t.Run("default warn on the single upstream", func(t *testing.T) {
		c := buildGrantsChecker(base(), fakeCreds{}, false, contributedGrants(t, base()))
		if c == nil || c.Mode != chgrants.ModeWarn {
			t.Fatalf("checker = %+v, want warn mode", c)
		}
		if len(c.Upstreams) != 1 || c.Upstreams[0].Addr != "ch:9000" {
			t.Fatalf("upstreams = %+v", c.Upstreams)
		}
		if c.Policy.PhysicalDatabase != "phys" || len(c.Policy.ReadOnlyDatabases) != 0 || c.Policy.EngineAllowed == nil {
			t.Fatalf("policy = %+v", c.Policy)
		}
		if !c.Policy.EngineAllowed("ReplicatedMergeTree") || c.Policy.EngineAllowed("URL") {
			t.Fatal("engine allowlist does not follow the rewriter's")
		}
	})
	t.Run("every shard replica", func(t *testing.T) {
		cfg := base()
		cfg.Upstream = ""
		cfg.Shard = &cluster.ShardConfig{Name: "s", Replicas: []cluster.ReplicaConfig{{Host: "a", Port: 9000}, {Host: "b", Port: 9000}}}
		cfg.UpstreamGrantsCheck = chgrants.Config{Mode: "enforce", ReplicaCopies: true}
		c := buildGrantsChecker(cfg, fakeCreds{}, false, contributedGrants(t, cfg))
		if c == nil || c.Mode != chgrants.ModeEnforce || len(c.Upstreams) != 2 {
			t.Fatalf("checker = %+v", c)
		}
		// replica_copies is only meaningful with storage integrity enabled.
		if len(c.Policy.ReadOnlyDatabases) != 0 {
			t.Fatalf("read-only databases = %v, want none without storage integrity", c.Policy.ReadOnlyDatabases)
		}
	})
	t.Run("read-only databases follow storage integrity and replica copies", func(t *testing.T) {
		cfg := base()
		cfg.StorageIntegrity.Tables = []string{"tenant.events"}
		c := buildGrantsChecker(cfg, fakeCreds{}, false, contributedGrants(t, cfg))
		if c == nil || !slices.Equal(c.Policy.ReadOnlyDatabases, []string{"hg_safe", "hg_unsafe"}) {
			t.Fatalf("checker = %+v, want hg_safe and hg_unsafe read-only", c)
		}
		cfg.UpstreamGrantsCheck.ReplicaCopies = true
		c = buildGrantsChecker(cfg, fakeCreds{}, false, contributedGrants(t, cfg))
		if c == nil || !slices.Equal(c.Policy.ReadOnlyDatabases, []string{"hg_safe", "hg_unsafe", "hg_replica"}) {
			t.Fatalf("checker = %+v, want hg_safe, hg_unsafe and hg_replica read-only", c)
		}
	})
	for _, tc := range []struct {
		name   string
		mutate func(*config.Config)
		creds  fakeCreds
		nilCP  bool
		inject bool
	}{
		{name: "off", mutate: func(c *config.Config) { c.UpstreamGrantsCheck.Mode = "off" }},
		{name: "injected cluster", inject: true},
		{name: "router only", mutate: func(c *config.Config) { c.Upstream = "" }},
		{name: "no credential provider", nilCP: true},
		{name: "no default credential", creds: fakeCreds{err: errors.New("missing")}},
	} {
		t.Run("skipped: "+tc.name, func(t *testing.T) {
			cfg := base()
			if tc.mutate != nil {
				tc.mutate(cfg)
			}
			var c *chgrants.Checker
			if tc.nilCP {
				c = buildGrantsChecker(cfg, nil, tc.inject, contributedGrants(t, cfg))
			} else {
				c = buildGrantsChecker(cfg, tc.creds, tc.inject, contributedGrants(t, cfg))
			}
			if c != nil {
				t.Fatalf("checker = %+v, want nil", c)
			}
		})
	}
}
