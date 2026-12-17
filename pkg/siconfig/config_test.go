package siconfig

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/plugins/agent"
)

func TestStorageIntegrityDisabledIsNoOp(t *testing.T) {
	cfg := config.Default()
	if Of(&cfg).Ingress.Enabled {
		t.Fatal("storage_integrity.ingress.enabled defaulted true, want false")
	}
	if Of(&cfg).Ingress.RequestTimeout.Duration <= 0 {
		t.Fatalf("storage_integrity.ingress.request_timeout = %s, want non-zero default", Of(&cfg).Ingress.RequestTimeout)
	}
	if Of(&cfg).Ingress.MaxTokenAge.Duration != time.Minute {
		t.Fatalf("storage_integrity.ingress.max_token_age = %s, want 1m", Of(&cfg).Ingress.MaxTokenAge)
	}
	if Of(&cfg).Ingress.MaxPayloadBytes <= 0 {
		t.Fatalf("storage_integrity.ingress.max_payload_bytes = %d, want positive default", Of(&cfg).Ingress.MaxPayloadBytes)
	}
	if Of(&cfg).Runtime.Enabled {
		t.Fatal("storage_integrity.runtime.enabled defaulted true, want false")
	}
}

func TestStorageIntegrityIngressConfig_RequiresNetworkID(t *testing.T) {
	c := config.Default()
	c.Listen = "127.0.0.1:0"
	c.NetworkState.Source = "ns.yaml"
	Update(&c, func(si *StorageIntegrityConfig) {
		si.Ingress.Enabled = true
		si.Ingress.AllowedAddresses = []string{"0x0000000000000000000000000000000000000001"}
	})
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "network_id") {
		t.Fatalf("ingress without network_id must be rejected: %v", err)
	}
	Update(&c, func(si *StorageIntegrityConfig) { si.Ingress.NetworkID = "testnet-v2" })
	if err := c.Validate(); err != nil {
		t.Fatalf("valid ingress config rejected: %v", err)
	}
}

func TestStorageIntegrityBackpressureDefaults(t *testing.T) {
	bp := Default().Runtime.Backpressure
	if !bp.Enabled || bp.UnsafeDatabase != "hg_unsafe" || bp.SafeDatabase != "hg_safe" {
		t.Fatalf("defaults = %+v", bp)
	}
	if bp.PollInterval.Duration != 2*time.Second || bp.SoftPartsPerPartition != 2400 || bp.HardPartsPerPartition != 2950 {
		t.Fatalf("defaults = %+v", bp)
	}
}

func TestStorageIntegrity_DatabaseNamesArePinnedWithoutRuntime(t *testing.T) {
	cfg := config.Default()
	Update(&cfg, func(si *StorageIntegrityConfig) {
		si.Tables = []string{"db.t"}
		si.Runtime.Enabled = false
		si.Runtime.Backpressure.Enabled = true
		si.Runtime.Backpressure.UnsafeDatabase = "hg_unsafe_typo"
	})
	err := Of(&cfg).validate(config.ModeServer)
	if err == nil || !strings.Contains(err.Error(), "unsafe_database") {
		t.Fatalf("validate = %v, want a pinned-name rejection", err)
	}

	cfg = config.Default()
	Update(&cfg, func(si *StorageIntegrityConfig) {
		si.Tables = []string{"db.t"}
		si.Runtime.Backpressure.Enabled = false
		si.Runtime.Backpressure.SafeDatabase = "hg_safe_typo"
	})
	if err := Of(&cfg).validate(config.ModeServer); err == nil ||
		!strings.Contains(err.Error(), "safe_database") {
		t.Fatalf("validate = %v, want a pinned-name rejection even with backpressure disabled", err)
	}
}

func TestStorageIntegrityPromoteDatabaseIsPinned(t *testing.T) {
	if StorageIntegrityPromoteDatabase != "hg_promote" {
		t.Fatalf("promote database pin = %q", StorageIntegrityPromoteDatabase)
	}
}

func TestStorageIntegrityBackpressure_RefreshTimeoutAndSnapshotTTL(t *testing.T) {
	base := func() config.Config {
		cfg := config.Default()
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Tables = []string{"db.t"}
			si.Ingress.Enabled = true
			si.Ingress.NetworkID = "net"
			si.Ingress.AllowedAddresses = []string{"0x1"}
			si.Runtime.Enabled = true
			si.Runtime.ExpectedSource = "node-1"
			si.Runtime.JournalDir = "/tmp/j"
			si.Runtime.PayloadSpoolDir = "/tmp/p"
		})
		return cfg
	}
	if got := Default().Runtime.Backpressure.RefreshTimeout.Duration; got != 2*time.Second {
		t.Fatalf("default refresh_timeout = %s, want 2s", got)
	}
	if got := Default().Runtime.Backpressure.SnapshotTTL.Duration; got != 6*time.Second {
		t.Fatalf("default snapshot_ttl = %s, want 6s", got)
	}
	cfg := base()
	Update(&cfg, func(si *StorageIntegrityConfig) { si.Runtime.Backpressure.RefreshTimeout = config.Duration{} })
	if err := Of(&cfg).validate(config.ModeServer); err == nil ||
		!strings.Contains(err.Error(), "refresh_timeout") {
		t.Fatalf("zero refresh_timeout error = %v", err)
	}
	cfg = base()
	Update(&cfg, func(si *StorageIntegrityConfig) {
		si.Runtime.Backpressure.SnapshotTTL = config.Duration{Duration: time.Second}
	})
	if err := Of(&cfg).validate(config.ModeServer); err == nil ||
		!strings.Contains(err.Error(), "snapshot_ttl") {
		t.Fatalf("snapshot_ttl below refresh_timeout error = %v", err)
	}
}

func TestConfigValidateStorageIntegrityBackpressure(t *testing.T) {
	valid := func(t *testing.T) *config.Config {
		cfg := storageIntegrityRuntimeConfigFixture(t)
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Runtime.Backpressure = StorageIntegrityRuntimeBackpressureConfig{
				Enabled: true, UnsafeDatabase: "hg_unsafe", SafeDatabase: "hg_safe",
				PollInterval: config.Duration{Duration: 2 * time.Second}, RefreshTimeout: config.Duration{Duration: 2 * time.Second},
				SnapshotTTL: config.Duration{Duration: 6 * time.Second}, SoftPartsPerPartition: 2400, HardPartsPerPartition: 2950,
			}
		})
		return &cfg
	}
	if err := valid(t).Validate(); err != nil {
		t.Fatalf("valid runtime config: %v", err)
	}
	cases := map[string]struct {
		mutate func(*config.Config)
		want   string
	}{
		"soft must be positive": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Runtime.Backpressure.SoftPartsPerPartition = 0 })
		}, "backpressure.soft_parts_per_partition"},
		"hard must exceed soft": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Runtime.Backpressure.HardPartsPerPartition = 2400 })
		}, "backpressure.hard_parts_per_partition"},
		"hard below pinned throw": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Runtime.Backpressure.HardPartsPerPartition = 3000 })
		}, "backpressure.hard_parts_per_partition"},
		"poll interval positive": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Runtime.Backpressure.PollInterval.Duration = 0 })
		}, "backpressure.poll_interval"},
		"unsafe database required": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Runtime.Backpressure.UnsafeDatabase = " " })
		}, "backpressure.unsafe_database"},
		"unsafe database is protocol owned": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Runtime.Backpressure.UnsafeDatabase = "shadow_unsafe" })
		}, `backpressure.unsafe_database must be "hg_unsafe"`},
		"safe database required": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Runtime.Backpressure.SafeDatabase = " " })
		}, "backpressure.safe_database"},
		"safe database is protocol owned": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Runtime.Backpressure.SafeDatabase = "shadow_safe" })
		}, `backpressure.safe_database must be "hg_safe"`},
		"safe and unsafe databases differ": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) {
				si.Runtime.Backpressure.SafeDatabase = si.Runtime.Backpressure.UnsafeDatabase
			})
		}, "backpressure.safe_database must differ"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := valid(t)
			tc.mutate(cfg)
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate err = %v, want %q", err, tc.want)
			}
		})
	}
	t.Run("disabled skips limit validation", func(t *testing.T) {
		cfg := valid(t)
		Update(cfg, func(si *StorageIntegrityConfig) {
			si.Runtime.Backpressure.Enabled = false
			si.Runtime.Backpressure.SoftPartsPerPartition = 0
		})
		if err := cfg.Validate(); err != nil {
			t.Fatalf("disabled backpressure must not validate limits: %v", err)
		}
	})
}

func minimalServerConfig(t *testing.T) config.Config {
	t.Helper()
	return config.Config{
		Listen:               ":9001",
		Upstream:             "ch:9000",
		RedisDefaultAddr:     "localhost:6379",
		CkhManagerConfigPath: "/etc/ckh.json",
	}
}

func TestConfigValidateStorageIntegrityIngress(t *testing.T) {
	base := minimalServerConfig(t)
	Update(&base, func(si *StorageIntegrityConfig) {
		si.Ingress.Enabled = true
		si.Ingress.NetworkID = "testnet-v2"
		si.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
		si.Ingress.MaxTokenAge.Duration = time.Minute
		si.Ingress.RequestTimeout.Duration = 5 * time.Second
		si.Ingress.MaxPayloadBytes = defaultStorageIntegrityMaxPayloadBytes
	})
	if err := base.Validate(); err != nil {
		t.Fatalf("storage integrity ingress server config should validate: %v", err)
	}

	t.Run("agent mode rejected", func(t *testing.T) {
		cfg := config.Config{
			Listen: ":9001",
			Agent:  agentConfigForStorageIntegrityTest(),
		}
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Ingress.Enabled = true
			si.Ingress.NetworkID = "testnet-v2"
			si.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
			si.Ingress.MaxTokenAge.Duration = time.Minute
			si.Ingress.RequestTimeout.Duration = 5 * time.Second
			si.Ingress.MaxPayloadBytes = defaultStorageIntegrityMaxPayloadBytes
		})
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "storage_integrity.ingress is server mode only") {
			t.Fatalf("Validate err = %v, want server-mode rejection", err)
		}
	})

	t.Run("empty allowlist is open (spec 2026-10-09 D1)", func(t *testing.T) {
		cfg := base
		Update(&cfg, func(si *StorageIntegrityConfig) { si.Ingress.AllowedAddresses = nil })
		if err := cfg.Validate(); err != nil {
			t.Fatalf("an empty allowed_addresses must validate: %v", err)
		}
	})

	t.Run("network_id still required", func(t *testing.T) {
		cfg := base
		Update(&cfg, func(si *StorageIntegrityConfig) { si.Ingress.NetworkID = "" })
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "storage_integrity.ingress.network_id is required") {
			t.Fatalf("Validate err = %v, want network_id rejection", err)
		}
	})

	t.Run("denied_addresses validated", func(t *testing.T) {
		for name, tc := range map[string]struct {
			denied []string
			want   string
		}{
			"uppercase": {[]string{"0xABCDEF0000000000000000000000000000000001"}, "lowercase"},
			"short":     {[]string{"0x1234"}, "lowercase"},
			"no 0x":     {[]string{"1111111111111111111111111111111111111111"}, "lowercase"},
			"duplicate": {[]string{"0x1111111111111111111111111111111111111111", "0x1111111111111111111111111111111111111111"}, "duplicate"},
		} {
			t.Run(name, func(t *testing.T) {
				cfg := base
				Update(&cfg, func(si *StorageIntegrityConfig) {
					si.Ingress.AllowedAddresses = nil
					si.Ingress.DeniedAddresses = tc.denied
				})
				err := cfg.Validate()
				if err == nil || !strings.Contains(err.Error(), "storage_integrity.ingress.denied_addresses") || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("Validate err = %v, want a denied_addresses %q rejection", err, tc.want)
				}
			})
		}
		cfg := base
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Ingress.AllowedAddresses = nil
			si.Ingress.DeniedAddresses = []string{"0x1111111111111111111111111111111111111111"}
		})
		if err := cfg.Validate(); err != nil {
			t.Fatalf("a valid denylist must validate: %v", err)
		}
	})

	t.Run("positive timeout required", func(t *testing.T) {
		cfg := minimalServerConfig(t)
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Ingress.Enabled = true
			si.Ingress.NetworkID = "testnet-v2"
			si.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
			si.Ingress.MaxTokenAge.Duration = time.Minute
			si.Ingress.RequestTimeout.Duration = 0
			si.Ingress.MaxPayloadBytes = defaultStorageIntegrityMaxPayloadBytes
		})
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "request_timeout") {
			t.Fatalf("Validate err = %v, want timeout rejection", err)
		}
	})

	t.Run("positive max payload required", func(t *testing.T) {
		cfg := minimalServerConfig(t)
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Ingress.Enabled = true
			si.Ingress.NetworkID = "testnet-v2"
			si.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
			si.Ingress.MaxTokenAge.Duration = time.Minute
			si.Ingress.RequestTimeout.Duration = 5 * time.Second
			si.Ingress.MaxPayloadBytes = 0
		})
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "max_payload_bytes") {
			t.Fatalf("Validate err = %v, want max payload rejection", err)
		}
	})

	t.Run("runtime enabled requires ingress", func(t *testing.T) {
		cfg := minimalServerConfig(t)
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Runtime.Enabled = true
			si.Runtime.ExpectedSource = "snode-A"
		})
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "storage_integrity.runtime.enabled requires storage_integrity.ingress.enabled") {
			t.Fatalf("Validate err = %v, want runtime ingress dependency rejection", err)
		}
	})

	t.Run("runtime enabled requires expected source", func(t *testing.T) {
		cfg := minimalServerConfig(t)
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Ingress.Enabled = true
			si.Ingress.NetworkID = "testnet-v2"
			si.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
			si.Ingress.MaxTokenAge.Duration = time.Minute
			si.Ingress.RequestTimeout.Duration = 5 * time.Second
			si.Ingress.MaxPayloadBytes = defaultStorageIntegrityMaxPayloadBytes
			si.Runtime.Enabled = true
		})
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "storage_integrity.runtime.expected_source") {
			t.Fatalf("Validate err = %v, want expected source rejection", err)
		}
	})

	t.Run("runtime enabled requires durable runtime config", func(t *testing.T) {
		cfg := minimalServerConfig(t)
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Ingress.Enabled = true
			si.Ingress.NetworkID = "testnet-v2"
			si.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
			si.Ingress.MaxTokenAge.Duration = time.Minute
			si.Ingress.RequestTimeout.Duration = 5 * time.Second
			si.Ingress.MaxPayloadBytes = defaultStorageIntegrityMaxPayloadBytes
			si.Runtime.Enabled = true
			si.Runtime.ExpectedSource = "snode-A"
		})
		err := cfg.Validate()
		if err == nil {
			t.Fatal("Validate succeeded without durable runtime config")
		}
		for _, want := range []string{
			"storage_integrity.runtime.journal_dir",
			"storage_integrity.runtime.payload_spool_dir",
			"storage_integrity.enabled",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("Validate err = %v, missing %q", err, want)
			}
		}
	})

	t.Run("runtime enabled requires storage_integrity.enabled", func(t *testing.T) {
		cfg := storageIntegrityRuntimeConfigFixture(t)
		Update(&cfg, func(si *StorageIntegrityConfig) { si.Tables = nil })
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "storage_integrity.enabled is required when storage_integrity.runtime.enabled") {
			t.Fatalf("Validate err = %v", err)
		}
	})

	t.Run("legacy merge_guard.tables key is a pointed error", func(t *testing.T) {
		cfg := storageIntegrityRuntimeConfigFixture(t)
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Runtime.MergeGuard.LegacyTables = []StorageIntegrityRuntimeMergeTableConfig{{Database: "hg_unsafe", Table: "events"}}
		})
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "storage_integrity.runtime.merge_guard.tables was renamed to storage_integrity.tables") {
			t.Fatalf("Validate err = %v", err)
		}
	})

	t.Run("tables entries must be logical db.table ids, unique, server-mode only", func(t *testing.T) {
		cfg := storageIntegrityRuntimeConfigFixture(t)
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Tables = []string{
				"tenant.events",
				"noDot",
				"a.b.c",
				"tenant.events",
				"1tenant.events",
				"tenant.event-name",
				"tenant .events",
			}
		})
		err := cfg.Validate()
		if err == nil {
			t.Fatal("Validate succeeded with malformed table ids")
		}
		for _, want := range []string{
			`storage_integrity.tables[1] "noDot" must be a logical <database>.<table> id`,
			`storage_integrity.tables[2] "a.b.c" must be a logical <database>.<table> id`,
			`storage_integrity.tables[3] duplicates "tenant.events"`,
			`storage_integrity.tables[4] "1tenant.events" must be a logical <database>.<table> id`,
			`storage_integrity.tables[5] "tenant.event-name" must be a logical <database>.<table> id`,
			`storage_integrity.tables[6] "tenant .events" must be a logical <database>.<table> id`,
		} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("Validate err = %v, missing %q", err, want)
			}
		}
	})

	t.Run("tables reject non-injective physical names without runtime", func(t *testing.T) {
		cfg := minimalServerConfig(t)
		Update(&cfg, func(si *StorageIntegrityConfig) { si.Tables = []string{"a.b__c", "a__b.c"} })
		err := cfg.Validate()
		if err == nil {
			t.Fatal("Validate succeeded with colliding storage-integrity physical table names")
		}
		for _, want := range []string{"a.b__c", "a__b.c", "a__b__c"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("Validate err = %v, missing %q", err, want)
			}
		}
	})

	t.Run("read.default_mode validation", func(t *testing.T) {
		cfg := minimalServerConfig(t)
		Update(&cfg, func(si *StorageIntegrityConfig) { si.Tables = []string{"tenant.events"} })
		for _, ok := range []string{"", "safe", "unsafe_latest"} {
			Update(&cfg, func(si *StorageIntegrityConfig) { si.Read.DefaultMode = ok })
			if err := cfg.Validate(); err != nil {
				t.Fatalf("default_mode %q: %v", ok, err)
			}
		}
		Update(&cfg, func(si *StorageIntegrityConfig) { si.Read.DefaultMode = "latest" })
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), `storage_integrity.read.default_mode "latest" must be safe or unsafe_latest`) {
			t.Fatalf("Validate err = %v", err)
		}
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Read.DefaultMode = "safe"
			si.Tables = nil
		})
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "storage_integrity.read.default_mode requires storage_integrity.enabled") {
			t.Fatalf("Validate err = %v", err)
		}
	})

	t.Run("agent mode error does not suppress table and read diagnostics", func(t *testing.T) {
		cfg := minimalServerConfig(t)
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Agent.Enabled = true
			si.Tables = []string{"noDot", "noDot"}
			si.Read.DefaultMode = "latest"
			si.Runtime.MergeGuard.LegacyTables = []StorageIntegrityRuntimeMergeTableConfig{{Database: "hg_unsafe", Table: "events"}}
		})
		err := cfg.Validate()
		if err == nil {
			t.Fatal("Validate succeeded with invalid combined storage-integrity config")
		}
		for _, want := range []string{
			"storage_integrity.agent is agent mode only",
			"storage_integrity.runtime.merge_guard.tables was renamed to storage_integrity.tables",
			`storage_integrity.tables[0] "noDot" must be a logical <database>.<table> id`,
			`storage_integrity.tables[1] duplicates "noDot"`,
			`storage_integrity.read.default_mode "latest" must be safe or unsafe_latest`,
		} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("Validate err = %v, missing %q", err, want)
			}
		}
	})

	t.Run("runtime merge guard requires positive reassert interval", func(t *testing.T) {
		cfg := storageIntegrityRuntimeConfigFixture(t)
		Update(&cfg, func(si *StorageIntegrityConfig) { si.Runtime.MergeGuard.ReassertInterval.Duration = 0 })
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "storage_integrity.runtime.merge_guard.reassert_interval") {
			t.Fatalf("Validate err = %v, want reassert interval rejection", err)
		}
	})

	t.Run("runtime payload lease requires positive refresh policy", func(t *testing.T) {
		cfg := storageIntegrityRuntimeConfigFixture(t)
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Runtime.PayloadLease.RefreshInterval.Duration = 0
			si.Runtime.PayloadLease.RefreshBefore.Duration = 0
		})
		err := cfg.Validate()
		if err == nil {
			t.Fatal("Validate succeeded with zero payload lease refresh policy")
		}
		for _, want := range []string{
			"storage_integrity.runtime.payload_lease.refresh_interval",
			"storage_integrity.runtime.payload_lease.refresh_before",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("Validate err = %v, missing %q", err, want)
			}
		}
	})

	t.Run("runtime enabled accepts complete durable config", func(t *testing.T) {
		cfg := storageIntegrityRuntimeConfigFixture(t)
		if err := cfg.Validate(); err != nil {
			t.Fatalf("storage integrity runtime config should validate: %v", err)
		}
	})
}

func storageIntegrityRuntimeConfigFixture(t *testing.T) config.Config {
	t.Helper()
	cfg := minimalServerConfig(t)
	Update(&cfg, func(si *StorageIntegrityConfig) {
		si.Ingress.Enabled = true
		si.Ingress.NetworkID = "testnet-v2"
		si.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
		si.Ingress.MaxTokenAge.Duration = time.Minute
		si.Ingress.RequestTimeout.Duration = 5 * time.Second
		si.Ingress.MaxPayloadBytes = defaultStorageIntegrityMaxPayloadBytes
		si.Runtime.Enabled = true
		si.Runtime.ExpectedSource = "snode-A"
		si.Runtime.JournalDir = "/var/lib/housegate/storage-integrity/journal"
		si.Runtime.PayloadSpoolDir = "/var/lib/housegate/storage-integrity/payload-spool"
		si.Runtime.PayloadLease.RefreshInterval.Duration = time.Second
		si.Runtime.PayloadLease.RefreshBefore.Duration = 30 * time.Second
		si.Runtime.MergeGuard.ReassertInterval.Duration = 30 * time.Second
		si.Tables = []string{"tenant.events"}
	})
	return cfg
}

func TestStorageIntegrityPhysicalNaming(t *testing.T) {
	if got := StorageIntegrityPhysicalTable("tenant.events"); got != "tenant__events" {
		t.Fatalf("physical = %q", got)
	}
	for _, good := range []string{"tenant.events", "_tenant.event2", "T1._events"} {
		db, table, ok := SplitStorageIntegrityTableID(good)
		if !ok || db+"."+table != good {
			t.Fatalf("split %q = %q %q %v", good, db, table, ok)
		}
	}
	for _, bad := range []string{
		"", "events", ".events", "tenant.", "a.b.c",
		"1tenant.events", "tenant.event-name", "tenant .events",
	} {
		if _, _, ok := SplitStorageIntegrityTableID(bad); ok {
			t.Fatalf("%q must be rejected", bad)
		}
	}
}

func TestConfigStorageIntegritySafeMerges(t *testing.T) {
	t.Run("defaults off", func(t *testing.T) {
		cfg := config.Default()
		if Of(&cfg).SafeMerges.AllowNativeBackgroundMerges {
			t.Fatal("safe_merges.allow_native_background_merges defaulted true, want false")
		}
	})

	t.Run("enabling native merges rejected", func(t *testing.T) {
		cfg := minimalServerConfig(t)
		Update(&cfg, func(si *StorageIntegrityConfig) {
			si.Ingress.Enabled = true
			si.Ingress.NetworkID = "testnet-v2"
			si.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
			si.Ingress.MaxTokenAge.Duration = time.Minute
			si.Ingress.RequestTimeout.Duration = 5 * time.Second
			si.Ingress.MaxPayloadBytes = defaultStorageIntegrityMaxPayloadBytes
			si.SafeMerges.AllowNativeBackgroundMerges = true
		})
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "allow_native_background_merges") {
			t.Fatalf("Validate err = %v, want native-merges rejection", err)
		}
	})
}

func agentConfigForStorageIntegrityTest() agent.Config {
	return agent.Config{
		Mode:          true,
		Upstream:      "proxy:9001",
		PrivateKeyHex: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}
}

func TestStorageIntegrityAccountQuotaDefaults(t *testing.T) {
	q := Default().Ingress.AccountQuota
	if q.Mode != "off" || q.StatementsPerSecond != 20 || q.StatementBurst != 200 ||
		q.BytesPerSecond != 8<<20 || q.ByteBurst != 256<<20 {
		t.Fatalf("account_quota defaults = %+v", q)
	}
}

func TestStorageIntegrityAccountQuotaValidate(t *testing.T) {
	valid := func() config.Config {
		c := config.Default()
		c.Listen = "127.0.0.1:0"
		c.NetworkState.Source = "ns.yaml"
		Update(&c, func(si *StorageIntegrityConfig) {
			si.Ingress.Enabled = true
			si.Ingress.NetworkID = "testnet-v2"
			si.Ingress.AccountQuota.Mode = "enforce"
		})
		return c
	}
	for _, mode := range []string{"", "off", "dry_run", "enforce"} {
		c := valid()
		Update(&c, func(si *StorageIntegrityConfig) { si.Ingress.AccountQuota.Mode = mode })
		if err := c.Validate(); err != nil {
			t.Fatalf("mode %q rejected: %v", mode, err)
		}
	}
	for name, tc := range map[string]struct {
		mutate func(*config.Config)
		want   string
	}{
		"unknown mode": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Ingress.AccountQuota.Mode = "strict" })
		}, "must be off, dry_run or enforce"},
		"ingress disabled": {func(c *config.Config) { Update(c, func(si *StorageIntegrityConfig) { si.Ingress.Enabled = false }) }, "account_quota.mode requires storage_integrity.ingress.enabled"},
		"zero statement rate": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Ingress.AccountQuota.StatementsPerSecond = 0 })
		}, "statements_per_second"},
		"zero statement burst": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Ingress.AccountQuota.StatementBurst = 0 })
		}, "statement_burst"},
		"zero byte rate": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Ingress.AccountQuota.BytesPerSecond = 0 })
		}, "bytes_per_second"},
		"burst below payload": {func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Ingress.AccountQuota.ByteBurst = 1 << 20 })
		}, "byte_burst"},
	} {
		c := valid()
		tc.mutate(&c)
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Validate = %v, want an error containing %q", name, err, tc.want)
		}
	}
	// Off ignores the bucket settings entirely.
	c := valid()
	Update(&c, func(si *StorageIntegrityConfig) {
		si.Ingress.AccountQuota = StorageIntegrityAccountQuotaConfig{Mode: "off"}
	})
	if err := c.Validate(); err != nil {
		t.Fatalf("off with zero buckets rejected: %v", err)
	}
}

// YAML 1.1 reads a bare off as a boolean; the mode must still decode as "off".
func TestStorageIntegrityAccountQuotaModeDecodesBareYAMLWords(t *testing.T) {
	dir := t.TempDir()
	for _, mode := range []string{"off", "dry_run", "enforce"} {
		path := dir + "/" + mode + ".yaml"
		body := "storage_integrity:\n  ingress:\n    account_quota:\n      mode: " + mode + "\n"
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, _, err := config.LoadFile(path)
		if err != nil {
			t.Fatalf("LoadFile(%s): %v", mode, err)
		}
		if got := Of(&cfg).Ingress.AccountQuota.Mode; got != mode {
			t.Fatalf("mode %s decoded as %q", mode, got)
		}
		if Of(&cfg).Ingress.AccountQuota.StatementBurst != 200 {
			t.Fatalf("mode %s dropped the bucket defaults: %+v", mode, Of(&cfg).Ingress.AccountQuota)
		}
	}
}

// TestStorageIntegrityAccountBudgetRetryAfter: the retry hint of the arbiter's write-budget refusal defaults to 60s,
// may be overridden, and is never negative.
func TestStorageIntegrityAccountBudgetRetryAfter(t *testing.T) {
	c := config.Default()
	if got := Of(&c).Ingress.AccountBudgetRetryAfter.Duration; got != time.Minute {
		t.Fatalf("account_budget_retry_after = %s, want 1m", got)
	}
	c.Listen = "127.0.0.1:0"
	c.NetworkState.Source = "ns.yaml"
	Update(&c, func(si *StorageIntegrityConfig) {
		si.Ingress.Enabled = true
		si.Ingress.NetworkID = "testnet-v2"
		si.Ingress.AllowedAddresses = []string{"0x0000000000000000000000000000000000000001"}
		si.Ingress.AccountBudgetRetryAfter.Duration = 15 * time.Second
	})
	if err := c.Validate(); err != nil {
		t.Fatalf("a 15s hint was rejected: %v", err)
	}
	Update(&c, func(si *StorageIntegrityConfig) { si.Ingress.AccountBudgetRetryAfter.Duration = -time.Second })
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "account_budget_retry_after must not be negative") {
		t.Fatalf("a negative hint = %v", err)
	}
}
