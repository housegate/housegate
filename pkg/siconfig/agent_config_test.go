package siconfig

import (
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/config"
	materializeplugin "github.com/housegate/housegate/pkg/plugins/materialize"
)

func agentSIBase() *config.Config {
	c := config.Default()
	c.Listen = "127.0.0.1:0"
	c.Agent.Mode = true
	c.Agent.PrivateKeyHex = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	c.Agent.Upstream = "127.0.0.1:9000"
	c.NetworkState.Source = "network_state.yaml"
	Update(&c, func(si *StorageIntegrityConfig) {
		si.Agent.Enabled = true
		si.Agent.NetworkID = "testnet-v2"
		si.Agent.StateDir = "/tmp/hg-si-agent"
	})
	return &c
}

func TestStorageIntegrityAgentConfig_Defaults(t *testing.T) {
	d := config.Default()
	if Of(&d).Agent.Enabled {
		t.Fatal("agent SI must default off")
	}
	if Of(&d).Agent.MaxPayloadBytes != 64<<20 {
		t.Fatalf("default max_payload_bytes = %d", Of(&d).Agent.MaxPayloadBytes)
	}
	if !Of(&d).Agent.RequireNetworkState {
		t.Fatal("require_network_state must default true")
	}
	if Of(&d).Agent.KeeperShardID != 0 {
		t.Fatal("keeper_shard_id must default 0")
	}
}

func TestStorageIntegrityAgentConfig_Validate(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*config.Config)
		wantErr string
	}{
		{"valid", func(*config.Config) {}, ""},
		{"server mode rejects", func(c *config.Config) {
			c.Agent.Mode = false
			c.Upstream = "127.0.0.1:9000"
			c.CkhManagerConfigPath = "/tmp/x.yaml"
		}, "agent mode only"},
		{"missing network_id", func(c *config.Config) { Update(c, func(si *StorageIntegrityConfig) { si.Agent.NetworkID = " " }) }, "network_id"},
		{"non-zero shard", func(c *config.Config) { Update(c, func(si *StorageIntegrityConfig) { si.Agent.KeeperShardID = 3 }) }, "keeper_shard_id"},
		{"missing state_dir uses the per-OS default", func(c *config.Config) { Update(c, func(si *StorageIntegrityConfig) { si.Agent.StateDir = "" }) }, ""},
		{"rpc source discovers the network id", func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Agent.NetworkID = "" })
			c.NetworkState.Source = "http://node:10003"
		}, ""},
		{"host-injected state may discover the network id", func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Agent.NetworkID = "" })
			c.NetworkState.Source = ""
			Update(c, func(si *StorageIntegrityConfig) { si.Agent.RequireNetworkState = false })
		}, ""},
		{"bad lanes", func(c *config.Config) { Update(c, func(si *StorageIntegrityConfig) { si.Agent.Lanes = "on" }) }, "storage_integrity.agent.lanes"},
		{"bad read_mode", func(c *config.Config) { Update(c, func(si *StorageIntegrityConfig) { si.Agent.ReadMode = "fast" }) }, "storage_integrity.agent.read_mode"},
		{"lanes and read_mode", func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) {
				si.Agent.Lanes = "off"
				si.Agent.ReadMode = "unsafe_latest"
			})
		}, ""},
		// The read-mode injector runs without the SI statement plugin, so the
		// values are checked even when the block is disabled (F20).
		{"bad read_mode with SI off", func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) {
				si.Agent.Enabled = false
				si.Agent.ReadMode = "fast"
			})
		}, "storage_integrity.agent.read_mode"},
		{"bad lanes with SI off", func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) {
				si.Agent.Enabled = false
				si.Agent.Lanes = "on"
			})
		}, "storage_integrity.agent.lanes"},
		{"zero payload limit", func(c *config.Config) { Update(c, func(si *StorageIntegrityConfig) { si.Agent.MaxPayloadBytes = 0 }) }, "max_payload_bytes"},
		{"negative max_inflight_per_lane", func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Agent.MaxInflightPerLane = -1 })
		}, "storage_integrity.agent.max_inflight_per_lane"},
		{"missing network_state.source", func(c *config.Config) { c.NetworkState.Source = "" }, "network_state.source"},
		{"host-injected state allowed", func(c *config.Config) {
			c.NetworkState.Source = ""
			Update(c, func(si *StorageIntegrityConfig) { si.Agent.RequireNetworkState = false })
		}, ""},
		{"disabled block ignored", func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Agent = StorageIntegrityAgentConfig{} })
		}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := agentSIBase()
			tc.mutate(c)
			err := c.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func inlineValuesBase() *config.Config {
	c := agentSIBase() // agent SI on, materialize off
	c.Materialize.Enabled = true
	c.Materialize.Engine = "native"
	Update(c, func(si *StorageIntegrityConfig) { si.Agent.InlineValues.Enabled = true })
	return c
}

func TestStorageIntegrityInlineValuesConfig(t *testing.T) {
	iv := Default().Agent.InlineValues
	if iv.Enabled || iv.EvaluationTimeout.Duration != 10*time.Second || iv.MaxRows != 65536 {
		t.Fatalf("defaults = %+v, want disabled with 10s / 65536", iv)
	}
	cases := []struct {
		name    string
		mutate  func(*config.Config)
		wantErr string
	}{
		{"valid", func(*config.Config) {}, ""},
		{"materialize disabled", func(c *config.Config) { c.Materialize = materializeplugin.Config{} }, "requires materialize.enabled"},
		{"agent SI disabled", func(c *config.Config) { Update(c, func(si *StorageIntegrityConfig) { si.Agent.Enabled = false }) }, "requires storage_integrity.agent.enabled"},
		{"sub-second timeout", func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) {
				si.Agent.InlineValues.EvaluationTimeout = config.Duration{Duration: 900 * time.Millisecond}
			})
		}, "evaluation_timeout must be at least 1s"},
		{"zero timeout", func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Agent.InlineValues.EvaluationTimeout = config.Duration{} })
		}, "evaluation_timeout must be at least 1s"},
		{"zero max_rows", func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Agent.InlineValues.MaxRows = 0 })
		}, "max_rows must be > 0"},
		{"disabled block ignores its own limits", func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Agent.InlineValues = StorageIntegrityInlineValuesConfig{} })
			c.Materialize = materializeplugin.Config{}
		}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := inlineValuesBase()
			tc.mutate(c)
			err := c.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestAgentMaxInflightPerLaneDefault(t *testing.T) {
	if got := (StorageIntegrityAgentConfig{}).EffectiveMaxInflightPerLane(); got != 16 {
		t.Fatalf("unset max_inflight_per_lane = %d, want 16", got)
	}
	if got := (StorageIntegrityAgentConfig{MaxInflightPerLane: 4}).EffectiveMaxInflightPerLane(); got != 4 {
		t.Fatalf("explicit max_inflight_per_lane = %d, want 4", got)
	}
}
