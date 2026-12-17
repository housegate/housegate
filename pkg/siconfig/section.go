// Package siconfig owns the configuration sections of the storage-integrity
// module, storage_integrity and lthash: their types, defaults and checks, and the
// storage-integrity part of the agent quickstart (internal design doc
// 2026-12-16-repo-consolidation). A program that links this package accepts the two
// sections in its configuration; pkg/simodule, the module itself, links it.
package siconfig

import (
	"github.com/housegate/housegate/pkg/config"
)

func init() {
	config.RegisterSection(config.SectionSchema{
		Key:     "storage_integrity",
		Default: func() any { return Default() },
		Enabled: func(section any) bool { return section.(StorageIntegrityConfig).IsEnabled() },
		Validate: func(cfg *config.Config, section any) error {
			return section.(StorageIntegrityConfig).validate(cfg.Mode())
		},
		ValidateAgent: func(cfg *config.Config, section any) error {
			return section.(StorageIntegrityConfig).validateAgent(cfg)
		},
		PluginNeeds: func(mode config.Mode, section any) []config.PluginNeed {
			return section.(StorageIntegrityConfig).pluginNeeds(mode)
		},
	})
	config.RegisterSection(config.SectionSchema{
		Key:     "lthash",
		Default: func() any { return LtHashConfig{} },
		PluginNeeds: func(mode config.Mode, section any) []config.PluginNeed {
			if mode == config.ModeServer && section.(LtHashConfig).Enabled {
				return []config.PluginNeed{{Plugin: "lthash", Setting: "lthash.enabled"}}
			}
			return nil
		},
	})
}

// pluginNeeds lists what the settings need besides the guards that core asks for
// itself when storage integrity is enabled.
func (c StorageIntegrityConfig) pluginNeeds(mode config.Mode) []config.PluginNeed {
	var needs []config.PluginNeed
	if mode == config.ModeServer {
		if c.Ingress.Enabled {
			needs = append(needs, config.PluginNeed{Plugin: "si_ingress", Setting: "storage_integrity.ingress.enabled"})
		}
		return needs
	}
	if c.Agent.Enabled {
		needs = append(needs, config.PluginNeed{Plugin: "sistatement", Setting: "storage_integrity.agent.enabled"})
	}
	if c.Agent.ReadMode != "" {
		needs = append(needs, config.PluginNeed{Plugin: "si_read_mode", Setting: "storage_integrity.agent.read_mode"})
	}
	return needs
}

// Of returns the section storage_integrity of cfg. It is a copy, like the value of
// a struct field: Update changes the one in cfg.
func Of(cfg *config.Config) StorageIntegrityConfig {
	return cfg.StorageIntegrity.Value().(StorageIntegrityConfig)
}

// Update lets change work on the section storage_integrity of cfg. A copy of cfg
// made before keeps its own section.
func Update(cfg *config.Config, change func(*StorageIntegrityConfig)) {
	c := Of(cfg)
	change(&c)
	cfg.StorageIntegrity.Set(c)
}

// LtHashOf returns the section lthash of cfg.
func LtHashOf(cfg *config.Config) LtHashConfig { return cfg.LtHash.Value().(LtHashConfig) }

// SetLtHash replaces the section lthash of cfg.
func SetLtHash(cfg *config.Config, c LtHashConfig) { cfg.LtHash.Set(c) }
