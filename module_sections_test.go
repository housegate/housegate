package housegate

import "github.com/housegate/housegate/pkg/config"

// siSection and lthashSection stand in for the sections that the
// storage-integrity module owns (si/siconfig of github.com/sentioxyz/sentio-network):
// this package imports no storage-integrity package, not even in a test. They have
// one field for each setting that makes a process need a module.
// TestNew_RefusesStorageIntegrityConfigWithoutModule of the module, in its own
// repository, uses the real sections.
type siSection struct {
	Enabled, Ingress, Agent bool
	ReadMode                string
}

type lthashSection struct{ Enabled bool }

func init() {
	config.RegisterSection(config.SectionSchema{
		Key:     "storage_integrity",
		Default: func() any { return siSection{} },
		Enabled: func(section any) bool { return section.(siSection).Enabled },
		PluginNeeds: func(mode config.Mode, section any) (needs []config.PluginNeed) {
			si := section.(siSection)
			if mode == config.ModeServer {
				if si.Ingress {
					needs = append(needs, config.PluginNeed{Plugin: "si_ingress", Setting: "storage_integrity.ingress.enabled"})
				}
				return needs
			}
			if si.Agent {
				needs = append(needs, config.PluginNeed{Plugin: "sistatement", Setting: "storage_integrity.agent.enabled"})
			}
			if si.ReadMode != "" {
				needs = append(needs, config.PluginNeed{Plugin: "si_read_mode", Setting: "storage_integrity.agent.read_mode"})
			}
			return needs
		},
	})
	config.RegisterSection(config.SectionSchema{
		Key:     "lthash",
		Default: func() any { return lthashSection{} },
		PluginNeeds: func(mode config.Mode, section any) []config.PluginNeed {
			if mode == config.ModeServer && section.(lthashSection).Enabled {
				return []config.PluginNeed{{Plugin: "lthash", Setting: "lthash.enabled"}}
			}
			return nil
		},
	})
}

// enableSI sets storage_integrity.enabled.
func enableSI(cfg *config.Config) { cfg.StorageIntegrity.Set(siSection{Enabled: true}) }

// setReadMode sets storage_integrity.agent.read_mode.
func setReadMode(cfg *config.Config, mode string) {
	cfg.StorageIntegrity.Set(siSection{ReadMode: mode})
}
