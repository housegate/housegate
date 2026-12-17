package config

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/housegate/housegate/pkg/log"
)

// DefaultAgentListen is the agent's loopback listener (spec 2026-10-09 §3.6),
// which also keeps clickhouse-client uncompressed by default.
const DefaultAgentListen = "127.0.0.1:9000"

// AgentNetworkPreset is what joining a named network sets.
type AgentNetworkPreset struct {
	// Source is the bootstrap storage RPC (network_state.source). An https
	// source is verified by host name like any Source.
	Source string
	// EndpointTLS is the network's network_state.endpoint_tls: whether the
	// housegate and storage RPC endpoints its indexers advertise speak TLS.
	EndpointTLS bool
	// EndpointVerify and EndpointChainID are the network's
	// network_state.endpoint_verify and endpoint_chain_id: how a TLS dial of
	// an advertised endpoint authenticates the indexer ("signer": by its
	// registered signer, on this chain).
	EndpointVerify  string
	EndpointChainID uint64
}

// AgentQuickstart carries the agent-UX flags and env values of spec
// 2026-10-09 §6.4 (flag over env; empty = not given) and what the binary
// knows about its config file.
type AgentQuickstart struct {
	ConfigFileLoaded bool   // a config file (-config / HOUSEGATE_CONFIG / ./config.json) was read
	ConfigFile       string // the path of that file, for the startup log
	AgentModeSet     bool   // -agent or HOUSEGATE_AGENT was given, either value
	ListenSet        bool   // -listen or HOUSEGATE_LISTEN was given
	Network          string

	// Presets are the networks that -network can name. An agent without a config
	// file and without -network joins DefaultNetwork, or none when that is empty.
	Presets        map[string]AgentNetworkPreset
	DefaultNetwork string
}

// QuickstartExtension is the part of the agent quickstart that a module owns.
type QuickstartExtension interface {
	// Validate checks the values the operator passed. Its error joins those of
	// the core values.
	Validate() error
	// Apply changes cfg, the configuration of an agent, after the core defaults
	// were applied. quick says that no config file was read, so the defaults of
	// the extension apply next to the passed values.
	Apply(cfg *Config, quick bool)
}

// ApplyAgentQuickstart applies the agent defaults. Without a config file an
// agent key implies agent mode (unless -agent was given) and every
// quickstart default applies; with a config file only the values the
// operator passed change it (plan decision P5). Every passed value is
// checked first, so a mistyped one is refused even where nothing applies.
// The extensions are checked and applied in the order in which they are given.
func ApplyAgentQuickstart(cfg *Config, q AgentQuickstart, exts ...QuickstartExtension) error {
	errs := []error{q.validate()}
	for _, ext := range exts {
		errs = append(errs, ext.Validate())
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	if q.ConfigFileLoaded && (cfg.Agent.PrivateKeyHex != "" || cfg.Agent.Mode) {
		// Final review M8: name the file, so a stray ./config.json that
		// silently switched the quickstart off is visible.
		log.Infow("agent quickstart defaults are off because a config file was loaded; only explicitly passed agent flags change it",
			"config_file", q.ConfigFile)
	}
	if !q.ConfigFileLoaded && !q.AgentModeSet && cfg.Agent.PrivateKeyHex != "" {
		cfg.Agent.Mode = true
	}
	if cfg.Mode() != ModeAgent {
		return nil
	}
	quick := !q.ConfigFileLoaded
	name := q.Network
	if name == "" && quick {
		name = q.DefaultNetwork
	}
	if name != "" {
		// -state and a config value win over the preset. A pinned upstream
		// does not: it only fixes where sessions go, while the preset's RPC
		// still supplies the table status lookups and network-id discovery
		// that a storage-integrity agent signs with (the dialer stays pinned,
		// so the preset is never used to choose an upstream).
		preset := q.Presets[name]
		switch {
		case cfg.NetworkState.Source == "":
			cfg.NetworkState.Source = preset.Source
			// An explicitly configured endpoint_tls wins; otherwise the
			// preset says whether the network's endpoints speak TLS.
			if cfg.NetworkState.EndpointTLS == nil {
				tlsOn := preset.EndpointTLS
				cfg.NetworkState.EndpointTLS = &tlsOn
			}
			// Likewise for how those endpoints are verified: the preset
			// fills it only when TLS is on and none of it was configured.
			if cfg.NetworkState.EndpointTLSEnabled() && preset.EndpointVerify != "" &&
				cfg.NetworkState.EndpointVerify == "" && cfg.NetworkState.EndpointChainID == 0 {
				cfg.NetworkState.EndpointVerify = preset.EndpointVerify
				cfg.NetworkState.EndpointChainID = preset.EndpointChainID
			}
		case q.Network != "" && cfg.NetworkState.Source != preset.Source:
			// Final review M7: an explicitly given network that loses is
			// reported rather than dropped silently.
			log.Warnw(fmt.Sprintf("agent: -network %s is ignored because network_state.source is set (config file, -state or env); remove it to join the preset", name),
				"network", name, "network_state.source", cfg.NetworkState.Source)
		}
	}
	if quick && !q.ListenSet {
		cfg.Listen = DefaultAgentListen
	}
	for _, ext := range exts {
		ext.Apply(cfg, quick)
	}
	return nil
}

func (q AgentQuickstart) validate() error {
	if _, ok := q.Presets[q.DefaultNetwork]; !ok && q.DefaultNetwork != "" {
		return fmt.Errorf("the default network %q is not one of the presets", q.DefaultNetwork)
	}
	if q.Network == "" {
		return nil
	}
	if _, ok := q.Presets[q.Network]; ok {
		return nil
	}
	if len(q.Presets) == 0 {
		return fmt.Errorf("unknown -network %q: this program knows no network; set -state instead", q.Network)
	}
	return fmt.Errorf("unknown -network %q (known: %s)", q.Network, strings.Join(slices.Sorted(maps.Keys(q.Presets)), ", "))
}
