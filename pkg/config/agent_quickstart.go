package config

import (
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strings"

	"github.com/housegate/housegate/pkg/ffifetch"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/rewriter"
)

// DefaultAgentNetwork is the preset an -agent-key-only agent joins (spec
// 2026-10-09 R2); DefaultAgentListen is the agent's loopback listener, which
// also keeps clickhouse-client uncompressed by default (§3.6).
const (
	DefaultAgentNetwork = "devnet2"
	DefaultAgentListen  = "127.0.0.1:9000"
)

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

// AgentNetworkPresets maps -network names to their presets.
//
// devnet2 bootstraps from its network-state host behind a public certificate
// and verifies every indexer endpoint by the signer the registry lists
// (chain 7892301, the devnet2 L2). The indexers serve signer-bound TLS on
// their advertised ports and stop accepting public plaintext, so the earlier
// preset (plaintext http://64.38.144.158:32003) stops working then.
var AgentNetworkPresets = map[string]AgentNetworkPreset{
	"devnet2": {
		Source:          "https://devnet2-network.sentio.xyz",
		EndpointTLS:     true,
		EndpointVerify:  EndpointVerifySigner,
		EndpointChainID: 7892301,
	},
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
	SI               string
	SIStateDir       string
	SILanes          string
	SIReadMode       string
	SIInlineValues   string
	// GOOS and GOARCH name the platform whose native engine "auto" inline
	// values depends on; empty means the running platform.
	GOOS   string
	GOARCH string
}

// ApplyAgentQuickstart applies the agent defaults. Without a config file an
// agent key implies agent mode (unless -agent was given) and every
// quickstart default applies; with a config file only the values the
// operator passed change it (plan decision P5). Every passed value is
// checked first, so a mistyped one is refused even where nothing applies.
func ApplyAgentQuickstart(cfg *Config, q AgentQuickstart) error {
	if err := q.validate(); err != nil {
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
	if quick || q.Network != "" {
		name := q.Network
		if name == "" {
			name = DefaultAgentNetwork
		}
		// -state and a config value win over the preset. A pinned upstream
		// does not: it only fixes where sessions go, while the preset's RPC
		// still supplies the table status lookups and network-id discovery
		// that -si auto signs with (the dialer stays pinned, so the preset is
		// never used to choose an upstream).
		preset := AgentNetworkPresets[name]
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
	si := q.SI
	if si == "" && quick {
		si = "auto"
	}
	switch si {
	case "off":
		cfg.StorageIntegrity.Agent.Enabled = false
	case "on":
		cfg.StorageIntegrity.Agent.Enabled = true
	case "auto":
		// Discovery needs an RPC network state (plan decision P6).
		cfg.StorageIntegrity.Agent.Enabled = cfg.NetworkState.IsRpcSource()
		if !cfg.StorageIntegrity.Agent.Enabled {
			// Final review M6: say why, once, and name the way out. Unsigned
			// INSERTs into Active tables are refused by the server as stale
			// (retryable 733).
			why := "no network state source"
			remedy := "pass -network <name> or -state <http(s)://rpc-url> to derive an RPC network state (a pinned -agent-upstream keeps routing)"
			if cfg.NetworkState.Source != "" {
				why = "a non-RPC network_state.source"
				remedy = "point -state (network_state.source) at an RPC URL (http(s)://)"
			}
			log.Warnw("agent: storage-integrity signing is off: -si auto needs an RPC network state to look up table status and discover the network id, and this agent has "+why+
				"; INSERTs into storage-integrity tables are sent unsigned and the server refuses them. To sign them, "+remedy+
				", or pass -si on and set storage_integrity.agent.network_id to sign without discovery",
				"network_state_source", cfg.NetworkState.Source, "agent_upstream", cfg.Agent.Upstream)
		}
	}
	if q.SIStateDir != "" {
		cfg.StorageIntegrity.Agent.StateDir = q.SIStateDir
	}
	if q.SILanes != "" {
		cfg.StorageIntegrity.Agent.Lanes = q.SILanes
	}
	if q.SIReadMode != "" {
		cfg.StorageIntegrity.Agent.ReadMode = q.SIReadMode
	}
	inline := q.SIInlineValues
	if inline == "" && quick {
		inline = "auto"
	}
	goos, goarch := q.GOOS, q.GOARCH
	if goos == "" {
		goos = runtime.GOOS
	}
	if goarch == "" {
		goarch = runtime.GOARCH
	}
	switch inline {
	case "auto":
		if cfg.StorageIntegrity.Agent.Enabled && ffifetch.Supported(goos, goarch) {
			cfg.StorageIntegrity.Agent.InlineValues.Enabled = true
			enableNativeMaterializer(cfg, true)
		}
	case "on":
		cfg.StorageIntegrity.Agent.InlineValues.Enabled = true
		enableNativeMaterializer(cfg, false)
	case "off":
		cfg.StorageIntegrity.Agent.InlineValues.Enabled = false
	}
	return nil
}

// enableNativeMaterializer turns on the in-process native materializer at the
// release matching this binary, unless the operator configured one. It is
// marked Implicit: it serves the inline VALUES lane only, so it rewrites only
// the statements that lane claims (final review I3).
func enableNativeMaterializer(cfg *Config, optional bool) {
	if cfg.Materialize.Enabled {
		return
	}
	cfg.Materialize.Enabled = true
	cfg.Materialize.Implicit = true
	cfg.Materialize.Engine = rewriter.EngineNative
	if cfg.Materialize.NativeLibraryPath == "" && cfg.Materialize.NativeLibraryRelease == "" {
		cfg.Materialize.NativeLibraryRelease = ffifetch.DefaultRelease
	}
	cfg.Materialize.Optional = optional
}

func (q AgentQuickstart) validate() error {
	var errs []error
	if q.Network != "" {
		if _, ok := AgentNetworkPresets[q.Network]; !ok {
			names := make([]string, 0, len(AgentNetworkPresets))
			for n := range AgentNetworkPresets {
				names = append(names, n)
			}
			sort.Strings(names)
			errs = append(errs, fmt.Errorf("unknown -network %q (known: %s)", q.Network, strings.Join(names, ", ")))
		}
	}
	switch q.SI {
	case "", "auto", "on", "off":
	default:
		errs = append(errs, fmt.Errorf("-si %q is invalid (want auto, on or off)", q.SI))
	}
	switch q.SILanes {
	case "", "auto", "off":
	default:
		errs = append(errs, fmt.Errorf("-si-lanes %q is invalid (want auto or off)", q.SILanes))
	}
	switch q.SIReadMode {
	case "", "safe", "unsafe_latest":
	default:
		errs = append(errs, fmt.Errorf("-si-read-mode %q is invalid (want safe or unsafe_latest)", q.SIReadMode))
	}
	switch q.SIInlineValues {
	case "", "auto", "on", "off":
	default:
		errs = append(errs, fmt.Errorf("-si-inline-values %q is invalid (want auto, on or off)", q.SIInlineValues))
	}
	return errors.Join(errs...)
}
