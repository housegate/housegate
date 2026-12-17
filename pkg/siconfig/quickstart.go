package siconfig

import (
	"errors"
	"fmt"
	"runtime"

	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/ffifetch"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/rewriter"
)

// DefaultNetwork is the preset an -agent-key-only agent joins (spec
// 2026-10-09 R2).
const DefaultNetwork = "devnet2"

// SentioNetworkPresets maps -network names to their presets.
//
// devnet2 bootstraps from its network-state host behind a public certificate
// and verifies every indexer endpoint by the signer the registry lists
// (chain 7892301, the devnet2 L2). The indexers serve signer-bound TLS on
// their advertised ports and refuse public plaintext.
func SentioNetworkPresets() map[string]config.AgentNetworkPreset {
	return map[string]config.AgentNetworkPreset{
		"devnet2": {
			Source:          "https://devnet2-network.sentio.xyz",
			EndpointTLS:     true,
			EndpointVerify:  config.EndpointVerifySigner,
			EndpointChainID: 7892301,
		},
	}
}

// Quickstart carries the storage-integrity flags and env values of spec
// 2026-10-09 §6.4 (flag over env; empty = not given). It is an extension of
// config.ApplyAgentQuickstart.
type Quickstart struct {
	SI             string
	SIStateDir     string
	SILanes        string
	SIReadMode     string
	SIInlineValues string
	// GOOS and GOARCH name the platform whose native engine "auto" inline
	// values depends on; empty means the running platform.
	GOOS   string
	GOARCH string
}

// Validate refuses a value that its flag does not have.
func (q Quickstart) Validate() error {
	var errs []error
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

// Apply sets the storage-integrity options of the agent cfg. Without a config
// file (quick) signing and inline values default to auto.
func (q Quickstart) Apply(cfg *config.Config, quick bool) {
	section := Of(cfg)
	agent := &section.Agent
	si := q.SI
	if si == "" && quick {
		si = "auto"
	}
	switch si {
	case "off":
		agent.Enabled = false
	case "on":
		agent.Enabled = true
	case "auto":
		// Discovery needs an RPC network state (plan decision P6).
		agent.Enabled = cfg.NetworkState.IsRpcSource()
		if !agent.Enabled {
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
		agent.StateDir = q.SIStateDir
	}
	if q.SILanes != "" {
		agent.Lanes = q.SILanes
	}
	if q.SIReadMode != "" {
		agent.ReadMode = q.SIReadMode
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
		if agent.Enabled && ffifetch.Supported(goos, goarch) {
			agent.InlineValues.Enabled = true
			enableNativeMaterializer(cfg, true)
		}
	case "on":
		agent.InlineValues.Enabled = true
		enableNativeMaterializer(cfg, false)
	case "off":
		agent.InlineValues.Enabled = false
	}
	cfg.StorageIntegrity.Set(section)
}

// enableNativeMaterializer turns on the in-process native materializer at the
// release matching this binary, unless the operator configured one. It is
// marked Implicit: it serves the inline VALUES lane only, so it rewrites only
// the statements that lane claims (final review I3).
func enableNativeMaterializer(cfg *config.Config, optional bool) {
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
