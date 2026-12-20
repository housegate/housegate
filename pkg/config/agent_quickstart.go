package config

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/housegate/housegate/pkg/log"
)

// DefaultAgentListen is the agent's loopback listener (spec 2026-10-09 §3.6),
// which also keeps clickhouse-client uncompressed by default.
const DefaultAgentListen = "127.0.0.1:9000"

// DefaultAgentUpstream is where an agent forwards that was given neither a
// network nor an upstream: a housegate server on this machine, on the port a
// server listens on by default.
const DefaultAgentUpstream = "127.0.0.1:9001"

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
	// Last, after the extensions: one of them may name an upstream or a source.
	if quick && name == "" {
		return applyLocalUpstream(cfg)
	}
	return nil
}

// applyLocalUpstream is the last default of an agent without a config file and
// without a network name: with nothing that says where its sessions go, they go
// to DefaultAgentUpstream. Anything that names another place keeps its meaning
// and its refusal: a network state source or a Redis address (discovery), and
// agent.upstream_tls, which belongs to an upstream the operator pinned. A
// configuration file is never completed this way: Config.Validate refuses an
// agent without an upstream as before.
func applyLocalUpstream(cfg *Config) error {
	state := cfg.NetworkState
	if cfg.Agent.Upstream != "" || cfg.Agent.UpstreamTLS || state.Source != "" || cfg.ResolveRedisAddr("") != "" {
		return nil
	}
	// A fixed upstream ignores how discovered endpoints are dialed. Whoever sets
	// one of these means a network, and must not get this machine in plain text.
	var endpoint []string
	if state.EndpointTLS != nil {
		endpoint = append(endpoint, "-endpoint-tls")
	}
	if state.EndpointVerify != "" {
		endpoint = append(endpoint, "-endpoint-verify")
	}
	if state.EndpointChainID != 0 {
		endpoint = append(endpoint, "-endpoint-chain-id")
	}
	if state.TLSCAFile != "" {
		endpoint = append(endpoint, "-tls-ca-file")
	}
	if len(endpoint) > 0 {
		return fmt.Errorf("%s is set (flag or environment) without a network: it says how the endpoints of a network are dialed; give the network with -state, or an upstream with -agent-upstream",
			strings.Join(endpoint, ", "))
	}
	for _, listen := range []struct{ setting, addr string }{{"-listen", cfg.Listen}, {"-metrics-listen", cfg.MetricsListen}} {
		if reachesLocalUpstream(listen.addr) {
			return fmt.Errorf("%s %s is where this agent would forward to: without a network and without -agent-upstream it forwards to a housegate server at %s; listen elsewhere, or name the upstream or the network (-agent-upstream, -state)",
				listen.setting, listen.addr, DefaultAgentUpstream)
		}
	}
	cfg.Agent.Upstream = DefaultAgentUpstream
	log.Infow("agent: no network and no upstream was given, so it forwards to a housegate server on this machine; -agent-upstream names another one, -state with the endpoint flags joins a network",
		"agent.upstream", DefaultAgentUpstream)
	return nil
}

// reachesLocalUpstream reports whether a listener on addr would accept the
// connection that the agent makes to DefaultAgentUpstream: the same port, on
// every address or on a loopback address. The port may be the name of a
// service and the host a name, as net.Listen takes them; a name is looked up,
// for a moment at most, and one that is not found reaches nothing.
func reachesLocalUpstream(addr string) bool {
	_, wantPort, _ := net.SplitHostPort(DefaultAgentUpstream)
	want, _ := net.LookupPort("tcp", wantPort)
	host, portName, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if port, err := net.LookupPort("tcp", portName); err != nil || port != want {
		return false
	}
	// A name may end in a dot, and every name under localhost is this machine.
	name := strings.ToLower(strings.TrimSuffix(host, "."))
	if host == "" || name == "localhost" || strings.HasSuffix(name, ".localhost") {
		return true
	}
	// An address may carry a zone ("::%lo0"), which does not change what it is.
	if ip, err := netip.ParseAddr(host); err == nil {
		ip = ip.WithZone("").Unmap()
		return ip.IsUnspecified() || ip.IsLoopback()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ips, _ := net.DefaultResolver.LookupIPAddr(ctx, host)
	return slices.ContainsFunc(ips, func(a net.IPAddr) bool { return a.IP.IsUnspecified() || a.IP.IsLoopback() })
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
