package siconfig

import (
	"bytes"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/log"
)

func quickstartBase() *config.Config {
	c := config.Default()
	c.Agent.PrivateKeyHex = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	return &c
}

// applyQuickstart applies q and si to cfg as cmd/housegate does.
func applyQuickstart(cfg *config.Config, q config.AgentQuickstart, si Quickstart) error {
	q.Presets, q.DefaultNetwork = SentioNetworkPresets(), DefaultNetwork
	return config.ApplyAgentQuickstart(cfg, q, si)
}

func TestApplyAgentQuickstart_KeyOnly(t *testing.T) {
	cfg := quickstartBase()
	if err := applyQuickstart(cfg, config.AgentQuickstart{}, Quickstart{}); err != nil {
		t.Fatal(err)
	}
	if !cfg.Agent.Mode || cfg.NetworkState.Source != "https://devnet2-network.sentio.xyz" || cfg.Listen != "127.0.0.1:9000" {
		t.Fatalf("mode=%v source=%q listen=%q", cfg.Agent.Mode, cfg.NetworkState.Source, cfg.Listen)
	}
	if !cfg.NetworkState.EndpointSignerMode() || cfg.NetworkState.EndpointChainID != 7892301 {
		t.Fatalf("devnet2 verifies indexer endpoints by signer: tls=%v verify=%q chain=%d",
			cfg.NetworkState.EndpointTLSEnabled(), cfg.NetworkState.EndpointVerify, cfg.NetworkState.EndpointChainID)
	}
	if !Of(cfg).Agent.Enabled || Of(cfg).Agent.StateDir != "" || Of(cfg).Agent.NetworkID != "" {
		t.Fatalf("SI agent = %+v; want enabled with a discovered network and the default state dir", Of(cfg).Agent)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("an -agent-key-only config must validate: %v", err)
	}
}

func TestApplyAgentQuickstart_ExplicitAgentFalseWins(t *testing.T) {
	cfg := quickstartBase()
	if err := applyQuickstart(cfg, config.AgentQuickstart{AgentModeSet: true}, Quickstart{}); err != nil || cfg.Agent.Mode {
		t.Fatalf("-agent=false must keep server mode: mode=%v err=%v", cfg.Agent.Mode, err)
	}
	if cfg.Listen != config.Default().Listen || cfg.NetworkState.Source != "" || Of(cfg).Agent.Enabled {
		t.Fatalf("a server-mode config must not receive agent defaults: %+v", cfg)
	}
}

func TestApplyAgentQuickstart_ConfigFileKeepsItsValues(t *testing.T) {
	cfg := quickstartBase()
	cfg.Agent.Mode = true
	cfg.Agent.Upstream = "10.0.0.8:9001"
	cfg.Listen = ":9001"
	if err := applyQuickstart(cfg, config.AgentQuickstart{ConfigFileLoaded: true}, Quickstart{SILanes: "off"}); err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != ":9001" || cfg.NetworkState.Source != "" || Of(cfg).Agent.Enabled {
		t.Fatalf("a config file must not receive quickstart defaults: %+v", cfg)
	}
	if Of(cfg).Agent.Lanes != "off" {
		t.Fatalf("an explicitly set HOUSEGATE_SI_LANES must still apply: %q", Of(cfg).Agent.Lanes)
	}
}

func TestApplyAgentQuickstart_SourceAndUpstreamOverridesWin(t *testing.T) {
	cfg := quickstartBase()
	cfg.NetworkState.Source = "http://node:10003"
	if err := applyQuickstart(cfg, config.AgentQuickstart{}, Quickstart{}); err != nil || cfg.NetworkState.Source != "http://node:10003" {
		t.Fatalf("-state must win over the preset: %q %v", cfg.NetworkState.Source, err)
	}
	pinned := quickstartBase()
	pinned.Agent.Upstream = "10.0.0.8:9001"
	if err := applyQuickstart(pinned, config.AgentQuickstart{}, Quickstart{}); err != nil {
		t.Fatal(err)
	}
	// A pinned upstream fixes routing only: the preset's RPC still supplies
	// table status and network-id discovery, so -si auto signs.
	if pinned.NetworkState.Source != SentioNetworkPresets()["devnet2"].Source || !Of(pinned).Agent.Enabled || pinned.Agent.Upstream != "10.0.0.8:9001" {
		t.Fatalf("a pinned quickstart agent keeps its upstream and derives the preset RPC: source=%q upstream=%q si=%+v",
			pinned.NetworkState.Source, pinned.Agent.Upstream, Of(pinned).Agent)
	}
	if err := pinned.Validate(); err != nil {
		t.Fatalf("a pinned quickstart agent with the preset RPC must validate: %v", err)
	}
	named := quickstartBase()
	named.Agent.Upstream = "10.0.0.8:9001"
	if err := applyQuickstart(named, config.AgentQuickstart{Network: "devnet2"}, Quickstart{}); err != nil || named.NetworkState.Source != SentioNetworkPresets()["devnet2"].Source || !Of(named).Agent.Enabled {
		t.Fatalf("an explicit -network with a pinned upstream also derives the preset: source=%q err=%v", named.NetworkState.Source, err)
	}
}

// -si auto enables the SI plugin only on an RPC network state, where the
// agent can discover the network id (plan decision P6); on enables it on any
// source.
func TestApplyAgentQuickstart_SIAutoNeedsAnRPCSource(t *testing.T) {
	yaml := quickstartBase()
	yaml.NetworkState.Source = "network_state.yaml"
	if err := applyQuickstart(yaml, config.AgentQuickstart{}, Quickstart{}); err != nil || Of(yaml).Agent.Enabled {
		t.Fatalf("-si auto on a YAML source: enabled=%v err=%v", Of(yaml).Agent.Enabled, err)
	}
	on := quickstartBase()
	on.NetworkState.Source = "network_state.yaml"
	if err := applyQuickstart(on, config.AgentQuickstart{}, Quickstart{SI: "on"}); err != nil || !Of(on).Agent.Enabled {
		t.Fatalf("-si on on a YAML source: enabled=%v err=%v", Of(on).Agent.Enabled, err)
	}
	fileAuto := quickstartBase()
	fileAuto.Agent.Mode = true
	fileAuto.NetworkState.Source = "http://node:10003"
	if err := applyQuickstart(fileAuto, config.AgentQuickstart{ConfigFileLoaded: true}, Quickstart{SI: "auto"}); err != nil || !Of(fileAuto).Agent.Enabled {
		t.Fatalf("an explicit -si auto with a config file and an RPC source: enabled=%v err=%v", Of(fileAuto).Agent.Enabled, err)
	}
}

func TestApplyAgentQuickstart_Values(t *testing.T) {
	for name, tc := range map[string]struct {
		q       config.AgentQuickstart
		si      Quickstart
		wantErr string
		check   func(*config.Config) bool
	}{
		"si off": {si: Quickstart{SI: "off"}, check: func(c *config.Config) bool { return !Of(c).Agent.Enabled }},
		"si on":  {si: Quickstart{SI: "on"}, check: func(c *config.Config) bool { return Of(c).Agent.Enabled }},
		"network devnet2": {q: config.AgentQuickstart{Network: "devnet2"}, check: func(c *config.Config) bool {
			return c.NetworkState.Source == SentioNetworkPresets()["devnet2"].Source
		}},
		"state dir":  {si: Quickstart{SIStateDir: "/var/lib/hg"}, check: func(c *config.Config) bool { return Of(c).Agent.StateDir == "/var/lib/hg" }},
		"lanes auto": {si: Quickstart{SILanes: "auto"}, check: func(c *config.Config) bool { return Of(c).Agent.Lanes == "auto" }},
		"read mode":  {si: Quickstart{SIReadMode: "safe"}, check: func(c *config.Config) bool { return Of(c).Agent.ReadMode == "safe" }},
		"read mode latest": {si: Quickstart{SIReadMode: "unsafe_latest"}, check: func(c *config.Config) bool {
			return Of(c).Agent.ReadMode == "unsafe_latest"
		}},
		"inline off":      {si: Quickstart{SIInlineValues: "off"}, check: func(c *config.Config) bool { return !Of(c).Agent.InlineValues.Enabled }},
		"unknown network": {q: config.AgentQuickstart{Network: "mainnet-9"}, wantErr: `unknown -network "mainnet-9"`},
		"bad si":          {si: Quickstart{SI: "yes"}, wantErr: "-si"},
		"bad lanes":       {si: Quickstart{SILanes: "on"}, wantErr: "-si-lanes"},
		"bad read mode":   {si: Quickstart{SIReadMode: "fast"}, wantErr: "-si-read-mode"},
		"bad inline":      {si: Quickstart{SIInlineValues: "maybe"}, wantErr: "-si-inline-values"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := quickstartBase()
			err := applyQuickstart(cfg, tc.q, tc.si)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil || !tc.check(cfg) {
				t.Fatalf("err=%v cfg=%+v", err, Of(cfg).Agent)
			}
		})
	}
}

// An invalid value is refused even where the quickstart applies nothing (a
// server-mode config), so a mistyped flag never passes silently (F20).
func TestApplyAgentQuickstart_ValuesAreCheckedInServerMode(t *testing.T) {
	cfg := config.Default()
	if err := applyQuickstart(&cfg, config.AgentQuickstart{}, Quickstart{SIReadMode: "fast"}); err == nil || !strings.Contains(err.Error(), "-si-read-mode") {
		t.Fatalf("err = %v, want the -si-read-mode refusal", err)
	}
}

func TestApplyAgentQuickstart_InlineValuesAuto(t *testing.T) {
	supported := quickstartBase()
	if err := applyQuickstart(supported, config.AgentQuickstart{}, Quickstart{GOOS: "linux", GOARCH: "amd64"}); err != nil {
		t.Fatal(err)
	}
	m := supported.Materialize
	if !Of(supported).Agent.InlineValues.Enabled || !m.Enabled || m.Engine != "native" || m.NativeLibraryRelease != "v0.25.0" || !m.Optional || !m.Implicit {
		t.Fatalf("inline=%v materialize=%+v; want the optional native default", Of(supported).Agent.InlineValues.Enabled, m)
	}
	if err := supported.Validate(); err != nil {
		t.Fatalf("auto inline values must validate: %v", err)
	}

	unsupported := quickstartBase()
	if err := applyQuickstart(unsupported, config.AgentQuickstart{}, Quickstart{GOOS: "linux", GOARCH: "arm64"}); err != nil {
		t.Fatal(err)
	}
	if Of(unsupported).Agent.InlineValues.Enabled || unsupported.Materialize.Enabled {
		t.Fatal("without a prebuilt engine inline values stay off")
	}

	explicit := quickstartBase()
	explicit.Materialize.Enabled = true
	explicit.Materialize.Engine = "grpc"
	explicit.Materialize.ServiceAddr = "127.0.0.1:50051"
	if err := applyQuickstart(explicit, config.AgentQuickstart{}, Quickstart{GOOS: "linux", GOARCH: "amd64"}); err != nil {
		t.Fatal(err)
	}
	if explicit.Materialize.Engine != "grpc" || explicit.Materialize.Optional || explicit.Materialize.Implicit {
		t.Fatalf("an explicit materializer must be kept and stay fail-fast: %+v", explicit.Materialize)
	}

	forced := quickstartBase()
	if err := applyQuickstart(forced, config.AgentQuickstart{}, Quickstart{GOOS: "linux", GOARCH: "arm64", SIInlineValues: "on"}); err != nil {
		t.Fatal(err)
	}
	if !Of(forced).Agent.InlineValues.Enabled || !forced.Materialize.Enabled || forced.Materialize.Optional || !forced.Materialize.Implicit {
		t.Fatalf("-si-inline-values on must enable a fail-fast materializer: %+v", forced.Materialize)
	}
}

// captureQuickstartLogs swaps the package-default logger for one writing
// text records into the returned buffer, restoring it on cleanup.
func captureQuickstartLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := log.Default()
	log.SetDefault(log.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { log.SetDefault(prev) })
	return &buf
}

// -si auto turns signing on only with an RPC network state. When it resolves
// to off, one warning says so and names the way to sign anyway (final review
// M6): an unsigned INSERT into an Active table is refused by the server as a
// retryable stale-state error the user would otherwise retry forever.
func TestApplyAgentQuickstart_SIAutoOffWarns(t *testing.T) {
	logs := captureQuickstartLogs(t)
	// A pinned agent with an explicit non-RPC source cannot discover.
	pinned := quickstartBase()
	pinned.Agent.Upstream = "10.0.0.8:9001"
	pinned.NetworkState.Source = "network_state.yaml"
	if err := applyQuickstart(pinned, config.AgentQuickstart{}, Quickstart{}); err != nil {
		t.Fatal(err)
	}
	if Of(pinned).Agent.Enabled {
		t.Fatal("-si auto without an RPC network state must stay off")
	}
	out := logs.String()
	if strings.Count(out, "level=WARN") != 1 || !strings.Contains(out, "storage-integrity signing is off") || !strings.Contains(out, "non-RPC network_state.source") ||
		!strings.Contains(out, "-state") || !strings.Contains(out, "-si on") || !strings.Contains(out, "network_id") {
		t.Fatalf("want one warning naming why SI is off and the -state / -si on + network_id remedies, got:\n%s", out)
	}

	// With a config file the preset is not derived unless -network is given;
	// the warning then names -network as the remedy.
	logs.Reset()
	file := quickstartBase()
	file.Agent.Mode = true
	file.Agent.Upstream = "10.0.0.8:9001"
	if err := applyQuickstart(file, config.AgentQuickstart{ConfigFileLoaded: true}, Quickstart{SI: "auto"}); err != nil {
		t.Fatal(err)
	}
	out = logs.String()
	if Of(file).Agent.Enabled || !strings.Contains(out, "no network state source") || !strings.Contains(out, "-network <name>") {
		t.Fatalf("want SI off with a warning naming -network, got enabled=%v:\n%s", Of(file).Agent.Enabled, out)
	}

	logs.Reset()
	rpc := quickstartBase()
	if err := applyQuickstart(rpc, config.AgentQuickstart{}, Quickstart{}); err != nil || !Of(rpc).Agent.Enabled {
		t.Fatalf("an RPC network state enables SI: enabled=%v err=%v", Of(rpc).Agent.Enabled, err)
	}
	off := quickstartBase()
	off.Agent.Upstream = "10.0.0.8:9001"
	off.NetworkState.Source = "network_state.yaml"
	if err := applyQuickstart(off, config.AgentQuickstart{}, Quickstart{SI: "off"}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), "storage-integrity signing is off") {
		t.Fatalf("no warning when SI is on, or off on purpose:\n%s", logs.String())
	}
}

// The devnet2 indexers serve signer-bound TLS on their advertised ports, so
// the preset bootstraps from an https host and verifies every advertised
// endpoint by its registered signer.
func TestDevnet2PresetVerifiesBySigner(t *testing.T) {
	c := quickstartBase()
	if err := applyQuickstart(c, config.AgentQuickstart{}, Quickstart{}); err != nil {
		t.Fatal(err)
	}
	ns := c.NetworkState
	if ns.Source != "https://devnet2-network.sentio.xyz" || !ns.EndpointSignerMode() || ns.EndpointChainID != 7892301 || ns.IndexerRPCScheme() != "https" {
		t.Fatalf("devnet2 preset: %+v", ns)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("the devnet2 preset must validate: %v", err)
	}
}

func TestAgentSIStateDir(t *testing.T) {
	if got := AgentSIStateDir("/b", "devnet2", "0xAB"); got != filepath.Join("/b", "si", "devnet2", "0xab") {
		t.Fatalf("AgentSIStateDir = %q", got)
	}
}
