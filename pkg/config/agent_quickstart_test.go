package config

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/housegate/housegate/pkg/log"
)

func quickstartBase() *Config {
	c := Default()
	c.Agent.PrivateKeyHex = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	return &c
}

// applyQuickstart is ApplyAgentQuickstart in a program that knows one network and
// joins it by default.
func applyQuickstart(cfg *Config, q AgentQuickstart, exts ...QuickstartExtension) error {
	q.DefaultNetwork = "devnet2"
	q.Presets = map[string]AgentNetworkPreset{
		"devnet2": {Source: "https://boot.example.com", EndpointTLS: true, EndpointVerify: EndpointVerifySigner, EndpointChainID: 7892301},
	}
	return ApplyAgentQuickstart(cfg, q, exts...)
}

func TestApplyAgentQuickstart_ExplicitListenWins(t *testing.T) {
	cfg := quickstartBase()
	cfg.Listen = ":19000"
	if err := applyQuickstart(cfg, AgentQuickstart{ListenSet: true}); err != nil || cfg.Listen != ":19000" {
		t.Fatalf("an explicit -listen must win over the agent default: %q %v", cfg.Listen, err)
	}
}

// With a config file, an agent key does not imply agent mode: the file
// decides (plan decision P5).
func TestApplyAgentQuickstart_ConfigFileDecidesTheMode(t *testing.T) {
	cfg := quickstartBase()
	if err := applyQuickstart(cfg, AgentQuickstart{ConfigFileLoaded: true}); err != nil || cfg.Agent.Mode {
		t.Fatalf("a config file without agent.mode must stay in server mode: mode=%v err=%v", cfg.Agent.Mode, err)
	}
}

func TestDefaultAgentStateBase(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	for _, tc := range []struct {
		goos, xdg, home, want string
		ok                    bool
	}{
		{"linux", "/xdg", "/home/u", "/xdg/housegate", true},
		{"linux", "", "/home/u", "/home/u/.local/state/housegate", true},
		{"linux", "relative", "/home/u", "/home/u/.local/state/housegate", true},
		{"darwin", "", "/Users/u", "/Users/u/Library/Application Support/housegate", true},
		{"darwin", "/xdg", "/Users/u", "/Users/u/Library/Application Support/housegate", true},
		{"windows", "", `C:\Users\u`, "", false},
		{"linux", "", "", "", false},
		{"darwin", "", "", "", false},
	} {
		got, ok := DefaultAgentStateBase(tc.goos, env(map[string]string{"XDG_STATE_HOME": tc.xdg}), tc.home)
		if got != tc.want || ok != tc.ok {
			t.Errorf("%s xdg=%q home=%q = %q,%v; want %q,%v", tc.goos, tc.xdg, tc.home, got, ok, tc.want, tc.ok)
		}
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

// An explicitly given -network (or HOUSEGATE_NETWORK) that a configured
// network_state.source or agent.upstream overrides is reported, not silently
// dropped (final review M7).
func TestApplyAgentQuickstart_OverriddenNetworkWarns(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(*Config)
		q      AgentQuickstart
		want   string
	}{
		"config source": {func(c *Config) { c.Agent.Mode = true; c.NetworkState.Source = "http://node:10003" }, AgentQuickstart{ConfigFileLoaded: true, Network: "devnet2"}, "network_state.source"},
		"flag source":   {func(c *Config) { c.Agent.Upstream = "10.0.0.8:9001"; c.NetworkState.Source = "network_state.yaml" }, AgentQuickstart{Network: "devnet2"}, "network_state.source"},
	} {
		t.Run(name, func(t *testing.T) {
			logs := captureQuickstartLogs(t)
			cfg := quickstartBase()
			tc.mutate(cfg)
			if err := applyQuickstart(cfg, tc.q); err != nil {
				t.Fatal(err)
			}
			out := logs.String()
			if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "-network devnet2 is ignored") || !strings.Contains(out, tc.want) {
				t.Fatalf("want a warning that -network lost to %s, got:\n%s", tc.want, out)
			}
		})
	}

	logs := captureQuickstartLogs(t)
	cfg := quickstartBase()
	cfg.Agent.Mode = true
	cfg.NetworkState.Source = "http://node:10003"
	if err := applyQuickstart(cfg, AgentQuickstart{ConfigFileLoaded: true}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), "is ignored") {
		t.Fatalf("no -network given, no warning:\n%s", logs.String())
	}
}

// A loaded config file disables the quickstart; the info log names that file,
// so a stray ./config.json is visible (final review M8).
func TestApplyAgentQuickstart_LogsTheConfigFileThatDisablesIt(t *testing.T) {
	logs := captureQuickstartLogs(t)
	cfg := quickstartBase()
	if err := applyQuickstart(cfg, AgentQuickstart{ConfigFileLoaded: true, ConfigFile: "config.json"}); err != nil {
		t.Fatal(err)
	}
	out := logs.String()
	if !strings.Contains(out, "level=INFO") || !strings.Contains(out, "agent quickstart defaults are off") || !strings.Contains(out, "config_file=config.json") {
		t.Fatalf("want an info line naming config.json, got:\n%s", out)
	}

	logs.Reset()
	if err := applyQuickstart(quickstartBase(), AgentQuickstart{}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), "agent quickstart defaults are off") {
		t.Fatalf("without a config file the quickstart applies:\n%s", logs.String())
	}
}

// The preset's endpoint verification yields to anything configured: an
// explicit endpoint_tls false keeps plaintext (and no signer mode, which
// would not validate), and an explicit endpoint_verify is kept.
func TestApplyAgentQuickstart_PresetEndpointVerifyYields(t *testing.T) {
	off := quickstartBase()
	plain := false
	off.NetworkState.EndpointTLS = &plain
	if err := applyQuickstart(off, AgentQuickstart{}); err != nil {
		t.Fatal(err)
	}
	if off.NetworkState.EndpointTLSEnabled() || off.NetworkState.EndpointVerify != "" || off.NetworkState.EndpointChainID != 0 {
		t.Fatalf("endpoint_tls false must stay plaintext: %+v", off.NetworkState)
	}
	if err := off.Validate(); err != nil {
		t.Fatalf("endpoint_tls false with the preset must validate: %v", err)
	}

	hostname := quickstartBase()
	hostname.NetworkState.EndpointVerify = EndpointVerifyHostname
	if err := applyQuickstart(hostname, AgentQuickstart{}); err != nil {
		t.Fatal(err)
	}
	if hostname.NetworkState.EndpointVerify != EndpointVerifyHostname || hostname.NetworkState.EndpointChainID != 0 || !hostname.NetworkState.EndpointTLSEnabled() {
		t.Fatalf("an explicit endpoint_verify must win: %+v", hostname.NetworkState)
	}
}

func TestApplyAgentQuickstart_NoDefaultNetworkSkipsPreset(t *testing.T) {
	cfg := quickstartBase()
	if err := ApplyAgentQuickstart(cfg, AgentQuickstart{}); err != nil {
		t.Fatal(err)
	}
	if !cfg.Agent.Mode || cfg.Listen != DefaultAgentListen {
		t.Errorf("mode = %v, listen = %q; want the other defaults applied", cfg.Agent.Mode, cfg.Listen)
	}
	if ns := cfg.NetworkState; ns.Source != "" || ns.EndpointTLS != nil || ns.EndpointVerify != "" || ns.EndpointChainID != 0 {
		t.Errorf("network state = %+v, want it untouched", ns)
	}
	if err := ApplyAgentQuickstart(cfg, AgentQuickstart{Network: "devnet2"}); err == nil || !strings.Contains(err.Error(), `unknown -network "devnet2"`) {
		t.Errorf("a network that the program does not know: %v", err)
	}
	before := *cfg
	if err := ApplyAgentQuickstart(cfg, AgentQuickstart{DefaultNetwork: "devnet2"}); err == nil || !strings.Contains(err.Error(), `the default network "devnet2" is not one of the presets`) || !reflect.DeepEqual(*cfg, before) {
		t.Errorf("a default network without a preset: %v, network state %+v", err, cfg.NetworkState)
	}
}

// recordingExtension adds what it sees to calls.
type recordingExtension struct {
	name  string
	err   error
	calls *[]string
}

func (e recordingExtension) Validate() error {
	*e.calls = append(*e.calls, e.name+" validate")
	return e.err
}

func (e recordingExtension) Apply(cfg *Config, quick bool) {
	*e.calls = append(*e.calls, fmt.Sprintf("%s apply quick=%v agent=%v source=%s listen=%s", e.name, quick, cfg.Agent.Mode, cfg.NetworkState.Source, cfg.Listen))
}

// TestApplyAgentQuickstart_ExtensionOrder: every value is checked before anything
// is applied, also for a server, and the extensions see the core defaults.
func TestApplyAgentQuickstart_ExtensionOrder(t *testing.T) {
	var calls []string
	a, b := recordingExtension{name: "a", calls: &calls}, recordingExtension{name: "b", calls: &calls}
	requireCalls := func(want ...string) {
		t.Helper()
		if !slices.Equal(calls, want) {
			t.Errorf("calls = %q, want %q", calls, want)
		}
		calls = nil
	}

	if err := applyQuickstart(quickstartBase(), AgentQuickstart{}, a, b); err != nil {
		t.Fatal(err)
	}
	requireCalls("a validate", "b validate",
		"a apply quick=true agent=true source=https://boot.example.com listen=127.0.0.1:9000",
		"b apply quick=true agent=true source=https://boot.example.com listen=127.0.0.1:9000")

	file := quickstartBase()
	file.Agent.Mode, file.Listen = true, ":1"
	if err := applyQuickstart(file, AgentQuickstart{ConfigFileLoaded: true}, a); err != nil {
		t.Fatal(err)
	}
	requireCalls("a validate", "a apply quick=false agent=true source= listen=:1")

	server := Default()
	if err := applyQuickstart(&server, AgentQuickstart{}, a); err != nil {
		t.Fatal(err)
	}
	requireCalls("a validate")

	a.err, b.err = errors.New("bad a"), errors.New("bad b")
	untouched := quickstartBase()
	if err := applyQuickstart(untouched, AgentQuickstart{Network: "other"}, a, b); err == nil || err.Error() != "unknown -network \"other\" (known: devnet2)\nbad a\nbad b" {
		t.Errorf("err = %v, want all refusals in order", err)
	}
	requireCalls("a validate", "b validate")
	if untouched.Agent.Mode {
		t.Error("a refused quickstart changed the configuration")
	}
}
