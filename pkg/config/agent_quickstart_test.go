package config

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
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

// An agent that gets only a key, in a program without a default network,
// forwards to a housegate server on this machine and validates.
func TestAgentQuickstart_DefaultsToLocalUpstream(t *testing.T) {
	cfg := quickstartBase()
	if err := ApplyAgentQuickstart(cfg, AgentQuickstart{}); err != nil {
		t.Fatal(err)
	}
	if DefaultAgentUpstream != "127.0.0.1:9001" {
		t.Fatalf("DefaultAgentUpstream = %q", DefaultAgentUpstream)
	}
	if cfg.Agent.Upstream != DefaultAgentUpstream || cfg.Listen != DefaultAgentListen || cfg.Mode() != ModeAgent {
		t.Fatalf("upstream %q, listen %q, mode %v", cfg.Agent.Upstream, cfg.Listen, cfg.Mode())
	}
	if cfg.NetworkState.Source != "" || cfg.Agent.UpstreamTLS {
		t.Errorf("the default set more than the upstream: %+v, %+v", cfg.NetworkState, cfg.Agent)
	}
	if err := cfg.Validate(); err != nil {
		t.Errorf("Validate = %v", err)
	}
	// A program with a default network joins it and never falls back.
	joined := quickstartBase()
	if err := applyQuickstart(joined, AgentQuickstart{}); err != nil || joined.Agent.Upstream != "" || joined.NetworkState.Source != "https://boot.example.com" {
		t.Errorf("with a default network: upstream %q, source %q, %v", joined.Agent.Upstream, joined.NetworkState.Source, err)
	}
	// So does a network that was named.
	named := quickstartBase()
	q := AgentQuickstart{Network: "n", Presets: map[string]AgentNetworkPreset{"n": {Source: "https://n.example.com"}}}
	if err := ApplyAgentQuickstart(named, q); err != nil || named.Agent.Upstream != "" {
		t.Errorf("with -network: upstream %q, %v", named.Agent.Upstream, err)
	}
	// A name that no preset has keeps its refusal.
	if err := ApplyAgentQuickstart(quickstartBase(), AgentQuickstart{Network: "n"}); err == nil || !strings.Contains(err.Error(), `unknown -network "n": this program knows no network`) {
		t.Errorf("an unknown network: %v", err)
	}
	// A server is not an agent: nothing is set.
	server := Default()
	if err := ApplyAgentQuickstart(&server, AgentQuickstart{}); err != nil || server.Agent.Upstream != "" {
		t.Errorf("a server: upstream %q, %v", server.Agent.Upstream, err)
	}
}

// The default completes a command line, never a configuration file.
func TestAgentQuickstart_ConfigFileIsStillRefused(t *testing.T) {
	cfg := quickstartBase()
	cfg.Agent.Mode = true
	if err := ApplyAgentQuickstart(cfg, AgentQuickstart{ConfigFileLoaded: true, ConfigFile: "agent.yaml"}); err != nil || cfg.Agent.Upstream != "" {
		t.Fatalf("upstream %q, %v", cfg.Agent.Upstream, err)
	}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "agent.upstream is required") {
		t.Errorf("Validate = %v, want the refusal of an agent without an upstream", err)
	}
}

// A Redis address is a source of discovery, also the top-level default one.
func TestAgentQuickstart_RedisDiscoveryWins(t *testing.T) {
	for name, set := range map[string]func(*Config){
		"redis_default_addr":   func(c *Config) { c.RedisDefaultAddr = "redis.example.com:6379" },
		"network_state.source": func(c *Config) { c.NetworkState.Source = "redis.example.com:6379" },
	} {
		cfg := quickstartBase()
		set(cfg)
		if err := ApplyAgentQuickstart(cfg, AgentQuickstart{}); err != nil || cfg.Agent.Upstream != "" {
			t.Errorf("%s: upstream %q, %v", name, cfg.Agent.Upstream, err)
		}
	}
}

// -agent-upstream-tls belongs to an upstream that the operator named: the
// default is not dialed over TLS, and not in plain text against that wish.
func TestAgentQuickstart_UpstreamTLSWithoutUpstreamIsStillRefused(t *testing.T) {
	cfg := quickstartBase()
	cfg.Agent.UpstreamTLS = true
	if err := ApplyAgentQuickstart(cfg, AgentQuickstart{}); err != nil || cfg.Agent.Upstream != "" {
		t.Fatalf("upstream %q, %v", cfg.Agent.Upstream, err)
	}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "agent.upstream_tls is set without agent.upstream") {
		t.Errorf("Validate = %v", err)
	}
}

// What says where the sessions go is kept as given.
func TestAgentQuickstart_ExplicitSourceWins(t *testing.T) {
	for name, tc := range map[string]struct {
		set                    func(*Config)
		wantUpstream, wantFrom string
	}{
		"-agent-upstream": {func(c *Config) { c.Agent.Upstream = "10.0.0.8:9001" }, "10.0.0.8:9001", ""},
		"-state, an RPC":  {func(c *Config) { c.NetworkState.Source = "https://state.example.com" }, "", "https://state.example.com"},
		"-state, a file":  {func(c *Config) { c.NetworkState.Source = "network.yaml" }, "", "network.yaml"},
		"-state and endpoint flags": {func(c *Config) {
			on := true
			c.NetworkState.Source = "https://s.example.com"
			c.NetworkState.EndpointTLS = &on
		}, "", "https://s.example.com"},
		"an upstream and a CA file": {func(c *Config) {
			c.Agent.Upstream = "h.example.com:9001"
			c.Agent.UpstreamTLS = true
			c.NetworkState.TLSCAFile = "ca.pem"
		}, "h.example.com:9001", ""},
	} {
		cfg := quickstartBase()
		tc.set(cfg)
		if err := ApplyAgentQuickstart(cfg, AgentQuickstart{}); err != nil || cfg.Agent.Upstream != tc.wantUpstream || cfg.NetworkState.Source != tc.wantFrom {
			t.Errorf("%s: upstream %q, source %q, %v", name, cfg.Agent.Upstream, cfg.NetworkState.Source, err)
		}
	}
}

// The agent must not listen where it forwards to: every form of an address
// that takes a connection to 127.0.0.1:9001, as the listener and as the metrics
// listener. Another port, and the same port with a named upstream, are fine.
func TestAgentQuickstart_RefusesListenThatReachesTheFallback(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:9001", "localhost:9001", "[::1]:9001", "0.0.0.0:9001", "[::]:9001", ":9001"} {
		for setting, set := range map[string]func(*Config){
			"-listen":         func(c *Config) { c.Listen = addr },
			"-metrics-listen": func(c *Config) { c.MetricsListen = addr },
		} {
			cfg := quickstartBase()
			set(cfg)
			err := ApplyAgentQuickstart(cfg, AgentQuickstart{ListenSet: setting == "-listen"})
			if err == nil || !strings.HasPrefix(err.Error(), setting+" "+addr+" is where this agent would forward to") || cfg.Agent.Upstream != "" {
				t.Errorf("%s %s: upstream %q, %v", setting, addr, cfg.Agent.Upstream, err)
			}
			named := quickstartBase()
			set(named)
			named.Agent.Upstream = "10.0.0.8:9001"
			if err := ApplyAgentQuickstart(named, AgentQuickstart{ListenSet: setting == "-listen"}); err != nil {
				t.Errorf("%s %s with a named upstream: %v", setting, addr, err)
			}
		}
	}
	for _, addr := range []string{"127.0.0.1:9000", ":9002", "10.0.0.5:9001", "example.com:9001", "not an address"} {
		cfg := quickstartBase()
		cfg.Listen = addr
		if err := ApplyAgentQuickstart(cfg, AgentQuickstart{ListenSet: true}); err != nil || cfg.Agent.Upstream != DefaultAgentUpstream {
			t.Errorf("-listen %s: upstream %q, %v", addr, cfg.Agent.Upstream, err)
		}
	}
}

// How the endpoints of a network are dialed, without a network: refused, not
// answered with this machine in plain text.
func TestAgentQuickstart_EndpointFlagsWithoutSourceAreRefused(t *testing.T) {
	on, off := true, false
	for flag, set := range map[string]func(*Config){
		"-endpoint-tls":       func(c *Config) { c.NetworkState.EndpointTLS = &on },
		"-endpoint-tls=false": func(c *Config) { c.NetworkState.EndpointTLS = &off },
		"-endpoint-verify":    func(c *Config) { c.NetworkState.EndpointVerify = EndpointVerifySigner },
		"-endpoint-chain-id":  func(c *Config) { c.NetworkState.EndpointChainID = 7 },
		"-tls-ca-file":        func(c *Config) { c.NetworkState.TLSCAFile = "ca.pem" },
	} {
		cfg := quickstartBase()
		set(cfg)
		name, _, _ := strings.Cut(flag, "=")
		err := ApplyAgentQuickstart(cfg, AgentQuickstart{})
		if err == nil || !strings.HasPrefix(err.Error(), name+" is set (flag or environment) without a network") || cfg.Agent.Upstream != "" {
			t.Errorf("%s: upstream %q, %v", flag, cfg.Agent.Upstream, err)
		}
	}
	cfg := quickstartBase()
	cfg.NetworkState.EndpointTLS, cfg.NetworkState.EndpointChainID = &on, 7
	if err := ApplyAgentQuickstart(cfg, AgentQuickstart{}); err == nil || !strings.HasPrefix(err.Error(), "-endpoint-tls, -endpoint-chain-id is set") {
		t.Errorf("two of them: %v", err)
	}
}

// The start says once where the agent forwards to and how to change it; an
// agent that was told says nothing of it.
func TestAgentQuickstart_LogsTheLocalDefault(t *testing.T) {
	logs := captureQuickstartLogs(t)
	if err := ApplyAgentQuickstart(quickstartBase(), AgentQuickstart{}); err != nil {
		t.Fatal(err)
	}
	out := logs.String()
	if strings.Count(out, "level=INFO") != 1 || !strings.Contains(out, "forwards to a housegate server on this machine") ||
		!strings.Contains(out, "-agent-upstream") || !strings.Contains(out, "-state") || !strings.Contains(out, "agent.upstream=127.0.0.1:9001") {
		t.Errorf("log = %s", out)
	}
	logs.Reset()
	cfg := quickstartBase()
	cfg.Agent.Upstream = "10.0.0.8:9001"
	if err := ApplyAgentQuickstart(cfg, AgentQuickstart{}); err != nil {
		t.Fatal(err)
	}
	if out := logs.String(); strings.Contains(out, "this machine") {
		t.Errorf("log with a named upstream = %s", out)
	}
}

// A driver agent is an agent: the default applies, and the marker stays.
func TestAgentQuickstart_DriverMode(t *testing.T) {
	cfg := quickstartBase()
	cfg.Agent.Driver = true
	if err := ApplyAgentQuickstart(cfg, AgentQuickstart{}); err != nil || cfg.Agent.Upstream != DefaultAgentUpstream || !cfg.Agent.Driver {
		t.Fatalf("upstream %q, driver %v, %v", cfg.Agent.Upstream, cfg.Agent.Driver, err)
	}
	if err := cfg.Validate(); err != nil {
		t.Errorf("Validate = %v", err)
	}
}

// sourceExtension names a network state source in Apply, as a module may.
type sourceExtension struct{ source, upstream string }

func (sourceExtension) Validate() error { return nil }
func (e sourceExtension) Apply(cfg *Config, _ bool) {
	cfg.NetworkState.Source, cfg.Agent.Upstream = e.source, e.upstream
}

// The default is decided after the extensions: one that names a source or an
// upstream is not answered with this machine.
func TestAgentQuickstart_ExtensionSourceWins(t *testing.T) {
	cfg := quickstartBase()
	if err := ApplyAgentQuickstart(cfg, AgentQuickstart{}, sourceExtension{source: "https://network.example.com"}); err != nil ||
		cfg.Agent.Upstream != "" || cfg.NetworkState.Source != "https://network.example.com" {
		t.Errorf("a source of an extension: upstream %q, source %q, %v", cfg.Agent.Upstream, cfg.NetworkState.Source, err)
	}
	cfg = quickstartBase()
	if err := ApplyAgentQuickstart(cfg, AgentQuickstart{}, sourceExtension{upstream: "10.0.0.8:9001"}); err != nil || cfg.Agent.Upstream != "10.0.0.8:9001" {
		t.Errorf("an upstream of an extension: upstream %q, %v", cfg.Agent.Upstream, err)
	}
	// An extension that names neither leaves the default.
	cfg = quickstartBase()
	if err := ApplyAgentQuickstart(cfg, AgentQuickstart{}, sourceExtension{}); err != nil || cfg.Agent.Upstream != DefaultAgentUpstream {
		t.Errorf("an extension without a source: upstream %q, %v", cfg.Agent.Upstream, err)
	}
}

// net.Listen takes the name of a service for the port and a name for the host.
// Where this machine knows a name for port 9001, or resolves its own name to a
// loopback address, the listener is refused like the numeric form. Other
// loopback addresses reach the upstream too.
func TestReachesLocalUpstream_NamesAndOtherLoopbacks(t *testing.T) {
	for _, addr := range []string{"127.0.0.2:9001", "[::ffff:127.0.0.1]:9001", "[::ffff:0.0.0.0]:9001", "LOCALHOST:9001", "localhost.:9001", "a.localhost:9001", "127.0.0.1:09001", "[::%lo0]:9001", "[::1%lo0]:9001"} {
		if !reachesLocalUpstream(addr) {
			t.Errorf("%s does not count as reaching %s", addr, DefaultAgentUpstream)
		}
	}
	for _, addr := range []string{"localhost:http", "localhost:no-such-service", "no-such-host.invalid:9001", "192.0.2.1:9001", "localhost"} {
		if reachesLocalUpstream(addr) {
			t.Errorf("%s counts as reaching %s", addr, DefaultAgentUpstream)
		}
	}
	// Not every machine has these: assert only where the system resolves them.
	for _, service := range []string{"etlservicemgr", "tor-orport"} {
		if port, err := net.LookupPort("tcp", service); err == nil && port == 9001 && !reachesLocalUpstream("localhost:"+service) {
			t.Errorf("localhost:%s is port 9001 and does not count", service)
		}
	}
	if host, err := os.Hostname(); err == nil {
		ips, _ := net.LookupIP(host)
		loopback := slices.ContainsFunc(ips, func(ip net.IP) bool { return ip.IsLoopback() })
		if got := reachesLocalUpstream(net.JoinHostPort(host, "9001")); got != loopback {
			t.Errorf("%s:9001 = %v, the name resolves to %v", host, got, ips)
		}
	}
}
