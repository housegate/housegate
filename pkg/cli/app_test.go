package cli

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/module"
)

const testKey = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// TestMain runs Main with a core app when a test started this binary for that.
func TestMain(m *testing.M) {
	if args := os.Getenv("CLI_TEST_MAIN_ARGS"); args != "" {
		os.Args = append(os.Args[:1], strings.Split(args, "|")...)
		os.Exit(Main(App{Name: "coretest", Subcommands: []Subcommand{
			{Name: "echo-args", Run: func(program string, args []string) int {
				fmt.Println(program + " got " + strings.Join(args, ","))
				return 7
			}},
			// A name of Main's own verbs: never reached.
			{Name: "secret-keygen", Run: func(string, []string) int { return 9 }},
		}}))
	}
	setEnv(nil) // the housegate configuration of this machine is not part of a test
	os.Exit(m.Run())
}

// recorder is an extension that keeps the configuration of the program.
type recorder struct {
	color, note string // flags

	refuse  error // what ValidateStandalone returns
	noQuick bool

	cfg      *config.Config
	explicit map[string]bool
	calls    []string
}

var errRecorded = errors.New("the configuration is recorded")

func (r *recorder) RegisterFlags(fs *flag.FlagSet) {
	fs.StringVar(&r.color, "color", "", "a color")
	fs.StringVar(&r.note, "note", "", "a note")
}
func (r *recorder) Quickstart(explicit map[string]bool) config.QuickstartExtension {
	r.calls = append(r.calls, "Quickstart")
	r.explicit = explicit
	if !explicit["note"] {
		r.note = os.Getenv("TEST_NOTE")
	}
	if r.noQuick {
		return nil
	}
	return recordedQuickstart{r}
}
func (r *recorder) ValidateStandalone(cfg *config.Config) error {
	r.calls = append(r.calls, "ValidateStandalone")
	r.cfg = cfg
	return r.refuse
}

type recordedQuickstart struct{ r *recorder }

func (q recordedQuickstart) Validate() error {
	q.r.calls = append(q.r.calls, "Validate")
	if q.r.color == "bad" {
		return errors.New("bad color")
	}
	return nil
}
func (q recordedQuickstart) Apply(cfg *config.Config, quick bool) {
	q.r.calls = append(q.r.calls, fmt.Sprintf("Apply quick=%v", quick))
	cfg.MetricsListen = q.r.color
}

// setEnv makes env the part of the environment that a test is about.
func setEnv(env map[string]string) {
	for _, entry := range os.Environ() {
		if name, _, _ := strings.Cut(entry, "="); strings.HasPrefix(name, "HOUSEGATE_") || name == "TEST_NOTE" {
			os.Unsetenv(name)
		}
	}
	for name, value := range env {
		os.Setenv(name, value)
	}
}

// runApp is Run for an app that is expected to end itself. A proxy that starts
// instead ends after a while, with the error of the deadline.
func runApp(app App, args []string, env map[string]string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	setEnv(env)
	defer setEnv(nil)
	return Run(ctx, app, args)
}

// record runs app with r as its last extension, which ends it, and returns the
// configuration.
func record(t *testing.T, app App, r *recorder, args []string, env map[string]string) *config.Config {
	t.Helper()
	r.refuse = errRecorded
	app.Extensions = append(app.Extensions, r)
	if err := runApp(app, args, env); !errors.Is(err, errRecorded) {
		t.Fatalf("Run(%q) = %v, want the refusal of the recorder", args, err)
	}
	return r.cfg
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// captureLogs collects the log until the test ends, and restores the level.
func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	logger, level := log.Default(), log.GetLevel()
	log.SetDefault(log.New(newConsoleHandler(buf, log.DefaultLevelVar(), false)))
	t.Cleanup(func() { log.SetDefault(logger); log.SetLevel(level) })
	return buf
}

// captureOutput returns what f writes to *file, which is os.Stdout or os.Stderr.
func captureOutput(t *testing.T, file **os.File, f func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := *file
	*file = w
	done := make(chan string)
	go func() { out, _ := io.ReadAll(r); done <- string(out) }()
	func() { defer func() { *file = old; w.Close() }(); f() }()
	return <-done
}

// A flag of the storage-integrity module is refused with the place where the
// module is, in every form the flag package reads, and with the usage text. A
// flag that no program has stays what the flag package says about it, and the
// value of another flag is not taken for a flag.
func TestRun_CoreAppRejectsSIFlag(t *testing.T) {
	const pointer = " is a flag of the storage-integrity module, which this binary does not include: it needs the Sentio distribution sentio-housegate (github.com/sentioxyz/sentio-network)"
	for _, name := range []string{"si", "si-state-dir", "si-lanes", "si-read-mode", "si-inline-values"} {
		for _, args := range [][]string{{"-" + name, "on"}, {"--" + name + "=on"}, {"-agent", "-log-level", "info", "-" + name}} {
			var err error
			out := captureOutput(t, &os.Stderr, func() { err = runApp(App{Name: "coretest"}, args, nil) })
			var usage usageError
			if err == nil || err.Error() != "-"+name+pointer || !errors.As(err, &usage) || exitCode(err) != 2 {
				t.Errorf("%v: Run = %v", args, err)
			}
			if !strings.HasPrefix(out, "-"+name+pointer+"\nUsage of coretest:\n  -agent\n") {
				t.Errorf("%v: stderr = %s", args, out)
			}
		}
	}
	var err error
	out := captureOutput(t, &os.Stderr, func() { err = runApp(App{Name: "coretest"}, []string{"-sign", "on"}, nil) })
	if err == nil || err.Error() != "flag provided but not defined: -sign" || !strings.HasPrefix(out, "flag provided but not defined: -sign\nUsage of coretest:\n  -agent\n") {
		t.Errorf("Run = %v, stderr = %s", err, out)
	}
	// "-si" as the value of -agent-upstream, and after the end of the flags.
	for _, args := range [][]string{{"-agent-upstream", "-si", "-version"}, {"-version", "--", "-si"}, {"-version", "rest", "-si"}} {
		if out := captureOutput(t, &os.Stdout, func() { err = runApp(App{Name: "coretest"}, args, nil) }); err != nil || out == "" {
			t.Errorf("%v: Run = %v, stdout %q", args, err, out)
		}
	}
	// A program that has the flag is not refused for it.
	record(t, App{Extensions: []Extension{siFlag{}}}, &recorder{}, []string{"-agent-key", testKey, "-agent-upstream", "127.0.0.1:1", "-listen", "127.0.0.1:0", "-si", "on"}, nil)
}

func TestRun_CoreAppRefusesStorageIntegrityConfig(t *testing.T) {
	for _, section := range []string{"storage_integrity", "lthash"} {
		path := writeFile(t, "config.json", `{"upstream": "127.0.0.1:1", "network_state": {"source": "n.yaml"}, "`+section+`": {}}`)
		err := runApp(App{}, []string{"-config", path}, nil)
		want := section + " is configured, but this binary does not include the storage-integrity module: it needs the Sentio distribution sentio-housegate (github.com/sentioxyz/sentio-network)"
		if err == nil || !strings.HasPrefix(err.Error(), "config validation failed: ") || !strings.Contains(err.Error(), want) {
			t.Errorf("Run = %v, want %q", err, want)
		}
	}
}

func TestRun_CoreAppHasNoNetworkPreset(t *testing.T) {
	err := runApp(App{}, []string{"-network", "devnet2"}, nil)
	if err == nil || !strings.Contains(err.Error(), `unknown -network "devnet2"`) {
		t.Errorf("Run = %v", err)
	}
}

// An agent of a program without a default network that gets only a key forwards
// to a housegate server on this machine. What names another place wins, and what
// only a network can mean is refused.
func TestRun_AgentWithoutNetworkForwardsToThisMachine(t *testing.T) {
	captureLogs(t)
	cfg := record(t, App{}, &recorder{}, []string{"-agent-key", testKey}, nil)
	if cfg.Agent.Upstream != "127.0.0.1:9001" || cfg.Listen != "127.0.0.1:9000" || cfg.Mode() != config.ModeAgent || cfg.NetworkState.Source != "" {
		t.Errorf("upstream %q, listen %q, mode %v, source %q", cfg.Agent.Upstream, cfg.Listen, cfg.Mode(), cfg.NetworkState.Source)
	}
	cfg = record(t, App{}, &recorder{}, nil, map[string]string{"HOUSEGATE_AGENT_KEY": testKey, "HOUSEGATE_AGENT_DRIVER": "true"})
	if cfg.Agent.Upstream != "127.0.0.1:9001" {
		t.Errorf("with the key in the environment: upstream %q", cfg.Agent.Upstream)
	}
	for name, tc := range map[string]struct {
		args         []string
		env          map[string]string
		wantUpstream string
	}{
		"-agent-upstream":                {[]string{"-agent-upstream", "10.0.0.8:9001"}, nil, "10.0.0.8:9001"},
		"HOUSEGATE_AGENT_UPSTREAM":       {nil, map[string]string{"HOUSEGATE_AGENT_UPSTREAM": "10.0.0.9:9001"}, "10.0.0.9:9001"},
		"-state":                         {[]string{"-state", "https://state.example.com", "-endpoint-tls"}, nil, ""},
		"HOUSEGATE_NETWORK_STATE_SOURCE": {nil, map[string]string{"HOUSEGATE_NETWORK_STATE_SOURCE": "https://state.example.com"}, ""},
		"HOUSEGATE_REDIS_ADDR":           {nil, map[string]string{"HOUSEGATE_REDIS_ADDR": "redis.example.com:6379"}, ""},
	} {
		cfg := record(t, App{}, &recorder{}, append([]string{"-agent-key", testKey}, tc.args...), tc.env)
		if cfg.Agent.Upstream != tc.wantUpstream {
			t.Errorf("%s: upstream %q, want %q", name, cfg.Agent.Upstream, tc.wantUpstream)
		}
	}
	for name, tc := range map[string]struct {
		args []string
		env  map[string]string
		want string
	}{
		"-listen :9001":             {[]string{"-listen", ":9001"}, nil, "agent options: -listen :9001 is where this agent would forward to"},
		"HOUSEGATE_LISTEN":          {nil, map[string]string{"HOUSEGATE_LISTEN": "localhost:9001"}, "agent options: -listen localhost:9001 is where this agent would forward to"},
		"-metrics-listen":           {[]string{"-metrics-listen", "0.0.0.0:9001"}, nil, "agent options: -metrics-listen 0.0.0.0:9001 is where this agent would forward to"},
		"-endpoint-tls":             {[]string{"-endpoint-tls"}, nil, "agent options: -endpoint-tls is set (flag or environment) without a network"},
		"-endpoint-verify":          {[]string{"-endpoint-verify", "signer", "-endpoint-chain-id", "7"}, nil, "agent options: -endpoint-verify, -endpoint-chain-id is set (flag or environment) without a network"},
		"-tls-ca-file":              {[]string{"-tls-ca-file", "ca.pem"}, nil, "agent options: -tls-ca-file is set (flag or environment) without a network"},
		"the variable of -endpoint": {nil, map[string]string{"HOUSEGATE_NETWORK_STATE_ENDPOINT_TLS": "true"}, "agent options: -endpoint-tls is set (flag or environment) without a network"},
		"-agent-upstream-tls":       {[]string{"-agent-upstream-tls"}, nil, "agent.upstream_tls is set without agent.upstream"},
		"-network":                  {[]string{"-network", "devnet2"}, nil, `unknown -network "devnet2": this program knows no network`},
	} {
		err := runApp(App{}, append([]string{"-agent-key", testKey}, tc.args...), tc.env)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Run = %v, want %q", name, err, tc.want)
		}
	}
	// A configuration file is not completed.
	path := writeFile(t, "agent.json", `{"agent": {"mode": true, "private_key_hex": "`+testKey+`"}}`)
	if err := runApp(App{}, []string{"-config", path}, nil); err == nil || !strings.Contains(err.Error(), "agent.upstream is required") {
		t.Errorf("with a config file: Run = %v, want the refusal of an agent without an upstream", err)
	}
}

// The help of -agent-upstream names the default only where there is one: a
// program with a default network keeps the text it had.
func TestRun_AgentUpstreamHelp(t *testing.T) {
	network := App{Name: "x", DefaultNetwork: "one", Presets: map[string]config.AgentNetworkPreset{"one": {Source: "https://one.example.com"}}}
	for want, app := range map[string]App{
		"server-side proxy address, e.g. 10.0.0.8:9001 (default 127.0.0.1:9001 for an agent without a config file, -network and -state)": {Name: "x"},
		"server-side proxy address, e.g. 10.0.0.8:9001 (required in agent mode)":                                                         network,
	} {
		out := captureOutput(t, &os.Stderr, func() { _ = runApp(app, []string{"-h"}, nil) })
		if !strings.Contains(out, "  -agent-upstream string\n    \t"+want+"\n") {
			t.Errorf("the usage text lacks %q:\n%s", want, out)
		}
	}
}

func TestRun_NetworkPresets(t *testing.T) {
	app := App{Name: "x", DefaultNetwork: "one", Presets: map[string]config.AgentNetworkPreset{
		"one": {Source: "http://one"}, "two": {Source: "http://two"},
	}}
	for _, tc := range []struct {
		args []string
		env  map[string]string
		want string
	}{
		{nil, nil, "http://one"},
		{nil, map[string]string{"HOUSEGATE_NETWORK": "two"}, "http://two"},
		{[]string{"-network", "one"}, map[string]string{"HOUSEGATE_NETWORK": "two"}, "http://one"},
		{[]string{"-state", "http://mine"}, nil, "http://mine"},
		{[]string{"-state", "http://mine"}, map[string]string{"HOUSEGATE_NETWORK_STATE_SOURCE": "http://env"}, "http://mine"},
	} {
		cfg := record(t, app, &recorder{noQuick: true}, append([]string{"-agent-key", testKey}, tc.args...), tc.env)
		if cfg.NetworkState.Source != tc.want || cfg.Listen != config.DefaultAgentListen {
			t.Errorf("%q %v: source %q, listen %q, want source %q", tc.args, tc.env, cfg.NetworkState.Source, cfg.Listen, tc.want)
		}
	}

	for _, tc := range []struct {
		app  App
		want string
	}{
		{app, `agent network preset (default "one" without a config file; also HOUSEGATE_NETWORK)`},
		{App{}, "agent network preset (also HOUSEGATE_NETWORK)"},
	} {
		var err error
		out := captureOutput(t, &os.Stderr, func() { err = runApp(tc.app, []string{"-h"}, nil) })
		if !errors.Is(err, flag.ErrHelp) || !strings.Contains(out, "\t"+tc.want+"\n") {
			t.Errorf("-h = %v, want %q in:\n%s", err, tc.want, out)
		}
	}
}

func TestRun_ExtensionFlagsReachQuickstart(t *testing.T) {
	agent := []string{"-agent-key", testKey, "-state", "http://mine"}
	env := map[string]string{"TEST_NOTE": "from env"}

	r := &recorder{}
	cfg := record(t, App{Extensions: []Extension{otherFlag{}}}, r, append(agent, "-color", "red", "-other"), env)
	if cfg.MetricsListen != "red" || r.note != "from env" {
		t.Errorf("metrics_listen %q, note %q", cfg.MetricsListen, r.note)
	}
	if want := (map[string]bool{"agent-key": true, "state": true, "color": true, "other": true}); !reflect.DeepEqual(r.explicit, want) {
		t.Errorf("explicit = %v, want %v", r.explicit, want)
	}
	if want := []string{"Quickstart", "Validate", "Apply quick=true", "ValidateStandalone"}; !slices.Equal(r.calls, want) {
		t.Errorf("calls = %q, want %q", r.calls, want)
	}

	// An empty flag can win over the variable.
	r = &recorder{}
	record(t, App{}, r, append(agent, "-note", ""), env)
	if r.note != "" {
		t.Errorf("note %q, want none", r.note)
	}

	err := runApp(App{Extensions: []Extension{&recorder{}}}, append(agent, "-color", "bad"), nil)
	if err == nil || err.Error() != "agent options: bad color" {
		t.Errorf("Run = %v", err)
	}
	// The first refusal counts. One that wraps flag.ErrHelp is a refusal too.
	refusal := fmt.Errorf("only as a library: %w", flag.ErrHelp)
	err = runApp(App{Extensions: []Extension{otherFlag{}, &recorder{refuse: refusal}, secondRefusal{}}}, agent, nil)
	if err == nil || err.Error() != "standalone config validation failed: only as a library: flag: help requested" || exitCode(err) != 1 {
		t.Errorf("Run = %v", err)
	}
}

// secondRefusal refuses every configuration and has no flag.
type secondRefusal struct{ otherFlag }

func (secondRefusal) RegisterFlags(*flag.FlagSet)             {}
func (secondRefusal) ValidateStandalone(*config.Config) error { return errors.New("second") }

// otherFlag is an extension with one flag and nothing else.
type otherFlag struct{}

func (otherFlag) RegisterFlags(fs *flag.FlagSet) { fs.Bool("other", false, "") }
func (otherFlag) Quickstart(map[string]bool) config.QuickstartExtension {
	return nil
}
func (otherFlag) ValidateStandalone(*config.Config) error { return nil }

func TestRun_ModulesReachTheProxy(t *testing.T) {
	app := App{Modules: []housegate.Module{refusingModule{}}}
	err := runApp(app, []string{"-agent-key", testKey, "-agent-upstream", "127.0.0.1:1"}, nil)
	if err == nil || err.Error() != "init housegate: no agent on 127.0.0.1:9000" {
		t.Errorf("Run = %v, want the refusal of the module", err)
	}
}

// refusingModule starts no proxy.
type refusingModule struct{}

func (refusingModule) Name() string { return "refusing" }
func (refusingModule) BeginServer(env module.ServerEnv) (module.ServerModule, error) {
	return nil, errors.New("no server on " + env.Config.Listen)
}
func (refusingModule) BeginAgent(env module.AgentEnv) (module.AgentModule, error) {
	return nil, errors.New("no agent on " + env.Config.Listen)
}

func TestRun_VersionUsesAppVersion(t *testing.T) {
	for _, tc := range []struct {
		version func() string
		want    string
	}{
		{func() string { return "mine 1.2 (housegate 3.4)" }, "mine 1.2 (housegate 3.4)\n"},
		{nil, "housegate (devel)"},
	} {
		var err error
		out := captureOutput(t, &os.Stdout, func() {
			err = runApp(App{Version: tc.version}, []string{"-version", "-config", "missing.json"}, nil)
		})
		if err != nil || !strings.HasPrefix(out, tc.want) {
			t.Errorf("-version = %v, %q, want %q", err, out, tc.want)
		}
	}
}

// Each flag of core sets its value over the one of the config file.
func TestRun_FlagsWinOverTheConfigFile(t *testing.T) {
	captureLogs(t)
	path := writeFile(t, "config.yaml", `
listen: ":1"
metrics_listen: ":2"
dial_timeout: 1s
idle_timeout: 2s
log_level: error
logging: {queries: true}
agent: {mode: false, upstream: "file:1", upstream_tls: false, private_key_hex: "`+strings.Repeat("b", 64)+`", owner: "0x1111111111111111111111111111111111111111", driver: false}
network_state: {source: "http://file", endpoint_tls: false, endpoint_verify: "", endpoint_chain_id: 0, tls_ca_file: "file.pem"}
`)
	owner := "0x2222222222222222222222222222222222222222"
	cfg := record(t, App{}, &recorder{noQuick: true}, []string{
		"-config", path, "-agent", "-agent-upstream", "flag:1", "-agent-upstream-tls", "-agent-key", testKey, "-agent-owner", owner, "-agent-driver",
		"-state", "http://flag", "-endpoint-tls", "-endpoint-verify", "signer", "-endpoint-chain-id", "7", "-tls-ca-file", "flag.pem",
		"-listen", ":11", "-metrics-listen", ":12", "-dial-timeout", "11s", "-idle-timeout", "12s", "-log-queries=false", "-log-level", "warn",
	}, map[string]string{"HOUSEGATE_LOG_LEVEL": "debug"})

	a, n := cfg.Agent, cfg.NetworkState
	if !a.Mode || a.Upstream != "flag:1" || !a.UpstreamTLS || a.PrivateKeyHex != testKey || a.Owner != owner || !a.Driver {
		t.Errorf("agent = %+v", a)
	}
	if n.Source != "http://flag" || !n.EndpointTLSEnabled() || n.EndpointVerify != "signer" || n.EndpointChainID != 7 || n.TLSCAFile != "flag.pem" {
		t.Errorf("network_state = %+v", n)
	}
	if cfg.Listen != ":11" || cfg.MetricsListen != ":12" || cfg.DialTimeout.Duration != 11*time.Second || cfg.IdleTimeout.Duration != 12*time.Second || cfg.Logging.Queries {
		t.Errorf("cfg = %+v", cfg)
	}
	if log.GetLevel() != slog.LevelWarn {
		t.Errorf("level = %v, want warn", log.GetLevel())
	}
}

func TestRun_Environment(t *testing.T) {
	captureLogs(t)
	withLevel := writeFile(t, "config.json", `{"listen": ":1", "network_state": {"source": "n.yaml"}, "log_level": "error"}`)
	without := writeFile(t, "config.json", `{"listen": ":2", "network_state": {"source": "n.yaml"}}`)

	// The file wins over HOUSEGATE_LOG_LEVEL, which wins over the default.
	cfg := record(t, App{}, &recorder{}, nil, map[string]string{"HOUSEGATE_CONFIG": withLevel, "HOUSEGATE_LOG_LEVEL": "warn"})
	if cfg.Listen != ":1" || log.GetLevel() != slog.LevelError {
		t.Errorf("listen %q, level %v", cfg.Listen, log.GetLevel())
	}
	cfg = record(t, App{}, &recorder{}, []string{"-config", without}, map[string]string{"HOUSEGATE_CONFIG": withLevel, "HOUSEGATE_LOG_LEVEL": "warn"})
	if cfg.Listen != ":2" || log.GetLevel() != slog.LevelWarn {
		t.Errorf("listen %q, level %v", cfg.Listen, log.GetLevel())
	}
}

// ./config.json counts as a config file: the quickstart defaults do not apply.
func TestRun_ConfigInTheWorkingDirectory(t *testing.T) {
	logs := captureLogs(t)
	t.Chdir(filepath.Dir(writeFile(t, "config.json", `{"listen": ":1", "agent": {"mode": true, "upstream": "x:1", "private_key_hex": "`+testKey+`"}}`)))
	r := &recorder{}
	if cfg := record(t, App{}, r, nil, nil); cfg.Listen != ":1" {
		t.Errorf("listen = %q", cfg.Listen)
	}
	if !slices.Contains(r.calls, "Apply quick=false") {
		t.Errorf("calls = %q", r.calls)
	}
	if !strings.Contains(logs.String(), `{"config_file":"config.json"}`) {
		t.Errorf("log = %s", logs)
	}
}

func TestRun_InvalidInput(t *testing.T) {
	captureLogs(t)
	valid := writeFile(t, "config.json", `{"network_state": {"source": "n.yaml"}}`)
	noDir := filepath.Join(t.TempDir(), "missing", "x.log")
	for _, tc := range []struct {
		args []string
		env  map[string]string
		want string
	}{
		{[]string{"-config", "missing.json"}, nil, "resolve config file: "},
		{[]string{"-config", writeFile(t, "broken.json", "{")}, nil, "load config file: "},
		{[]string{"-config", valid, "-dial-timeout", "x"}, nil, "invalid -dial-timeout: "},
		{[]string{"-config", valid, "-idle-timeout", "x"}, nil, "invalid -idle-timeout: "},
		{[]string{"-config", valid, "-log-level", "x"}, nil, "config validation failed: "},
		{[]string{"-config", valid}, map[string]string{"HOUSEGATE_LOG_FILE": noDir}, fmt.Sprintf("open log file %q: ", noDir)},
		{[]string{"-config", writeFile(t, "l.json", `{"network_state": {"source": "n.yaml"}, "log_file": "`+noDir+`"}`)}, nil, fmt.Sprintf("open log file %q: ", noDir)},
		{[]string{"-config", valid, "-listen", "127.0.0.1:0"}, nil, "init housegate: "}, // n.yaml does not exist
	} {
		err := runApp(App{}, tc.args, tc.env)
		var f *failure
		if err == nil || !strings.HasPrefix(err.Error(), tc.want) || !errors.As(err, &f) {
			t.Errorf("%q: Run = %v, want %q", tc.args, err, tc.want)
		}
	}
}

// HOUSEGATE_LOG_FILE wins over the config file's log_file and also gets the
// lines written before the file is read.
func TestRun_LogFile(t *testing.T) {
	captureLogs(t)
	dir := t.TempDir()
	fromFile, fromEnv := filepath.Join(dir, "file.log"), filepath.Join(dir, "env.log")
	path := writeFile(t, "config.json", `{"network_state": {"source": "n.yaml"}, "log_file": "`+fromFile+`"}`)

	run := func(env map[string]string) {
		t.Helper()
		// n.yaml does not exist, so the proxy does not start.
		if err := runApp(App{}, []string{"-config", path}, env); err == nil || !strings.HasPrefix(err.Error(), "init housegate: ") {
			t.Fatalf("Run = %v", err)
		}
	}

	run(map[string]string{"HOUSEGATE_LOG_FILE": fromEnv})
	got, err := os.ReadFile(fromEnv)
	if err != nil || !strings.Contains(string(got), "\tconfig loaded\t") || !strings.Contains(string(got), "\tinfo\tcli/app.go:") {
		t.Errorf("env.log = %v, %s", err, got)
	}
	if _, err := os.Stat(fromFile); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("file.log = %v, want none", err)
	}

	run(nil)
	got, err = os.ReadFile(fromFile)
	if err != nil || strings.Contains(string(got), "config loaded") || !strings.Contains(string(got), "housegate starting") {
		t.Errorf("file.log = %v, %s", err, got)
	}
}

func TestRun_ServesUntilTheContextEnds(t *testing.T) {
	logs := captureLogs(t)
	state := writeFile(t, "network.yaml", "indexer_infos: {}\n")
	metrics := freeAddress(t)
	args := []string{"-state", state, "-listen", "127.0.0.1:0", "-metrics-listen", metrics}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, App{}, args) }()
	waitFor(t, "the proxy to listen", func() bool { return strings.Contains(logs.String(), "housegate listening") })
	waitFor(t, "the metrics server", func() bool { return canDial(metrics) })
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run = %v after the context ended", err)
		}
		if canDial(metrics) {
			t.Error("the metrics server outlives Run")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Run did not return after the context ended")
	}

	// A proxy that fails ends its metrics server.
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	for range 50 { // a server that outlives Run does so for a moment only
		err = Run(t.Context(), App{}, []string{"-state", state, "-listen", taken.Addr().String(), "-metrics-listen", metrics})
		if err == nil || !strings.HasPrefix(err.Error(), "housegate stopped: listen ") {
			t.Fatalf("Run = %v, want the address in use", err)
		}
		ln, err := net.Listen("tcp", metrics)
		if err != nil {
			t.Fatalf("the metrics server outlives a Run that failed: %v", err)
		}
		ln.Close()
	}
}

// A program without the -si flags does not drop what their variables ask for.
func TestRun_RefusesStorageIntegrityVariables(t *testing.T) {
	captureLogs(t)
	args := []string{"-agent-key", testKey, "-agent-upstream", "127.0.0.1:1", "-listen", "127.0.0.1:0"}
	for _, name := range []string{"HOUSEGATE_SI", "HOUSEGATE_SI_STATE_DIR", "HOUSEGATE_SI_LANES", "HOUSEGATE_SI_READ_MODE", "HOUSEGATE_SI_INLINE_VALUES", "HOUSEGATE_SI_LATER"} {
		err := runApp(App{}, args, map[string]string{name: "safe"})
		if err == nil || err.Error() != "agent options: "+name+" is set, but this binary does not include the storage-integrity module: it needs the Sentio distribution sentio-housegate (github.com/sentioxyz/sentio-network)" {
			t.Errorf("%s: Run = %v", name, err)
		}
		record(t, App{Extensions: []Extension{siFlag{}}}, &recorder{}, args, map[string]string{name: "safe"})
	}
	record(t, App{}, &recorder{}, args, map[string]string{"HOUSEGATE_SI": "", "HOUSEGATE_SIDE": "x"})
}

// siFlag is an extension that has the -si flag.
type siFlag struct{ otherFlag }

func (siFlag) RegisterFlags(fs *flag.FlagSet) { fs.Bool("si", false, "") }

// Main reports every outcome with the exit code, the streams and the log line
// that operators and scripts rely on.
func TestMain_ExitCodes(t *testing.T) {
	state := writeFile(t, "network.yaml", "indexer_infos: {}\n")
	for _, tc := range []struct {
		args           []string
		signal         os.Signal
		exit           int
		stdout, stderr string // a part of each; an empty stdout means no output
	}{
		{args: []string{"-h"}, stderr: "Usage of " + os.Args[0] + ":\n  -agent\n"},
		{args: []string{"-version"}, stdout: "housegate (devel)"},
		{args: []string{"-version", "ignored", "arguments"}, stdout: "housegate (devel)"},
		{args: []string{"-nosuch"}, exit: 2, stderr: "flag provided but not defined: -nosuch\nUsage of " + os.Args[0] + ":\n"},
		{args: []string{"-agent=x"}, exit: 2, stderr: `invalid boolean value "x" for -agent: parse error` + "\nUsage of "},
		{args: []string{"-config", "missing.json"}, exit: 1, stderr: "\tresolve config file\t" + `{"error":"`},
		{args: []string{"-config", "missing.json", "-log-level", "error"}, exit: 1, stderr: "\x1b[31;1mfatal\x1b[0m\tcli/app.go:"},
		{args: []string{"secret-keygen"}, stdout: "AGE-SECRET-KEY-", stderr: "age1"},
		{args: []string{"secret-keygen", "-o", "key"}, stderr: "age1"},
		{args: []string{"secret-encrypt", "missing.json", "x"}, exit: 1, stderr: "read missing.json: "},
		{args: []string{"secret-encrypt"}, exit: 2, stderr: "usage: coretest secret-encrypt "},
		{args: []string{"secret-decrypt"}, exit: 2, stderr: "usage: coretest secret-decrypt "},
		{args: []string{"secret-edit"}, exit: 2, stderr: "usage: coretest secret-edit "},
		{args: []string{"help", "secret-edit"}, stderr: "coretest secret commands:\n\n  secret-keygen "},
		{args: []string{"fetch-rewriter-lib", "-tag", ""}, exit: 2, stderr: "usage: coretest fetch-rewriter-lib "},
		// A subcommand of the app gets the arguments after its verb, flags of the
		// proxy included, and its exit code is the program's.
		{args: []string{"echo-args", "one", "-version"}, exit: 7, stdout: "coretest got one,-version\n"},
		{args: []string{"echo-args"}, exit: 7, stdout: "coretest got \n"},
		// `help <verb>` asks the verb for its help.
		{args: []string{"help", "echo-args"}, exit: 7, stdout: "coretest got -h\n"},
		// Only the first argument is a verb.
		{args: []string{"-version", "echo-args"}, stdout: "housegate (devel)"},
		{args: []string{"-state", state, "-listen", "127.0.0.1:0", "-metrics-listen", "127.0.0.1:0"}, signal: syscall.SIGTERM, stderr: "\thousegate listening\t"},
		{args: []string{"-state", state, "-listen", "127.0.0.1:0", "-metrics-listen", "127.0.0.1:0"}, signal: os.Interrupt, stderr: "\thousegate listening\t"},
	} {
		t.Run(strings.Join(tc.args[:1], " "), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0])
			cmd.Dir = t.TempDir()
			cmd.Env = []string{"CLI_TEST_MAIN_ARGS=" + strings.Join(tc.args, "|"), "HOME=" + t.TempDir()}
			var stdout, stderr syncBuffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			if tc.signal != nil {
				waitFor(t, "the proxy to listen", func() bool { return strings.Contains(stderr.String(), "housegate listening") })
				_ = cmd.Process.Signal(tc.signal)
			}
			_ = cmd.Wait()
			if got := cmd.ProcessState.ExitCode(); got != tc.exit {
				t.Errorf("%q: exit code %d, want %d", tc.args, got, tc.exit)
			}
			for _, s := range []struct{ name, got, want string }{{"stdout", stdout.String(), tc.stdout}, {"stderr", stderr.String(), tc.stderr}} {
				if !strings.Contains(s.got, s.want) || s.name == "stdout" && s.want == "" && s.got != "" {
					t.Errorf("%q: %s = %q, want %q", tc.args, s.name, s.got, s.want)
				}
			}
		})
	}
}

// A signal ends a program at once whose log nobody reads: it blocks on the first
// line that does not fit into the pipe, which is written before the proxy starts.
func TestMain_SignalWhileTheLogIsStuck(t *testing.T) {
	dir := t.TempDir()
	pipe := filepath.Join(dir, "log")
	if err := syscall.Mkfifo(pipe, 0o600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	full, err := os.OpenFile(pipe, os.O_RDWR|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer full.Close()
	for _, size := range []int{4096, 1} {
		for {
			n, err := syscall.Write(int(full.Fd()), make([]byte, size))
			if n <= 0 || err != nil {
				break
			}
		}
	}
	state := writeFile(t, "network.yaml", "indexer_infos: {}\n")
	config := writeFile(t, "config.json", `{"listen": "127.0.0.1:0", "metrics_listen": "127.0.0.1:0", "network_state": {"source": "`+state+`"}, "log_file": "`+pipe+`"}`)
	cmd := exec.Command(os.Args[0])
	cmd.Env = []string{"CLI_TEST_MAIN_ARGS=-config|" + config, "HOME=" + dir}
	var stderr syncBuffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()
	waitFor(t, "the configuration to be read", func() bool { return strings.Contains(stderr.String(), "config loaded") })
	time.Sleep(200 * time.Millisecond) // until it opened the log file and blocks
	requireEndedBySIGTERM(t, cmd)
}

// A signal ends a program at once that still waits for its configuration.
func TestMain_SignalWhileReadingTheConfig(t *testing.T) {
	pipe := filepath.Join(t.TempDir(), "config.json")
	if err := syscall.Mkfifo(pipe, 0o600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	cmd := exec.Command(os.Args[0])
	cmd.Env = []string{"CLI_TEST_MAIN_ARGS=-config|" + pipe}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()
	var w *os.File
	waitFor(t, "the program to read its configuration", func() bool {
		var err error
		w, err = os.OpenFile(pipe, os.O_WRONLY|syscall.O_NONBLOCK, 0) // fails without a reader
		return err == nil
	})
	defer w.Close()
	requireEndedBySIGTERM(t, cmd)
}

// requireEndedBySIGTERM sends SIGTERM to cmd, which does not handle it.
func requireEndedBySIGTERM(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	_ = cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-done:
		if status := cmd.ProcessState.Sys().(syscall.WaitStatus); !status.Signaled() || status.Signal() != syscall.SIGTERM {
			t.Errorf("the program ended with %v, want SIGTERM", cmd.ProcessState)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the program did not end after SIGTERM")
	}
}

// The agent-UX value of core resolves flag over env; an env var counts only
// when set, and a config file read by config.LoadFile is passed through (spec
// 2026-10-09 §6.4, plan decision P5).
func TestAgentQuickstartInputs(t *testing.T) {
	app := App{Presets: map[string]config.AgentNetworkPreset{"one": {Source: "http://one"}}, DefaultNetwork: "one"}
	check := func(name string, got, want config.AgentQuickstart) {
		t.Helper()
		want.Presets, want.DefaultNetwork = app.Presets, app.DefaultNetwork
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s:\n got %+v\nwant %+v", name, got, want)
		}
	}

	t.Cleanup(func() { setEnv(nil) })
	setEnv(map[string]string{"HOUSEGATE_NETWORK": "devnet2"})
	check("env only", agentQuickstartInputs(app, "agent.yaml", map[string]bool{}, "flag-net"),
		config.AgentQuickstart{ConfigFileLoaded: true, ConfigFile: "agent.yaml", Network: "devnet2"})
	check("flags win", agentQuickstartInputs(app, "", map[string]bool{"network": true, "agent": true, "listen": true}, "flag-net"),
		config.AgentQuickstart{AgentModeSet: true, ListenSet: true, Network: "flag-net"})
	setEnv(nil)
	check("nothing given", agentQuickstartInputs(app, "", map[string]bool{}, "flag-net"), config.AgentQuickstart{})

	setEnv(map[string]string{"HOUSEGATE_AGENT": "false", "HOUSEGATE_LISTEN": ":9100"})
	modeEnv := agentQuickstartInputs(app, "", map[string]bool{}, "flag-net")
	if !modeEnv.AgentModeSet || !modeEnv.ListenSet {
		t.Fatalf("HOUSEGATE_AGENT / HOUSEGATE_LISTEN must count as given: %+v", modeEnv)
	}
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
	}
}

func freeAddress(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func canDial(address string) bool {
	conn, err := net.Dial("tcp", address)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

// syncBuffer is a buffer that the log writes while the test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
