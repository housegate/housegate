package main

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/siconfig"
)

func TestValidateStandaloneRuntimeConfigRejectsStorageIntegrityIngress(t *testing.T) {
	cfg := config.Default()
	siconfig.Update(&cfg, func(si *siconfig.StorageIntegrityConfig) { si.Ingress.Enabled = true })

	err := validateStandaloneRuntimeConfig(&cfg)
	if err == nil {
		t.Fatal("validateStandaloneRuntimeConfig returned nil, want storage-integrity ingress rejection")
	}
	if !strings.Contains(err.Error(), "standalone") {
		t.Fatalf("error = %q, want standalone context", err)
	}
	if !strings.Contains(err.Error(), "simodule.Options.AdmissionConsumer") {
		t.Fatalf("error = %q, want consumer requirement", err)
	}
}

// TestMain runs the program itself when a test started this binary for that.
func TestMain(m *testing.M) {
	if args := os.Getenv("CMD_TEST_MAIN_ARGS"); args != "" {
		os.Args = append(os.Args[:1], strings.Fields(args)...)
		main()
		return
	}
	os.Exit(m.Run())
}

// TestMain_BringsStorageIntegrity starts the program with two settings that
// housegate.New refuses without the storage-integrity module, and with a
// storage-integrity flag.
func TestMain_BringsStorageIntegrity(t *testing.T) {
	state := filepath.Join(t.TempDir(), "network.yaml")
	if err := os.WriteFile(state, []byte("indexer_infos: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct{ args, cfg, want string }{
		"an agent's read mode": {"",
			`{"listen": "127.0.0.1:0", "agent": {"mode": true, "upstream": "127.0.0.1:1", "private_key_hex": "` + strings.Repeat("a", 64) + `"},
			  "storage_integrity": {"agent": {"read_mode": "unsafe_latest"}}}`,
			"agent read mode injected on SELECTs"},
		"an agent's read mode as a flag": {" -si-read-mode safe",
			`{"listen": "127.0.0.1:0", "agent": {"mode": true, "upstream": "127.0.0.1:1", "private_key_hex": "` + strings.Repeat("a", 64) + `"}}`,
			"agent read mode injected on SELECTs"},
		"lthash on a server": {"",
			`{"listen": "127.0.0.1:0", "upstream": "", "network_state": {"source": "` + state + `"}, "lthash": {"enabled": true}}`,
			"lthash commitment plugin enabled"},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(tc.cfg), 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0])
			cmd.Env = []string{"CMD_TEST_MAIN_ARGS=-config " + path + tc.args, "HOME=" + t.TempDir()}
			stderr, err := cmd.StderrPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			var logged strings.Builder
			for lines := bufio.NewScanner(stderr); lines.Scan(); {
				logged.WriteString(lines.Text() + "\n")
				if strings.Contains(lines.Text(), "housegate listening") {
					_ = cmd.Process.Signal(syscall.SIGTERM)
				}
			}
			if err := cmd.Wait(); err != nil || !strings.Contains(logged.String(), tc.want) || !strings.Contains(logged.String(), "housegate listening") {
				t.Errorf("the program ended with %v, want it to listen and to log %q:\n%s", err, tc.want, &logged)
			}
		})
	}
}

func TestValidateStandaloneRuntimeConfigAllowsDisabledStorageIntegrityIngress(t *testing.T) {
	cfg := config.Default()
	siconfig.Update(&cfg, func(si *siconfig.StorageIntegrityConfig) { si.Ingress.Enabled = false })

	if err := validateStandaloneRuntimeConfig(&cfg); err != nil {
		t.Fatalf("validateStandaloneRuntimeConfig returned %v, want nil", err)
	}
}

// The agent-UX values resolve flag over env; an env var counts only when
// set, and a config file read by config.LoadFile is passed through (spec
// 2026-10-09 §6.4, plan decision P5).
func TestAgentQuickstartInputs(t *testing.T) {
	env := map[string]string{
		"HOUSEGATE_NETWORK":          "devnet2",
		"HOUSEGATE_SI":               "on",
		"HOUSEGATE_SI_STATE_DIR":     "/env/state",
		"HOUSEGATE_SI_LANES":         "off",
		"HOUSEGATE_SI_READ_MODE":     "safe",
		"HOUSEGATE_SI_INLINE_VALUES": "off",
	}
	getenv := func(k string) string { return env[k] }
	flags := agentQuickstartFlags{
		network: "flag-net", si: "auto", siStateDir: "/flag/state",
		siLanes: "auto", siReadMode: "unsafe_latest", siInlineValues: "on",
	}

	// check adds the networks, which do not depend on the operator.
	check := func(name string, got config.AgentQuickstart, gotSI siconfig.Quickstart, want config.AgentQuickstart, wantSI siconfig.Quickstart) {
		t.Helper()
		want.Presets, want.DefaultNetwork = siconfig.SentioNetworkPresets(), "devnet2"
		if !reflect.DeepEqual(got, want) || gotSI != wantSI {
			t.Fatalf("%s:\n got %+v %+v\nwant %+v %+v", name, got, gotSI, want, wantSI)
		}
	}

	fromEnv, siFromEnv := agentQuickstartInputs("agent.yaml", map[string]bool{}, flags, getenv)
	check("env only", fromEnv, siFromEnv,
		config.AgentQuickstart{ConfigFileLoaded: true, ConfigFile: "agent.yaml", Network: "devnet2"},
		siconfig.Quickstart{SI: "on", SIStateDir: "/env/state", SILanes: "off", SIReadMode: "safe", SIInlineValues: "off"})

	explicit := map[string]bool{
		"network": true, "si": true, "si-state-dir": true,
		"si-lanes": true, "si-read-mode": true, "si-inline-values": true,
		"agent": true, "listen": true,
	}
	fromFlags, siFromFlags := agentQuickstartInputs("", explicit, flags, getenv)
	check("flags win", fromFlags, siFromFlags,
		config.AgentQuickstart{AgentModeSet: true, ListenSet: true, Network: "flag-net"},
		siconfig.Quickstart{SI: "auto", SIStateDir: "/flag/state", SILanes: "auto", SIReadMode: "unsafe_latest", SIInlineValues: "on"})

	none, siNone := agentQuickstartInputs("", map[string]bool{}, flags, func(string) string { return "" })
	check("nothing given", none, siNone, config.AgentQuickstart{}, siconfig.Quickstart{})

	env = map[string]string{"HOUSEGATE_AGENT": "false", "HOUSEGATE_LISTEN": ":9100"}
	modeEnv, _ := agentQuickstartInputs("", map[string]bool{}, flags, getenv)
	if !modeEnv.AgentModeSet || !modeEnv.ListenSet {
		t.Fatalf("HOUSEGATE_AGENT / HOUSEGATE_LISTEN must count as given: %+v", modeEnv)
	}
}
