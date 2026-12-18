package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"github.com/housegate/housegate/pkg/cli"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/siconfig"
)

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

// recorder is an extension that keeps the configuration and ends the program.
type recorder struct{ cfg *config.Config }

var errRecorded = errors.New("the configuration is recorded")

func (*recorder) RegisterFlags(*flag.FlagSet) {}
func (*recorder) Quickstart(map[string]bool) config.QuickstartExtension {
	return nil
}
func (r *recorder) ValidateStandalone(cfg *config.Config) error {
	r.cfg = cfg
	return errRecorded
}

// An agent that gets only a key joins the default network and signs.
func TestDefaultApp_QuickstartUnchanged(t *testing.T) {
	for _, entry := range os.Environ() {
		if name, _, _ := strings.Cut(entry, "="); strings.HasPrefix(name, "HOUSEGATE_") {
			t.Setenv(name, "")
		}
	}
	r := &recorder{}
	app := app()
	app.Extensions = append(app.Extensions, r)
	key := strings.Repeat("a", 64)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cli.Run(ctx, app, []string{"-agent-key", key}); !errors.Is(err, errRecorded) {
		t.Fatalf("Run = %v, want the refusal of the recorder", err)
	}

	if state := r.cfg.NetworkState; state.Source != "https://devnet2-network.sentio.xyz" || !state.EndpointTLSEnabled() ||
		state.EndpointVerify != "signer" || state.EndpointChainID != 7892301 {
		t.Errorf("network_state = %+v", state)
	}
	if r.cfg.Listen != "127.0.0.1:9000" || r.cfg.Agent.PrivateKeyHex != key || r.cfg.Mode() != config.ModeAgent {
		t.Errorf("listen %q, agent %+v", r.cfg.Listen, r.cfg.Agent)
	}
	if !siconfig.Of(r.cfg).Agent.Enabled {
		t.Error("storage_integrity.agent.enabled = false")
	}
}

// A package that registers flags on flag.CommandLine adds nothing to a program
// of pkg/cli. This finds such a package among the dependencies of the program.
func TestNoFlagsOutsideTheFlagSet(t *testing.T) {
	flag.VisitAll(func(f *flag.Flag) {
		if !strings.HasPrefix(f.Name, "test.") {
			t.Errorf("a dependency registers -%s on flag.CommandLine, which cli.Main does not parse", f.Name)
		}
	})
}

// database-authorize signs for the networks an agent can join by name, and for
// the chain that the agent verifies their endpoints against.
func TestDatabaseAuthorize_NetworksMatchTheAgentPresets(t *testing.T) {
	cmd := databaseAuthorize()
	presets := siconfig.SentioNetworkPresets()
	if _, ok := cmd.Networks[cmd.DefaultNetwork]; !ok || cmd.DefaultNetwork != siconfig.DefaultNetwork {
		t.Fatalf("default network %q has no Databases contract", cmd.DefaultNetwork)
	}
	for name, network := range cmd.Networks {
		preset, ok := presets[name]
		if !ok {
			t.Errorf("%s is not an agent preset", name)
			continue
		}
		if network.ChainID == 0 || network.ChainID != preset.EndpointChainID {
			t.Errorf("%s: chain %d, the agent preset has %d", name, network.ChainID, preset.EndpointChainID)
		}
		if network.Contract == (common.Address{}) || !strings.HasPrefix(network.RPCURL, "https://") {
			t.Errorf("%s: contract %s, RPC %q", name, network.Contract, network.RPCURL)
		}
	}
	// What a signature of devnet2 is for: the `databases` entry of the network's
	// AddressBook on chain 7892301. A change of either makes every prefix void.
	if got := cmd.Networks["devnet2"]; got.ChainID != 7892301 || got.Contract != common.HexToAddress("0x5557d2CC6EC8138407a69019D05399EBda7B3614") {
		t.Errorf("devnet2 signs for chain %d, contract %s", got.ChainID, got.Contract)
	}
}

// The program has the verb: it answers for itself and does not start a proxy.
func TestMain_DatabaseAuthorize(t *testing.T) {
	for args, want := range map[string]struct {
		exit           int
		stdout, stderr string
	}{
		"database-authorize --help":                      {0, "usage: housegate database-authorize <action>", ""},
		"database-authorize drop-database":               {2, "", "database-authorize: -database is required"},
		"database-authorize drop-database -database foo": {2, "", "database-authorize: no key"},
	} {
		t.Run(args, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0])
			cmd.Dir = t.TempDir()
			cmd.Env = []string{"CMD_TEST_MAIN_ARGS=" + args, "HOME=" + t.TempDir()}
			var stdout, stderr strings.Builder
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			_ = cmd.Run()
			if got := cmd.ProcessState.ExitCode(); got != want.exit || !strings.Contains(stdout.String(), want.stdout) ||
				!strings.Contains(stderr.String(), want.stderr) || (want.stdout == "" && stdout.Len() != 0) || (want.stderr == "" && strings.Contains(stderr.String(), "database-authorize")) {
				t.Fatalf("exit %d, stdout %q, stderr %q", got, stdout.String(), stderr.String())
			}
		})
	}
}
