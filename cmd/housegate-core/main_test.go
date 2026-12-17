package main

import (
	"bufio"
	"context"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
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

// TestMain_HasNoStorageIntegrity starts the program as a server and as an agent,
// and with everything that only the storage-integrity module brings.
func TestMain_HasNoStorageIntegrity(t *testing.T) {
	state := filepath.Join(t.TempDir(), "network.yaml")
	if err := os.WriteFile(state, []byte("indexer_infos: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	server := `"listen": "127.0.0.1:0", "metrics_listen": "127.0.0.1:0", "network_state": {"source": "` + state + `"}`
	agent := `"listen": "127.0.0.1:0", "metrics_listen": "127.0.0.1:0", "agent": {"mode": true, "upstream": "127.0.0.1:1", "private_key_hex": "` + strings.Repeat("a", 64) + `"}`
	refused := func(section string) string {
		return section + " is configured, but this binary does not include the storage-integrity module"
	}
	for name, tc := range map[string]struct {
		args, cfg string
		exit      int
		want      string
		env       string
	}{
		"a server":                     {"", `{` + server + `}`, 0, "housegate listening", ""},
		"an agent":                     {"", `{` + agent + `}`, 0, "housegate listening", ""},
		"storage_integrity":            {"", `{` + server + `, "storage_integrity": {"enabled": true, "tables": ["a.b"]}}`, 1, refused("storage_integrity"), ""},
		"an empty storage_integrity":   {"", `{` + server + `, "storage_integrity": {}}`, 1, refused("storage_integrity"), ""},
		"storage_integrity, an agent":  {"", `{` + agent + `, "storage_integrity": {"agent": {"read_mode": "safe"}}}`, 1, refused("storage_integrity"), ""},
		"lthash":                       {"", `{` + server + `, "lthash": {"enabled": true}}`, 1, refused("lthash"), ""},
		"a storage-integrity flag":     {" -si on", `{` + agent + `}`, 2, "flag provided but not defined: -si", ""},
		"a network":                    {" -network devnet2", `{` + agent + `}`, 1, `unknown -network \"devnet2\": this program knows no network`, ""},
		"a storage-integrity variable": {"", `{` + agent + `}`, 1, "HOUSEGATE_SI_READ_MODE is set, but this binary does not include the storage-integrity module", "HOUSEGATE_SI_READ_MODE=safe"},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(tc.cfg), 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0])
			cmd.Env = []string{"CMD_TEST_MAIN_ARGS=-config " + path + tc.args, "HOME=" + t.TempDir(), tc.env}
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
			_ = cmd.Wait()
			if got := cmd.ProcessState.ExitCode(); got != tc.exit || !strings.Contains(logged.String(), tc.want) {
				t.Errorf("the program ended with exit code %d, want %d and the line %q:\n%s", got, tc.exit, tc.want, &logged)
			}
		})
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
