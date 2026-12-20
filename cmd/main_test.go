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

// sentio is where every refusal of a storage-integrity setting points.
const sentio = "it needs the Sentio distribution sentio-housegate (github.com/sentioxyz/sentio-network)"

// TestMain_HasNoStorageIntegrity starts the program as a server and as an agent,
// and with everything that only the storage-integrity module brings: each is
// refused with the place where the module is, and none is dropped.
func TestMain_HasNoStorageIntegrity(t *testing.T) {
	state := filepath.Join(t.TempDir(), "network.yaml")
	if err := os.WriteFile(state, []byte("indexer_infos: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	server := `"listen": "127.0.0.1:0", "metrics_listen": "127.0.0.1:0", "network_state": {"source": "` + state + `"}`
	agent := `"listen": "127.0.0.1:0", "metrics_listen": "127.0.0.1:0", "agent": {"mode": true, "upstream": "127.0.0.1:1", "private_key_hex": "` + strings.Repeat("a", 64) + `"}`
	type run struct {
		args, cfg string
		exit      int
		want      string
		env       string
	}
	cases := map[string]run{
		"a server":                    {"", `{` + server + `}`, 0, "housegate listening", ""},
		"an agent":                    {"", `{` + agent + `}`, 0, "housegate listening", ""},
		"storage_integrity":           {"", `{` + server + `, "storage_integrity": {"enabled": true, "tables": ["a.b"]}}`, 1, "storage_integrity is configured, but this binary does not include the storage-integrity module: " + sentio, ""},
		"an empty storage_integrity":  {"", `{` + server + `, "storage_integrity": {}}`, 1, "storage_integrity is configured, but this binary does not include the storage-integrity module: " + sentio, ""},
		"storage_integrity, an agent": {"", `{` + agent + `, "storage_integrity": {"agent": {"read_mode": "safe"}}}`, 1, "storage_integrity is configured, but this binary does not include the storage-integrity module: " + sentio, ""},
		"lthash":                      {"", `{` + server + `, "lthash": {"enabled": true}}`, 1, "lthash is configured, but this binary does not include the storage-integrity module: " + sentio, ""},
		"a network":                   {" -network devnet2", `{` + agent + `}`, 1, `unknown -network \"devnet2\": this program knows no network`, ""},
		"another unknown flag":        {" -sign on", `{` + agent + `}`, 2, "flag provided but not defined: -sign", ""},
	}
	for _, name := range []string{"si", "si-state-dir", "si-lanes", "si-read-mode", "si-inline-values"} {
		refusal := "-" + name + " is a flag of the storage-integrity module, which this binary does not include: " + sentio
		cases["the flag -"+name] = run{" -" + name + " auto", `{` + agent + `}`, 2, refusal, ""}
		cases["the flag --"+name+"=, after a flag with a value"] = run{" -log-level info --" + name + "=auto", `{` + agent + `}`, 2, refusal, ""}
	}
	for _, name := range []string{"HOUSEGATE_SI", "HOUSEGATE_SI_STATE_DIR", "HOUSEGATE_SI_LANES", "HOUSEGATE_SI_READ_MODE", "HOUSEGATE_SI_INLINE_VALUES"} {
		cases["the variable "+name] = run{"", `{` + agent + `}`, 1, name + " is set, but this binary does not include the storage-integrity module: " + sentio, name + "=auto"}
	}
	for name, tc := range cases {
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

// The value of a flag is not read as a flag: an agent whose log level were
// named "-si" is refused for the level, not for storage integrity.
func TestMain_AFlagValueIsNoStorageIntegrityFlag(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0])
	cmd.Env = []string{"CMD_TEST_MAIN_ARGS=-agent-upstream -si -version", "HOME=" + t.TempDir()}
	out, err := cmd.CombinedOutput()
	if err != nil || strings.Contains(string(out), "storage-integrity") {
		t.Fatalf("the program ended with %v:\n%s", err, out)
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

// The program has the verb: it answers for itself and does not start a proxy.
// It knows no network by name, so what is signed for comes from the flags.
func TestMain_DatabaseAuthorize(t *testing.T) {
	const explicit = " -chain-id 7 -contract 0x00000000000000000000000000000000000000aa -rpc-url http://127.0.0.1:1"
	for args, want := range map[string]struct {
		exit           int
		stdout, stderr string
	}{
		"database-authorize --help":                                       {0, "usage: housegate database-authorize <action>", ""},
		"database-authorize drop-database":                                {2, "", "database-authorize: -database is required"},
		"database-authorize drop-database -database foo":                  {2, "", "database-authorize: -chain-id, -contract and an RPC URL (-rpc-url or $HOUSEGATE_CHAIN_RPC_URL) are required without a network that has them"},
		"database-authorize drop-database -database foo -network devnet2": {2, "", `database-authorize: no Databases contract is known for network "devnet2": give -chain-id, -contract and an RPC URL`},
		"database-authorize drop-database -database foo" + explicit:       {2, "", "database-authorize: no key"},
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
			if args == "database-authorize --help" && !strings.Contains(stdout.String(), "-max-fee 10000000000000 \\\n      -chain-id <id> -contract <address> -rpc-url <url>)\" &&") {
				t.Errorf("the example of the usage text does not say what is signed for:\n%s", stdout.String())
			}
			if strings.Contains(stdout.String()+stderr.String(), "known:") {
				t.Errorf("the usage text names a network:\n%s%s", stdout.String(), stderr.String())
			}
		})
	}
}
