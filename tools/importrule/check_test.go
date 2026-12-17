package main

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const testModule = "example.com/mod"

// writeTree creates the given files (slash-separated paths relative to the
// returned root) in a fresh temporary directory.
func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		path := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// goFile returns the source of a Go file that imports the given paths in one
// parenthesised import declaration.
func goFile(pkg string, imports ...string) string {
	var b strings.Builder
	b.WriteString("package " + pkg + "\n\nimport (\n")
	for _, imp := range imports {
		b.WriteString("\t_ \"" + imp + "\"\n")
	}
	b.WriteString(")\n")
	return b.String()
}

func testConfig(allow ...string) Config {
	cfg := Config{
		Module:     testModule,
		SIPrefixes: []string{"pkg/sitable", "pkg/replay"},
		Exempt:     []string{"cmd", "tools/importrule"},
		Allow:      map[string]bool{},
	}
	for _, file := range allow {
		cfg.Allow[file] = true
	}
	return cfg
}

func mustCheck(t *testing.T, root string, cfg Config) ([]Finding, []string) {
	t.Helper()
	violations, stale, err := Check(root, cfg)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	return violations, stale
}

func wantFindings(t *testing.T, got []Finding, want ...Finding) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("violations = %v, want %v", got, want)
	}
}

func wantStale(t *testing.T, got []string, want ...string) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("stale = %v, want %v", got, want)
	}
}

func TestCheck_FlagsCoreImportOfSIPackage(t *testing.T) {
	siImport := testModule + "/pkg/sitable"
	root := writeTree(t, map[string]string{
		"pkg/proxy/relay.go": goFile("proxy", "fmt", testModule+"/pkg/chproto", siImport),
		"pkg/proxy/clean.go": goFile("proxy", "fmt", testModule+"/pkg/chproto"),
		// Directories the walk skips: none of these may be reported.
		"pkg/proxy/testdata/fixture.go": goFile("fixture", siImport),
		"third_party/dep/dep.go":        goFile("dep", siImport),
		"bazel-out/gen/gen.go":          goFile("gen", siImport),
		".git/hooks/hook.go":            goFile("hook", siImport),
		".claude/skills/x/x.go":         goFile("x", siImport),
		".agents/x/x.go":                goFile("x", siImport),
		".harness/x/x.go":               goFile("x", siImport),
		"pkg/proxy/notes.txt":           "import \"" + siImport + "\"\n",
	})

	violations, stale := mustCheck(t, root, testConfig())

	wantFindings(t, violations, Finding{File: "pkg/proxy/relay.go", Import: siImport})
	wantStale(t, stale)
}

func TestCheck_FlagsSubPackageImport(t *testing.T) {
	subImport := testModule + "/pkg/replay/payloadexec"
	root := writeTree(t, map[string]string{
		"pkg/rewriter/args.go": goFile("rewriter", subImport),
		// A sibling whose name merely starts with an SI root is core.
		"pkg/rewriter/other.go":    goFile("rewriter", testModule+"/pkg/replayer", testModule+"/pkg/sitablex/y"),
		"pkg/replayer/replayer.go": goFile("replayer", subImport),
	})

	violations, stale := mustCheck(t, root, testConfig())

	wantFindings(t, violations,
		Finding{File: "pkg/replayer/replayer.go", Import: subImport},
		Finding{File: "pkg/rewriter/args.go", Import: subImport},
	)
	wantStale(t, stale)
}

func TestCheck_TestFilesAreChecked(t *testing.T) {
	siImport := testModule + "/pkg/sitable"
	root := writeTree(t, map[string]string{
		"pkg/proxy/relay.go":      goFile("proxy", "fmt"),
		"pkg/proxy/relay_test.go": goFile("proxy_test", "testing", siImport),
	})

	violations, stale := mustCheck(t, root, testConfig())

	wantFindings(t, violations, Finding{File: "pkg/proxy/relay_test.go", Import: siImport})
	wantStale(t, stale)
}

func TestCheck_SingleLineImportIsSeen(t *testing.T) {
	siImport := testModule + "/pkg/sitable"
	root := writeTree(t, map[string]string{
		"pkg/config/config.go": "package config\n\nimport x \"" + siImport + "\"\n\nvar _ = x.Thing\n",
		"pkg/config/plain.go":  "package config\n\nimport \"" + siImport + "\"\n",
		// An import statement inside a string literal is not an import.
		"pkg/config/literal.go": "package config\n\nimport \"fmt\"\n\n" +
			"const s = `import \"" + siImport + "\"`\n\nvar _ = fmt.Sprint(s)\n",
	})

	violations, stale := mustCheck(t, root, testConfig())

	wantFindings(t, violations,
		Finding{File: "pkg/config/config.go", Import: siImport},
		Finding{File: "pkg/config/plain.go", Import: siImport},
	)
	wantStale(t, stale)
}

func TestCheck_AllowlistedFilePasses(t *testing.T) {
	t.Run("listed file is not a violation", func(t *testing.T) {
		siImport := testModule + "/pkg/sitable"
		root := writeTree(t, map[string]string{
			"build.go":           goFile("mod", siImport, testModule+"/pkg/replay"),
			"pkg/proxy/relay.go": goFile("proxy", siImport),
		})
		violations, stale := mustCheck(t, root, testConfig("build.go"))
		wantFindings(t, violations, Finding{File: "pkg/proxy/relay.go", Import: siImport})
		wantStale(t, stale)
	})

	// The command reads its two data files from the tree and checks imports
	// of this repository's module.
	siImport := siImportOfRepo("pkg/sitable")
	files := map[string]string{
		"build.go":           goFile("mod", siImport, siImportOfRepo("pkg/replay")),
		"pkg/proxy/relay.go": goFile("proxy", siImport),
	}
	const siPackages = "pkg/sitable\npkg/replay\n"

	t.Run("command passes and counts the list", func(t *testing.T) {
		root := writeTree(t, files)
		writeRuleFiles(t, root, siPackages, "build.go\npkg/proxy/relay.go\n")
		code, stdout, stderr := runCommand(t, "-root", root)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0; stdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if stdout != "2 allowlisted files, 0 violations, 0 stale\n" {
			t.Fatalf("stdout = %q, want only the summary line", stdout)
		}
	})

	t.Run("require-empty refuses a non-empty list", func(t *testing.T) {
		root := writeTree(t, files)
		writeRuleFiles(t, root, siPackages, "build.go\npkg/proxy/relay.go\n")
		code, stdout, _ := runCommand(t, "-root", root, "-require-empty")
		if code != 1 {
			t.Fatalf("exit code = %d, want 1; stdout:\n%s", code, stdout)
		}
		if !strings.Contains(stdout, "2 allowlisted files, 0 violations, 0 stale\n") {
			t.Fatalf("summary line missing in stdout:\n%s", stdout)
		}
	})

	t.Run("unlisted file fails the command by name", func(t *testing.T) {
		root := writeTree(t, files)
		writeRuleFiles(t, root, siPackages, "build.go\n")
		code, stdout, _ := runCommand(t, "-root", root)
		if code != 1 {
			t.Fatalf("exit code = %d, want 1; stdout:\n%s", code, stdout)
		}
		if !strings.Contains(stdout, "violation: pkg/proxy/relay.go imports "+siImport+"\n") {
			t.Fatalf("violation line missing in stdout:\n%s", stdout)
		}
		if !strings.Contains(stdout, "1 allowlisted files, 1 violations, 0 stale\n") {
			t.Fatalf("summary line missing in stdout:\n%s", stdout)
		}
	})
}

func TestCheck_StaleAllowlistEntryFails(t *testing.T) {
	siImport := testModule + "/pkg/sitable"
	root := writeTree(t, map[string]string{
		"build.go":                goFile("mod", siImport),
		"proxy.go":                goFile("mod", "fmt"),
		"pkg/sitable/table.go":    goFile("sitable", testModule+"/pkg/replay"),
		"cmd/main.go":             goFile("main", siImport),
		"pkg/proxy/relay_test.go": goFile("proxy", "testing"),
	})

	violations, stale := mustCheck(t, root, testConfig(
		"build.go",                // still imports an SI package: fine
		"proxy.go",                // no SI import left
		"pkg/proxy/relay_test.go", // no SI import left
		"pkg/gone/gone.go",        // file no longer exists
		"pkg/sitable/table.go",    // SI file: the rule never applies to it
		"cmd/main.go",             // exempt directory: the rule never applies to it
	))

	wantFindings(t, violations)
	wantStale(t, stale,
		"cmd/main.go",
		"pkg/gone/gone.go",
		"pkg/proxy/relay_test.go",
		"pkg/sitable/table.go",
		"proxy.go",
	)
}

func TestCheck_SIPackageMayImportCore(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pkg/chproto/codec.go":           goFile("chproto", "fmt"),
		"pkg/sitable/table.go":           goFile("sitable", testModule+"/pkg/chproto", testModule+"/pkg/replay"),
		"pkg/replay/payloadexec/exec.go": goFile("payloadexec", testModule+"/pkg/chproto", testModule+"/pkg/sitable"),
		"pkg/replay/replay_test.go":      goFile("replay", "testing", testModule+"/pkg/chproto"),
	})

	violations, stale := mustCheck(t, root, testConfig())

	wantFindings(t, violations)
	wantStale(t, stale)
}

func TestCheck_ExemptDirectoryIsSkipped(t *testing.T) {
	siImport := testModule + "/pkg/sitable"
	root := writeTree(t, map[string]string{
		"cmd/main.go":                    goFile("main", siImport),
		"cmd/main_test.go":               goFile("main", "testing", siImport),
		"tools/importrule/check_test.go": goFile("main", siImport),
		// Only the named directory is exempt, not what lies below it.
		"cmd/housegate-core/main.go": goFile("main", siImport),
		"tools/other/main.go":        goFile("main", siImport),
	})

	violations, stale := mustCheck(t, root, testConfig())

	wantFindings(t, violations,
		Finding{File: "cmd/housegate-core/main.go", Import: siImport},
		Finding{File: "tools/other/main.go", Import: siImport},
	)
	wantStale(t, stale)
}

func TestCheck_PrintCoreExcludes(t *testing.T) {
	root := writeTree(t, map[string]string{
		// A violation in the tree must not matter: this mode only prints.
		"pkg/proxy/relay.go": goFile("proxy", siImportOfRepo("pkg/sitable")),
	})
	writeRuleFiles(t, root, "pkg/lthash\npkg/replay\n\ntools/da-mvp\n", "")

	code, stdout, stderr := runCommand(t, "-root", root, "-print-core-excludes")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr:\n%s", code, stderr)
	}
	const want = "-//pkg/lthash/...\n-//pkg/replay/...\n-//tools/da-mvp/...\n"
	if stdout != want {
		t.Fatalf("stdout = %q, want %q", stdout, want)
	}
}

// siImportOfRepo returns the import path of an SI root in this repository's
// module, which is the module the command checks.
func siImportOfRepo(prefix string) string {
	return module + "/" + prefix
}

// writeRuleFiles writes the two data files the command reads from the tree.
func writeRuleFiles(t *testing.T, root, siPackages, allowlist string) {
	t.Helper()
	dir := filepath.Join(root, "tools", "importrule")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "si_packages.txt"), []byte(siPackages), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "allowlist.txt"), []byte(allowlist), 0o644); err != nil {
		t.Fatal(err)
	}
}

func runCommand(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestCheck_SymlinkedGoFileFails(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pkg/proxy/testdata/bridge.go.txt": goFile("proxy", testModule+"/pkg/sitable"),
		"pkg/proxy/relay.go":               goFile("proxy", "fmt"),
	})
	link := filepath.Join(root, "pkg", "proxy", "bridge.go")
	if err := os.Symlink(filepath.Join("testdata", "bridge.go.txt"), link); err != nil {
		t.Skipf("symbolic links are not available: %v", err)
	}
	_, _, err := Check(root, testConfig())
	if err == nil || !strings.Contains(err.Error(), "pkg/proxy/bridge.go is a symbolic link") {
		t.Fatalf("Check = %v, want an error naming the linked file pkg/proxy/bridge.go", err)
	}
}

func TestCheck_SymlinkedDirectoryFails(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pkg/proxy/testdata/bridge/bridge.go": goFile("bridge", testModule+"/pkg/replay"),
		"pkg/proxy/relay.go":                  goFile("proxy", "fmt"),
	})
	link := filepath.Join(root, "pkg", "proxy", "bridge")
	if err := os.Symlink(filepath.Join("testdata", "bridge"), link); err != nil {
		t.Skipf("symbolic links are not available: %v", err)
	}
	_, _, err := Check(root, testConfig())
	if err == nil || !strings.Contains(err.Error(), "pkg/proxy/bridge is a symbolic link") {
		t.Fatalf("Check = %v, want an error naming the linked directory pkg/proxy/bridge", err)
	}
}

func TestCheck_OtherSymlinksAreIgnored(t *testing.T) {
	root := writeTree(t, map[string]string{
		"CLAUDE.md":          "guide\n",
		"pkg/proxy/relay.go": goFile("proxy", "fmt"),
	})
	links := map[string]string{
		"AGENTS.md": "CLAUDE.md",      // a link to a file that is not Go source
		"bazel-out": "pkg",            // Bazel's convenience link: a directory link in the root
		"NOTES":     "does-not-exist", // a dangling link that is not named like Go source
	}
	for name, target := range links {
		if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
			t.Skipf("symbolic links are not available: %v", err)
		}
	}
	violations, stale := mustCheck(t, root, testConfig())
	if len(violations) != 0 || len(stale) != 0 {
		t.Fatalf("violations = %v, stale = %v, want none", violations, stale)
	}
}

// The bazel-* exception covers Bazel's directory links in the tree root and
// nothing else: a name is not enough to carry a Go source past the rule.
func TestCheck_BazelNamedSymlinksAreNotExempt(t *testing.T) {
	tests := []struct {
		name   string
		link   string // slash-separated, relative to the root
		target string
	}{
		{"a bazel-named Go file in a package", "pkg/proxy/bazel-bridge.go", "testdata/bridge.txt"},
		{"a bazel-named Go file in the root", "bazel-bridge.go", "pkg/proxy/testdata/bridge.txt"},
		{"a bazel-named directory below the root", "pkg/proxy/bazel-bridge", "testdata/bridge"},
		{"a dangling link named like Go source", "pkg/proxy/later.go", "does-not-exist.go"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pkg/proxy/testdata/bridge.txt":       goFile("proxy", testModule+"/pkg/sitable"),
				"pkg/proxy/testdata/bridge/bridge.go": goFile("bridge", testModule+"/pkg/replay"),
				"pkg/proxy/relay.go":                  goFile("proxy", "fmt"),
			})
			link := filepath.Join(root, filepath.FromSlash(tc.link))
			if err := os.Symlink(tc.target, link); err != nil {
				t.Skipf("symbolic links are not available: %v", err)
			}
			_, _, err := Check(root, testConfig())
			if err == nil || !strings.Contains(err.Error(), tc.link+" is a symbolic link") {
				t.Fatalf("Check = %v, want an error naming %s", err, tc.link)
			}
		})
	}
}

// The command reads its two data files from the tree it checks.
func TestRun_DataFiles(t *testing.T) {
	const si = module + "/pkg/sitable"
	tests := []struct {
		name       string
		files      map[string]string
		wantCode   int
		wantStdout string
		wantStderr string
	}{
		{
			name: "a missing allowlist is an empty one",
			files: map[string]string{
				siPackagesFile:       "pkg/sitable\n",
				"pkg/proxy/relay.go": goFile("proxy", "fmt"),
			},
			wantCode:   0,
			wantStdout: "0 allowlisted files, 0 violations, 0 stale",
		},
		{
			name: "a violation exits 1",
			files: map[string]string{
				siPackagesFile:       "pkg/sitable\n",
				"pkg/proxy/relay.go": goFile("proxy", si),
			},
			wantCode:   1,
			wantStdout: "violation: pkg/proxy/relay.go imports " + si,
		},
		{
			name: "a stale allowlist line exits 1",
			files: map[string]string{
				siPackagesFile:       "pkg/sitable\n",
				allowlistFile:        "pkg/proxy/relay.go\n",
				"pkg/proxy/relay.go": goFile("proxy", "fmt"),
			},
			wantCode:   1,
			wantStdout: "stale: pkg/proxy/relay.go",
		},
		{
			name: "a repeated allowlist line cannot run",
			files: map[string]string{
				siPackagesFile:       "pkg/sitable\n",
				allowlistFile:        "pkg/proxy/relay.go\npkg/proxy/relay.go\n",
				"pkg/proxy/relay.go": goFile("proxy", si),
			},
			wantCode:   2,
			wantStderr: `"pkg/proxy/relay.go" is listed twice`,
		},
		{
			name: "a repeated SI root cannot run",
			files: map[string]string{
				siPackagesFile:       "pkg/sitable\npkg/sitable\n",
				"pkg/proxy/relay.go": goFile("proxy", "fmt"),
			},
			wantCode:   2,
			wantStderr: `"pkg/sitable" is listed twice`,
		},
		{
			name: "an empty list of SI roots cannot run",
			files: map[string]string{
				siPackagesFile:       "\n",
				"pkg/proxy/relay.go": goFile("proxy", si),
			},
			wantCode:   2,
			wantStderr: "lists no package",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root := writeTree(t, tc.files)
			var out, errOut bytes.Buffer
			code := run([]string{"-root", root}, &out, &errOut)
			if code != tc.wantCode {
				t.Fatalf("exit code = %d, want %d\nstdout:\n%s\nstderr:\n%s", code, tc.wantCode, out.String(), errOut.String())
			}
			if !strings.Contains(out.String(), tc.wantStdout) {
				t.Errorf("stdout = %q, want it to contain %q", out.String(), tc.wantStdout)
			}
			if !strings.Contains(errOut.String(), tc.wantStderr) {
				t.Errorf("stderr = %q, want it to contain %q", errOut.String(), tc.wantStderr)
			}
		})
	}
}
