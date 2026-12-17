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

func testConfig() Config {
	return Config{
		Module:     testModule,
		SIPrefixes: []string{"pkg/sitable", "pkg/replay"},
		Exempt:     []string{"cmd", "tools/importrule"},
	}
}

func mustCheck(t *testing.T, root string, cfg Config) []Finding {
	t.Helper()
	violations, err := Check(root, cfg)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	return violations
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

	violations := mustCheck(t, root, testConfig())

	wantFindings(t, violations, Finding{File: "pkg/proxy/relay.go", Import: siImport})
}

func TestCheck_FlagsSubPackageImport(t *testing.T) {
	subImport := testModule + "/pkg/replay/payloadexec"
	root := writeTree(t, map[string]string{
		"pkg/rewriter/args.go": goFile("rewriter", subImport),
		// A sibling whose name merely starts with an SI root is core.
		"pkg/rewriter/other.go":    goFile("rewriter", testModule+"/pkg/replayer", testModule+"/pkg/sitablex/y"),
		"pkg/replayer/replayer.go": goFile("replayer", subImport),
	})

	violations := mustCheck(t, root, testConfig())

	wantFindings(t, violations,
		Finding{File: "pkg/replayer/replayer.go", Import: subImport},
		Finding{File: "pkg/rewriter/args.go", Import: subImport},
	)
}

func TestCheck_TestFilesAreChecked(t *testing.T) {
	siImport := testModule + "/pkg/sitable"
	root := writeTree(t, map[string]string{
		"pkg/proxy/relay.go":      goFile("proxy", "fmt"),
		"pkg/proxy/relay_test.go": goFile("proxy_test", "testing", siImport),
	})

	violations := mustCheck(t, root, testConfig())

	wantFindings(t, violations, Finding{File: "pkg/proxy/relay_test.go", Import: siImport})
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

	violations := mustCheck(t, root, testConfig())

	wantFindings(t, violations,
		Finding{File: "pkg/config/config.go", Import: siImport},
		Finding{File: "pkg/config/plain.go", Import: siImport},
	)
}

func TestCheck_SIPackageMayImportCore(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pkg/chproto/codec.go":           goFile("chproto", "fmt"),
		"pkg/sitable/table.go":           goFile("sitable", testModule+"/pkg/chproto", testModule+"/pkg/replay"),
		"pkg/replay/payloadexec/exec.go": goFile("payloadexec", testModule+"/pkg/chproto", testModule+"/pkg/sitable"),
		"pkg/replay/replay_test.go":      goFile("replay", "testing", testModule+"/pkg/chproto"),
	})

	violations := mustCheck(t, root, testConfig())

	wantFindings(t, violations)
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

	violations := mustCheck(t, root, testConfig())

	wantFindings(t, violations,
		Finding{File: "cmd/housegate-core/main.go", Import: siImport},
		Finding{File: "tools/other/main.go", Import: siImport},
	)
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
	_, err := Check(root, testConfig())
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
	_, err := Check(root, testConfig())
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
	violations := mustCheck(t, root, testConfig())
	if len(violations) != 0 {
		t.Fatalf("violations = %v, want none", violations)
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
			_, err := Check(root, testConfig())
			if err == nil || !strings.Contains(err.Error(), tc.link+" is a symbolic link") {
				t.Fatalf("Check = %v, want an error naming %s", err, tc.link)
			}
		})
	}
}

// The command reads the list of SI roots from the tree it checks.
func TestRun_DataFile(t *testing.T) {
	const si = module + "/pkg/sitable"
	tests := []struct {
		name       string
		files      map[string]string
		wantCode   int
		wantStdout string
		wantStderr string
	}{
		{
			name: "a tree that keeps the rule exits 0",
			files: map[string]string{
				siPackagesFile:       "pkg/sitable\n",
				"pkg/proxy/relay.go": goFile("proxy", "fmt"),
			},
			wantCode:   0,
			wantStdout: "0 violations",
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
			name: "a repeated SI root cannot run",
			files: map[string]string{
				siPackagesFile:       "pkg/sitable\npkg/sitable\n",
				"pkg/proxy/relay.go": goFile("proxy", "fmt"),
			},
			wantCode:   2,
			wantStderr: `"pkg/sitable" is listed twice`,
		},
		{
			name:       "an SI root outside the repository cannot run",
			files:      map[string]string{siPackagesFile: "pkg/sitable\n../other\n"},
			wantCode:   2,
			wantStderr: `"../other" is not a directory below the repository root`,
		},
		{
			name:       "the repository itself is no SI root",
			files:      map[string]string{siPackagesFile: ".\n"},
			wantCode:   2,
			wantStderr: `"." is not a directory below the repository root`,
		},
		{
			name:       "an SI root below another cannot run",
			files:      map[string]string{siPackagesFile: "pkg/replay/chexec\npkg/replay\n"},
			wantCode:   2,
			wantStderr: `"pkg/replay/chexec" is below "pkg/replay"`,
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
