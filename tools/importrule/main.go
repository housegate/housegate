// importrule checks that core packages do not import storage-integrity (SI)
// packages (internal design doc 2026-12-16-repo-consolidation).
//
// The SI package roots are listed in si_packages.txt. A .go file outside
// those roots, test files included, must not import an SI package or a
// sub-package of one. Run it with
//
//	bazel run //tools/importrule
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

const (
	// module is the Go module path of this repository.
	module = "github.com/housegate/housegate"

	siPackagesFile = "tools/importrule/si_packages.txt"
)

// exemptDirs are the directories whose own files the rule does not check:
// the standalone binary, which composes core and SI until the SI packages
// leave this repository, and this tool.
var exemptDirs = []string{"cmd", "tools/importrule"}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run executes the command and returns its exit code: 0 when the rule holds,
// 1 when it does not, 2 when the command could not run.
func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("importrule", flag.ContinueOnError)
	flags.SetOutput(stderr)
	root := flags.String("root", defaultRoot(),
		"repository root (default $BUILD_WORKSPACE_DIRECTORY, else the current directory)")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() > 0 {
		fmt.Fprintf(stderr, "importrule: unexpected argument %q\n", flags.Arg(0))
		return 2
	}

	siPrefixes, err := readLines(filepath.Join(*root, filepath.FromSlash(siPackagesFile)))
	if err != nil {
		fmt.Fprintf(stderr, "importrule: %v\n", err)
		return 2
	}
	if len(siPrefixes) == 0 {
		fmt.Fprintf(stderr, "importrule: %s lists no package\n", siPackagesFile)
		return 2
	}
	if err := checkRoots(siPrefixes); err != nil {
		fmt.Fprintf(stderr, "importrule: %s: %v\n", siPackagesFile, err)
		return 2
	}

	violations, err := Check(*root, Config{Module: module, SIPrefixes: siPrefixes, Exempt: exemptDirs})
	if err != nil {
		fmt.Fprintf(stderr, "importrule: %v\n", err)
		return 2
	}
	for _, v := range violations {
		fmt.Fprintf(stdout, "violation: %s imports %s\n", v.File, v.Import)
	}
	fmt.Fprintf(stdout, "%d violations\n", len(violations))
	if len(violations) > 0 {
		fmt.Fprintf(stderr, "importrule: a core file must not import a storage-integrity package (%s). "+
			"Let core own a port that the SI package implements.\n", siPackagesFile)
		return 1
	}
	return 0
}

// checkRoots refuses a root that is not a plain path inside the repository, and
// one below another root. CI deletes the roots to build without them.
func checkRoots(roots []string) error {
	for _, root := range roots {
		if root == "." || !fs.ValidPath(root) {
			return fmt.Errorf("%q is not a directory below the repository root", root)
		}
		for _, other := range roots {
			if root != other && underAny(root, []string{other}) {
				return fmt.Errorf("%q is below %q, which covers it", root, other)
			}
		}
	}
	return nil
}

// defaultRoot is the workspace `bazel run` was started from, or the current
// directory outside Bazel.
func defaultRoot() string {
	if dir := os.Getenv("BUILD_WORKSPACE_DIRECTORY"); dir != "" {
		return dir
	}
	return "."
}

// readLines returns the non-blank lines of a data file with surrounding
// white space removed. A repeated line is an error.
func readLines(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var lines []string
	seen := make(map[string]bool)
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if seen[line] {
			return nil, fmt.Errorf("%s: %q is listed twice", path, line)
		}
		seen[line] = true
		lines = append(lines, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return lines, nil
}
