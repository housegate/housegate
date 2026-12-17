// importrule checks that core packages do not import storage-integrity (SI)
// packages (internal design doc 2026-12-16-repo-consolidation).
//
// The SI package roots are listed in si_packages.txt. A .go file outside
// those roots, test files included, must not import an SI package or a
// sub-package of one. allowlist.txt names the files that still do; it may
// only shrink, and a listed file that no longer imports an SI package must be
// removed from it.
//
//	bazel run //tools/importrule                           # check the tree
//	bazel run //tools/importrule -- -require-empty         # also refuse any allowlisted file
//	bazel run //tools/importrule -- -print-core-excludes   # Bazel patterns that exclude the SI roots
package main

import (
	"bufio"
	"errors"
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
	allowlistFile  = "tools/importrule/allowlist.txt"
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
	requireEmpty := flags.Bool("require-empty", false, "fail when the allowlist still lists a file")
	printCoreExcludes := flags.Bool("print-core-excludes", false,
		"print one negative Bazel target pattern per SI root and exit")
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

	if *printCoreExcludes {
		for _, pattern := range coreExcludes(siPrefixes) {
			fmt.Fprintln(stdout, pattern)
		}
		return 0
	}

	// A missing allowlist is an empty one.
	allowed, err := readLines(filepath.Join(*root, filepath.FromSlash(allowlistFile)))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		fmt.Fprintf(stderr, "importrule: %v\n", err)
		return 2
	}
	cfg := Config{
		Module:     module,
		SIPrefixes: siPrefixes,
		Exempt:     exemptDirs,
		Allow:      make(map[string]bool, len(allowed)),
	}
	for _, file := range allowed {
		cfg.Allow[file] = true
	}

	violations, stale, err := Check(*root, cfg)
	if err != nil {
		fmt.Fprintf(stderr, "importrule: %v\n", err)
		return 2
	}

	for _, v := range violations {
		fmt.Fprintf(stdout, "violation: %s imports %s\n", v.File, v.Import)
	}
	for _, file := range stale {
		fmt.Fprintf(stdout, "stale: %s is listed in %s but imports no SI package\n", file, allowlistFile)
	}
	fmt.Fprintf(stdout, "%d allowlisted files, %d violations, %d stale\n", len(cfg.Allow), len(violations), len(stale))

	failed := false
	if len(violations) > 0 {
		failed = true
		fmt.Fprintf(stderr, "importrule: a core file must not import a storage-integrity package (%s). "+
			"Let core own a port that the SI package implements; do not add the file to %s.\n",
			siPackagesFile, allowlistFile)
	}
	if len(stale) > 0 {
		failed = true
		fmt.Fprintf(stderr, "importrule: remove the stale lines from %s.\n", allowlistFile)
	}
	if *requireEmpty && len(cfg.Allow) > 0 {
		failed = true
		fmt.Fprintf(stderr, "importrule: -require-empty: %s still lists %d files.\n", allowlistFile, len(cfg.Allow))
	}
	if failed {
		return 1
	}
	return 0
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
