package main

import (
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// Config describes one run of the import rule.
type Config struct {
	// Module is the Go module path of the tree, without a trailing slash.
	Module string
	// SIPrefixes are the storage-integrity package roots, as slash-separated
	// directories relative to the tree root. A root covers its sub-packages.
	SIPrefixes []string
	// Exempt are directories whose own files the rule does not check. An
	// entry names exactly one directory; its sub-directories are checked.
	Exempt []string
	// Allow is the set of files, slash-separated and relative to the tree
	// root, that may still import a storage-integrity package.
	Allow map[string]bool
}

// Finding is one import of a storage-integrity package by a core file.
type Finding struct {
	// File is slash-separated and relative to the tree root.
	File string
	// Import is the imported package path.
	Import string
}

// skippedDirs are directory names the walk never enters, at any depth.
var skippedDirs = []string{".git", "testdata", "third_party", ".claude", ".agents", ".harness"}

// Check walks the tree at root and applies the rule: a .go file, test files
// included, whose directory is neither under an SI prefix nor exempt must not
// import an SI package or a sub-package of one, unless cfg.Allow lists the
// file.
//
// violations holds every such import by a file that is not listed. stale
// holds every listed file that has no such import, which includes a file that
// no longer exists and a file the rule does not apply to. Both are sorted.
//
// A symbolic link to a .go file or to a directory is an error: the walk does
// not follow links, so what they point to would go unchecked.
func Check(root string, cfg Config) (violations []Finding, stale []string, err error) {
	siImports := make([]string, 0, len(cfg.SIPrefixes))
	for _, prefix := range cfg.SIPrefixes {
		siImports = append(siImports, cfg.Module+"/"+prefix)
	}

	justified := make(map[string]bool, len(cfg.Allow))
	fset := token.NewFileSet()

	walkErr := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)

		if d.IsDir() {
			if rel == "." {
				return nil
			}
			if slices.Contains(skippedDirs, d.Name()) || strings.HasPrefix(d.Name(), "bazel-") {
				return filepath.SkipDir
			}
			if underAny(rel, cfg.SIPrefixes) {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&fs.ModeSymlink != 0 {
			return checkSymlink(path, rel, d.Name())
		}
		if !d.Type().IsRegular() || !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}
		if slices.Contains(cfg.Exempt, dirOf(rel)) {
			return nil
		}

		file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return fmt.Errorf("read imports of %s: %w", rel, err)
		}
		for _, spec := range file.Imports {
			imported, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return fmt.Errorf("read imports of %s: %w", rel, err)
			}
			if !underAny(imported, siImports) {
				continue
			}
			if cfg.Allow[rel] {
				justified[rel] = true
				continue
			}
			violations = append(violations, Finding{File: rel, Import: imported})
		}
		return nil
	})
	if walkErr != nil {
		return nil, nil, walkErr
	}

	for file := range cfg.Allow {
		if !justified[file] {
			stale = append(stale, file)
		}
	}
	sort.Strings(stale)
	sort.Slice(violations, func(i, j int) bool {
		if violations[i].File != violations[j].File {
			return violations[i].File < violations[j].File
		}
		return violations[i].Import < violations[j].Import
	})
	return violations, stale, nil
}

// checkSymlink refuses a symbolic link that could carry Go sources past the
// rule. The walk reads files and does not follow links, while the build does:
// a core package could link a .go file, or a whole directory, whose target
// imports an SI package. A link named like a Go source is refused whatever it
// points to, because the Go tool compiles it by name. The one exception is
// Bazel's convenience links (bazel-bin, bazel-out, ...): directory links
// named bazel-* directly in the tree root. A link to any other kind of file
// is ignored.
func checkSymlink(path, rel, name string) error {
	isGo := strings.HasSuffix(name, ".go")
	target, err := os.Stat(path)
	if err != nil {
		if isGo {
			return fmt.Errorf("%s is a symbolic link named like a Go source; the import rule cannot check what it points to, so replace it with the file itself", rel)
		}
		// A dangling link to anything else holds nothing to build.
		return nil
	}
	if target.IsDir() && rel == name && strings.HasPrefix(name, "bazel-") {
		return nil
	}
	if target.IsDir() || isGo {
		return fmt.Errorf("%s is a symbolic link to Go sources or to a directory; the import rule cannot check what it points to, so replace it with the files themselves", rel)
	}
	return nil
}

// coreExcludes returns one negative Bazel target pattern per SI root, in the
// given order. Appended to `//...` they select every target outside the SI
// roots.
func coreExcludes(siPrefixes []string) []string {
	patterns := make([]string, 0, len(siPrefixes))
	for _, prefix := range siPrefixes {
		patterns = append(patterns, "-//"+prefix+"/...")
	}
	return patterns
}

// underAny reports whether the slash-separated path equals one of the roots
// or lies below it.
func underAny(path string, roots []string) bool {
	for _, root := range roots {
		if path == root || strings.HasPrefix(path, root+"/") {
			return true
		}
	}
	return false
}

// dirOf returns the directory of a slash-separated relative file path, "."
// for a file at the tree root.
func dirOf(file string) string {
	if i := strings.LastIndex(file, "/"); i >= 0 {
		return file[:i]
	}
	return "."
}
