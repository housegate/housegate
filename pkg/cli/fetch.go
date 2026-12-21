package cli

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/housegate/housegate/pkg/ffifetch"
)

// fetchSubcommand dispatches "fetch-rewriter-lib". Mirrors
// secretSubcommand's parameters and its (handled, exit) contract.
func fetchSubcommand(name string, args []string) (handled bool, exit int) {
	if len(args) < 1 || args[0] != "fetch-rewriter-lib" {
		return false, 0
	}
	return true, runFetchRewriterLib(name, args[1:])
}

// runFetchRewriterLib downloads the FFI library for a release tag and
// prints the resulting path on stdout (logs go to stderr), so shells can
// do: POLYGLOT_SQL_FFI_PATH=$(housegate fetch-rewriter-lib). Without --tag
// it fetches ffifetch.DefaultRelease, the release this binary is built for.
func runFetchRewriterLib(name string, args []string) int {
	fs := flag.NewFlagSet("fetch-rewriter-lib", flag.ContinueOnError)
	tag := fs.String("tag", ffifetch.DefaultRelease, "rewriter-go release tag")
	dest := fs.String("dest", "", "directory for libpolyglot_sql_ffi.<ext> (default: user cache, keyed by tag)")
	sha := fs.String("sha256", "", "optional sha256 pin (64 hex chars)")
	baseURL := fs.String("base-url", "", "release download root (default: rewriter-go GitHub releases)")
	requireChecksum := fs.Bool("require-checksum", true, "without --sha256, fail unless the release's SHA256SUMS lists the library and it matches (also checks a cached copy)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *tag == "" {
		fmt.Fprintln(os.Stderr, "usage: "+name+" fetch-rewriter-lib [--tag vX.Y.Z] [--dest dir] [--sha256 hex] [--require-checksum=true] [--base-url url]")
		return 2
	}
	path, err := ffifetch.Fetch(context.Background(), ffifetch.Options{
		Tag:             *tag,
		DestDir:         *dest,
		SHA256:          *sha,
		BaseURL:         *baseURL,
		AllowUnverified: !*requireChecksum,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "fetch-rewriter-lib:", err)
		return 1
	}
	fmt.Println(path)
	return 0
}
