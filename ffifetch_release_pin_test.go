package housegate

import (
	"os"
	"regexp"
	"testing"

	"github.com/housegate/housegate/pkg/ffifetch"
)

// The Go-only changes after v0.25.0 still use the same Polyglot source
// (5a25f6559a7c) and binding. Pin this exact combination until the next
// engine release ships its own verified FFI artifacts.
func TestFFIDefaultReleaseMatchesGoMod(t *testing.T) {
	raw, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	if ffifetch.DefaultRelease != "v0.25.0" {
		t.Fatalf("unexpected native release %s; verify the engine, binding and platform digests together", ffifetch.DefaultRelease)
	}
	for module, want := range map[string]string{
		"github.com/housegate/rewriter-go":       "v0.25.1-0.20261214025759-310c2a5cfb4f",
		"github.com/tobilg/polyglot/packages/go": "v0.13.5",
	} {
		pattern := regexp.MustCompile(`(?m)^\s*` + regexp.QuoteMeta(module) + `\s+(v\S+)`)
		m := pattern.FindSubmatch(raw)
		if m == nil || string(m[1]) != want {
			t.Errorf("native release %s requires %s %s; verify ABI compatibility before changing the pin", ffifetch.DefaultRelease, module, want)
		}
	}
}
