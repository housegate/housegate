package config

import (
	"os"
	"strings"
	"testing"
)

// TestMain takes the HOUSEGATE_ variables of the developer's shell away from
// the tests of this package: Default reads them, and a test that builds on it
// would otherwise see an upstream, a source or a listener that it did not set.
// A test that wants one sets it with t.Setenv.
func TestMain(m *testing.M) {
	for _, entry := range os.Environ() {
		if name, _, _ := strings.Cut(entry, "="); strings.HasPrefix(name, "HOUSEGATE_") || name == "CKH_MANAGER_CONFIG" {
			os.Unsetenv(name)
		}
	}
	os.Exit(m.Run())
}
