// Package siintegration is the storage-integrity part of the Docker-bound
// integration suite: every test whose file imports a storage-integrity package
// or starts a proxy with storage_integrity or lthash enabled. The core part is
// pkg/integration; helpers both parts use are exported by testenv.
package siintegration

import (
	"os"
	"testing"

	housegate "github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/integration/testenv"
	"github.com/housegate/housegate/pkg/simodule"
)

// chEnv is this package's shared ClickHouse container, started once in
// TestMain. It is not the container of pkg/integration: the two test binaries
// may run at the same time.
var chEnv *testenv.ClickHouseEnv

func TestMain(m *testing.M) {
	env, cleanup, err := testenv.StartClickHouseForMain()
	if err != nil {
		// No container, nothing to test: fail loudly instead of reporting an
		// empty pass.
		os.Stderr.WriteString("siintegration: " + err.Error() + "\n")
		os.Exit(1)
	}
	chEnv = env
	code := m.Run()
	cleanup()
	os.Exit(code)
}

// withStorageIntegrity gives a proxy the storage-integrity module with the host
// ports o. Every proxy of this package is started with it once; New refuses two.
func withStorageIntegrity(o simodule.Options) testenv.ProxyOption {
	return testenv.WithHousegateOptions(func(host *housegate.Options) {
		host.Modules = append(host.Modules, simodule.New(o))
	})
}
