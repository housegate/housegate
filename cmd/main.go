// Package main is the housegate ClickHouse-proxy standalone binary: the command
// line of pkg/cli with the storage-integrity module.
//
// Library callers should import "github.com/housegate/housegate" instead and
// call housegate.New(opts).Run(ctx) — see proxy.go.
package main

import (
	"os"

	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/cli"
	"github.com/housegate/housegate/pkg/siconfig"
	"github.com/housegate/housegate/pkg/simodule"
)

func main() { os.Exit(cli.Main(app())) }

func app() cli.App {
	return cli.App{
		Name: "housegate",
		// The standalone proxy has none of the ports that an embedding host can give
		// the storage-integrity module.
		Modules:        []housegate.Module{simodule.New(simodule.Options{})},
		Extensions:     []cli.Extension{&simodule.CLI{}},
		Presets:        siconfig.SentioNetworkPresets(),
		DefaultNetwork: siconfig.DefaultNetwork,
	}
}
