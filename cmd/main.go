// Package main is the housegate ClickHouse-proxy standalone binary: the command
// line of pkg/cli with the storage-integrity module.
//
// Library callers should import "github.com/housegate/housegate" instead and
// call housegate.New(opts).Run(ctx) — see proxy.go.
package main

import (
	"os"

	"github.com/ethereum/go-ethereum/common"

	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/cli"
	"github.com/housegate/housegate/pkg/databaseauth/authorize"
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
		Subcommands:    []cli.Subcommand{{Name: authorize.Name, Run: databaseAuthorize().Run}},
		Presets:        siconfig.SentioNetworkPresets(),
		DefaultNetwork: siconfig.DefaultNetwork,
	}
}

// databaseAuthorize is the database-authorize subcommand. Its networks carry
// the names of the agent's -network presets (siconfig.SentioNetworkPresets):
// the chain id and the Databases proxy that a registry authorization is signed
// for, and the public chain RPC that answers the nonce lookup. They are pinned
// here and not in pkg/siconfig, which a library host links.
func databaseAuthorize() authorize.Command {
	return authorize.Command{
		Networks: map[string]authorize.Network{
			"devnet2": {
				ChainID:  7892301,
				Contract: common.HexToAddress("0x5557d2CC6EC8138407a69019D05399EBda7B3614"),
				RPCURL:   "https://sentio-devnet.test-rpc.sentio.xyz",
			},
		},
		DefaultNetwork: siconfig.DefaultNetwork,
	}
}
