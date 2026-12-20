// Package main is the housegate ClickHouse-proxy standalone binary: the command
// line of pkg/cli. It links no optional module, joins no network by name, and
// refuses a configuration that asks for one (a storage_integrity or lthash
// section, an -si flag, a HOUSEGATE_SI variable).
//
// Library callers should import "github.com/housegate/housegate" instead and
// call housegate.New(opts).Run(ctx) — see proxy.go.
package main

import (
	"os"

	"github.com/housegate/housegate/pkg/cli"
	"github.com/housegate/housegate/pkg/databaseauth/authorize"
)

func main() { os.Exit(cli.Main(app())) }

func app() cli.App {
	return cli.App{
		Name: "housegate",
		// database-authorize knows no network by name: what is signed for
		// (-chain-id, -contract) and the chain RPC are given on the command line.
		Subcommands: []cli.Subcommand{{Name: authorize.Name, Run: authorize.Command{}.Run}},
	}
}
