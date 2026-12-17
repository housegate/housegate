// Package main is housegate without the storage-integrity module. It shows that
// the core packages work on their own: it links no storage-integrity package, has
// none of the -si flags and no -network preset, and refuses a configuration with
// a storage_integrity or lthash section. It is built and tested, not released.
package main

import (
	"os"

	"github.com/housegate/housegate/pkg/cli"
)

func main() { os.Exit(cli.Main(cli.App{Name: "housegate-core"})) }
