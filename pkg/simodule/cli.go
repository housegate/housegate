package simodule

import (
	"flag"
	"fmt"
	"os"

	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/siconfig"
)

// CLI adds the storage-integrity flags to a command line: a *CLI is an Extension
// of pkg/cli, which this package does not import, so a library host does not link
// it. The zero value is ready to use.
type CLI struct {
	si, siStateDir, siLanes, siReadMode, siInlineValues string
}

// RegisterFlags registers the -si flags in fs.
func (c *CLI) RegisterFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.si, "si", "", "storage-integrity signing: auto|on|off (default auto without a config file; also HOUSEGATE_SI)")
	fs.StringVar(&c.siStateDir, "si-state-dir", "", "storage-integrity agent state directory (default per OS; also HOUSEGATE_SI_STATE_DIR)")
	fs.StringVar(&c.siLanes, "si-lanes", "", "client_seq lanes: auto|off (also HOUSEGATE_SI_LANES)")
	fs.StringVar(&c.siReadMode, "si-read-mode", "", "inject SQL_x_read_mode on SELECTs: safe|unsafe_latest (also HOUSEGATE_SI_READ_MODE)")
	fs.StringVar(&c.siInlineValues, "si-inline-values", "", "signed inline INSERT ... VALUES: auto|on|off (default auto without a config file; also HOUSEGATE_SI_INLINE_VALUES)")
}

// Quickstart returns a siconfig.Quickstart. It resolves each value as an
// explicitly passed flag, else its env var (empty means not given).
func (c *CLI) Quickstart(explicit map[string]bool) config.QuickstartExtension {
	flagOrEnv := func(name, value, env string) string {
		if explicit[name] {
			return value
		}
		return os.Getenv(env)
	}
	return siconfig.Quickstart{
		SI:             flagOrEnv("si", c.si, "HOUSEGATE_SI"),
		SIStateDir:     flagOrEnv("si-state-dir", c.siStateDir, "HOUSEGATE_SI_STATE_DIR"),
		SILanes:        flagOrEnv("si-lanes", c.siLanes, "HOUSEGATE_SI_LANES"),
		SIReadMode:     flagOrEnv("si-read-mode", c.siReadMode, "HOUSEGATE_SI_READ_MODE"),
		SIInlineValues: flagOrEnv("si-inline-values", c.siInlineValues, "HOUSEGATE_SI_INLINE_VALUES"),
	}
}

// ValidateStandalone refuses the ingress, whose consumer only a library host can
// supply.
func (c *CLI) ValidateStandalone(cfg *config.Config) error {
	if siconfig.Of(cfg).Ingress.Enabled {
		return fmt.Errorf("storage_integrity.ingress.enabled is library-host-only for standalone cmd/housegate: embedders must provide simodule.Options.AdmissionConsumer")
	}
	return nil
}
