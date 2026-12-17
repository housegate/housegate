package siconfig

// LtHashConfig enables the MVP wire-side LtHash commitment pipeline (yaml
// `lthash`). The storage-integrity module reads Enabled and registers the plugin.
type LtHashConfig struct {
	Enabled bool `json:"enabled" yaml:"enabled"`
}
