package simodule

import (
	"flag"
	"strings"
	"testing"

	"github.com/housegate/housegate/pkg/cli"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/siconfig"
)

var _ cli.Extension = (*CLI)(nil)

func TestValidateStandaloneRuntimeConfigRejectsStorageIntegrityIngress(t *testing.T) {
	cfg := config.Default()
	siconfig.Update(&cfg, func(si *siconfig.StorageIntegrityConfig) { si.Ingress.Enabled = true })

	err := new(CLI).ValidateStandalone(&cfg)
	if err == nil {
		t.Fatal("ValidateStandalone returned nil, want storage-integrity ingress rejection")
	}
	if !strings.Contains(err.Error(), "standalone") {
		t.Fatalf("error = %q, want standalone context", err)
	}
	if !strings.Contains(err.Error(), "simodule.Options.AdmissionConsumer") {
		t.Fatalf("error = %q, want consumer requirement", err)
	}
}

func TestValidateStandaloneRuntimeConfigAllowsDisabledStorageIntegrityIngress(t *testing.T) {
	cfg := config.Default()
	siconfig.Update(&cfg, func(si *siconfig.StorageIntegrityConfig) { si.Ingress.Enabled = false })

	if err := new(CLI).ValidateStandalone(&cfg); err != nil {
		t.Fatalf("ValidateStandalone returned %v, want nil", err)
	}
}

// The storage-integrity values of the agent UX resolve flag over env; an env var
// counts only when set (spec 2026-10-09 §6.4).
func TestCLI_FlagAndEnvPrecedence(t *testing.T) {
	env := map[string]string{
		"HOUSEGATE_SI":               "on",
		"HOUSEGATE_SI_STATE_DIR":     "/env/state",
		"HOUSEGATE_SI_LANES":         "off",
		"HOUSEGATE_SI_READ_MODE":     "safe",
		"HOUSEGATE_SI_INLINE_VALUES": "off",
	}
	for _, tc := range []struct {
		name string
		args []string
		env  map[string]string
		want siconfig.Quickstart
	}{
		{"env only", nil, env,
			siconfig.Quickstart{SI: "on", SIStateDir: "/env/state", SILanes: "off", SIReadMode: "safe", SIInlineValues: "off"}},
		{"flags win", []string{"-si", "auto", "-si-state-dir", "/flag/state", "-si-lanes", "auto", "-si-read-mode", "unsafe_latest", "-si-inline-values", "on"}, env,
			siconfig.Quickstart{SI: "auto", SIStateDir: "/flag/state", SILanes: "auto", SIReadMode: "unsafe_latest", SIInlineValues: "on"}},
		{"an empty flag wins", []string{"-si="}, env,
			siconfig.Quickstart{SIStateDir: "/env/state", SILanes: "off", SIReadMode: "safe", SIInlineValues: "off"}},
		{"nothing given", nil, nil, siconfig.Quickstart{}},
	} {
		c, fs, explicit := &CLI{}, flag.NewFlagSet("x", flag.ContinueOnError), map[string]bool{}
		c.RegisterFlags(fs)
		if err := fs.Parse(tc.args); err != nil {
			t.Fatal(err)
		}
		fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
		for name := range env {
			t.Setenv(name, tc.env[name])
		}
		if got := c.Quickstart(explicit); got != tc.want {
			t.Errorf("%s:\n got %+v\nwant %+v", tc.name, got, tc.want)
		}
	}
}
