package siconfig

import (
	"bytes"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	yamlgo "go.yaml.in/yaml/v3"
	yamlgopkg "gopkg.in/yaml.v3"

	"github.com/housegate/housegate/pkg/config"
)

// TestSection_DecodesUnderBothYAMLLibraries: a host nests the configuration in a
// file of its own and decodes it with the YAML library that it has.
func TestSection_DecodesUnderBothYAMLLibraries(t *testing.T) {
	const doc = `
node: one
base: &ingress
  enabled: true
  max_token_age: 90s
housegate:
  listen: ":9"
  storage_integrity:
    enabled: true
    tables: [db.t, db.u]
    ingress:
      <<: *ingress
      network_id: net
      account_quota: {mode: off}
    runtime:
    agent:
      lanes: "off"
  lthash: {enabled: true}
`
	type host struct {
		Node      string
		Base      any
		Housegate config.Config `yaml:"housegate"`
	}
	type library struct {
		unmarshal func([]byte, any) error
		strict    func([]byte, any) error
		marshal   func(any) ([]byte, error)
	}
	libraries := map[string]library{
		"go.yaml.in/yaml/v3": {yamlgo.Unmarshal, func(raw []byte, v any) error {
			dec := yamlgo.NewDecoder(bytes.NewReader(raw))
			dec.KnownFields(true)
			return dec.Decode(v)
		}, yamlgo.Marshal},
		"gopkg.in/yaml.v3": {yamlgopkg.Unmarshal, func(raw []byte, v any) error {
			dec := yamlgopkg.NewDecoder(bytes.NewReader(raw))
			dec.KnownFields(true)
			return dec.Decode(v)
		}, yamlgopkg.Marshal},
	}
	changed := func(c StorageIntegrityConfig) StorageIntegrityConfig {
		on := true
		c.Enabled, c.Tables = &on, []string{"db.t", "db.u"}
		c.Ingress.Enabled, c.Ingress.NetworkID, c.Ingress.AccountQuota.Mode = true, "net", "off"
		c.Ingress.MaxTokenAge.Duration = 90 * time.Second
		c.Agent.Lanes = "off"
		return c
	}
	// A host may decode over a zero Config, over the defaults, or over a zero
	// Config in which it set a part of the section.
	seeded := Default().Runtime.Backpressure
	for name, start := range map[string]struct {
		cfg  config.Config
		want StorageIntegrityConfig
	}{
		"zero":     {config.Config{}, changed(StorageIntegrityConfig{})},
		"defaults": {config.Default(), changed(Default())},
		"seeded": {func() (c config.Config) {
			Update(&c, func(si *StorageIntegrityConfig) { si.Runtime.Backpressure = seeded })
			return c
		}(), changed(StorageIntegrityConfig{Runtime: StorageIntegrityRuntimeConfig{Backpressure: seeded}})},
	} {
		for libName, lib := range libraries {
			for how, decode := range map[string]func([]byte, any) error{"lenient": lib.unmarshal, "strict": lib.strict} {
				h := host{Housegate: start.cfg}
				if err := decode([]byte(doc), &h); err != nil {
					t.Fatalf("%s %s %s: %v", name, libName, how, err)
				}
				if got := Of(&h.Housegate); !reflect.DeepEqual(got, start.want) {
					t.Errorf("%s %s %s: section = %+v\nwant %+v", name, libName, how, got, start.want)
				}
				if h.Node != "one" || h.Housegate.Listen != ":9" || !LtHashOf(&h.Housegate).Enabled {
					t.Errorf("%s %s %s: the rest of the file = %+v", name, libName, how, h)
				}
				out, err := lib.marshal(h)
				if err != nil {
					t.Fatal(err)
				}
				var back host
				if err := lib.unmarshal(out, &back); err != nil || !reflect.DeepEqual(Of(&back.Housegate), normalized(start.want)) {
					t.Errorf("%s %s: a round trip = %+v, %v", name, libName, Of(&back.Housegate), err)
				}
			}
		}
	}
	for libName, lib := range libraries {
		var h host
		err := lib.strict([]byte("housegate:\n  storage_integrity:\n    agent: {lane: x}\n"), &h)
		if err == nil || !strings.Contains(err.Error(), "line 3: field lane not found in type siconfig.StorageIntegrityAgentConfig") {
			t.Errorf("%s: an unknown field = %v", libName, err)
		}
		// A host may leave out a configuration that is empty, but not one that has
		// nothing except a section.
		type sparse struct {
			Housegate config.Config `yaml:"housegate,omitempty"`
		}
		for _, set := range []func(*config.Config){
			func(c *config.Config) {
				Update(c, func(si *StorageIntegrityConfig) { si.Tables = []string{"db.t"} })
			},
			func(c *config.Config) { SetLtHash(c, LtHashConfig{Enabled: true}) },
		} {
			var s, back sparse
			if out, err := lib.marshal(s); err != nil || string(out) != "{}\n" {
				t.Errorf("%s: an empty configuration = %q, %v", libName, out, err)
			}
			set(&s.Housegate)
			out, err := lib.marshal(s)
			if err != nil {
				t.Fatal(err)
			}
			if err := lib.unmarshal(out, &back); err != nil || !slices.Equal(Of(&back.Housegate).Tables, Of(&s.Housegate).Tables) || LtHashOf(&back.Housegate) != LtHashOf(&s.Housegate) {
				t.Errorf("%s: a configuration with one section = %s, %v", libName, out, err)
			}
		}
		// Neither library asks the section to decode a mapping with the tag !!null.
		for how, decode := range map[string]func([]byte, any) error{"lenient": lib.unmarshal, "strict": lib.strict} {
			for _, doc := range []string{"storage_integrity: !!null {enabled: true, tables: [db.t]}", "lthash: !!null {enabled: true}"} {
				cfg := config.Default()
				if err := decode([]byte(doc), &cfg); err != nil {
					t.Fatal(err)
				}
				key, _, _ := strings.Cut(doc, ":")
				if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), key+" has the YAML tag !!null, so its content is not read") {
					t.Errorf("%s %s: %s is accepted: %v", libName, how, doc, err)
				}
				// What a process does with a Config before it validates it does not
				// hide that the section was not read.
				Update(&cfg, func(si *StorageIntegrityConfig) { si.Agent.Lanes = "off" })
				SetLtHash(&cfg, LtHashOf(&cfg))
				if err := decode([]byte(key+": {}"), &cfg); err != nil {
					t.Fatal(err)
				}
				cfg.Agent.Mode, cfg.Agent.Upstream = true, "127.0.0.1:1"
				if err := config.ApplyAgentQuickstart(&cfg, config.AgentQuickstart{ConfigFileLoaded: true}, Quickstart{}); err != nil {
					t.Fatal(err)
				}
				if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), key+" has the YAML tag") {
					t.Errorf("%s %s: %s is accepted after changes: %v", libName, how, doc, err)
				}
				for encoding, encode := range map[string]func(any) ([]byte, error){"YAML": lib.marshal, "JSON": json.Marshal} {
					if out, err := encode(cfg); err == nil {
						t.Errorf("%s %s: %s is encoded in %s as %s", libName, how, doc, encoding, out)
					}
				}
			}
		}
	}
}

// normalized is c as a decoder returns it after an encoder wrote it: a nil list is
// written as an empty one.
func normalized(c StorageIntegrityConfig) StorageIntegrityConfig {
	for _, list := range []*[]string{&c.Ingress.AllowedAddresses, &c.Ingress.DeniedAddresses} {
		*list = append([]string{}, *list...)
	}
	c.Runtime.MergeGuard.LegacyTables = append([]StorageIntegrityRuntimeMergeTableConfig{}, c.Runtime.MergeGuard.LegacyTables...)
	return c
}

// TestSection_EncodesLikeAStructField: what a program prints or writes of its
// configuration has the two sections as plain structs.
func TestSection_EncodesLikeAStructField(t *testing.T) {
	plain := struct {
		LtHash           LtHashConfig           `json:"lthash" yaml:"lthash"`
		StorageIntegrity StorageIntegrityConfig `json:"storage_integrity" yaml:"storage_integrity"`
	}{LtHashConfig{Enabled: true}, Default()}
	plain.StorageIntegrity.Tables = []string{"db.t"}
	cfg := config.Default()
	SetLtHash(&cfg, plain.LtHash)
	Update(&cfg, func(si *StorageIntegrityConfig) { si.Tables = []string{"db.t"} })

	got, err := json.Marshal(cfg)
	want, wantErr := json.Marshal(plain)
	if err != nil || wantErr != nil || !bytes.Contains(got, bytes.Trim(want, "{}")) {
		t.Errorf("JSON: %s, %v\nwant in it %s", got, err, want)
	}
	got, err = yamlgo.Marshal(cfg)
	want, wantErr = yamlgo.Marshal(plain)
	if err != nil || wantErr != nil || !bytes.Contains(got, want) {
		t.Errorf("YAML: %s, %v\nwant in it %s", got, err, want)
	}
}

// TestUpdate_ChangesOneConfig: a copy of a Config keeps its own sections.
func TestUpdate_ChangesOneConfig(t *testing.T) {
	original := config.Default()
	changed := original
	Update(&changed, func(si *StorageIntegrityConfig) { si.Ingress.NetworkID = "net" })
	SetLtHash(&changed, LtHashConfig{Enabled: true})
	if Of(&original).Ingress.NetworkID != "" || LtHashOf(&original).Enabled {
		t.Errorf("the original changed with its copy: %+v, %+v", Of(&original), LtHashOf(&original))
	}
	if want := Default(); Of(&changed).Ingress.NetworkID != "net" || Of(&changed).Ingress.MaxTokenAge != want.Ingress.MaxTokenAge || !LtHashOf(&changed).Enabled {
		t.Errorf("the copy = %+v, %+v; want the defaults with the changes", Of(&changed), LtHashOf(&changed))
	}
}

// TestPluginNeeds has every setting without which a process would need no module,
// each in both modes: a need that is missing here lets a process start that does
// not do what it is told to.
func TestPluginNeeds(t *testing.T) {
	for name, tc := range map[string]struct {
		set           func(*config.Config)
		enabled       bool
		server, agent []config.PluginNeed
	}{
		"defaults": {set: func(*config.Config) {}},
		"enabled": {enabled: true, set: func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Enabled = boolPtr(true) })
		}},
		"tables": {enabled: true, set: func(c *config.Config) {
			Update(c, func(si *StorageIntegrityConfig) { si.Tables = []string{"db.t"} })
		}},
		"ingress": {
			set:    func(c *config.Config) { Update(c, func(si *StorageIntegrityConfig) { si.Ingress.Enabled = true }) },
			server: []config.PluginNeed{{Plugin: "si_ingress", Setting: "storage_integrity.ingress.enabled"}},
		},
		"agent": {
			set: func(c *config.Config) {
				Update(c, func(si *StorageIntegrityConfig) { si.Agent.Enabled, si.Agent.ReadMode = true, "safe" })
			},
			agent: []config.PluginNeed{
				{Plugin: "sistatement", Setting: "storage_integrity.agent.enabled"},
				{Plugin: "si_read_mode", Setting: "storage_integrity.agent.read_mode"},
			},
		},
		"lthash": {
			set:    func(c *config.Config) { SetLtHash(c, LtHashConfig{Enabled: true}) },
			server: []config.PluginNeed{{Plugin: "lthash", Setting: "lthash.enabled"}},
		},
	} {
		cfg := config.Default()
		tc.set(&cfg)
		if got := cfg.StorageIntegrityEnabled(); got != tc.enabled {
			t.Errorf("%s: StorageIntegrityEnabled = %v, want %v", name, got, tc.enabled)
		}
		for agent, want := range map[bool][]config.PluginNeed{false: tc.server, true: tc.agent} {
			cfg.Agent.Mode = agent
			if got := cfg.PluginNeeds(); !slices.Equal(got, want) {
				t.Errorf("%s in %s mode: needs = %v, want %v", name, cfg.Mode(), got, want)
			}
		}
	}
}
