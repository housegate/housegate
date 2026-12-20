package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"go.yaml.in/yaml/v3"
)

// testSection is the section storage_integrity of the program that a test plays.
type testSection struct {
	Enabled bool     `json:"enabled" yaml:"enabled"`
	Limit   int      `json:"limit"   yaml:"limit"`
	Names   []string `json:"names"   yaml:"names"`
	Timeout Duration `json:"timeout" yaml:"timeout"`
}

type testLtHash struct {
	Enabled bool `json:"enabled" yaml:"enabled"`
	Rows    int  `json:"rows"    yaml:"rows"`
}

func testSchema() SectionSchema {
	return SectionSchema{
		Key:     "storage_integrity",
		Default: func() any { return testSection{Limit: 7} },
		Enabled: func(section any) bool { return section.(testSection).Enabled },
	}
}

func testLtHashSchema() SectionSchema {
	return SectionSchema{Key: "lthash", Default: func() any { return testLtHash{Rows: 4} }}
}

// registerSections makes the test binary a program that links exactly these
// schemas, until t ends.
func registerSections(t *testing.T, schemas ...SectionSchema) {
	t.Helper()
	before := sectionSchemas
	t.Cleanup(func() { sectionSchemas = before })
	sectionSchemas = map[string]*SectionSchema{}
	for _, s := range schemas {
		RegisterSection(s)
	}
}

// decoders decode a document, which is JSON and so also YAML.
var decoders = map[string]func([]byte, any) error{"JSON": json.Unmarshal, "YAML": yaml.Unmarshal}

func sectionOf(cfg Config) testSection { return cfg.StorageIntegrity.Value().(testSection) }

func TestSection_ZeroConfigDecodesRegisteredKey(t *testing.T) {
	registerSections(t, testSchema(), testLtHashSchema())
	for name, decode := range decoders {
		var cfg Config
		if err := decode([]byte(`{"storage_integrity": {"enabled": true, "names": ["a"]}, "lthash": {"enabled": true}}`), &cfg); err != nil {
			t.Fatal(err)
		}
		if got, want := sectionOf(cfg), (testSection{Enabled: true, Names: []string{"a"}}); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: section = %+v, want %+v: a zero Config has no defaults", name, got, want)
		}
		if got := cfg.LtHash.Value(); got != (testLtHash{Enabled: true}) {
			t.Errorf("%s: lthash = %+v", name, got)
		}
		if !cfg.StorageIntegrityEnabled() {
			t.Errorf("%s: StorageIntegrityEnabled = false", name)
		}
	}
	if got := sectionOf(Config{}); !reflect.DeepEqual(got, testSection{}) {
		t.Errorf("the section of a zero Config = %+v", got)
	}
}

func TestSection_KeepsDefaultsForAbsentFields(t *testing.T) {
	registerSections(t, testSchema(), testLtHashSchema())
	for name, decode := range decoders {
		for doc, want := range map[string]testSection{
			`{}`:                                      {Limit: 7},
			`{"storage_integrity": null}`:             {Limit: 7},
			`{"storage_integrity": {}}`:               {Limit: 7},
			`{"storage_integrity": {"limit": null}}`:  {Limit: 7},
			`{"storage_integrity": {"enabled":true}}`: {Limit: 7, Enabled: true},
			`{"storage_integrity": {"limit": 0}}`:     {},
		} {
			cfg := Default()
			if err := decode([]byte(doc), &cfg); err != nil {
				t.Fatal(err)
			}
			if got := sectionOf(cfg); !reflect.DeepEqual(got, want) {
				t.Errorf("%s %s: section = %+v, want %+v", name, doc, got, want)
			}
		}
		cfg := Default()
		if err := decode([]byte(`{"lthash": {"enabled": true}}`), &cfg); err != nil || cfg.LtHash.Value() != (testLtHash{Enabled: true, Rows: 4}) {
			t.Errorf("%s: lthash = %+v, %v; want its default rows", name, cfg.LtHash.Value(), err)
		}
		// A second document changes what the first one set.
		cfg = Default()
		for _, doc := range []string{`{"storage_integrity": {"names": ["a", "b"]}}`, `{"storage_integrity": {"limit": 9}}`, `{"storage_integrity": null}`} {
			if err := decode([]byte(doc), &cfg); err != nil {
				t.Fatal(err)
			}
		}
		if got, want := sectionOf(cfg), (testSection{Limit: 9, Names: []string{"a", "b"}}); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: section after three documents = %+v, want %+v", name, got, want)
		}
	}
}

func TestSection_RoundTripsJSONAndYAML(t *testing.T) {
	encoders := map[string]func(any) ([]byte, error){"JSON": json.Marshal, "YAML": yaml.Marshal}
	for name, encode := range encoders {
		registerSections(t, testSchema(), testLtHashSchema())
		cfg := Default()
		if err := decoders[name]([]byte(`{"storage_integrity": {"names": ["a"], "timeout": "5s"}, "lthash": {"enabled": true}}`), &cfg); err != nil {
			t.Fatal(err)
		}
		out, err := encode(cfg)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]string{
			"JSON": `"lthash":{"enabled":true,"rows":4},"storage_integrity":{"enabled":false,"limit":7,"names":["a"],"timeout":"5s"}`,
			"YAML": "lthash:\n    enabled: true\n    rows: 4\nstorage_integrity:\n    enabled: false\n    limit: 7\n    names:\n        - a\n    timeout: 5s\n",
		}[name]
		if !bytes.Contains(out, []byte(want)) {
			t.Errorf("%s: encoded %s\nwant the sections as plain structs: %s", name, out, want)
		}
		var back Config
		if err := decoders[name](out, &back); err != nil || !reflect.DeepEqual(sectionOf(back), sectionOf(cfg)) {
			t.Errorf("%s: decoded again = %+v, %v; want %+v", name, sectionOf(back), err, sectionOf(cfg))
		}

		// A program without the schemas does not write a section that it could not
		// read: a program with them would take what is written for the whole section.
		registerSections(t)
		unread := minimalServerConfig(t)
		if err := decoders[name]([]byte(`{"storage_integrity": {"names": ["a"]}}`), &unread); err != nil {
			t.Fatal(err)
		}
		if out, err := encode(unread); err == nil || !strings.Contains(err.Error(), "storage_integrity is configured, but") {
			t.Errorf("%s: encoded %s, %v; want it refused", name, out, err)
		}
		out, err = encode(minimalServerConfig(t))
		if err != nil {
			t.Fatal(err)
		}
		again := minimalServerConfig(t)
		if err := decoders[name](out, &again); err != nil {
			t.Fatal(err)
		}
		if err := again.Validate(); err != nil {
			t.Errorf("%s: Validate after a round trip without the sections = %v", name, err)
		}
	}
}

func TestSection_CopiedConfigHasItsOwnSections(t *testing.T) {
	registerSections(t, testSchema(), testLtHashSchema())
	for name, decode := range decoders {
		original := Default()
		original.StorageIntegrity.Set(testSection{Limit: 1})
		for how, change := range map[string]func(*Config) error{
			"Set":    func(c *Config) error { c.StorageIntegrity.Set(testSection{Limit: 2}); return nil },
			"decode": func(c *Config) error { return decode([]byte(`{"storage_integrity": {"limit": 2}}`), c) },
		} {
			changed := original
			if err := change(&changed); err != nil {
				t.Fatal(err)
			}
			if sectionOf(original).Limit != 1 || sectionOf(changed).Limit != 2 {
				t.Errorf("%s %s: original %+v, copy %+v; want only the copy changed", name, how, sectionOf(original), sectionOf(changed))
			}
		}
	}
}

// TestSection_ConcurrentReads is for the race detector: reading a section, also
// one that nobody set, changes nothing.
func TestSection_ConcurrentReads(t *testing.T) {
	registerSections(t, testSchema(), testLtHashSchema())
	for _, cfg := range []*Config{{}, new(Default())} {
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				sectionOf(*cfg)
				cfg.StorageIntegrityEnabled()
				cfg.PluginNeeds()
				_ = cfg.Validate()
			})
		}
		wg.Wait()
	}
}

// TestSection_DecoderReportsAsForAStruct: errors name the field, and a
// YAML decoder goes on after a type error and reports unknown fields in strict
// mode, with the line.
func TestSection_DecoderReportsAsForAStruct(t *testing.T) {
	registerSections(t, testSchema(), testLtHashSchema())
	var cfg Config
	err := json.Unmarshal([]byte(`{"storage_integrity": {"limit": "x", "names": ["a"]}}`), &cfg)
	if err == nil || !strings.Contains(err.Error(), "limit of type int") { // newer Go versions leave out the path to the section
		t.Errorf("JSON: %v, want a type error that names the field", err)
	}
	if got := sectionOf(cfg); !slices.Equal(got.Names, []string{"a"}) {
		t.Errorf("section after the JSON error = %+v, want what could be read", got)
	}

	cfg = Config{}
	dec := yaml.NewDecoder(strings.NewReader("listen: [1]\nstorage_integrity:\n  limit: x\n  names: [a]\n  lanes: 1\nusage: 3\n"))
	dec.KnownFields(true)
	err = dec.Decode(&cfg)
	want := "yaml: unmarshal errors:\n  line 1: cannot unmarshal !!seq into string\n  line 3: cannot unmarshal !!str `x` into int\n" +
		"  line 5: field lanes not found in type config.testSection\n  line 6: cannot unmarshal !!int `3` into usage.Config"
	if err == nil || err.Error() != want {
		t.Errorf("YAML: %v\nwant %s", err, want)
	}
	if got := sectionOf(cfg); !slices.Equal(got.Names, []string{"a"}) {
		t.Errorf("section after the errors = %+v, want what could be read", got)
	}
}

func TestValidate_RefusesModuleSectionWithoutModule(t *testing.T) {
	registerSections(t)
	const refusal = " is configured, but this binary does not include the storage-integrity module: it needs the Sentio distribution sentio-housegate (github.com/sentioxyz/sentio-network)"
	for name, decode := range decoders {
		for doc, want := range map[string]string{
			`{}`: "",
			`{"storage_integrity": null, "lthash": null}`:        "",
			`{"storage_integrity": {}}`:                          "storage_integrity" + refusal,
			`{"storage_integrity": {"tables": ["db.t"]}}`:        "storage_integrity" + refusal,
			`{"storage_integrity": 5}`:                           "storage_integrity" + refusal,
			`{"lthash": {"enabled": false}}`:                     "lthash" + refusal,
			`{"lthash": {"enabled": 1}, "storage_integrity":{}}`: "storage_integrity" + refusal + "\nlthash" + refusal,
		} {
			server := minimalServerConfig(t)
			agent := Default()
			agent.Agent.Mode, agent.Agent.Upstream, agent.Agent.PrivateKeyHex = true, "proxy:9001", strings.Repeat("a", 64)
			for _, cfg := range []*Config{&server, &agent} {
				if err := decode([]byte(doc), cfg); err != nil {
					t.Fatal(err)
				}
				err := cfg.Validate()
				if want == "" {
					if err != nil {
						t.Errorf("%s %s %s: %v", cfg.Mode(), name, doc, err)
					}
				} else if full := fmt.Sprintf("invalid config (mode=%s):\n%s", cfg.Mode(), want); err == nil || err.Error() != full {
					t.Errorf("%s %s %s: %v, want %s", cfg.Mode(), name, doc, err, full)
				}
				if cfg.StorageIntegrityEnabled() || cfg.PluginNeeds() != nil {
					t.Errorf("%s: a section without a schema asks for something", doc)
				}
			}
		}
	}
}

// TestValidate_SectionErrorsKeepTheirPosition has an error of core before and
// after those of the sections.
func TestValidate_SectionErrorsKeepTheirPosition(t *testing.T) {
	schema := testSchema()
	schema.Validate = func(cfg *Config, section any) error {
		return fmt.Errorf("both modes: limit %d, %s", section.(testSection).Limit, cfg.Mode())
	}
	schema.ValidateAgent = func(cfg *Config, section any) error {
		return fmt.Errorf("agent: limit %d, %s", section.(testSection).Limit, cfg.Mode())
	}
	lthash := testLtHashSchema()
	lthash.Validate = func(*Config, any) error { return errors.New("lthash") }
	lthash.ValidateAgent = func(*Config, any) error { return errors.New("lthash agent") }
	registerSections(t, schema, lthash)

	broken := func(c Config) *Config {
		c.Listen, c.InternalListen, c.Rewriter.Engine = "", "nope", "none"
		c.Observability.Pprof.Enabled, c.Observability.Pprof.Token = true, ""
		c.Rewriter.FailOpenOnUnavailable = true
		c.StorageIntegrity.Set(testSection{Enabled: true, Limit: 3})
		return &c
	}
	const after = `lthash
observability.pprof.token is required when observability.pprof.enabled is true
rewriter.engine "none" is invalid (want "grpc", "native" or "auto")
rewriter.fail_open_on_unavailable cannot be combined with storage_integrity.enabled`
	server := broken(minimalServerConfig(t))
	if err, want := server.Validate(), `invalid config (mode=server):
listen address is required
internal_listen: invalid host:port "nope": address nope: missing port in address
both modes: limit 3, server
`+after; err == nil || err.Error() != want {
		t.Errorf("server: %v\nwant %s", err, want)
	}
	agent := broken(minimalServerConfig(t))
	agent.Agent.Mode, agent.Agent.PrivateKeyHex, agent.Agent.UpstreamTLS = true, strings.Repeat("a", 64), true
	if err, want := agent.Validate(), `invalid config (mode=agent):
listen address is required
agent: limit 3, agent
lthash agent
agent.upstream_tls is set without agent.upstream: it applies only to a pinned upstream; use network_state.endpoint_tls for discovered upstreams
internal_listen: invalid host:port "nope": address nope: missing port in address
both modes: limit 3, agent
`+after; err == nil || err.Error() != want {
		t.Errorf("agent: %v\nwant %s", err, want)
	}
}

func TestConfig_PluginNeedsOfBothSections(t *testing.T) {
	schema, lthash := testSchema(), testLtHashSchema()
	schema.PluginNeeds = func(mode Mode, section any) []PluginNeed {
		return []PluginNeed{{Plugin: mode.String(), Setting: fmt.Sprint(section.(testSection).Limit)}}
	}
	lthash.PluginNeeds = func(mode Mode, _ any) []PluginNeed { return []PluginNeed{{Plugin: "lthash", Setting: mode.String()}} }
	registerSections(t, lthash, schema)
	cfg := Default()
	for mode, agent := range map[string]bool{"server": false, "agent": true} {
		cfg.Agent.Mode = agent
		if got, want := cfg.PluginNeeds(), []PluginNeed{{mode, "7"}, {"lthash", mode}}; !slices.Equal(got, want) {
			t.Errorf("%s: needs = %v, want %v", mode, got, want)
		}
	}
}

func TestRegisterSection_RefusesADefaultThatIsNoStruct(t *testing.T) {
	registerSections(t)
	defer func() {
		if got := fmt.Sprint(recover()); !strings.Contains(got, "is a *config.testSection, not a struct") {
			t.Errorf("RegisterSection panics with %s", got)
		}
	}()
	RegisterSection(SectionSchema{Key: "lthash", Default: func() any { return &testSection{} }})
}

func TestRegisterSection_RefusesAnUnusableKey(t *testing.T) {
	registerSections(t, testSchema())
	for key, want := range map[string]string{
		"storage_integrity": `the section "storage_integrity" is registered twice`,
		"storage-integrity": `there is no section "storage-integrity"`,
	} {
		func() {
			defer func() {
				if got := fmt.Sprint(recover()); !strings.Contains(got, want) {
					t.Errorf("RegisterSection(%q) panics with %s, want %s", key, got, want)
				}
			}()
			s := testSchema()
			s.Key = key
			RegisterSection(s)
		}()
	}
}

// TestRegisterSection_OrderDoesNotMatter: init functions run in an order that
// depends on import paths, and one of them may already use a Config.
func TestRegisterSection_OrderDoesNotMatter(t *testing.T) {
	registerSections(t)
	defaults, decoded := Default(), minimalServerConfig(t)
	if err := json.Unmarshal([]byte(`{"storage_integrity": {"limit": 3}}`), &decoded); err != nil {
		t.Fatal(err)
	}
	RegisterSection(testSchema())
	decoded.StorageIntegrity.Set(decoded.StorageIntegrity.Value()) // does not bring the limit back
	if got := sectionOf(defaults).Limit; got != 7 {
		t.Errorf("limit of an earlier Default() = %d, want the default 7", got)
	}
	if err := decoded.Validate(); err == nil || !strings.Contains(err.Error(), "storage_integrity was decoded before the init function of its module ran") {
		t.Errorf("Validate = %v, want the section that was lost refused", err)
	}
}

// TestSection_SetRefusesAnotherType: a wrong value would turn storage integrity
// off, or panic far from the mistake.
func TestSection_SetRefusesAnotherType(t *testing.T) {
	for _, tc := range []struct {
		schemas []SectionSchema
		value   any
		want    string
	}{
		{[]SectionSchema{testSchema()}, nil, "the section storage_integrity is a config.testSection, not a <nil>"},
		{[]SectionSchema{testSchema()}, &testSection{}, "not a *config.testSection"},
		{[]SectionSchema{testSchema()}, map[string]any{"enabled": true}, "not a map[string]interface {}"},
		{nil, testSection{Enabled: true}, "the section storage_integrity is a <nil>"},
	} {
		registerSections(t, tc.schemas...)
		func() {
			defer func() {
				if got := fmt.Sprint(recover()); !strings.Contains(got, tc.want) {
					t.Errorf("Set(%T) panics with %s, want %s", tc.value, got, tc.want)
				}
			}()
			cfg := Default()
			cfg.StorageIntegrity.Set(tc.value)
		}()
	}
}
