package config

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
)

// SectionSchema describes a configuration section whose type belongs to a
// module and not to this package (internal design doc
// 2026-12-16-repo-consolidation). The functions get the section as a value of
// the type that Default returns. All but Default may be nil: the section then has
// no such check or need.
type SectionSchema struct {
	// Key is the key of the section: "storage_integrity" or "lthash".
	Key string
	// Default returns the section of a Config that Default made, as a struct and
	// not as a pointer.
	Default func() any
	// Enabled reports whether the section turns storage integrity on; see
	// Config.StorageIntegrityEnabled. Only "storage_integrity" has it.
	Enabled func(section any) bool
	// Validate checks the section in both modes, and ValidateAgent what only an
	// agent needs. Config.Validate calls both and they do not change cfg.
	Validate      func(cfg *Config, section any) error
	ValidateAgent func(cfg *Config, section any) error
	// PluginNeeds lists the plugins without which a process in this mode would
	// not do what the section asks for; see Config.PluginNeeds.
	PluginNeeds func(mode Mode, section any) []PluginNeed
}

// StorageIntegrityDistribution names the program that has the storage-integrity
// module, for the refusal of a setting that needs it in a program without it.
// The module left this repository; housegate itself is not built with it.
const StorageIntegrityDistribution = "the Sentio distribution sentio-housegate (github.com/sentioxyz/sentio-network)"

// PluginNeed is a plugin that a module has to bring because of a setting.
type PluginNeed struct {
	// Plugin is the name of the plugin in the server or the agent manifest.
	Plugin string
	// Setting is the setting that needs it, for the error: for example
	// "storage_integrity.ingress.enabled".
	Setting string
}

// sectionSchemas has the registered schemas by key. Only RegisterSection writes
// it, from init functions, so reading it needs no lock.
var sectionSchemas = map[string]*SectionSchema{}

// RegisterSection makes the section s.Key known to every Config. The package
// that owns the type of the section calls it from init, so a program has the
// section when it links that package. It panics when the key is not one of
// Config's sections or is registered already, and when Default does not return a
// struct.
//
// The order of init functions does not matter: a Config that was made or decoded
// before the registration has the same section as a later one, or is refused by
// Validate.
func RegisterSection(s SectionSchema) {
	if !slices.Contains([]string{storageIntegrityKey{}.key(), lthashKey{}.key()}, s.Key) {
		panic(fmt.Sprintf("config: there is no section %q", s.Key))
	}
	if sectionSchemas[s.Key] != nil {
		panic(fmt.Sprintf("config: the section %q is registered twice", s.Key))
	}
	if v := s.Default(); reflect.ValueOf(v).Kind() != reflect.Struct {
		panic(fmt.Sprintf("config: the default of the section %q is a %T, not a struct", s.Key, v))
	}
	sectionSchemas[s.Key] = &s
}

// sectionKey is the key of a section as a type, so that the section of a zero
// Config knows its schema.
type sectionKey interface {
	storageIntegrityKey | lthashKey
	key() string
}

type (
	storageIntegrityKey struct{}
	lthashKey           struct{}
)

func (storageIntegrityKey) key() string { return "storage_integrity" }
func (lthashKey) key() string           { return "lthash" }

// Section is a section of Config whose type belongs to a module. It works like a
// struct field of that type: a copied Config has its own section, the zero value
// is the zero value of the type, and decoding changes only the fields that the
// document has. The owner of the type has functions to read and to change it.
//
// One thing differs: a json.Decoder with DisallowUnknownFields does not report an
// unknown field inside a section, because encoding/json does not hand the option
// on. KnownFields of a YAML decoder works.
type Section[K sectionKey] struct {
	// value is the section once it was set or decoded, never a pointer.
	value any
	// defaults says that the section is the one of Default while value is nil.
	defaults bool
	// unread says that a document had the section when no schema was registered.
	unread bool
	// Skipped is for YAML decoders only. They do not call UnmarshalYAML for a
	// mapping with the tag !!null, but decode it into the fields of this struct.
	// Validate refuses what ends up here, or the section would be lost in silence.
	Skipped map[string]any `json:"-" yaml:",inline"`
}

func (s Section[K]) schema() *SectionSchema {
	var k K
	return sectionSchemas[k.key()]
}

// Value returns the section as a value of the type that its schema has, or nil
// when no schema is registered.
func (s Section[K]) Value() any {
	schema := s.schema()
	switch {
	case s.value != nil || schema == nil:
		return s.value
	case s.defaults:
		return schema.Default()
	default:
		return reflect.Zero(reflect.TypeOf(schema.Default())).Interface()
	}
}

// Set replaces the section. It panics when v does not have the type that Value
// returns, so also when no schema is registered. It does not make up for a
// document that was not read: v usually comes from Value, which lacks what that
// document had, so Validate goes on to refuse the section.
func (s *Section[K]) Set(v any) {
	if want := s.Value(); want == nil || reflect.TypeOf(v) != reflect.TypeOf(want) {
		var k K
		panic(fmt.Sprintf("config: the section %s is a %T, not a %T", k.key(), want, v))
	}
	s.value = v
}

// decode lets read, which is a decoder that has the section before it, change
// the fields that the document has. Like any decoder it keeps what it read before
// an error.
func (s *Section[K]) decode(read func(any) error) error {
	if s.schema() == nil {
		s.unread = true
		return nil
	}
	v := s.Value()
	p := reflect.New(reflect.TypeOf(v))
	p.Elem().Set(reflect.ValueOf(v))
	err := read(p.Interface())
	s.value = p.Elem().Interface()
	return err
}

// UnmarshalJSON decodes the section. A null changes nothing, as for a struct.
func (s *Section[K]) UnmarshalJSON(raw []byte) error {
	if string(raw) == "null" {
		return nil
	}
	return s.decode(func(v any) error { return json.Unmarshal(raw, v) })
}

// UnmarshalYAML decodes the section. It has the form that both go.yaml.in/yaml/v3
// and gopkg.in/yaml.v3 call; neither calls it for a null.
func (s *Section[K]) UnmarshalYAML(unmarshal func(any) error) error { return s.decode(unmarshal) }

// lost returns an error when a document had the section and it was not read. The
// process would run without what the section asks for. Decoding another document
// does not change that, because it sets only the fields that it has.
func (s Section[K]) lost() error {
	var k K
	switch {
	case s.unread && s.schema() == nil:
		return fmt.Errorf("%s is configured, but this binary does not include the storage-integrity module: it needs %s", k.key(), StorageIntegrityDistribution)
	case s.unread:
		return fmt.Errorf("%s was decoded before the init function of its module ran, and so not read: decode the configuration later", k.key())
	case len(s.Skipped) > 0:
		return fmt.Errorf("%s has the YAML tag !!null, so its content is not read: remove the tag", k.key())
	}
	return nil
}

// IsZero reports whether the section is the zero value of its type. The YAML
// encoders ask it for a struct with omitempty; without it they see a section as
// empty, because its fields are unexported, and leave out a Config that has
// nothing else. A section that was not read is not zero, so that encoding it fails.
func (s Section[K]) IsZero() bool {
	v := s.Value()
	return s.lost() == nil && (v == nil || reflect.ValueOf(v).IsZero())
}

// MarshalJSON writes the section, or null when no schema is registered. It fails
// for a section that was not read.
func (s Section[K]) MarshalJSON() ([]byte, error) {
	if err := s.lost(); err != nil {
		return nil, err
	}
	return json.Marshal(s.Value())
}

// MarshalYAML does the same for both YAML libraries.
func (s Section[K]) MarshalYAML() (any, error) { return s.Value(), s.lost() }

// validate refuses a section that was not read, and else runs the check of the
// schema.
func (s Section[K]) validate(cfg *Config) error {
	if err := s.lost(); err != nil {
		return err
	}
	if schema := s.schema(); schema != nil && schema.Validate != nil {
		return schema.Validate(cfg, s.Value())
	}
	return nil
}

func (s Section[K]) validateAgent(cfg *Config) error {
	if schema := s.schema(); schema != nil && schema.ValidateAgent != nil {
		return schema.ValidateAgent(cfg, s.Value())
	}
	return nil
}

func (s Section[K]) pluginNeeds(mode Mode) []PluginNeed {
	schema := s.schema()
	if schema == nil || schema.PluginNeeds == nil {
		return nil
	}
	return schema.PluginNeeds(mode, s.Value())
}

// StorageIntegrityEnabled reports whether the section storage_integrity turns
// storage integrity on. Without its schema it is off.
func (c *Config) StorageIntegrityEnabled() bool {
	schema := c.StorageIntegrity.schema()
	return schema != nil && schema.Enabled != nil && schema.Enabled(c.StorageIntegrity.Value())
}

// PluginNeeds lists the plugins that the module-owned sections need in the mode
// of c, those of storage_integrity first. housegate.New refuses a process in
// which no module brings one of them.
func (c *Config) PluginNeeds() []PluginNeed {
	return append(c.StorageIntegrity.pluginNeeds(c.Mode()), c.LtHash.pluginNeeds(c.Mode())...)
}
