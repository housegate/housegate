package plugin

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
)

// Event names one hook point of a PluginChain. Each event has one plugin
// interface and fills one field of the chain.
type Event string

const (
	EventConn                     Event = "conn"                        // ConnLifecyclePlugin
	EventHello                    Event = "hello"                       // HelloPlugin
	EventHandshakeComplete        Event = "handshake_complete"          // HandshakeCompletePlugin
	EventQuery                    Event = "query"                       // QueryPlugin
	EventStrictData               Event = "strict_data"                 // StrictDataPlugin
	EventData                     Event = "data"                        // DataPlugin
	EventException                Event = "exception"                   // ExceptionPlugin
	EventQueryInputCompleteStrict Event = "query_input_complete_strict" // QueryInputCompleteStrictPlugin
	EventQueryInputComplete       Event = "query_input_complete"        // QueryInputCompletePlugin
	EventQueryAbort               Event = "query_abort"                 // QueryAbortPlugin
	EventQuerySuccess             Event = "query_success"               // QuerySuccessPlugin
	EventQueryComplete            Event = "query_complete"              // QueryCompletePlugin
	EventClose                    Event = "close"                       // ClosePlugin
)

// Manifest lists, for each event, the names of the plugins that may join it in
// the order in which they run. The order of one event says nothing about
// another event.
type Manifest map[Event][]string

// Registration places one plugin in a chain. The plugin joins exactly the
// events in Events. Assemble does not report an event whose interface the
// plugin implements and Events leaves out: some plugins join an event only
// under some configurations.
type Registration struct {
	Name   string // the plugin's name in the manifest
	Plugin any
	Events []Event
}

// eventSlots appends a plugin to the field of PluginChain that its event fills.
var eventSlots = map[Event]func(*PluginChain, any) error{
	EventConn:              slot(func(c *PluginChain) *[]ConnLifecyclePlugin { return &c.ConnLifecyclePlugins }),
	EventHello:             slot(func(c *PluginChain) *[]HelloPlugin { return &c.HelloPlugins }),
	EventHandshakeComplete: slot(func(c *PluginChain) *[]HandshakeCompletePlugin { return &c.HandshakeCompletePlugins }),
	EventQuery:             slot(func(c *PluginChain) *[]QueryPlugin { return &c.QueryPlugins }),
	EventStrictData:        slot(func(c *PluginChain) *[]StrictDataPlugin { return &c.StrictDataPlugins }),
	EventData:              slot(func(c *PluginChain) *[]DataPlugin { return &c.DataPlugins }),
	EventException:         slot(func(c *PluginChain) *[]ExceptionPlugin { return &c.ExceptionPlugins }),
	EventQueryInputCompleteStrict: slot(func(c *PluginChain) *[]QueryInputCompleteStrictPlugin {
		return &c.QueryInputCompleteStrictPlugins
	}),
	EventQueryInputComplete: slot(func(c *PluginChain) *[]QueryInputCompletePlugin { return &c.QueryInputCompletePlugins }),
	EventQueryAbort:         slot(func(c *PluginChain) *[]QueryAbortPlugin { return &c.QueryAbortPlugins }),
	EventQuerySuccess:       slot(func(c *PluginChain) *[]QuerySuccessPlugin { return &c.QuerySuccessPlugins }),
	EventQueryComplete:      slot(func(c *PluginChain) *[]QueryCompletePlugin { return &c.QueryCompletePlugins }),
	EventClose:              slot(func(c *PluginChain) *[]ClosePlugin { return &c.ClosePlugins }),
}

func slot[T any](field func(*PluginChain) *[]T) func(*PluginChain, any) error {
	return func(c *PluginChain, p any) error {
		typed, ok := p.(T)
		if !ok {
			return fmt.Errorf("%T does not implement %s", p, reflect.TypeFor[T]())
		}
		*field(c) = append(*field(c), typed)
		return nil
	}
}

// Assemble builds a chain from regs. Each plugin takes, in every event it is
// registered for, the position that its name has in m for that event; the order
// of regs does not matter. A name in m without a registration is skipped.
//
// It returns an error, and no chain, for an event that does not exist, a name
// that m lists twice for one event, a nil plugin (a nil value in Plugin
// included), a registration without events, a second registration of a name, an
// event listed twice in one registration, a name that m does not list for an
// event it is registered for, and a plugin that does not implement the interface
// of its event. One registration per name means that one instance serves all the
// events of a plugin.
func Assemble(m Manifest, regs []Registration) (*PluginChain, error) {
	events := slices.Sorted(maps.Keys(m)) // sorted, so the error does not vary
	for _, event := range events {
		if eventSlots[event] == nil {
			return nil, fmt.Errorf("the manifest lists %q for the unknown event %q: use a plugin.Event constant", m[event], event)
		}
		for i, name := range m[event] {
			if slices.Contains(m[event][:i], name) {
				return nil, fmt.Errorf("the manifest lists plugin %q twice for event %q: remove one of the two", name, event)
			}
		}
	}

	registered := map[string]Registration{}
	for _, reg := range regs {
		if isNil(reg.Plugin) {
			return nil, fmt.Errorf("plugin %q, registered for the events %q, is nil (%T): register a plugin only when it is built", reg.Name, reg.Events, reg.Plugin)
		}
		if len(reg.Events) == 0 {
			return nil, fmt.Errorf("plugin %q is registered for no event: list the events it joins, or do not register it", reg.Name)
		}
		if _, ok := registered[reg.Name]; ok {
			return nil, fmt.Errorf("plugin %q is registered twice, the second time for the events %q: keep one registration with all its events", reg.Name, reg.Events)
		}
		registered[reg.Name] = reg
		for i, event := range reg.Events {
			if eventSlots[event] == nil {
				return nil, fmt.Errorf("plugin %q is registered for the unknown event %q: use a plugin.Event constant", reg.Name, event)
			}
			if !slices.Contains(m[event], reg.Name) {
				return nil, fmt.Errorf("plugin %q is registered for event %q, but the manifest does not list it there: add the name at its position in the manifest, or remove the event from the registration", reg.Name, event)
			}
			if slices.Contains(reg.Events[:i], event) {
				return nil, fmt.Errorf("plugin %q is registered twice for event %q: list the event once", reg.Name, event)
			}
		}
	}

	chain := &PluginChain{}
	for _, event := range events {
		for _, name := range m[event] {
			reg, ok := registered[name]
			if !ok || !slices.Contains(reg.Events, event) {
				continue
			}
			if err := eventSlots[event](chain, reg.Plugin); err != nil {
				return nil, fmt.Errorf("plugin %q is registered for event %q, but %w: implement it, or remove the event from the registration", name, event, err)
			}
		}
	}
	return chain, nil
}

// isNil reports whether p is nil or holds a nil value, which an any hides.
func isNil(p any) bool {
	v := reflect.ValueOf(p)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}
