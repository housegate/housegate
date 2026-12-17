package plugin

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
)

// everyEventPlugin implements the interface of every event.
type everyEventPlugin struct{ id int }

func (*everyEventPlugin) OnConnect(context.Context, chsession.Session) error { return nil }
func (*everyEventPlugin) OnDisconnect(chsession.Session)                     {}
func (*everyEventPlugin) OnHello(context.Context, chsession.Session, *chproto.ClientHello) error {
	return nil
}
func (*everyEventPlugin) OnHandshakeComplete(context.Context, chsession.Session, time.Duration) {}
func (*everyEventPlugin) OnQuery(context.Context, *QueryContext) error                          { return nil }
func (*everyEventPlugin) OnClientDataStrict(context.Context, *QueryContext, []byte) error       { return nil }
func (*everyEventPlugin) OnClientData(context.Context, *QueryContext, []byte) error             { return nil }
func (*everyEventPlugin) OnException(context.Context, chsession.Session, *chproto.Exception) error {
	return nil
}
func (*everyEventPlugin) OnQueryInputCompleteStrict(context.Context, *QueryContext) error { return nil }
func (*everyEventPlugin) OnQueryInputComplete(context.Context, *QueryContext)             {}
func (*everyEventPlugin) OnQueryAbort(context.Context, *QueryContext)                     {}
func (*everyEventPlugin) OnQuerySuccess(context.Context, chsession.Session, string)       {}
func (*everyEventPlugin) OnQueryComplete(context.Context, chsession.Session)              {}
func (*everyEventPlugin) OnClose(chsession.Session)                                       {}

// mustAssemble fails the test when Assemble refuses regs.
func mustAssemble(t *testing.T, m Manifest, regs ...Registration) *PluginChain {
	t.Helper()
	c, err := Assemble(m, regs)
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	return c
}

// requireAssembleError requires Assemble to refuse regs with an error that
// holds every fragment, and to return no chain with it.
func requireAssembleError(t *testing.T, m Manifest, regs []Registration, fragments ...string) {
	t.Helper()
	c, err := Assemble(m, regs)
	if err == nil {
		t.Fatal("Assemble accepted the registrations")
	}
	if c != nil {
		t.Error("Assemble returned a chain together with an error")
	}
	for _, fragment := range fragments {
		if !strings.Contains(err.Error(), fragment) {
			t.Errorf("err = %q, want it to contain %q", err, fragment)
		}
	}
}

func TestAssemble_OrdersByManifestNotRegistration(t *testing.T) {
	a, b, c := &everyEventPlugin{id: 1}, &everyEventPlugin{id: 2}, &everyEventPlugin{id: 3}
	m := Manifest{EventQuery: {"a", "b", "c"}}
	regs := []Registration{
		{Name: "a", Plugin: a, Events: []Event{EventQuery}},
		{Name: "b", Plugin: b, Events: []Event{EventQuery}},
		{Name: "c", Plugin: c, Events: []Event{EventQuery}},
	}
	for _, order := range [][]int{{0, 1, 2}, {2, 1, 0}, {1, 2, 0}} {
		chain := mustAssemble(t, m, regs[order[0]], regs[order[1]], regs[order[2]])
		if !slices.Equal(chain.QueryPlugins, []QueryPlugin{a, b, c}) {
			t.Errorf("registered as %v: query chain = %v, want a, b, c", order, chain.QueryPlugins)
		}
	}
}

func TestAssemble_SamePluginDifferentPositionsPerEvent(t *testing.T) {
	a, b, c := &everyEventPlugin{id: 1}, &everyEventPlugin{id: 2}, &everyEventPlugin{id: 3}
	chain := mustAssemble(t,
		Manifest{EventException: {"c", "a", "b"}, EventQuery: {"a", "b", "c"}},
		Registration{Name: "a", Plugin: a, Events: []Event{EventQuery, EventException}},
		Registration{Name: "b", Plugin: b, Events: []Event{EventQuery, EventException}},
		Registration{Name: "c", Plugin: c, Events: []Event{EventQuery, EventException}},
	)
	if !slices.Equal(chain.ExceptionPlugins, []ExceptionPlugin{c, a, b}) {
		t.Errorf("exception chain = %v, want c, a, b", chain.ExceptionPlugins)
	}
	if !slices.Equal(chain.QueryPlugins, []QueryPlugin{a, b, c}) {
		t.Errorf("query chain = %v, want a, b, c", chain.QueryPlugins)
	}
}

// A plugin joins only the events of its registration, even where it implements
// the interface of another event and the manifest lists it there.
func TestAssemble_SkipsUnregisteredNames(t *testing.T) {
	b := &everyEventPlugin{}
	chain := mustAssemble(t,
		Manifest{EventQuery: {"a", "b", "c"}, EventClose: {"b"}, EventHello: {"a"}},
		Registration{Name: "b", Plugin: b, Events: []Event{EventQuery}},
	)
	if !reflect.DeepEqual(chain, &PluginChain{QueryPlugins: []QueryPlugin{b}}) {
		t.Errorf("chain = %+v, want b on query only", chain)
	}
}

func TestAssemble_RejectsNameMissingFromManifest(t *testing.T) {
	p := &everyEventPlugin{}
	for name, m := range map[string]Manifest{
		"the manifest lists it for another event": {EventClose: {"audit"}, EventQuery: {"auth"}},
		"the manifest does not know it":           {EventQuery: {"auth"}},
		"the manifest is empty":                   nil,
	} {
		t.Run(name, func(t *testing.T) {
			requireAssembleError(t, m, []Registration{{Name: "audit", Plugin: p, Events: []Event{EventQuery}}},
				`plugin "audit"`, `event "query"`, "does not list", "add")
		})
	}
}

func TestAssemble_RejectsPluginWithoutInterface(t *testing.T) {
	var called []string
	requireAssembleError(t,
		Manifest{EventQuery: {"audit"}, EventClose: {"audit"}},
		[]Registration{{Name: "audit", Plugin: &fakeQueryPlugin{name: "audit", called: &called}, Events: []Event{EventQuery, EventClose}}},
		`plugin "audit"`, `event "close"`, "*plugin.fakeQueryPlugin", "plugin.ClosePlugin")
}

func TestAssemble_RejectsDuplicateRegistration(t *testing.T) {
	a, b := &everyEventPlugin{id: 1}, &everyEventPlugin{id: 2}
	m := Manifest{EventQuery: {"audit"}, EventClose: {"audit"}}
	// Also for different events: the plugin would be two instances, each of
	// which sees a part of the session.
	t.Run("two registrations", func(t *testing.T) {
		requireAssembleError(t, m, []Registration{
			{Name: "audit", Plugin: a, Events: []Event{EventClose}},
			{Name: "audit", Plugin: b, Events: []Event{EventQuery}},
		}, `plugin "audit"`, `["query"]`, "twice", "keep one")
	})
	t.Run("one registration lists the event twice", func(t *testing.T) {
		requireAssembleError(t, m, []Registration{
			{Name: "audit", Plugin: a, Events: []Event{EventClose, EventClose}},
		}, `plugin "audit"`, `event "close"`, "twice", "once")
	})
}

func TestAssemble_RejectsRegistrationWithoutEvents(t *testing.T) {
	requireAssembleError(t, Manifest{EventQuery: {"audit"}},
		[]Registration{{Name: "audit", Plugin: &everyEventPlugin{}}},
		`plugin "audit"`, "no event", "do not register")
}

// A duplicate is refused even when nothing is registered under the name.
func TestAssemble_RejectsDuplicateManifestName(t *testing.T) {
	requireAssembleError(t, Manifest{EventQuery: {"auth", "audit", "auth"}}, nil,
		`plugin "auth"`, `event "query"`, "twice", "remove")

	// Of several mistakes every start reports the same one.
	for range 50 {
		requireAssembleError(t, Manifest{EventQuery: {"b", "b"}, EventClose: {"a", "a"}, EventHello: {"c", "c"}}, nil, `event "close"`)
	}
}

func TestAssemble_RejectsUnknownEvent(t *testing.T) {
	p := &everyEventPlugin{}
	t.Run("in a registration", func(t *testing.T) {
		requireAssembleError(t, Manifest{EventQuery: {"audit"}},
			[]Registration{{Name: "audit", Plugin: p, Events: []Event{"qurey"}}},
			`plugin "audit"`, `unknown event "qurey"`, "plugin.Event")
	})
	t.Run("in the manifest", func(t *testing.T) {
		requireAssembleError(t, Manifest{"qurey": {"audit"}}, nil,
			`"audit"`, `unknown event "qurey"`, "plugin.Event")
	})
}

// funcPlugin is a plugin whose nil value is not a nil pointer.
type funcPlugin func(context.Context, *QueryContext) error

func (f funcPlugin) OnQuery(ctx context.Context, qctx *QueryContext) error { return f(ctx, qctx) }

func TestAssemble_RejectsNilPlugin(t *testing.T) {
	for name, tc := range map[string]struct {
		plugin any
		typ    string
	}{
		"nil pointer in an interface": {(*everyEventPlugin)(nil), "*plugin.everyEventPlugin"},
		"nil func in an interface":    {funcPlugin(nil), "plugin.funcPlugin"},
		"no plugin":                   {nil, "<nil>"},
	} {
		t.Run(name, func(t *testing.T) {
			requireAssembleError(t, Manifest{EventQuery: {"audit"}},
				[]Registration{{Name: "audit", Plugin: tc.plugin, Events: []Event{EventQuery}}},
				`plugin "audit"`, "query", "is nil", tc.typ, "only when")
		})
	}
}

// Every field of PluginChain has an event that fills it, and no other field.
func TestAssemble_FillsEveryChainField(t *testing.T) {
	p := &everyEventPlugin{}
	filled := map[string]Event{}
	for _, event := range []Event{
		EventConn, EventHello, EventHandshakeComplete, EventQuery, EventStrictData, EventData, EventException,
		EventQueryInputCompleteStrict, EventQueryInputComplete, EventQueryAbort, EventQuerySuccess, EventQueryComplete, EventClose,
	} {
		chain := reflect.ValueOf(mustAssemble(t, Manifest{event: {"p"}}, Registration{Name: "p", Plugin: p, Events: []Event{event}})).Elem()
		n := 0
		for i := range chain.NumField() {
			if chain.Field(i).Len() == 0 {
				continue
			}
			n++
			field := chain.Type().Field(i).Name
			if other, ok := filled[field]; ok {
				t.Errorf("events %q and %q both fill %s", other, event, field)
			}
			filled[field] = event
		}
		if n != 1 {
			t.Errorf("event %q fills %d fields, want 1", event, n)
		}
	}
	for i := range reflect.TypeFor[PluginChain]().NumField() {
		if field := reflect.TypeFor[PluginChain]().Field(i).Name; filled[field] == "" {
			t.Errorf("no event fills PluginChain.%s", field)
		}
	}
}

// An AgentPrepare plan suspends the query chain at an index. The chain that
// Assemble builds resumes at the next plugin of the manifest.
func TestAssemble_ContinuationIndexIsStable(t *testing.T) {
	var called []string
	query := func(name string) Registration {
		return Registration{Name: name, Plugin: &fakeQueryPlugin{name: name, called: &called}, Events: []Event{EventQuery}}
	}
	chain := mustAssemble(t,
		Manifest{EventQuery: {"first", "unregistered", "prepare", "next", "last"}},
		query("last"), query("next"),
		Registration{Name: "prepare", Plugin: &prepareQueryPlugin{name: "prepare", called: &called}, Events: []Event{EventQuery}},
		query("first"),
	)
	qctx := &QueryContext{Session: newFakeSession(), Query: &chproto.Query{Body: "SELECT 1"}}
	if err := chain.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}
	if want := []string{"first", "prepare"}; !slices.Equal(called, want) {
		t.Fatalf("before the continuation: called %q, want %q", called, want)
	}
	if err := chain.ResumeQuery(context.Background(), qctx); err != nil {
		t.Fatalf("ResumeQuery: %v", err)
	}
	if want := []string{"first", "prepare", "next", "last"}; !slices.Equal(called, want) {
		t.Fatalf("after the continuation: called %q, want %q", called, want)
	}
}
