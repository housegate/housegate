package proxy

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/plugin"
)

// terminalHooks blocks the first OnQueryComplete until release is closed,
// and reports every OnQuery that runs after that complete began.
type terminalHooks struct {
	plugin.NoopHooks
	mu         sync.Mutex
	queries    int
	completing chan struct{} // closed when the first OnQueryComplete begins
	release    chan struct{} // the first OnQueryComplete returns once closed
	overlapped chan string   // an OnQuery that ran while the first complete was running
	once       sync.Once
	blocking   bool
}

func (h *terminalHooks) OnQuery(_ context.Context, qctx *plugin.QueryContext) error {
	h.mu.Lock()
	h.queries++
	blocking := h.blocking
	h.mu.Unlock()
	if blocking {
		h.overlapped <- qctx.Query.ID
	}
	return nil
}

func (h *terminalHooks) OnQueryComplete(context.Context, chsession.Session) {
	first := false
	h.once.Do(func() { first = true })
	if !first {
		return
	}
	h.mu.Lock()
	h.blocking = true
	h.mu.Unlock()
	close(h.completing)
	<-h.release
	h.mu.Lock()
	h.blocking = false
	h.mu.Unlock()
}

// TestRelayAdmitsNoQueryWhileThePreviousTerminalHooksRun: a query's terminal
// hooks run before its terminal reaches the client, so a Query that arrives
// while they run was sent before that terminal and is rejected like any
// Query sent before the upstream completed the previous one. It never enters
// OnQuery while the previous query's OnQuerySuccess or OnQueryComplete still
// runs, so a per-session plugin slot (sitablestate's replica read, tested with
// the real plugin in the storage-integrity module) can never be overwritten by the
// next query and then ended by the previous query's complete.
func TestRelayAdmitsNoQueryWhileThePreviousTerminalHooksRun(t *testing.T) {
	owner := startFakeUpstream(t, func(c *fakeConn) {
		if !c.hello("owner") {
			return
		}
		for {
			if _, ok := c.query(); !ok || !c.data() {
				return
			}
			c.endOfStream()
		}
	})
	hooks := &terminalHooks{completing: make(chan struct{}), release: make(chan struct{}), overlapped: make(chan string, 1)}
	c := startFailoverRelay(t, owner.addr, nil, hooks, nil)
	c.mustHello("owner")
	c.sendQuery("q1", "SELECT 1")
	c.sendEmptyData()
	select {
	case <-hooks.completing:
	case <-time.After(10 * time.Second):
		t.Fatal("q1's OnQueryComplete did not run")
	}
	answer := make(chan *chproto.Exception, 1)
	go func() {
		c.sendQuery("q2", "SELECT 2", chproto.Setting{Key: auth.StatementTokenSettingKey, Value: "'tok'", Custom: true})
		_, exc, _ := c.answer()
		answer <- exc
	}()
	select {
	case id := <-hooks.overlapped:
		close(hooks.release)
		t.Fatalf("query %s entered OnQuery while q1's OnQueryComplete was still running", id)
	case exc := <-answer:
		close(hooks.release)
		if exc == nil || !strings.Contains(exc.Message, `client sent query "q2" before upstream completed query "q1"`) {
			t.Fatalf("q2 answered %v, want the rejection of a query sent before q1's terminal", exc)
		}
		if !chproto.HasSeqUnspentSuffix(exc.Message) {
			t.Fatalf("q2 is signed and never reached OnQuery, but its refusal %q lacks the unspent marker", exc.Message)
		}
	case <-time.After(10 * time.Second):
		close(hooks.release)
		t.Fatal("q2 was neither admitted nor rejected")
	}
	select {
	case <-c.done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not end after the rejected query")
	}
	hooks.mu.Lock()
	defer hooks.mu.Unlock()
	if hooks.queries != 1 {
		t.Fatalf("OnQuery ran %d times, want only q1's", hooks.queries)
	}
}

// TestRelayQueryValuesDoNotOutliveTheirQuery: Relay gives every Query packet a
// new QueryContext with a new Values map, so what a plugin stored for one query
// is not there for the next one of the same session.
func TestRelayQueryValuesDoNotOutliveTheirQuery(t *testing.T) {
	owner := startFakeUpstream(t, replicaServes)
	const key = "test.value"
	var found []any // what each query carried when its OnQuery began
	hooks := newPlanPlugin(func(qctx *plugin.QueryContext) {
		found = append(found, qctx.Values[key])
		qctx.Values[key] = qctx.Query.ID
	})
	c := startFailoverRelay(t, owner.addr, nil, hooks, nil)
	c.mustHello("replica")
	c.mustServe("q1", "SELECT 1")
	c.mustServe("q2", "SELECT 1")
	if len(found) != 2 || found[0] != nil || found[1] != nil {
		t.Fatalf("values found = %v, want none for either query", found)
	}
}

// TestActiveQueryHandoffToTerminalHooksIsAtomic: consuming the active query's
// terminal and marking its terminal hooks as running is one step. An
// observer racing the handoff never finds the relay idle while the handoff is
// under way: idle there would admit the next query into OnQuery before the
// previous query's completion.
func TestActiveQueryHandoffToTerminalHooksIsAtomic(t *testing.T) {
	r := &Relay{}
	const rounds = 200000
	var (
		round   atomic.Int64 // the handoff round under way, 0 when none
		stop    atomic.Bool
		idleMid atomic.Int64
		wg      sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			before := round.Load()
			_, active := r.currentActiveQuery()
			if !active && before != 0 && round.Load() == before {
				idleMid.Add(1)
			}
		}
	}()
	for i := int64(1); i <= rounds && idleMid.Load() == 0; i++ {
		if !r.beginActiveQuery("q1") {
			t.Fatal("beginActiveQuery refused on an idle relay")
		}
		round.Store(i)
		if _, _, active, _ := r.takeActiveQueryTerminal(); !active {
			t.Fatal("the active query was not taken")
		}
		round.Store(0)
		r.endTerminalHooks()
	}
	stop.Store(true)
	wg.Wait()
	if n := idleMid.Load(); n != 0 {
		t.Fatalf("the relay was observed idle %d time(s) during the handoff to the terminal hooks", n)
	}
}

// TestBeginActiveQueryRefusesWhileTerminalHooksRun: no query begins while the
// previous query's terminal hooks still own the session.
func TestBeginActiveQueryRefusesWhileTerminalHooksRun(t *testing.T) {
	r := &Relay{}
	if !r.beginActiveQuery("q1") {
		t.Fatal("beginActiveQuery refused on an idle relay")
	}
	if _, _, active, _ := r.takeActiveQueryTerminal(); !active {
		t.Fatal("the active query was not taken")
	}
	if r.beginActiveQuery("q2") {
		t.Fatal("q2 began while q1's terminal hooks were running")
	}
	if id, active := r.currentActiveQuery(); !active || id != "q1" {
		t.Fatalf("currentActiveQuery = %q, %v; want q1 while its terminal hooks run", id, active)
	}
	r.endTerminalHooks()
	if !r.beginActiveQuery("q2") {
		t.Fatal("q2 must begin once q1's terminal hooks returned")
	}
}
