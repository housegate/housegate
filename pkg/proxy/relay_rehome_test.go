package proxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/plugins/agent"
	"github.com/housegate/housegate/pkg/plugins/sessionstate"
)

// The rehome tests run the agent's relay with its rehome plugin between a
// scripted client and two fake indexers: home hosts db1, where every session
// starts, and host hosts failoverDB (db2).

// laterPlugin stands for the plugins that run after rehome. It records their
// hooks, and refuses the statement refuse.
type laterPlugin struct {
	refuse string

	mu    sync.Mutex
	hooks []string
}

func (p *laterPlugin) note(hook string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.hooks = append(p.hooks, hook)
}

// take returns the hooks since the last call.
func (p *laterPlugin) take() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	hooks := p.hooks
	p.hooks = nil
	return hooks
}

func (p *laterPlugin) OnQuery(_ context.Context, qctx *plugin.QueryContext) error {
	p.note("query " + qctx.Query.ID)
	if p.refuse != "" && qctx.Query.Body == p.refuse {
		return errors.New("refused by a later plugin")
	}
	return nil
}

func (p *laterPlugin) OnQueryAbort(_ context.Context, qctx *plugin.QueryContext) {
	p.note("abort " + qctx.Query.ID)
}

func (p *laterPlugin) OnQuerySuccess(_ context.Context, _ chsession.Session, queryID string) {
	p.note("success " + queryID)
}

func (p *laterPlugin) OnQueryComplete(context.Context, chsession.Session) { p.note("complete") }

// chainOf runs every plugin in each event it has a hook for, in this order.
func chainOf(plugins ...any) *plugin.PluginChain {
	c := &plugin.PluginChain{}
	for _, p := range plugins {
		if h, ok := p.(plugin.HelloPlugin); ok {
			c.HelloPlugins = append(c.HelloPlugins, h)
		}
		if h, ok := p.(plugin.QueryPlugin); ok {
			c.QueryPlugins = append(c.QueryPlugins, h)
		}
		if h, ok := p.(plugin.ExceptionPlugin); ok {
			c.ExceptionPlugins = append(c.ExceptionPlugins, h)
		}
		if h, ok := p.(plugin.QueryAbortPlugin); ok {
			c.QueryAbortPlugins = append(c.QueryAbortPlugins, h)
		}
		if h, ok := p.(plugin.QuerySuccessPlugin); ok {
			c.QuerySuccessPlugins = append(c.QuerySuccessPlugins, h)
		}
		if h, ok := p.(plugin.QueryCompletePlugin); ok {
			c.QueryCompletePlugins = append(c.QueryCompletePlugins, h)
		}
		if h, ok := p.(plugin.ClosePlugin); ok {
			c.ClosePlugins = append(c.ClosePlugins, h)
		}
	}
	return c
}

// startRehomeRelay runs a relay for one session on home, whose registry places
// db2 at the address host, and returns its client end after the hello. The
// plugins later run after rehome.
func startRehomeRelay(t *testing.T, home *fakeUpstream, host string, f UpstreamFailover, later ...any) *failoverClient {
	t.Helper()
	reg := network.NewInMemoryNetworkState()
	for id, addr := range map[uint64]string{1: home.addr, 2: host} {
		name, port, err := net.SplitHostPort(addr)
		if err != nil {
			t.Fatal(err)
		}
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil {
			t.Fatal(err)
		}
		reg.IndexerInfos[id] = network.IndexerInfo{IndexerId: id, IndexerUrl: name, ClickhouseProxyPort: uint16(n)}
	}
	reg.DatabaseInfos["db1"] = network.DatabaseInfo{DatabaseId: "db1", IndexerId: 1}
	reg.DatabaseInfos[failoverDB] = network.DatabaseInfo{DatabaseId: failoverDB, IndexerId: 2}

	dial := func(ctx context.Context, addr string) (*chproto.Codec, error) {
		return dialFailoverCandidate(ctx, addr, nil)
	}
	hooks := chainOf(append([]any{&sessionstate.Plugin{}, &agent.Rehomer{
		Selector: &agent.Selector{Topology: reg, Databases: reg, Access: reg},
		Dial:     dial,
		Timeout:  5 * time.Second,
	}}, later...)...)

	// TCP, not net.Pipe: the relay answers a refused query before it reads the
	// client's terminator, and an unbuffered pipe would block both ends.
	clientEnd, relayEnd := tcpConnPair(t)
	t.Cleanup(func() { _ = clientEnd.Close() })
	r := withRefusalHooks(NewRelay(chsession.New(1, relayEnd), hooks, nil, func(ctx context.Context, _ chsession.Session) (*chproto.Codec, error) {
		up, err := dial(ctx, home.addr)
		if err != nil || home.closing == nil {
			return up, err
		}
		return chproto.NewCodec(lateClose{up.Conn().(net.Conn), home.closing}, chproto.DirToUpstream), nil
	}))
	r.failover = f
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	c := &failoverClient{t: t, conn: clientEnd, codec: chproto.NewCodec(clientEnd, chproto.DirToUpstream), relay: r, done: make(chan error, 1)}
	go func() { c.done <- r.Run(ctx) }()
	if name, err := c.hello("db1"); err != nil || name != "home" {
		t.Fatalf("hello = %q, %v; want the ServerHello of home", name, err)
	}
	return c
}

// lateClose is a connection that closes only once when is closed.
type lateClose struct {
	net.Conn
	when <-chan struct{}
}

func (c lateClose) Close() error {
	<-c.when
	return c.Conn.Close()
}

// servesAs answers the hello as name and every query with EndOfStream, except
// those that refuse answers with an Exception.
func servesAs(name string, refuse func(q *chproto.Query) *chproto.ClientError) func(*fakeConn) {
	return func(c *fakeConn) {
		if !c.hello(name) {
			return
		}
		for {
			q, ok := c.query()
			if !ok || !c.data() {
				return
			}
			if refuse != nil {
				if refusal := refuse(q); refusal != nil {
					c.exception(refusal.Code, refusal.Message)
					continue
				}
			}
			c.endOfStream()
		}
	}
}

// cancel reads the client's Cancel packet.
func (c *fakeConn) cancel() bool {
	pkt, err := c.codec.ReadPacket()
	return err == nil && pkt.Type == uint64(chproto.ClientCancelCode)
}

func (c *failoverClient) sendCancel() {
	c.t.Helper()
	if err := c.codec.WriteRawPacket([]byte{byte(chproto.ClientCancelCode)}); err != nil {
		c.t.Fatalf("write the Cancel: %v", err)
	}
}

// mustComplete runs sql and wants nothing but an EndOfStream.
func (c *failoverClient) mustComplete(id, sql string) {
	c.t.Helper()
	c.sendQuery(id, sql)
	c.sendEmptyData()
	c.mustEnd(id, sql)
}

// mustEnd wants nothing but an EndOfStream for the query it sent last.
func (c *failoverClient) mustEnd(id, sql string) {
	c.t.Helper()
	if types, exc, err := c.answer(); err != nil || exc != nil || len(types) != 1 {
		c.t.Fatalf("%s %s: answer %v, exception %v, err %v; want an EndOfStream", id, sql, types, exc, err)
	}
}

// mustFail runs sql and wants an Exception with code whose message contains
// text. The session goes on.
func (c *failoverClient) mustFail(id, sql string, code int32, text string) {
	c.t.Helper()
	types, exc, err := c.run(id, sql)
	if err != nil || exc == nil || len(types) != 1 || int32(exc.Code) != code || !strings.Contains(exc.Message, text) {
		c.t.Fatalf("%s %s: answer %v, exception %+v, err %v; want code %d with %q", id, sql, types, exc, err, code, text)
	}
}

// requireQueries wants the ids and bodies of the queries f got, over all
// connections.
func requireQueries(t *testing.T, name string, f *fakeUpstream, want ...string) {
	t.Helper()
	_, queries := f.seen()
	got := make([]string, len(queries))
	for i, q := range queries {
		got[i] = q.ID + " " + q.Body
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s got the queries %q, want %q", name, got, want)
	}
}

// The host answers the client's USE, once, and the statements that follow. A
// USE of the first database moves the session back.
func TestRehome_TheHostServesTheSessionAfterAUse(t *testing.T) {
	home := startFakeUpstream(t, servesAs("home", nil))
	host := startFakeUpstream(t, servesAs("host", nil))
	c := startRehomeRelay(t, home, host.addr, nil)

	c.mustComplete("q1", "SELECT 1")
	c.mustComplete("q2", "USE db2")
	c.mustComplete("q3", "SELECT 2")
	requireQueries(t, "home", home, "q1 SELECT 1")
	requireQueries(t, "host", host, "q2 USE db2", "q3 SELECT 2")
	if db := c.relay.sess.State().LogicalDatabaseName(); db != failoverDB {
		t.Fatalf("session database = %q, want %q without a replica failover too", db, failoverDB)
	}

	c.mustComplete("q4", "USE db1")
	c.mustComplete("q5", "SELECT 3")
	requireQueries(t, "home", home, "q1 SELECT 1", "q4 USE db1", "q5 SELECT 3")
	requireQueries(t, "host", host, "q2 USE db2", "q3 SELECT 2")
	for name, f := range map[string]*fakeUpstream{"db1": home, "db2": host} {
		hellos, _ := f.seen()
		if last := hellos[len(hellos)-1]; last.Database != name || last.User != "default" || last.Name != "client" {
			t.Errorf("the last hello at the host of %s = %+v", name, last)
		}
	}
}

// Whatever keeps the session from moving, the client gets one Exception for its
// USE, and its connection to the first indexer goes on.
func TestRehome_AFailedMoveEndsOnlyTheUse(t *testing.T) {
	refusal := &chproto.ClientError{Code: chproto.CodeAccessDenied, Message: "DB::Exception: no access to db2"}
	refusing := startFakeUpstream(t, servesAs("host", func(*chproto.Query) *chproto.ClientError { return refusal }))
	for _, tc := range []struct {
		name, host string
		first      string // a statement before the USE
		code       int32
		text       string
	}{
		{name: "the host refuses the USE", host: refusing.addr, code: refusal.Code, text: refusal.Message},
		{name: "the host is down", host: closedAddr(t), code: chproto.CodeNetworkError, text: "the session is unchanged"},
		{name: "the session holds state", host: refusing.addr, first: "SET max_threads = 1", code: chproto.CodeQueryIsProhibited, text: "reconnect with --database db2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := startFakeUpstream(t, servesAs("home", nil))
			c := startRehomeRelay(t, home, tc.host, nil)
			want := []string{"q2 SELECT 1"}
			if tc.first != "" {
				c.mustComplete("q0", tc.first)
				want = []string{"q0 " + tc.first, "q2 SELECT 1"}
			}
			c.mustFail("q1", "USE db2", tc.code, tc.text)
			c.mustComplete("q2", "SELECT 1")
			requireQueries(t, "home", home, want...)
			if hellos, _ := home.seen(); len(hellos) != 1 {
				t.Fatalf("home got %d hellos, want the session's first connection to go on", len(hellos))
			}
			if db := c.relay.sess.State().LogicalDatabaseName(); db != "db1" {
				t.Fatalf("session database = %q, want db1", db)
			}
		})
	}
}

// The plugins after rehome see a USE that moves the session like any other
// query, and one of them can still refuse it: the host is asked only once all
// of them let it through.
func TestRehome_TheOtherPluginsSeeAnOrdinaryQuery(t *testing.T) {
	home := startFakeUpstream(t, servesAs("home", nil))
	refuseOnce := &chproto.ClientError{Code: chproto.CodeAccessDenied, Message: "no access yet"}
	host := startFakeUpstream(t, servesAs("host", func(q *chproto.Query) *chproto.ClientError {
		if q.ID == "q1" {
			return refuseOnce
		}
		return nil
	}))
	later := &laterPlugin{}
	c := startRehomeRelay(t, home, host.addr, nil, later)
	c.mustFail("q1", "USE db2", refuseOnce.Code, refuseOnce.Message)
	if got, want := later.take(), []string{"query q1", "abort q1", "complete"}; !slices.Equal(got, want) {
		t.Errorf("hooks of a USE that the host refused = %q, want %q", got, want)
	}
	c.mustComplete("q2", "USE db2")
	if got, want := later.take(), []string{"query q2", "success q2", "complete"}; !slices.Equal(got, want) {
		t.Errorf("hooks of a USE that the host accepted = %q, want %q", got, want)
	}

	home = startFakeUpstream(t, servesAs("home", nil))
	host = startFakeUpstream(t, servesAs("host", nil))
	c = startRehomeRelay(t, home, host.addr, nil, &laterPlugin{refuse: "USE db2"})
	c.mustFail("q1", "USE db2", chproto.CodePluginRefusal, "refused by a later plugin")
	c.mustComplete("q2", "SELECT 1")
	requireQueries(t, "home", home, "q2 SELECT 1")
	if hellos, _ := host.seen(); len(hellos) != 0 {
		t.Fatalf("the host got %d hellos for a USE that a plugin refused, want none", len(hellos))
	}
}

// A statement that can leave state on its server keeps the session there unless
// it is known to have left none. ClickHouse keeps the temporary table of a
// CREATE ... AS SELECT that failed, and the setting of a PARALLEL WITH whose other
// statement failed, and a canceled statement may have taken effect.
func TestRehome_WhichStatementsKeepTheSession(t *testing.T) {
	const fill = "CREATE TEMPORARY TABLE t AS SELECT throwIf(number = 5) FROM numbers(10)"
	for _, tc := range []struct {
		name, statement string
		failure         *chproto.Exception // how home ends it; nil: EndOfStream
		canceled        bool
		held            string // why the session stays; "": it moves
	}{
		{name: "a SET", statement: "SET max_threads = 1", held: "(SET)"},
		{name: "a SET that failed", statement: "SET no_such_setting = 1",
			failure: &chproto.Exception{Code: 115, Message: "DB::Exception: Unknown setting", Stack: "0. clickhouse"}},
		{name: "a canceled SET", statement: "SET max_threads = 1", canceled: true, held: "(SET)"},
		{name: "a temporary table", statement: fill, held: "(a temporary table)"},
		{name: "a temporary table whose creation failed", statement: fill,
			failure: &chproto.Exception{Code: 395, Message: "DB::Exception: Value passed to 'throwIf' function is non-zero", Stack: "0. clickhouse"},
			held:    "(a temporary table, which its failed creation may have left)"},
		{name: "a temporary table that the server's housegate refused", statement: fill,
			failure: exceptionForPluginError(errors.New("statement type not allowed"))},
		{name: "a SET beside a statement that failed", statement: "SELECT 1 PARALLEL WITH SET max_threads = 1",
			failure: &chproto.Exception{Code: 80, Message: "DB::Exception: Query SELECT 1 can't be combined with other queries", Stack: "0. clickhouse"},
			held:    "(a PARALLEL WITH statement)"},
		{name: "a PARALLEL WITH that the server's housegate refused", statement: "SELECT 1 PARALLEL WITH SET max_threads = 1",
			failure: exceptionForPluginError(errors.New("statement is not supported"))},
		// Without a stack trace, which the client can turn off.
		{name: "a temporary table whose creation failed with the code of such a refusal", statement: fill,
			failure: &chproto.Exception{Code: 403, Message: "DB::Exception: Cannot determine join keys"},
			held:    "(a temporary table, which its failed creation may have left)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := startFakeUpstream(t, func(c *fakeConn) {
				if !c.hello("home") {
					return
				}
				for {
					q, ok := c.query()
					if !ok || !c.data() {
						return
					}
					switch {
					case q.ID != "q1":
					case tc.failure != nil:
						_ = c.codec.WriteException(tc.failure)
						continue
					case tc.canceled && !c.cancel():
						return
					}
					c.endOfStream()
				}
			})
			host := startFakeUpstream(t, servesAs("host", nil))
			c := startRehomeRelay(t, home, host.addr, nil)
			switch {
			case tc.failure != nil:
				c.mustFail("q1", tc.statement, int32(tc.failure.Code), tc.failure.Message)
			case tc.canceled:
				c.sendQuery("q1", tc.statement)
				c.sendEmptyData()
				c.sendCancel()
				c.mustEnd("q1", tc.statement)
			default:
				c.mustComplete("q1", tc.statement)
			}
			if tc.held != "" {
				c.mustFail("q2", "USE db2", chproto.CodeQueryIsProhibited, tc.held)
				c.mustComplete("q3", "SELECT 1")
				requireQueries(t, "host", host)
				return
			}
			c.mustComplete("q2", "USE db2")
			c.mustComplete("q3", "SELECT 1")
			requireQueries(t, "host", host, "q2 USE db2", "q3 SELECT 1")
		})
	}
}

// A Cancel sent while the session moves finds the USE already answered, like
// any Cancel that loses the race against the end of its query: the client was
// told that the USE took effect, and its next statement runs in the new
// database.
func TestRehome_ACancelDuringTheMoveFindsTheUseAnswered(t *testing.T) {
	canceled := make(chan struct{})
	home := startFakeUpstream(t, servesAs("home", nil))
	host := startFakeUpstream(t, func(c *fakeConn) {
		if !c.hello("host") {
			return
		}
		if _, ok := c.query(); !ok || !c.data() {
			return
		}
		<-canceled
		c.endOfStream()
		if !c.cancel() { // an idle server ignores it
			return
		}
		if _, ok := c.query(); ok && c.data() {
			c.endOfStream()
		}
		c.drain()
	})
	c := startRehomeRelay(t, home, host.addr, nil)
	c.sendQuery("q1", "USE db2")
	c.sendEmptyData()
	c.sendCancel()
	close(canceled)
	c.mustEnd("q1", "USE db2")
	c.mustComplete("q2", "SELECT 1")
	requireQueries(t, "host", host, "q1 USE db2", "q2 SELECT 1")
	requireQueries(t, "home", home)
}

// After a move, a replica failover works for the new database: its replicas are
// looked up, the session is reopened in it, and the failed owner is the host
// the session moved to.
func TestRehome_ReplicaFailoverFollowsTheMove(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		owner        func(*fakeConn)
	}{
		{"the new owner is quarantined", "owner_quarantined", ownerQuarantined},
		{"the new owner goes away", "owner_unreachable", func(c *fakeConn) {
			if !c.hello("host") {
				return
			}
			for {
				if q, ok := c.query(); !ok || !c.data() || strings.HasPrefix(q.Body, "SELECT") {
					return
				}
				c.endOfStream()
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := startFakeUpstream(t, servesAs("home", nil))
			host := startFakeUpstream(t, tc.owner)
			replica := startFakeUpstream(t, replicaServes)
			f := &fakeFailover{candidates: []string{replica.addr}}
			c := startRehomeRelay(t, home, host.addr, f)
			c.mustComplete("q1", "USE db2")
			c.mustServe("q2", "SELECT count() FROM t")

			requireQueries(t, "replica", replica, "q2 SELECT count() FROM t")
			hellos, _ := replica.seen()
			if len(hellos) != 1 || hellos[0].Database != failoverDB {
				t.Fatalf("replica hellos = %+v, want one for %s", hellos, failoverDB)
			}
			asked, reports := f.state()
			if len(asked) != 1 || asked[0] != failoverDB || len(reports) != 1 || reports[0] != failoverDB+" "+tc.reason+" "+replica.addr {
				t.Fatalf("asked %v, reports %v", asked, reports)
			}
			if from := f.failedOwners(); len(from) != 1 || from[0] != host.addr {
				t.Fatalf("failed owners = %q, want the host %s the session had moved to", from, host.addr)
			}
			requireQueries(t, "home", home)
		})
	}
}

// A move closes the connection that the session leaves, and the relay may see
// that only once the client's next statement is under way at the host. It is no
// failure of that statement: the statement runs once, and no replica gets it.
func TestRehome_TheEndOfTheOldConnectionFailsNoLaterRead(t *testing.T) {
	home := startFakeUpstream(t, servesAs("home", nil))
	home.closing = make(chan struct{})
	host := startFakeUpstream(t, func(c *fakeConn) {
		if !c.hello("host") {
			return
		}
		if _, ok := c.query(); !ok || !c.data() {
			return
		}
		c.endOfStream()
		if _, ok := c.query(); !ok || !c.data() {
			return
		}
		close(home.closing)
		c.endOfStream()
		c.drain()
	})
	replica := startFakeUpstream(t, replicaServes)
	f := &fakeFailover{candidates: []string{replica.addr}}
	c := startRehomeRelay(t, home, host.addr, f)
	c.mustComplete("q1", "USE db2")
	c.mustComplete("q2", "SELECT 1")
	requireNoFailover(t, f)
	requireQueries(t, "host", host, "q1 USE db2", "q2 SELECT 1")
	requireQueries(t, "replica", replica)
}

// After a failover the session is on a replica of db2. While the owner is
// down, a USE of db2 is answered by that replica, as the reads are.
func TestRehome_AReplicaAnswersAUseOfItsDatabaseWhileTheOwnerIsDown(t *testing.T) {
	home := startFakeUpstream(t, servesAs("home", nil))
	replica := startFakeUpstream(t, replicaServes)
	f := &fakeFailover{candidates: []string{replica.addr}}
	var host *fakeUpstream
	host = startFakeUpstream(t, func(c *fakeConn) {
		if !c.hello("host") {
			return
		}
		for {
			q, ok := c.query()
			if !ok || !c.data() {
				return
			}
			if strings.HasPrefix(q.Body, "SELECT") {
				_ = host.ln.Close() // the owner goes down
				return
			}
			c.endOfStream()
		}
	})
	c := startRehomeRelay(t, home, host.addr, f)
	c.mustComplete("q1", "USE db2")
	c.mustServe("q2", "SELECT 1")
	c.mustServe("q3", "USE db2")
	c.mustServe("q4", "SELECT 2")
	requireQueries(t, "replica", replica, "q2 SELECT 1", "q3 USE db2", "q4 SELECT 2")

	// A USE of another database still moves the session.
	c.mustComplete("q5", "USE db1")
	c.mustComplete("q6", "SELECT 3")
	requireQueries(t, "home", home, "q5 USE db1", "q6 SELECT 3")
}

// movePlanPlugin installs a MoveUpstream plan and, for some queries, a second plan.
type movePlanPlugin struct {
	moved bool
	err   error
	also  func(*plugin.QueryContext)
	runs  int
}

func (p *movePlanPlugin) OnQuery(_ context.Context, qctx *plugin.QueryContext) error {
	if qctx.Query.Body != "USE db2" {
		return nil
	}
	qctx.MoveUpstream = func(context.Context) (bool, error) { p.runs++; return p.moved, p.err }
	if p.also != nil {
		p.also(qctx)
	}
	return nil
}

// TestRelay_MoveUpstreamPlan covers the contract of QueryContext.MoveUpstream:
// what each result means for the query, and that it excludes every other plan.
func TestRelay_MoveUpstreamPlan(t *testing.T) {
	start := func(t *testing.T, p *movePlanPlugin) (*failoverClient, *laterPlugin, *fakeUpstream) {
		home := startFakeUpstream(t, servesAs("home", nil))
		later := &laterPlugin{}
		clientEnd, relayEnd := tcpConnPair(t)
		t.Cleanup(func() { _ = clientEnd.Close() })
		r := NewRelay(chsession.New(1, relayEnd), chainOf(p, later), nil, func(ctx context.Context, _ chsession.Session) (*chproto.Codec, error) {
			return dialFailoverCandidate(ctx, home.addr, nil)
		})
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		t.Cleanup(cancel)
		c := &failoverClient{t: t, conn: clientEnd, codec: chproto.NewCodec(clientEnd, chproto.DirToUpstream), relay: r, done: make(chan error, 1)}
		go func() { c.done <- r.Run(ctx) }()
		if _, err := c.hello("db1"); err != nil {
			t.Fatal(err)
		}
		return c, later, home
	}

	t.Run("moved", func(t *testing.T) {
		p := &movePlanPlugin{moved: true}
		c, later, home := start(t, p)
		c.mustComplete("q1", "USE db2")
		c.mustComplete("q2", "SELECT 1")
		requireQueries(t, "home", home, "q2 SELECT 1")
		if got, want := later.take(), []string{"query q1", "success q1", "complete", "query q2", "success q2", "complete"}; !slices.Equal(got, want) || p.runs != 1 {
			t.Errorf("hooks = %q, want %q; the plan ran %d times", got, want, p.runs)
		}
	})
	t.Run("not moved", func(t *testing.T) {
		p := &movePlanPlugin{}
		c, later, home := start(t, p)
		c.mustComplete("q1", "USE db2")
		requireQueries(t, "home", home, "q1 USE db2")
		if got, want := later.take(), []string{"query q1", "success q1", "complete"}; !slices.Equal(got, want) || p.runs != 1 {
			t.Errorf("hooks = %q, want %q; the plan ran %d times", got, want, p.runs)
		}
	})
	t.Run("failed", func(t *testing.T) {
		p := &movePlanPlugin{err: errors.New("no such host")}
		c, later, home := start(t, p)
		c.mustFail("q1", "USE db2", chproto.CodePluginRefusal, "no such host")
		c.mustComplete("q2", "SELECT 1")
		requireQueries(t, "home", home, "q2 SELECT 1")
		if got, want := later.take(), []string{"query q1", "abort q1", "complete", "query q2", "success q2", "complete"}; !slices.Equal(got, want) || p.runs != 1 {
			t.Errorf("hooks = %q, want %q; the plan ran %d times", got, want, p.runs)
		}
	})
	for name, also := range map[string]func(*plugin.QueryContext){
		"AgentPrepare": func(q *plugin.QueryContext) {
			persist := func(context.Context, plugin.PreparedAgentQuery) error { return nil }
			q.AgentPrepare = &plugin.AgentPreparePlan{
				Prepare:              func(context.Context) (plugin.PreparedAgentQuery, error) { return plugin.PreparedAgentQuery{}, nil },
				PersistForwardIntent: persist, AuthorizeForward: persist, PersistForwardUnknown: persist, MaxControlBytes: 1,
			}
		},
		"QueryOnly":                 func(q *plugin.QueryContext) { q.QueryOnly = &plugin.QueryOnlyPlan{} },
		"DeferredInsert":            func(q *plugin.QueryContext) { q.DeferredInsert = &plugin.DeferredInsertPlan{MaxPayloadBytes: 1} },
		"SynthesizedInsert":         func(q *plugin.QueryContext) { q.SynthesizedInsert = &plugin.SynthesizedInsertPlan{} },
		"SuppressUpstreamExecution": func(q *plugin.QueryContext) { q.SuppressUpstreamExecution = true },
		"AbortWithSuccess":          func(q *plugin.QueryContext) { q.AbortWithSuccess = true },
	} {
		t.Run(fmt.Sprintf("with %s", name), func(t *testing.T) {
			p := &movePlanPlugin{moved: true, also: also}
			c, _, home := start(t, p)
			c.mustFail("q1", "USE db2", chproto.CodePluginRefusal, "conflicts with another")
			c.mustComplete("q2", "SELECT 1")
			requireQueries(t, "home", home, "q2 SELECT 1")
			if p.runs != 0 {
				t.Errorf("the plan ran %d times, want never", p.runs)
			}
		})
	}
}
