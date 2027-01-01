package proxy

import (
	"context"
	"net"
	"strconv"
	"strings"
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

type fixedSigner struct{}

func (fixedSigner) Address() string                  { return "0x0000000000000000000000000000000000000001" }
func (fixedSigner) SignToken(string) (string, error) { return "token", nil }

// startRehomeRelay runs a relay for one session on home, whose registry places
// db2 at the address host, and returns its client end after the hello.
func startRehomeRelay(t *testing.T, home *fakeUpstream, host string, f UpstreamFailover) *failoverClient {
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
	rehomer := &agent.Rehomer{
		Selector: &agent.Selector{Topology: reg, Databases: reg, Access: reg},
		Dial:     dial,
		Signer:   &agent.Plugin{Signer: fixedSigner{}},
		Timeout:  5 * time.Second,
	}
	hooks := &plugin.PluginChain{
		HelloPlugins:        []plugin.HelloPlugin{&sessionstate.Plugin{}},
		QueryPlugins:        []plugin.QueryPlugin{rehomer},
		QuerySuccessPlugins: []plugin.QuerySuccessPlugin{rehomer},
		ClosePlugins:        []plugin.ClosePlugin{rehomer},
	}

	// TCP, not net.Pipe: the relay answers a refused query before it reads the
	// client's terminator, and an unbuffered pipe would block both ends.
	clientEnd, relayEnd := tcpConnPair(t)
	t.Cleanup(func() { _ = clientEnd.Close() })
	r := withRefusalHooks(NewRelay(chsession.New(1, relayEnd), hooks, nil, func(ctx context.Context, _ chsession.Session) (*chproto.Codec, error) {
		return dial(ctx, home.addr)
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

// servesAs answers the hello as name and every query with EndOfStream, except
// those that refuse answers with an Exception.
func servesAs(name string, refuse func(n int, q *chproto.Query) string) func(*fakeConn) {
	return func(c *fakeConn) {
		if !c.hello(name) {
			return
		}
		for n := 1; ; n++ {
			q, ok := c.query()
			if !ok || !c.data() {
				return
			}
			if refuse != nil {
				if message := refuse(n, q); message != "" {
					c.exception(chproto.CodeAccessDenied, message)
					continue
				}
			}
			c.endOfStream()
		}
	}
}

// mustComplete runs sql and wants nothing but an EndOfStream.
func (c *failoverClient) mustComplete(id, sql string) {
	c.t.Helper()
	types, exc, err := c.run(id, sql)
	if err != nil || exc != nil || len(types) != 1 {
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

// requireQueries wants the bodies of the queries f got, over all connections.
func requireQueries(t *testing.T, name string, f *fakeUpstream, want ...string) {
	t.Helper()
	_, queries := f.seen()
	got := make([]string, len(queries))
	for i, q := range queries {
		got[i] = q.Body
	}
	if strings.Join(got, "; ") != strings.Join(want, "; ") {
		t.Fatalf("%s got the queries %q, want %q", name, got, want)
	}
}

// The client's USE is answered once, by the host, and so are the statements
// that follow. A USE of the first database moves the session back.
func TestRehome_TheHostServesTheSessionAfterAUse(t *testing.T) {
	home := startFakeUpstream(t, servesAs("home", nil))
	host := startFakeUpstream(t, servesAs("host", nil))
	c := startRehomeRelay(t, home, host.addr, nil)

	c.mustComplete("q1", "SELECT 1")
	c.mustComplete("q2", "USE db2")
	c.mustComplete("q3", "SELECT 2")
	requireQueries(t, "home", home, "SELECT 1")
	requireQueries(t, "host", host, "USE db2", "USE db2", "SELECT 2") // the agent's copy, then the client's own
	if db := c.relay.sess.State().LogicalDatabaseName(); db != failoverDB {
		t.Fatalf("session database = %q, want %q without a replica failover too", db, failoverDB)
	}
	_, queries := host.seen()
	if queries[0].ID == "q2" || queries[1].ID != "q2" || queries[2].ID != "q3" {
		t.Fatalf("query ids at the host = %q, %q, %q", queries[0].ID, queries[1].ID, queries[2].ID)
	}

	c.mustComplete("q4", "USE db1")
	c.mustComplete("q5", "SELECT 3")
	requireQueries(t, "home", home, "SELECT 1", "USE db1", "USE db1", "SELECT 3")
	requireQueries(t, "host", host, "USE db2", "USE db2", "SELECT 2")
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
	const refusal = "DB::Exception: no access to db2"
	refusing := startFakeUpstream(t, servesAs("host", func(int, *chproto.Query) string { return refusal }))
	for _, tc := range []struct {
		name, host string
		first      string // a statement before the USE
		code       int32
		text       string
	}{
		{name: "the host refuses the USE", host: refusing.addr, code: chproto.CodeAccessDenied, text: refusal},
		{name: "the host is down", host: closedAddr(t), code: chproto.CodeNetworkError, text: "the session is unchanged"},
		{name: "the session holds state", host: refusing.addr, first: "SET max_threads = 1", code: chproto.CodeQueryIsProhibited, text: "reconnect with --database db2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := startFakeUpstream(t, servesAs("home", nil))
			c := startRehomeRelay(t, home, tc.host, nil)
			want := []string{"SELECT 1"}
			if tc.first != "" {
				c.mustComplete("q0", tc.first)
				want = []string{tc.first, "SELECT 1"}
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

// A SET that its server refused leaves nothing behind, so the session moves.
func TestRehome_ARefusedSetDoesNotKeepTheSession(t *testing.T) {
	home := startFakeUpstream(t, servesAs("home", func(_ int, q *chproto.Query) string {
		if strings.HasPrefix(q.Body, "SET") {
			return "DB::Exception: Unknown setting"
		}
		return ""
	}))
	host := startFakeUpstream(t, servesAs("host", nil))
	c := startRehomeRelay(t, home, host.addr, nil)
	c.mustFail("q1", "SET no_such_setting = 1", chproto.CodeAccessDenied, "Unknown setting")
	c.mustComplete("q2", "USE db2")
	c.mustComplete("q3", "SELECT 1")
	requireQueries(t, "host", host, "USE db2", "USE db2", "SELECT 1")
}

// The host accepted the agent's copy of the USE, but the client's own did not
// succeed: the next statement must not run in a database that the client may
// not know it is in.
func TestRehome_TheClientsUseMustSucceedToo(t *testing.T) {
	requireGuarded := func(t *testing.T, c *failoverClient, host *fakeUpstream) {
		t.Helper()
		c.mustFail("q2", "SELECT 1", chproto.CodeQueryIsProhibited, "send a USE again")
		requireQueries(t, "host", host, "USE db2", "USE db2")
		c.mustComplete("q3", "USE db2")
		c.mustComplete("q4", "SELECT 1")
		requireQueries(t, "host", host, "USE db2", "USE db2", "USE db2", "SELECT 1")
	}
	t.Run("refused", func(t *testing.T) {
		host := startFakeUpstream(t, servesAs("host", func(n int, _ *chproto.Query) string {
			if n == 2 {
				return "DB::Exception: too many simultaneous queries"
			}
			return ""
		}))
		c := startRehomeRelay(t, startFakeUpstream(t, servesAs("home", nil)), host.addr, nil)
		c.mustFail("q1", "USE db2", chproto.CodeAccessDenied, "too many simultaneous queries")
		requireGuarded(t, c, host)
	})
	t.Run("canceled", func(t *testing.T) {
		host := startFakeUpstream(t, func(c *fakeConn) {
			if !c.hello("host") {
				return
			}
			for n := 1; ; n++ {
				if _, ok := c.query(); !ok || !c.data() {
					return
				}
				if n == 2 { // wait for the client's Cancel
					if pkt, err := c.codec.ReadPacket(); err != nil || pkt.Type != uint64(chproto.ClientCancelCode) {
						return
					}
				}
				c.endOfStream()
			}
		})
		c := startRehomeRelay(t, startFakeUpstream(t, servesAs("home", nil)), host.addr, nil)
		c.sendQuery("q1", "USE db2")
		c.sendEmptyData()
		if err := c.codec.WriteRawPacket([]byte{byte(chproto.ClientCancelCode)}); err != nil {
			t.Fatal(err)
		}
		if types, exc, err := c.answer(); err != nil || exc != nil || len(types) != 1 {
			t.Fatalf("answer %v, exception %v, err %v; want the EndOfStream of a canceled query", types, exc, err)
		}
		requireGuarded(t, c, host)
	})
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

			requireQueries(t, "replica", replica, "SELECT count() FROM t")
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
	requireQueries(t, "replica", replica, "SELECT 1", "USE db2", "SELECT 2")

	// A USE of another database still moves the session.
	c.mustComplete("q5", "USE db1")
	c.mustComplete("q6", "SELECT 3")
	requireQueries(t, "home", home, "USE db1", "USE db1", "SELECT 3")
}
