package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/registry"
)

// The Rehomer tests put a session on indexer 1 (rehomeHome) and run USE
// statements against fakeHosts on loopback ports. Databases db1 and db1b are on
// indexer 1, db2 and db2b on indexer 2, db3 on indexer 3.

const (
	rehomeHome = "indexer1.test:9000"
	// rehomeTestRev is below the addendum, which pkg/integration covers.
	rehomeTestRev = 54453
)

// rehomeAnswer decides what a fakeHost does with a query: accept it (nil),
// refuse it, or end the connection without an answer (errHangUp).
type rehomeAnswer func(q *chproto.Query) error

var errHangUp = errors.New("hang up")

func acceptAll(*chproto.Query) error { return nil }

// fakeHost is a housegate that records the hellos and queries it gets.
type fakeHost struct {
	addr     string
	port     uint16
	timezone string
	answer   rehomeAnswer

	mu      sync.Mutex
	hellos  []chproto.ClientHello
	queries []chproto.Query
}

func startFakeHost(t *testing.T, timezone string, answer rehomeAnswer) *fakeHost {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	f := &fakeHost{addr: ln.Addr().String(), port: uint16(ln.Addr().(*net.TCPAddr).Port), timezone: timezone, answer: answer}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go f.serve(conn)
		}
	}()
	return f
}

func (f *fakeHost) serve(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	codec := chproto.NewCodec(conn, chproto.DirFromClient)
	pkt, err := codec.ReadPacket(uint64(chproto.ClientHelloCode))
	if err != nil {
		return
	}
	f.mu.Lock()
	f.hellos = append(f.hellos, *pkt.Decoded.(*chproto.ClientHello))
	f.mu.Unlock()
	var b proto.Buffer
	(&proto.ServerHello{Name: "host", Major: 26, Minor: 8, Revision: rehomeTestRev, Timezone: f.timezone}).EncodeAware(&b, rehomeTestRev)
	if _, err := conn.Write(b.Buf); err != nil {
		return
	}
	codec.SetRevision(rehomeTestRev)
	for {
		pkt, err := codec.ReadPacket(uint64(chproto.ClientQueryCode))
		if err != nil || pkt.Type != uint64(chproto.ClientQueryCode) {
			return
		}
		q := pkt.Decoded.(*chproto.Query)
		codec.SetCompression(q.Compression)
		f.mu.Lock()
		f.queries = append(f.queries, *q)
		f.mu.Unlock()
		if _, err := codec.ReadPacket(); err != nil { // the terminating empty Data
			return
		}
		answer := f.answer(q)
		var refusal *chproto.ClientError
		if answer != nil && !errors.As(answer, &refusal) {
			return
		}
		// ClickHouse may send other packets before the one that decides.
		b.Reset()
		proto.ServerCodeProgress.Encode(&b)
		proto.Progress{Rows: 1}.EncodeAware(&b, rehomeTestRev)
		if refusal == nil {
			proto.ServerCodeEndOfStream.Encode(&b)
		}
		if _, err := conn.Write(b.Buf); err != nil {
			return
		}
		if refusal != nil {
			_ = codec.WriteException(&chproto.Exception{Code: proto.Error(refusal.Code), Name: "DB::Exception", Message: refusal.Message})
		}
	}
}

func (f *fakeHost) seen() ([]chproto.ClientHello, []chproto.Query) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]chproto.ClientHello(nil), f.hellos...), append([]chproto.Query(nil), f.queries...)
}

// hangingHosting is a registry whose hosting lookup does not answer.
type hangingHosting struct{ registry.Registry }

func (hangingHosting) DatabaseHosting(ctx context.Context, _ string) (registry.ProxyAddress, uint64, bool, error) {
	select {
	case <-ctx.Done():
		return registry.ProxyAddress{}, 0, false, ctx.Err()
	case <-time.After(3 * time.Second):
		return registry.ProxyAddress{}, 0, false, errors.New("nobody gave up on the lookup")
	}
}

// addressedConn reports the address it was dialed with, as the connections of
// the agent's dialer do.
type addressedConn struct {
	net.Conn
	addr string
}

func (c addressedConn) UpstreamAddress() string { return c.addr }

// rehomeTest is a Rehomer with one session on indexer 1 in db1.
type rehomeTest struct {
	t       *testing.T
	rehomer *Rehomer
	sess    chsession.Session
	// home is the server end of the session's first upstream connection.
	home    net.Conn
	signer  *clockTokenSigner
	queries int

	mu    sync.Mutex
	dials []string
}

// newRehomeTest builds the network with host as indexer 2. Indexer 3's port is
// closed, indexer 4 advertises no address, and deleting is on its way out.
func newRehomeTest(t *testing.T, host *fakeHost) *rehomeTest {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedPort := uint16(ln.Addr().(*net.TCPAddr).Port)
	_ = ln.Close()

	on := func(name string, indexer uint64) network.DatabaseInfo {
		return network.DatabaseInfo{DatabaseId: name, IndexerId: indexer}
	}
	reg := buildNS(t, map[uint64]network.IndexerInfo{
		1: {IndexerId: 1, IndexerUrl: "indexer1.test", ClickhouseProxyPort: 9000},
		2: {IndexerId: 2, IndexerUrl: "127.0.0.1", ClickhouseProxyPort: host.port},
		3: {IndexerId: 3, IndexerUrl: "127.0.0.1", ClickhouseProxyPort: closedPort},
		4: {IndexerId: 4},
	}, map[network.Database]network.DatabaseInfo{
		"db1": on("db1", 1), "db1b": on("db1b", 1),
		"db2": on("db2", 2), "db2b": on("db2b", 2), "we`ird": on("we`ird", 2),
		"db3": on("db3", 3), "nowhere": on("nowhere", 4),
		"deleting": {DatabaseId: "deleting", IndexerId: 2, PendingDelete: true},
	}, nil)

	r := &rehomeTest{t: t, signer: &clockTokenSigner{now: time.Unix(100, 0)}}
	r.rehomer = &Rehomer{
		Selector: &Selector{Topology: reg, Databases: reg, Access: reg},
		Dial:     r.dial,
		Timeout:  5 * time.Second,
	}
	r.sess, r.home = r.newSession(1)
	return r
}

func (r *rehomeTest) dial(ctx context.Context, addr string) (*chproto.Codec, error) {
	r.mu.Lock()
	r.dials = append(r.dials, addr)
	r.mu.Unlock()
	if addr == rehomeHome { // a name for the tests only: never looked up
		return nil, errors.New("connection refused")
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return chproto.NewCodec(addressedConn{conn, addr}, chproto.DirToUpstream), nil
}

// newSession returns a session as the relay's handshake leaves it, in db1 on
// indexer 1, and the server end of its upstream connection.
func (r *rehomeTest) newSession(id int64) (chsession.Session, net.Conn) {
	r.t.Helper()
	sess := newTestSession(r.t, id)
	agentEnd, home := net.Pipe()
	r.t.Cleanup(func() { _ = home.Close(); _ = sess.Close() })
	if err := sess.BindUpstream(context.Background(), chproto.NewCodec(addressedConn{agentEnd, rehomeHome}, chproto.DirToUpstream)); err != nil {
		r.t.Fatal(err)
	}
	state := sess.State()
	state.ClientRevision, state.Timezone = rehomeTestRev, "UTC"
	state.SetDatabase("db1")
	state.SetLogicalDatabase("db1")
	state.SetUpstreamHello(&chproto.ClientHello{Name: "ClickHouse client", Major: 26, Minor: 8, ProtocolVersion: rehomeTestRev, User: "alice", Password: "pw", Database: "db1"})
	return sess, home
}

// query is the context of a new query of the session's client.
func (r *rehomeTest) query(sql string, settings ...chproto.Setting) *plugin.QueryContext {
	r.queries++
	qctx := newTestQueryContext(r.sess, sql)
	qctx.Query.ID = fmt.Sprintf("q%d", r.queries)
	qctx.Query.Info = proto.ClientInfo{ProtocolVersion: rehomeTestRev, InitialQueryID: qctx.Query.ID, InitialUser: "alice", Interface: proto.InterfaceTCP, Query: proto.ClientQueryInitial}
	qctx.Query.Stage = proto.StageComplete
	qctx.Query.Compression = proto.CompressionEnabled
	qctx.Query.Settings = settings
	return qctx
}

// send does with sql what the relay does before the query reaches the server
// the session is on: it runs the plugin, the signer after it, and the plan that
// moves the session. An error is the refusal the client gets.
func (r *rehomeTest) send(sql string, settings ...chproto.Setting) (*plugin.QueryContext, error) {
	r.t.Helper()
	ctx := context.Background()
	qctx := r.query(sql, settings...)
	err := r.rehomer.OnQuery(ctx, qctx)
	if err == nil {
		if err := (&Plugin{Signer: r.signer}).OnQuery(ctx, qctx); err != nil {
			r.t.Fatal(err)
		}
		if qctx.MoveUpstream != nil {
			_, err = qctx.MoveUpstream(ctx)
		}
	}
	if err != nil {
		r.rehomer.OnQueryAbort(ctx, qctx)
	}
	return qctx, err
}

// run is send for a statement that the plugin lets through and the server
// completes.
func (r *rehomeTest) run(sql string, settings ...chproto.Setting) *plugin.QueryContext {
	r.t.Helper()
	qctx, err := r.send(sql, settings...)
	if err != nil {
		r.t.Fatalf("%s: %v", sql, err)
	}
	r.succeed(qctx)
	return qctx
}

func (r *rehomeTest) succeed(qctx *plugin.QueryContext) {
	r.rehomer.OnQuerySuccess(context.Background(), r.sess, qctx.Query.ID)
}

// requireRefused wants err to be the refusal of one query, with code and every
// text in contains.
func requireRefused(t *testing.T, err error, code int32, contains ...string) {
	t.Helper()
	var refusal *chproto.ClientError
	if !errors.As(err, &refusal) {
		t.Fatalf("err = %v, want a ClientError", err)
	}
	if refusal.Code != code {
		t.Errorf("code = %d (%s), want %d", refusal.Code, refusal.Message, code)
	}
	for _, text := range contains {
		if !strings.Contains(refusal.Message, text) {
			t.Errorf("message %q does not contain %q", refusal.Message, text)
		}
	}
}

// requireUnmoved wants the session still to be on its first connection, which
// is open, in db1.
func (r *rehomeTest) requireUnmoved() {
	r.t.Helper()
	if got := upstreamAddress(r.sess.Upstream()); got != rehomeHome {
		r.t.Fatalf("the session is on %s, want it still on %s", got, rehomeHome)
	}
	go func() { _, _ = r.sess.Upstream().Conn().Write([]byte{42}) }()
	_ = r.home.SetReadDeadline(time.Now().Add(2 * time.Second))
	b := make([]byte, 1)
	if _, err := io.ReadFull(r.home, b); err != nil || b[0] != 42 {
		r.t.Fatalf("the session's connection is not usable any more: read %v, %v", b, err)
	}
	r.requireDatabases("db1", "db1", "db1")
}

// requireDatabases checks the database of the session as the client knows it,
// the one completion probes open and the one of the replayable hello.
func (r *rehomeTest) requireDatabases(logical, physical, hello string) {
	r.t.Helper()
	state := r.sess.State()
	got := [3]string{state.LogicalDatabaseName(), state.PhysicalDatabaseName(), state.UpstreamHello().Database}
	if want := [3]string{logical, physical, hello}; got != want {
		r.t.Fatalf("logical, physical, hello database = %q, want %q", got, want)
	}
}

func (r *rehomeTest) requireOn(host *fakeHost) {
	r.t.Helper()
	if got := upstreamAddress(r.sess.Upstream()); got != host.addr {
		r.t.Fatalf("the session is on %s, want the host %s", got, host.addr)
	}
}

func TestRehomer_MovesOnceTheHostAcceptedTheUse(t *testing.T) {
	host := startFakeHost(t, "UTC", acceptAll)
	r := newRehomeTest(t, host)
	ctx := context.Background()
	maxThreads := chproto.Setting{Key: "max_threads", Value: "1", Important: true}

	// OnQuery decides and touches nothing: a later plugin may still refuse the
	// USE, and the signer has yet to sign it, without the setting that names the
	// previous database.
	qctx := r.query("USE db2", maxThreads, chproto.Setting{Key: "database", Value: "db1", Important: true})
	if err := r.rehomer.OnQuery(ctx, qctx); err != nil || qctx.MoveUpstream == nil {
		t.Fatalf("err = %v, want a plan that moves the session", err)
	}
	if !reflect.DeepEqual(qctx.Query.Settings, []chproto.Setting{maxThreads}) {
		t.Errorf("the signer gets the settings %+v, want only %+v", qctx.Query.Settings, maxThreads)
	}
	if len(r.dials) != 0 {
		t.Errorf("OnQuery dialed %q", r.dials)
	}
	r.requireUnmoved()
	if err := (&Plugin{Signer: r.signer}).OnQuery(ctx, qctx); err != nil {
		t.Fatal(err)
	}
	if moved, err := qctx.MoveUpstream(ctx); err != nil || !moved {
		t.Fatalf("the plan returned %v, %v; want the session moved", moved, err)
	}

	// The host got the client's hello, in the new database, and then exactly the
	// query that the plugins made of the client's, once.
	hellos, queries := host.seen()
	if len(hellos) != 1 || hellos[0].User != "alice" || hellos[0].Password != "pw" || hellos[0].Name != "ClickHouse client" || hellos[0].Database != "db2" {
		t.Fatalf("the host saw the hellos %+v", hellos)
	}
	if len(queries) != 1 {
		t.Fatalf("the host got %d queries, want the client's USE once", len(queries))
	}
	got := queries[0]
	if got.ID != "q1" || got.Body != "USE db2" || got.Info.InitialQueryID != "q1" || got.Info.InitialUser != "alice" || got.Compression != proto.CompressionEnabled {
		t.Errorf("the host got %+v, want the client's own query", got)
	}
	if want := []chproto.Setting{maxThreads, {Key: auth.AuthTokenSettingKey, Value: "'token-at-100'", Custom: true}}; !reflect.DeepEqual(got.Settings, want) {
		t.Errorf("settings at the host = %+v, want %+v", got.Settings, want)
	}
	r.requireOn(host)
	if _, err := r.home.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Errorf("read on the previous connection = %v, want EOF: the session left it", err)
	}

	// The relay reports the success of the USE, and of no other query, which
	// changes the client's database.
	r.rehomer.OnQuerySuccess(ctx, r.sess, "q0")
	r.requireDatabases("db1", "db2", "db2")
	r.succeed(qctx)
	r.requireDatabases("db2", "db2", "db2")

	// The session stays there for the host's databases.
	r.run("SELECT 1")
	if qctx := r.run("USE db2b"); qctx.MoveUpstream != nil {
		t.Error("a USE of another database of the same host moves the session")
	}
	r.requireOn(host)
	r.requireDatabases("db2b", "db2", "db2")
	if len(r.dials) != 1 {
		t.Errorf("dialed %q, want the host once", r.dials)
	}
}

// The ClickHouse image reports the timezone UTC, a server on a Debian or Ubuntu
// host Etc/UTC. That is one timezone, so a session moves from one to the other.
func TestRehomer_MovesBetweenTheNamesOfUTC(t *testing.T) {
	host := startFakeHost(t, "Etc/UTC", acceptAll)
	r := newRehomeTest(t, host) // its first server reported UTC
	r.run("USE db2")
	r.requireOn(host)
	r.requireDatabases("db2", "db2", "db2")
}

// Every spelling that ParseUseDatabaseStrict reads is followed, by its decoded
// name.
func TestRehomer_FollowsEverySpellingOfAStandaloneUse(t *testing.T) {
	for sql, database := range map[string]string{
		"use db2;":                   "db2",
		"/* c */ USE -- x\n \"db2\"": "db2",
		"USE `we``ird`":              "we`ird",
	} {
		host := startFakeHost(t, "UTC", acceptAll)
		r := newRehomeTest(t, host)
		r.run(sql)
		r.requireOn(host)
		r.requireDatabases(database, database, database)
		if _, queries := host.seen(); len(queries) != 1 || queries[0].Body != sql {
			t.Errorf("%s: the host was asked %+v", sql, queries)
		}
	}
}

// A USE of a database on the session's own indexer, or of one the registry does
// not host, is the server's to answer: it is forwarded exactly as it came.
func TestRehomer_LeavesOtherUsesToTheServer(t *testing.T) {
	for _, database := range []string{"db1", "db1b", "system", "unknown", "DB2", "deleting"} {
		t.Run(database, func(t *testing.T) {
			r := newRehomeTest(t, startFakeHost(t, "UTC", acceptAll))
			settings := []chproto.Setting{{Key: "database", Value: "db1", Important: true}, {Key: "max_threads", Value: "1"}}
			qctx := r.query("USE "+database, settings...)
			if err := r.rehomer.OnQuery(context.Background(), qctx); err != nil {
				t.Fatal(err)
			}
			if qctx.Query.Body != "USE "+database || !reflect.DeepEqual(qctx.Query.Settings, settings) || qctx.MoveUpstream != nil {
				t.Errorf("the query became %+v, with a plan: %v", qctx.Query, qctx.MoveUpstream != nil)
			}
			r.requireUnmoved()
			r.succeed(qctx)
			// The client is in the new database; the connection was not reopened.
			r.requireDatabases(database, "db1", "db1")
			if len(r.dials) != 0 {
				t.Errorf("dialed %q", r.dials)
			}
		})
	}
}

// The host's refusal reaches the client as the host gave it, and the session
// goes on where it was.
func TestRehomer_AHostThatRefusesTheUseLeavesTheSession(t *testing.T) {
	const message = "DB::Exception: account 0xabc has no access to database db2"
	host := startFakeHost(t, "UTC", func(*chproto.Query) error {
		return &chproto.ClientError{Code: chproto.CodeAccessDenied, Message: message}
	})
	r := newRehomeTest(t, host)

	_, err := r.send("USE db2")
	var refusal *chproto.ClientError
	if !errors.As(err, &refusal) || refusal.Code != chproto.CodeAccessDenied || refusal.Message != message {
		t.Fatalf("err = %#v, want the host's own code and message", err)
	}
	r.requireUnmoved()

	// The refused USE changes nothing later either.
	r.run("SELECT 1")
	r.run("USE db1b")
	r.requireDatabases("db1b", "db1", "db1")
}

// A lookup that fails, a host without an address and a host the session cannot
// be opened on each fail the one USE, say why, and leave the session.
func TestRehomer_AUseThatCannotMoveFailsAlone(t *testing.T) {
	hangUpOn := func(body string) rehomeAnswer {
		return func(q *chproto.Query) error {
			if q.Body == body {
				return errHangUp
			}
			return nil
		}
	}
	const cannotMove = "cannot move the session to indexer "
	for _, tc := range []struct {
		name, use string
		timezone  string
		answer    rehomeAnswer
		change    func(r *rehomeTest)
		want      []string
	}{
		{name: "the lookup fails", use: "db2",
			change: func(r *rehomeTest) {
				r.rehomer.Selector.Databases = &failingHosting{err: errors.New("network state unreachable")}
			},
			want: []string{"resolve the indexer hosting database db2", "network state unreachable"}},
		{name: "the lookup does not end in time", use: "db2",
			change: func(r *rehomeTest) {
				r.rehomer.Selector.Databases = hangingHosting{}
				r.rehomer.Timeout = 200 * time.Millisecond
			},
			want: []string{"resolve the indexer hosting database db2", "deadline exceeded"}},
		{name: "the host advertises no address", use: "nowhere",
			want: []string{"indexer 4 hosting nowhere advertises no housegate address"}},
		{name: "the host cannot be dialed", use: "db3",
			want: []string{cannotMove + "3 (127.0.0.1:", "connection refused", "reconnect with --database db3"}},
		{name: "the host ends the connection", use: "db2", answer: hangUpOn("USE db2"),
			want: []string{cannotMove + "2 (127.0.0.1:", "EOF", "reconnect with --database db2"}},
		{name: "the host does not answer in time", use: "db2",
			answer: func(*chproto.Query) error { time.Sleep(2 * time.Second); return errHangUp },
			change: func(r *rehomeTest) { r.rehomer.Timeout = 200 * time.Millisecond },
			want:   []string{cannotMove + "2 (127.0.0.1:", "deadline exceeded"}},
		{name: "the host has another timezone", use: "db2", timezone: "Asia/Tokyo",
			want: []string{cannotMove + "2 (127.0.0.1:", `timezone "Asia/Tokyo"`, "reconnect with --database db2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.timezone == "" {
				tc.timezone = "UTC"
			}
			if tc.answer == nil {
				tc.answer = acceptAll
			}
			r := newRehomeTest(t, startFakeHost(t, tc.timezone, tc.answer))
			if tc.change != nil {
				tc.change(r)
			}
			start := time.Now()
			_, err := r.send("USE " + tc.use)
			requireRefused(t, err, chproto.CodeNetworkError, append(tc.want, "USE "+tc.use+": ", "the session is unchanged")...)
			if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
				t.Errorf("the refusal took %v", elapsed)
			}
			r.requireUnmoved()
			r.run("SELECT 1")
		})
	}
}

// A session that cannot be reopened as it was opened does not move.
func TestRehomer_ASessionWithoutAHelloDoesNotMove(t *testing.T) {
	r := newRehomeTest(t, startFakeHost(t, "UTC", acceptAll))
	r.sess.State().SetUpstreamHello(nil)
	_, err := r.send("USE db2")
	requireRefused(t, err, chproto.CodeNetworkError, "no handshake to repeat", "reconnect with --database db2")
	if got := upstreamAddress(r.sess.Upstream()); got != rehomeHome || len(r.dials) != 0 {
		t.Fatalf("the session is on %s after dialing %q", got, r.dials)
	}
}

// State that only the current server has keeps the session there: the USE is
// refused before anything is dialed, and names the way out.
func TestRehomer_ServerStateKeepsTheSession(t *testing.T) {
	for sql, state := range map[string]string{
		"SET max_threads = 1":                      "SET",
		"CREATE TEMPORARY TABLE t (x Int8)":        "a temporary table",
		"BEGIN TRANSACTION":                        "BEGIN",
		"DROP TABLE t PARALLEL WITH USE db1b":      "a PARALLEL WITH statement",
		"USE DATABASE db1b":                        "a USE the agent cannot follow",
		"USE \"db\\1b\"":                           "a USE the agent cannot follow",
		"/* /* */ */ SET max_threads = 1":          "a statement the agent cannot read",
		"CREATE OR REPLACE TEMPORARY TABLE t AS r": "a temporary table",
	} {
		t.Run(sql, func(t *testing.T) {
			r := newRehomeTest(t, startFakeHost(t, "UTC", acceptAll))
			r.run(sql)
			r.run("SELECT 1") // the state outlives the next statement
			_, err := r.send("USE db2")
			requireRefused(t, err, chproto.CodeQueryIsProhibited, "USE db2: indexer 2 hosts the database", "("+state+")", "reconnect with --database db2")
			if len(r.dials) != 0 {
				t.Errorf("dialed %q", r.dials)
			}
			r.requireUnmoved()
			// The session goes on, and a USE that needs no move is not refused.
			r.run("SELECT 1")
			r.run("USE db1b")
		})
	}
}

// A statement that a later plugin refuses leaves no state. (How the server's
// answer counts is pkg/proxy's to test, with the relay that reports it.)
func TestRehomer_AnAbortedStatementLeavesNoState(t *testing.T) {
	ctx := context.Background()
	host := startFakeHost(t, "UTC", acceptAll)
	r := newRehomeTest(t, host)
	set := r.query("SET max_threads = 1")
	if err := r.rehomer.OnQuery(ctx, set); err != nil {
		t.Fatal(err)
	}
	r.rehomer.OnQueryAbort(ctx, set)
	r.run("USE db2")
	r.requireOn(host)
}

// What a statement left on the server stays there, whatever becomes of the
// statements after it.
func TestRehomer_LaterStatementsTakeNoStateBack(t *testing.T) {
	ctx := context.Background()
	fails := func(sql string, code proto.Error, message string) func(*rehomeTest) {
		return func(r *rehomeTest) {
			if _, err := r.send(sql); err != nil {
				r.t.Fatal(err)
			}
			_ = r.rehomer.OnException(ctx, r.sess, &chproto.Exception{Code: code, Message: message})
		}
	}
	isRefused := func(sql string) func(*rehomeTest) {
		return func(r *rehomeTest) {
			qctx := r.query(sql)
			if err := r.rehomer.OnQuery(ctx, qctx); err != nil {
				r.t.Fatal(err)
			}
			r.rehomer.OnQueryAbort(ctx, qctx)
		}
	}
	for name, later := range map[string]func(*rehomeTest){
		"a SELECT fails":                    fails("SELECT x", 47, "DB::Exception: Unknown expression identifier `x`"),
		"a SELECT has a syntax error":       fails("SELECT )", 62, "DB::Exception: Syntax error"),
		"the server refuses a SELECT":       fails("SELECT 1", 403, "rewriter rejected SQL (code=UnsupportedStatement): no"),
		"another SET fails":                 fails("SET no_such_setting = 1", 115, "DB::Exception: Unknown setting"),
		"a later plugin refuses a SELECT":   isRefused("SELECT 1"),
		"a later plugin refuses a SET":      isRefused("SET max_threads = 2"),
		"an earlier plugin refuses a SET":   func(r *rehomeTest) { r.rehomer.OnQueryAbort(ctx, r.query("SET max_threads = 2")) },
		"a USE is refused here":             func(r *rehomeTest) { _, _ = r.send("USE db2") },
		"a USE with the same id is refused": func(r *rehomeTest) { r.queries = 0; _, _ = r.send("USE db2") },
	} {
		// A canceled statement ends without a success and without an Exception.
		for _, canceled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s after a SET, canceled: %t", name, canceled), func(t *testing.T) {
				r := newRehomeTest(t, startFakeHost(t, "UTC", acceptAll))
				set, err := r.send("SET max_threads = 1")
				if err != nil {
					t.Fatal(err)
				}
				if !canceled {
					r.succeed(set)
				}
				later(r)
				_, err = r.send("USE db2")
				requireRefused(t, err, chproto.CodeQueryIsProhibited, "(SET)")
				r.requireUnmoved()
			})
		}
	}
}

// Only a failure that proves it takes a statement's state back. Its code does not,
// and neither do words in its message: once ClickHouse has made the temporary table,
// the query that fills it can fail with any code (throwIf) and with a syntax error
// (formatQuery, or the rows of file('rows.values')), and ClickHouse goes on to quote
// the expression that failed. Nor does the error of another server.
func TestLeftNothing(t *testing.T) {
	const whole, parts = true, false // whether the statement takes effect as a whole or not at all
	const until258 = "Temporary tables cannot be inside a database. You should not specify a database for a temporary table."
	const since259 = "Temporary objects (tables/views) cannot be inside a database. You should not specify a database for a temporary objects."
	for _, tc := range []struct {
		leaves              string
		failed, syntaxError bool // what each of these failures proves
	}{
		{"SET", whole, whole},
		{severalSettings, parts, parts},
		{"BEGIN", whole, whole},
		{"START", whole, whole},
		{unfollowedUse, whole, whole},
		{temporaryTable, parts, parts},
		{statementChain, parts, parts},
		{unreadable, parts, parts},
		{"RESTORE", parts, parts},
		{"EXECUTE", parts, parts},
		{"CRAETE", parts, true}, // no statement at all
	} {
		for _, failure := range []struct {
			exc  chproto.Exception
			want bool
		}{
			{chproto.Exception{Code: 395, Message: "DB::Exception: Value passed to 'throwIf' function is non-zero"}, tc.failed},
			{chproto.Exception{Code: 62, Message: "DB::Exception: Syntax error: failed at position 1 (CRAETE) (line 1, col 1): CRAETE"}, tc.syntaxError},
			{chproto.Exception{Code: 62, Message: "DB::Exception: Cannot parse expression of type Int8 here: +)"}, tc.failed},
			{chproto.Exception{Code: 62, Message: "DB::Exception: Syntax error: failed at position 1 (selec): selec 1. Expected one of: Query, EXPLAIN: while executing 'FUNCTION formatQuery(if(equals(number, 3), 'selec 1', 'select 1') :: 1) -> formatQuery(...) String : 3'"}, tc.failed},
			{chproto.Exception{Code: 62, Message: "DB::Exception: Received from 127.0.0.2:9000. DB::Exception: Syntax error: failed at position 1 (selec): selec 1. Expected one of: Query, EXPLAIN"}, tc.failed},
			{chproto.Exception{Code: 442, Message: "DB::Exception: " + until258}, tc.failed || tc.leaves == temporaryTable},
			{chproto.Exception{Code: 442, Message: "DB::Exception: " + since259}, tc.failed || tc.leaves == temporaryTable},
			{chproto.Exception{Code: 442, Message: "DB::Exception: " + since259 + ": while executing 'FUNCTION throwIf(equals(number, 3) :: 0, ...) UInt8 : 1'"}, tc.failed},
			{chproto.Exception{Code: 442, Message: "DB::Exception: Value passed to 'throwIf' function is non-zero: while executing 'FUNCTION throwIf(equals(number, 3) :: 0, '" + until258 + "'_String :: 2, 442_Int32 :: 3) UInt8 : 1'"}, tc.failed},
			{chproto.Exception{Code: 442, Message: "DB::Exception: Received from 127.0.0.2:9000. DB::Exception: " + until258}, tc.failed},
			{chproto.Exception{Code: 403, Message: "DB::Exception: Cannot determine join keys"}, tc.failed},
			{chproto.Exception{Code: 403, Message: "DB::Exception: no column 'rewriter rejected SQL (code=' or 'commitgate (': in JOIN ON"}, tc.failed},
			{chproto.Exception{Code: 403, Message: "rewriter rejected SQL (code=UnsupportedStatement): statement is not supported"}, true},
			{chproto.Exception{Code: 403, Message: "commitgate (UNSPECIFIED): permission: rewriter did not classify statement (Unspecified); refusing to forward"}, true},
		} {
			if got := leftNothing(tc.leaves, &failure.exc); got != failure.want {
				t.Errorf("leftNothing(%q, %d %s) = %t", tc.leaves, failure.exc.Code, failure.exc.Message, got)
			}
		}
	}
}

// The statements are those of ClickHouse 25.8 and 26.8: one for every word that
// can start one there, and one for everything that a CREATE can make.
func TestServerState(t *testing.T) {
	const unread = "a statement the agent cannot read"
	for sql, want := range map[string]string{
		"set a = 1":                                                  "SET",
		"SET ROLE NONE":                                              "SET",
		"SET a = 1, b = 2":                                           severalSettings,
		"set profile = 'p'":                                          severalSettings, // all that p has
		"SET `profile` = 'p'":                                        severalSettings,
		"SET a = {'b': 1, 'c': 2}":                                   severalSettings, // it might be
		"SET a = 'b, c' /* d, e */":                                  "SET",
		"SET a = 'b\\', c'":                                          "SET",
		"SET log_comment = 'profile'":                                "SET",
		"SET log_profile_events = 1":                                 "SET",
		"SET a = 1 /* /* */ ' */, b = 2 -- '":                        severalSettings, // comments nest
		"SET a = #x":                                                 unread,
		"begin":                                                      "BEGIN",
		"START TRANSACTION":                                          "START",
		"EXECUTE AS bob":                                             "EXECUTE",
		"RESTORE TEMPORARY TABLE t FROM b":                           "RESTORE",
		"USE DATABASE db":                                            "a USE the agent cannot follow",
		"USE {db:Identifier}":                                        "a USE the agent cannot follow",
		"BACKUP TABLE t TO Memory('b')":                              "BACKUP",
		"SNAPSHOT TABLE t TO Memory('b')":                            "SNAPSHOT",
		"CREATE HYPOTHETICAL INDEX i ON t (a)":                       "CREATE HYPOTHETICAL",
		"create /* c */ temporary table t (x Int8)":                  temporaryTable,
		"CREATE OR REPLACE TEMPORARY TABLE t (x Int8)":               temporaryTable,
		"CREATE TEMPORARY VIEW v AS SELECT 1":                        temporaryTable,
		"REPLACE TEMPORARY TABLE t (x Int8)":                         temporaryTable,
		"ATTACH TEMPORARY TABLE t (x Int8)":                          temporaryTable,
		"CREATE DEFINER = CURRENT_USER TEMPORARY VIEW v AS SELECT 1": temporaryTable,
		"create or replace sql security none temporary view v as select 1": temporaryTable,
		"SELECT 1 PARALLEL WITH SET a = 1":                                 statementChain,
		"drop table t parallel /* c */\nwith use db":                       statementChain,
		"SELECT 1 AS `a\\`b` PARALLEL WITH SET a = 1":                      statementChain,
		"CREATE TEMPORARY TABLE t (x Int8) PARALLEL WITH DROP TABLE u":     statementChain,
		"SELECT a FROM t GROUP BY a PARALLEL WITH WITH 1 AS x SELECT x":    statementChain,
		"SELECT 1 FROM t GROUP BY parallel WITH CUBE PARALLEL WITH USE db": statementChain,
		"SET a = 1 PARALLEL WITH totals":                                   statementChain, // a SELECT, with implicit_select
		// An INSERT whose text has no rows can be part of one.
		"INSERT INTO t SELECT format FROM u PARALLEL WITH SET a = 1":                       statementChain,
		"INSERT INTO t FROM format SELECT a, b PARALLEL WITH SET a = 1":                    statementChain,
		"INSERT INTO format SELECT 1 PARALLEL WITH SET a = 1":                              statementChain,
		"INSERT INTO TABLE format SELECT 1 PARALLEL WITH SET a = 1":                        statementChain,
		"INSERT INTO FUNCTION f('x') PARTITION BY format SELECT 1 PARALLEL WITH SET a = 1": statementChain,
		"INSERT INTO t FORMAT CSV PARALLEL WITH SET a = 1":                                 statementChain,
		"INSERT INTO t (a, b) FORMAT CSV /* c */\nparallel with set a = 1":                 statementChain,
		"INSERT INTO t FORMAT CSV SETTINGS a = 1 PARALLEL WITH SET b = 1":                  statementChain, // allow_settings_after_format_in_insert
		"INSERT INTO t FORMAT CSV /* /* */ */ PARALLEL WITH SET a = 1":                     statementChain,
		"DESCRIBE TABLE t FORMAT CSV x PARALLEL WITH SET a = 1":                            statementChain, // only an INSERT has rows

		// What the agent does not know, or cannot read, may be anything.
		"DECLARE x = 1":                       "DECLARE",
		"CREATE SESSION VARIABLE x":           "CREATE SESSION",
		"CREATE OR":                           "CREATE OR",
		"CREATE":                              "CREATE",
		"#x":                                  unread,
		"CREATE /* /* */ */ TABLE t (x Int8)": unread,
		"SELECT parallel, #x":                 unread,
	} {
		if got := serverState(sql); got != want {
			t.Errorf("serverState(%q) = %q, want %q", sql, got, want)
		}
	}
	for _, sql := range []string{
		"", "SELECT 1", "(SELECT 1)", "FROM t SELECT x", "WITH 1 AS x SELECT x", "INSERT INTO t VALUES (1)",
		"SELECT /* /* */ */ 1", // the first word is enough
		"ALTER TABLE t DELETE WHERE 1", "CHECK TABLE t", "COMMIT", "COPY t TO 'f'", "DELETE FROM t WHERE 1",
		"DESC t", "DESCRIBE TABLE t", "DETACH TABLE t", "DROP TABLE t", "EXCHANGE TABLES t AND u", "EXISTS t", "EXPLAIN SELECT 1",
		"GRANT SELECT ON t TO bob", "KILL QUERY WHERE 1", "MOVE USER bob TO s", "OPTIMIZE TABLE t", "RENAME TABLE t TO u",
		"REVOKE SELECT ON t FROM bob", "ROLLBACK", "SHOW TABLES", "SYSTEM START MERGES", "TRUNCATE TABLE t",
		"UNDROP TABLE t", "UPDATE t SET x = 1 WHERE 1", "WATCH v",
		"CREATE TABLE temporary (x Int8)", "CREATE TABLE IF NOT EXISTS t (x Int8)", "CREATE OR REPLACE TABLE temporary AS t",
		"REPLACE TABLE t (x Int8)", "ATTACH TABLE t", "CREATE DATABASE d", "CREATE DEFINER = bob VIEW v AS SELECT 1",
		"CREATE SQL SECURITY NONE VIEW v AS SELECT 1", "CREATE VIEW v AS SELECT 1", "CREATE MATERIALIZED VIEW v TO t AS SELECT 1",
		"CREATE LIVE VIEW v AS SELECT 1", "CREATE WINDOW VIEW v AS SELECT 1", "CREATE DICTIONARY d (x Int8)", "CREATE FUNCTION f AS x -> x",
		"CREATE HANDLER h", "CREATE INDEX i ON t (x)", "CREATE UNIQUE INDEX i ON t (x)", "CREATE NAMED COLLECTION c AS a = 1",
		"CREATE USER bob", "CREATE ROLE r", "CREATE QUOTA q", "CREATE PROFILE p", "CREATE SETTINGS PROFILE p", "CREATE POLICY p ON t",
		"CREATE ROW POLICY p ON t", "CREATE MASKING POLICY p ON t", "CREATE RESOURCE r (READ DISK d)", "CREATE WORKLOAD w",
		// The words of a chain in other places.
		"SELECT 'PARALLEL WITH', parallel /* PARALLEL WITH */ FROM t -- PARALLEL WITH", "WITH 1 AS parallel SELECT parallel",
		"SELECT 1 SETTINGS max_parallel_replicas = 2", "INSERT INTO `parallel` WITH 1 AS x SELECT x",
		"SELECT v AS parallel, count() FROM t GROUP BY parallel WITH TOTALS", "SELECT a AS parallel FROM t GROUP BY b, parallel with rollup",
		"SELECT count() FROM t GROUP BY 1 + t.parallel WITH CUBE", "SELECT v AS parallel FROM t ORDER BY parallel WITH FILL",
		"WITH 5 AS parallel SELECT x FROM t ORDER BY x LIMIT parallel WITH TIES", "SELECT count() FROM parallel WITH TOTALS",
		"CREATE VIEW v AS SELECT count() FROM t GROUP BY parallel WITH TOTALS", "(SELECT count() FROM t GROUP BY a IN parallel WITH TOTALS)",
		"INSERT INTO t FORMAT CSV\n1,parallel with\n", "insert into table t format TSV it's done in parallel with the rest\n",
		"INSERT INTO db.`t` /* c */ (a, `b)`, \"c\".d) FORMAT Values (1, 'x') parallel with nothing",
	} {
		if got := serverState(sql); got != "" {
			t.Errorf("serverState(%q) = %q, want none", sql, got)
		}
	}
}

// A session that is in the database already, on an indexer that is not its
// host (a replica took it over, say), gets a USE of it answered there when it
// cannot move: refusing the USE would break what works. A session with state is
// refused all the same: the server it is on may relay it to the host, and the
// state would be gone without a word.
func TestRehomer_AUseOfTheSessionsOwnDatabase(t *testing.T) {
	failLookups := func(r *rehomeTest) {
		r.rehomer.Selector.Databases = &failingHosting{err: errors.New("network state unreachable")}
	}
	for _, tc := range []struct {
		name, database, timezone string
		change                   func(r *rehomeTest)
		stateful                 int32 // the code for a session with state
	}{
		{"the host is down", "db3", "UTC", nil, chproto.CodeQueryIsProhibited},
		{"the host has another timezone", "db2", "Asia/Tokyo", nil, chproto.CodeQueryIsProhibited},
		{"the lookup fails", "db2", "UTC", failLookups, chproto.CodeNetworkError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRehomeTest(t, startFakeHost(t, tc.timezone, acceptAll))
			r.sess.State().SetLogicalDatabase(tc.database)
			if tc.change != nil {
				tc.change(r)
			}
			qctx := r.query("USE " + tc.database)
			if err := r.rehomer.OnQuery(context.Background(), qctx); err != nil {
				t.Fatal(err)
			}
			if qctx.MoveUpstream != nil {
				if moved, err := qctx.MoveUpstream(context.Background()); moved || err != nil {
					t.Fatalf("the plan returned %v, %v; want the USE left to the server", moved, err)
				}
			}
			if got := upstreamAddress(r.sess.Upstream()); got != rehomeHome {
				t.Fatalf("the session is on %s", got)
			}
			r.succeed(qctx)

			r.run("SET max_threads = 1")
			_, err := r.send("USE " + tc.database)
			requireRefused(t, err, tc.stateful, "USE "+tc.database+": ")
		})
	}

	// The host can be reached. The session goes back to it, and the host's own
	// refusal counts.
	host := startFakeHost(t, "UTC", acceptAll)
	r := newRehomeTest(t, host)
	r.sess.State().SetLogicalDatabase("db2")
	r.run("USE db2")
	r.requireOn(host)

	r = newRehomeTest(t, startFakeHost(t, "UTC", func(*chproto.Query) error {
		return &chproto.ClientError{Code: chproto.CodeAccessDenied, Message: "no access"}
	}))
	r.sess.State().SetLogicalDatabase("db2")
	_, err := r.send("USE db2")
	requireRefused(t, err, chproto.CodeAccessDenied, "no access")

	// The host may have run, and billed, a USE whose answer is lost: the server
	// that the session is on does not get it too.
	r = newRehomeTest(t, startFakeHost(t, "UTC", func(*chproto.Query) error { return errHangUp }))
	r.sess.State().SetLogicalDatabase("db2")
	_, err = r.send("USE db2")
	requireRefused(t, err, chproto.CodeNetworkError, "read the answer to USE", "the session is unchanged")
}

func TestRehomer_CloseForgetsTheSession(t *testing.T) {
	host := startFakeHost(t, "UTC", acceptAll)
	r := newRehomeTest(t, host)
	r.run("SET max_threads = 1")
	r.rehomer.OnClose(r.sess)
	if len(r.rehomer.sessions) != 0 {
		t.Fatalf("%d sessions are still known after the close", len(r.rehomer.sessions))
	}
	r.sess, r.home = r.newSession(r.sess.ID())
	r.run("USE db2")
	r.requireOn(host)
}

// One agent moves many sessions at once, and a host that does not answer holds
// up no session but its own.
func TestRehomer_SessionsMoveIndependently(t *testing.T) {
	release := make(chan struct{})
	host := startFakeHost(t, "UTC", func(q *chproto.Query) error {
		if q.Body == "USE db2b" {
			<-release
		}
		return nil
	})
	r := newRehomeTest(t, host)
	use := func(sess chsession.Session, sql string) error {
		qctx := newTestQueryContext(sess, sql)
		qctx.Query.ID = "q"
		if err := r.rehomer.OnQuery(context.Background(), qctx); err != nil {
			return err
		}
		if moved, err := qctx.MoveUpstream(context.Background()); err != nil || !moved {
			return fmt.Errorf("the plan returned %v, %w", moved, err)
		}
		r.rehomer.OnQuerySuccess(context.Background(), sess, "q")
		return nil
	}

	stuck, _ := r.newSession(2)
	stuckDone := make(chan error, 1)
	go func() { stuckDone <- use(stuck, "USE db2b") }()

	var wg sync.WaitGroup
	for id := int64(10); id < 18; id++ {
		sess, _ := r.newSession(id)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := use(sess, "USE db2"); err != nil {
				t.Errorf("session %d: %v", id, err)
			}
			if db := sess.State().LogicalDatabaseName(); db != "db2" || upstreamAddress(sess.Upstream()) != host.addr {
				t.Errorf("session %d is in %q on %s", id, db, upstreamAddress(sess.Upstream()))
			}
		}()
	}
	wg.Wait()
	select {
	case err := <-stuckDone:
		t.Fatalf("the held USE ended early: %v", err)
	default:
	}
	close(release)
	if err := <-stuckDone; err != nil {
		t.Fatal(err)
	}
}
