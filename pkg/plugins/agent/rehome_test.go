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
		Signer:   &Plugin{Signer: r.signer},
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

// send runs sql through OnQuery like the relay does for a new client query.
func (r *rehomeTest) send(sql string, settings ...chproto.Setting) (*plugin.QueryContext, error) {
	r.t.Helper()
	r.queries++
	qctx := newTestQueryContext(r.sess, sql)
	qctx.Query.ID = fmt.Sprintf("q%d", r.queries)
	qctx.Query.Info = proto.ClientInfo{ProtocolVersion: rehomeTestRev, InitialQueryID: qctx.Query.ID, InitialUser: "alice", Interface: proto.InterfaceTCP, Query: proto.ClientQueryInitial}
	qctx.Query.Stage = proto.StageComplete
	qctx.Query.Compression = proto.CompressionEnabled
	qctx.Query.Settings = settings
	return qctx, r.rehomer.OnQuery(context.Background(), qctx)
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
	maxThreads := chproto.Setting{Key: "max_threads", Value: "1", Important: true}

	qctx, err := r.send("USE db2", maxThreads, chproto.Setting{Key: "database", Value: "db1", Important: true})
	if err != nil {
		t.Fatal(err)
	}

	// The host got the client's hello, in the new database.
	hellos, queries := host.seen()
	if len(hellos) != 1 || hellos[0].User != "alice" || hellos[0].Password != "pw" || hellos[0].Name != "ClickHouse client" || hellos[0].Database != "db2" {
		t.Fatalf("the host saw the hellos %+v", hellos)
	}
	// It was asked first with a signed copy of the USE, under a query id of its
	// own and without the setting that names the previous database.
	if len(queries) != 1 {
		t.Fatalf("the host got %d queries before the client's USE, want the agent's copy", len(queries))
	}
	probe := queries[0]
	if probe.Body != "USE db2" || !strings.HasPrefix(probe.ID, "__housegate_rehome_1_") || probe.Info.InitialQueryID != probe.ID || probe.Info.InitialUser != "alice" {
		t.Errorf("the agent's copy is %+v", probe)
	}
	if want := []chproto.Setting{maxThreads, {Key: auth.AuthTokenSettingKey, Value: "'token-at-100'", Custom: true}}; !reflect.DeepEqual(probe.Settings, want) {
		t.Errorf("settings of the agent's copy = %+v, want %+v", probe.Settings, want)
	}

	// Now the session is there, and the client's own USE goes the same way: its
	// query is as the client sent it, for the signer that runs next, without the
	// previous database.
	r.requireOn(host)
	if qctx.Query.ID != "q1" || qctx.Query.Body != "USE db2" || qctx.Query.Compression != proto.CompressionEnabled || !reflect.DeepEqual(qctx.Query.Settings, []chproto.Setting{maxThreads}) {
		t.Errorf("the client's query became %+v", qctx.Query)
	}
	if _, err := r.home.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Errorf("read on the previous connection = %v, want EOF: the session left it", err)
	}

	// The client's database changes with the success of its own USE.
	r.requireDatabases("db1", "db2", "db2")
	r.succeed(qctx)
	r.requireDatabases("db2", "db2", "db2")

	// The session stays there for the host's databases.
	r.run("SELECT 1")
	r.run("USE db2b")
	r.requireOn(host)
	r.requireDatabases("db2b", "db2", "db2")
	if len(r.dials) != 1 {
		t.Errorf("dialed %q, want the host once", r.dials)
	}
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
			qctx, err := r.send("USE "+database, settings...)
			if err != nil {
				t.Fatal(err)
			}
			if qctx.Query.Body != "USE "+database || !reflect.DeepEqual(qctx.Query.Settings, settings) {
				t.Errorf("the query became %+v", qctx.Query)
			}
			r.requireUnmoved()
			r.succeed(qctx)
			// The client is in the new database; the connection was not reopened.
			r.requireDatabases(database, "db1", "db1")
			if len(r.dials) != 0 || len(r.signer.calls) != 0 {
				t.Errorf("dialed %q and signed %q, want neither", r.dials, r.signer.calls)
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

type failingSigner struct{ err error }

func (s failingSigner) Address() string                  { return "0x0000000000000000000000000000000000000002" }
func (s failingSigner) SignToken(string) (string, error) { return "", s.err }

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
		{name: "the copy cannot be signed", use: "db2",
			change: func(r *rehomeTest) {
				r.rehomer.Signer = &Plugin{Signer: failingSigner{errors.New("no key")}}
			},
			want: []string{cannotMove + "2 (127.0.0.1:", "no key"}},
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
		"BEGIN TRANSACTION":                        "a transaction",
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

// Only a statement that succeeded left state behind.
func TestRehomer_AFailedStatementLeavesNoState(t *testing.T) {
	host := startFakeHost(t, "UTC", acceptAll)
	r := newRehomeTest(t, host)
	if _, err := r.send("SET no_such_setting = 1"); err != nil { // the server refuses it
		t.Fatal(err)
	}
	r.rehomer.OnQuerySuccess(context.Background(), r.sess, "another query")
	r.run("SELECT 1")
	r.run("USE db2")
	r.requireOn(host)
}

func TestServerState(t *testing.T) {
	const table, unread = "a temporary table", "a statement the agent cannot read"
	for sql, want := range map[string]string{
		"set a = 1":         "SET",
		"SET ROLE NONE":     "SET",
		"begin":             "a transaction",
		"START TRANSACTION": "a transaction",
		"EXECUTE AS bob":    "EXECUTE AS",
		"create /* c */ temporary table t (x Int8)": table,
		"CREATE TEMPORARY VIEW v AS SELECT 1":       table,
		"REPLACE TEMPORARY TABLE t (x Int8)":        table,
		"ATTACH TEMPORARY TABLE t (x Int8)":         table,
		"USE {db:Identifier}":                       "a USE the agent cannot follow",
		"#x":                                        unread,
		"CREATE /* /* */ */ TABLE t (x Int8)":       unread,

		"":                                       "",
		"SELECT 1":                               "",
		"(SELECT 1)":                             "",
		"SELECT /* /* */ */ 1":                   "", // the first word is enough
		"INSERT INTO t VALUES (1)":               "",
		"WITH 1 AS x SELECT x":                   "",
		"SHOW TABLES":                            "",
		"SYSTEM START MERGES":                    "",
		"CREATE TABLE temporary (x Int8)":        "",
		"CREATE TABLE IF NOT EXISTS t (x Int8)":  "",
		"CREATE OR REPLACE TABLE t (x Int8)":     "",
		"CREATE OR REPLACE TABLE temporary AS t": "",
		"REPLACE TABLE t (x Int8)":               "",
		"ATTACH TABLE t":                         "",
		"DROP TABLE t":                           "",
		"COMMIT":                                 "",
	} {
		if got := serverState(sql); got != want {
			t.Errorf("serverState(%q) = %q, want %q", sql, got, want)
		}
	}
}

// A session that is in the database already, on an indexer that is not its
// host (a replica took it over, say), gets a USE of it answered there when it
// cannot move: refusing the USE would break what works.
func TestRehomer_AUseOfTheSessionsOwnDatabaseIsNeverRefusedHere(t *testing.T) {
	refuseLookup := func(r *rehomeTest) {
		r.rehomer.Selector.Databases = &failingHosting{err: errors.New("network state unreachable")}
	}
	for _, tc := range []struct {
		name, database string
		change         func(r *rehomeTest)
	}{
		{name: "the host is down", database: "db3"},
		{name: "the lookup fails", database: "db2", change: refuseLookup},
		{name: "the session holds state", database: "db2", change: func(r *rehomeTest) { r.run("SET max_threads = 1") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRehomeTest(t, startFakeHost(t, "UTC", acceptAll))
			r.sess.State().SetLogicalDatabase(tc.database)
			if tc.change != nil {
				tc.change(r)
			}
			restated := []chproto.Setting{{Key: "database", Value: tc.database}}
			qctx, err := r.send("USE "+tc.database, restated...)
			if err != nil {
				t.Fatal(err)
			}
			if got := upstreamAddress(r.sess.Upstream()); got != rehomeHome || !reflect.DeepEqual(qctx.Query.Settings, restated) {
				t.Fatalf("on %s with %+v, want the query forwarded as it came", got, qctx.Query)
			}
		})
	}

	// When the host can be reached, the session goes back to it.
	host := startFakeHost(t, "UTC", acceptAll)
	r := newRehomeTest(t, host)
	r.sess.State().SetLogicalDatabase("db2")
	r.run("USE db2")
	r.requireOn(host)

	// And the host's own refusal counts.
	r = newRehomeTest(t, startFakeHost(t, "UTC", func(*chproto.Query) error {
		return &chproto.ClientError{Code: chproto.CodeAccessDenied, Message: "no access"}
	}))
	r.sess.State().SetLogicalDatabase("db2")
	_, err := r.send("USE db2")
	requireRefused(t, err, chproto.CodeAccessDenied, "no access")
}

// The host accepted the agent's copy, so the session moved, but the client's
// own USE did not succeed: the client may believe it is still in the previous
// database, and its next statement must not run in the other one.
func TestRehomer_AMoveWithoutTheClientsUseTakesOnlyAUse(t *testing.T) {
	stale := chproto.Setting{Key: "database", Value: "db1"}
	setup := func(t *testing.T) (*rehomeTest, *fakeHost) {
		host := startFakeHost(t, "UTC", acceptAll)
		r := newRehomeTest(t, host)
		if _, err := r.send("USE db2"); err != nil { // no success follows
			t.Fatal(err)
		}
		r.requireOn(host)
		for _, sql := range []string{"SELECT 1", "USE DATABASE db2", "INSERT INTO t FORMAT Native"} {
			_, err := r.send(sql)
			requireRefused(t, err, chproto.CodeQueryIsProhibited, "the indexer hosting db2", "send a USE again", "reconnect with --database db2")
		}
		r.requireDatabases("db1", "db2", "db2")
		return r, host
	}

	t.Run("the same USE again", func(t *testing.T) {
		r, _ := setup(t)
		qctx := r.run("USE db2", stale)
		if len(qctx.Query.Settings) != 0 {
			t.Errorf("settings = %+v, want none: the host's session is in db2", qctx.Query.Settings)
		}
		r.requireDatabases("db2", "db2", "db2")
		r.run("SELECT 1")
		if len(r.dials) != 1 {
			t.Errorf("dialed %q, want the host once", r.dials)
		}
	})
	t.Run("another database of the host", func(t *testing.T) {
		r, _ := setup(t)
		r.run("USE db2b", stale)
		r.requireDatabases("db2b", "db2", "db2")
		r.run("SELECT 1")
	})
	t.Run("the previous database, whose host is down", func(t *testing.T) {
		r, host := setup(t)
		// db1 is still the client's database, but this is not a server it was
		// in: the USE must not be left to it.
		_, err := r.send("USE db1", stale)
		requireRefused(t, err, chproto.CodeNetworkError, "USE db1: cannot move the session to indexer 1")
		r.requireOn(host)
		_, err = r.send("SELECT 1")
		requireRefused(t, err, chproto.CodeQueryIsProhibited, "send a USE again")
	})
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
