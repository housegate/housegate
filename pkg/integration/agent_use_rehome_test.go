package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"

	housegate "github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/integration/testenv"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/registry"
	pb "github.com/housegate/rewriter-proto/gen/pb"
)

// An agent that discovers its upstream follows a standalone USE to the indexer
// that hosts the database (issue #409).
//
// Topology, both servers in front of the shared ClickHouse:
//
//	client → agent ─┬→ server A (indexer 1, hosts database a)
//	                └→ server B (indexer 2, hosts database b)
//
// Both servers have auth on and only admit the agent's own signature. No
// registry here names an indexer signer, so a server refuses every __peer__
// login, and server A cannot relay the session to server B: only the agent can
// take it there.

const (
	rehomeIndexerA uint64 = 1
	rehomeIndexerB uint64 = 2
	// rehomeIndexerDown is in the agent's registry with an address that
	// nothing listens on.
	rehomeIndexerDown uint64 = 3
)

// rehomeNetwork is the topology above.
type rehomeNetwork struct {
	dbA, dbB, dbDown string
	agent            *testenv.TestProxy
	direct           clickhouse.Conn       // ClickHouse itself, past every proxy
	seenA, seenB     *testenv.RewriterMock // the statements each server took
}

// startRehomeNetwork creates the databases <prefix>_a and <prefix>_b, each with
// a one-row table marker (v is 1 in a and 2 in b), and starts the topology. The
// agent's account owns a, and holds accessToB on b as far as the servers know;
// the agent's registry lists only the permission on a, so that a session
// without a database starts on server A. extra configures both servers.
func startRehomeNetwork(t *testing.T, prefix string, accessToB registry.DbAuth, extra ...testenv.ProxyOption) *rehomeNetwork {
	t.Helper()
	signer, err := auth.NewRelaySigner(testenv.AuthTestKey1)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	n := &rehomeNetwork{dbA: prefix + "_a", dbB: prefix + "_b", dbDown: prefix + "_down", direct: testenv.OpenConnNoDB(t, chEnv.Addr)}
	for i, db := range []string{n.dbA, n.dbB} {
		testenv.MustExec(t, n.direct, "DROP DATABASE IF EXISTS "+db)
		testenv.MustExec(t, n.direct, "CREATE DATABASE "+db)
		t.Cleanup(func() { _ = n.direct.Exec(context.Background(), "DROP DATABASE IF EXISTS "+db) })
		testenv.MustExec(t, n.direct, "CREATE TABLE "+db+".marker (v UInt64) ENGINE = MergeTree ORDER BY v")
		testenv.MustExec(t, n.direct, fmt.Sprintf("INSERT INTO %s.marker VALUES (%d)", db, i+1))
	}

	// What the registry says, the same on both servers and the agent.
	registryOpts := []testenv.ProxyOption{
		testenv.WithLogicalDatabaseAt(n.dbA, rehomeIndexerA),
		testenv.WithLogicalDatabaseAt(n.dbB, rehomeIndexerB),
		testenv.WithLogicalDatabaseAt(n.dbDown, rehomeIndexerDown),
		testenv.WithDatabasePermission(signer.Address(), n.dbA, registry.DbAuthOwner),
	}
	server := func(id uint64, db string, own ...testenv.ProxyOption) (*testenv.TestProxy, *testenv.RewriterMock) {
		rewriterOpt, mock := testenv.WithRewriterMock(t)
		marker := []*pb.AccessedTable{{OriginalTable: "marker", LogicalDatabase: db, PhysicalDatabase: db}}
		mock.SetAccessedTables("SELECT V FROM MARKER", marker)
		mock.SetAccessedTables("INSERT INTO MARKER", marker)
		opts := slices.Concat([]testenv.ProxyOption{
			rewriterOpt,
			testenv.AuthProxyConfig([]string{signer.Address()}, false),
			testenv.WithIndexerID(id),
			testenv.WithRelayKey(testenv.AuthTestKey2),
			testenv.WithCredentialReplace(),
			testenv.WithDatabasePermission(signer.Address(), n.dbB, accessToB),
		}, registryOpts, extra, own)
		return testenv.StartServerProxy(t, chEnv.Addr, opts...), mock
	}
	proxyB, seenB := server(rehomeIndexerB, n.dbB)
	proxyA, seenA := server(rehomeIndexerA, n.dbA, testenv.WithPeerAt(rehomeIndexerB, proxyB))
	n.seenA, n.seenB = seenA, seenB

	n.agent = testenv.StartAgentProxyWithSelector(t, testenv.AuthTestKey1, append(slices.Clone(registryOpts),
		testenv.WithPeerAt(rehomeIndexerA, proxyA),
		testenv.WithPeerAt(rehomeIndexerB, proxyB),
		withDeadIndexer(t, rehomeIndexerDown),
	)...)
	return n
}

// withDeadIndexer registers an indexer at an address that refuses connections.
func withDeadIndexer(t *testing.T, id uint64) testenv.ProxyOption {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve an address: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return func(_ *config.Config, opts *housegate.Options) {
		opts.NetworkState.(*network.InMemoryNetworkState).IndexerInfos[id] = network.IndexerInfo{
			IndexerId: id, IndexerUrl: "127.0.0.1", ClickhouseProxyPort: uint16(port),
		}
	}
}

// session opens one connection through the agent with database selected at
// connect time ("" selects none), and keeps it for every statement.
func (n *rehomeNetwork) session(t *testing.T, database string) *sql.Conn {
	t.Helper()
	return n.sessionWith(t, database, nil)
}

// sessionWith is session with settings that the client sends with every query.
func (n *rehomeNetwork) sessionWith(t *testing.T, database string, settings clickhouse.Settings) *sql.Conn {
	t.Helper()
	db := clickhouse.OpenDB(&clickhouse.Options{
		Addr:     []string{n.agent.Addr},
		Auth:     clickhouse.Auth{Database: database, Username: chEnv.User, Password: chEnv.Password},
		Protocol: clickhouse.Native,
		Settings: settings,
	})
	t.Cleanup(func() { _ = db.Close() })
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("open a session through the agent (database %q): %v", database, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func mustSessionExec(t *testing.T, conn *sql.Conn, statement string) {
	t.Helper()
	if _, err := conn.ExecContext(context.Background(), statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

// requireRefused wants statement to fail with an exception of code whose message
// contains every text.
func requireRefused(t *testing.T, conn *sql.Conn, statement string, code int32, contains ...string) {
	t.Helper()
	_, err := conn.ExecContext(context.Background(), statement)
	var exc *clickhouse.Exception
	if !errors.As(err, &exc) {
		t.Fatalf("%s: %v, want an exception", statement, err)
	}
	t.Logf("%s: %v", statement, exc)
	if exc.Code != code {
		t.Errorf("%s: code %d, want %d", statement, exc.Code, code)
	}
	for _, text := range contains {
		if !strings.Contains(exc.Message, text) {
			t.Errorf("%s: %q does not contain %q", statement, exc.Message, text)
		}
	}
}

// connectionID identifies the connection to ClickHouse that conn's session is
// on. It changes when the session moves.
func connectionID(t *testing.T, conn *sql.Conn) uint64 {
	t.Helper()
	var id uint64
	if err := conn.QueryRowContext(context.Background(), "SELECT connectionId()").Scan(&id); err != nil {
		t.Fatalf("SELECT connectionId(): %v", err)
	}
	return id
}

// requireMarker reads the unqualified table marker on conn.
func requireMarker(t *testing.T, conn *sql.Conn, when string, want uint64) {
	t.Helper()
	var v uint64
	if err := conn.QueryRowContext(context.Background(), "SELECT v FROM marker WHERE v < 10").Scan(&v); err != nil {
		t.Fatalf("read marker %s: %v", when, err)
	}
	if v != want {
		t.Fatalf("marker %s = %d, want %d", when, v, want)
	}
}

// requireRows reads the rows of db.marker that the test wrote, straight from
// ClickHouse.
func (n *rehomeNetwork) requireRows(t *testing.T, db string, want ...uint64) {
	t.Helper()
	rows, err := n.direct.Query(context.Background(), "SELECT v FROM "+db+".marker WHERE v >= 10 ORDER BY v")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []uint64
	for rows.Next() {
		var v uint64
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		got = append(got, v)
	}
	if err := rows.Err(); err != nil || !slices.Equal(got, want) {
		t.Fatalf("rows written to %s = %v, %v; want %v", db, got, err, want)
	}
}

// took counts the statements that start with prefix among those a server took.
func took(mock *testenv.RewriterMock, prefix string) int {
	n := 0
	for _, statement := range mock.SeenSQL() {
		if strings.HasPrefix(statement, prefix) {
			n++
		}
	}
	return n
}

// TestAgent_UseMovesTheSessionToTheHost: a session that opened on server A
// reads and writes a database of server B after a USE of it, and A's own after
// a USE back.
func TestAgent_UseMovesTheSessionToTheHost(t *testing.T) {
	n := startRehomeNetwork(t, "rehome_move", registry.DbAuthOwner)
	conn := n.session(t, n.dbA)
	requireMarker(t, conn, "before the USE", 1)

	mustSessionExec(t, conn, "USE "+n.dbB)
	requireMarker(t, conn, "after USE "+n.dbB, 2)
	mustSessionExec(t, conn, "INSERT INTO marker VALUES (20)")
	n.requireRows(t, n.dbB, 20)
	if a, b := took(n.seenA, "SELECT v FROM marker"), took(n.seenB, "SELECT v FROM marker"); a != 1 || b != 1 {
		t.Fatalf("server A took %d of the two reads and server B %d, want one each", a, b)
	}

	mustSessionExec(t, conn, "USE "+n.dbA)
	requireMarker(t, conn, "after USE "+n.dbA, 1)
	mustSessionExec(t, conn, "INSERT INTO marker VALUES (10)")
	n.requireRows(t, n.dbA, 10)
	n.requireRows(t, n.dbB, 20)
	if a, b := took(n.seenA, "INSERT"), took(n.seenB, "INSERT"); a != 1 || b != 1 {
		t.Fatalf("server A took %d of the two writes and server B %d, want one each", a, b)
	}
}

// TestAgent_UseReachesTheHostWithoutADatabase: a session that opened without a
// database is on the indexer the agent picked, here server A, and a USE still
// takes it to the host of the database.
func TestAgent_UseReachesTheHostWithoutADatabase(t *testing.T) {
	n := startRehomeNetwork(t, "rehome_nodb", registry.DbAuthOwner)
	conn := n.session(t, "")
	mustSessionExec(t, conn, "USE "+n.dbB)
	requireMarker(t, conn, "after USE "+n.dbB, 2)
	mustSessionExec(t, conn, "INSERT INTO marker VALUES (20)")
	n.requireRows(t, n.dbB, 20)
}

// TestAgent_AUseThatCannotMoveLeavesTheSession: a host that refuses the account
// and one that cannot be reached each fail the USE with the reason. The session
// goes on in its database, on the connection it had.
func TestAgent_AUseThatCannotMoveLeavesTheSession(t *testing.T) {
	n := startRehomeNetwork(t, "rehome_stay", 0) // server B grants the account nothing
	conn := n.session(t, n.dbA)
	before := connectionID(t, conn)
	requireStayed := func(t *testing.T) {
		t.Helper()
		requireMarker(t, conn, "after the refused USE", 1)
		if after := connectionID(t, conn); after != before {
			t.Errorf("the session is on connection %d, want %d as before", after, before)
		}
	}

	// The refusal is server B's own.
	requireRefused(t, conn, "USE "+n.dbB, 403, "lacks read on database", n.dbB)
	requireStayed(t)
	requireRefused(t, conn, "USE "+n.dbDown, chproto.CodeNetworkError,
		"cannot move the session to indexer 3", "connection refused", "reconnect with --database "+n.dbDown)
	requireStayed(t)
	mustSessionExec(t, conn, "INSERT INTO marker VALUES (10)")
	n.requireRows(t, n.dbA, 10)
	if got := took(n.seenB, "SELECT") + took(n.seenB, "INSERT"); got != 0 {
		t.Errorf("server B took %d statements of the session, want none but the USE", got)
	}
}

// TestAgent_AUseWithAnExternalTable: a client may send external tables with any
// statement. A USE has no use for them, and the session goes on after it.
func TestAgent_AUseWithAnExternalTable(t *testing.T) {
	n := startRehomeNetwork(t, "rehome_ext", registry.DbAuthOwner)
	conn := n.session(t, n.dbA)
	table, err := ext.NewTable("extra", ext.Column("v", "UInt64"))
	if err != nil {
		t.Fatal(err)
	}
	if err := table.Append(uint64(1)); err != nil {
		t.Fatal(err)
	}
	ctx := clickhouse.Context(context.Background(), clickhouse.WithExternalTable(table))
	for _, use := range []struct {
		database string
		marker   uint64
	}{{n.dbA, 1}, {n.dbB, 2}, {n.dbA, 1}} { // the first USE moves nothing
		if _, err := conn.ExecContext(ctx, "USE "+use.database); err != nil {
			t.Fatalf("USE %s: %v", use.database, err)
		}
		requireMarker(t, conn, "after USE "+use.database, use.marker)
	}
	if _, err := conn.ExecContext(ctx, "USE "+n.dbDown); err == nil {
		t.Fatalf("USE %s of a host that is down succeeded", n.dbDown)
	}
	requireMarker(t, conn, "after a USE that failed", 1)
}

// TestAgent_AMoveIsBilledAsOneStatement: a server bills every signed statement
// that it takes, so the host may get the USE only once.
func TestAgent_AMoveIsBilledAsOneStatement(t *testing.T) {
	usage := &recordingUsageClient{allowAll: true}
	n := startRehomeNetwork(t, "rehome_billing", registry.DbAuthOwner, withUsageClient(usage))
	conn := n.session(t, n.dbA)
	requireMarker(t, conn, "before the USE", 1)
	checksBefore, reportsBefore := usage.snapshot()
	mustSessionExec(t, conn, "USE "+n.dbB)
	checks, reports := usage.snapshot()
	if len(checks)-len(checksBefore) != 1 || len(reports)-len(reportsBefore) != 1 {
		t.Fatalf("the USE cost %d balance checks and %d reports, want one each", len(checks)-len(checksBefore), len(reports)-len(reportsBefore))
	}
	requireMarker(t, conn, "after USE "+n.dbB, 2)
}

// TestAgent_ACanceledUseIsAnswered: a Cancel that reaches the agent while the
// session moves finds the USE answered. ClickHouse ignores a Cancel between two
// queries, so the session goes on in the new database, as the client was told.
func TestAgent_ACanceledUseIsAnswered(t *testing.T) {
	n := startRehomeNetwork(t, "rehome_cancel", registry.DbAuthOwner)
	raw, err := net.DialTimeout("tcp", n.agent.Addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	_ = raw.SetDeadline(time.Now().Add(30 * time.Second))
	codec := chproto.NewCodec(raw, chproto.DirToUpstream)
	const revision = 54453 // before the addendum and chunked packets
	if err := codec.WriteClientHello(&chproto.ClientHello{Name: "canceling client", Major: 25, Minor: 8, ProtocolVersion: revision, Database: n.dbA, User: chEnv.User, Password: chEnv.Password}); err != nil {
		t.Fatal(err)
	}
	codec.SetServerHelloRevisionHint(revision)
	if pkt, err := codec.ReadPacket(uint64(chproto.ServerHelloCode), uint64(chproto.ServerExceptionCode)); err != nil || pkt.Type != uint64(chproto.ServerHelloCode) {
		t.Fatalf("server hello: %+v, %v", pkt, err)
	}
	codec.SetRevision(revision)
	for i, statement := range []string{"USE " + n.dbB, "SELECT throwIf(v != 2, 'not the database of the USE') FROM marker WHERE v < 10"} {
		if err := codec.WriteQuery(&chproto.Query{ID: fmt.Sprintf("rehome-cancel-%d", i), Body: statement, Stage: proto.StageComplete, Info: proto.ClientInfo{
			ProtocolVersion: revision, Major: 25, Minor: 8, Interface: proto.InterfaceTCP, Query: proto.ClientQueryInitial, InitialAddress: "127.0.0.1:0",
		}}); err != nil {
			t.Fatal(err)
		}
		if err := codec.WriteEmptyDataBlock(); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if err := codec.WriteRawPacket([]byte{byte(chproto.ClientCancelCode)}); err != nil {
				t.Fatal(err)
			}
		}
		for done := false; !done; {
			pkt, err := codec.ReadPacket(uint64(chproto.ServerExceptionCode))
			if err != nil || pkt.Type == uint64(chproto.ServerExceptionCode) {
				t.Fatalf("%s: answer %+v, %v", statement, pkt, err)
			}
			done = pkt.Type == uint64(chproto.ServerEndOfStreamCode)
		}
	}
}

// TestAgent_AStatementThatTheServerRefusedKeepsNothing: servers with auth on
// refuse a SET and a temporary table, as statements they do not know. Neither
// exists then, so neither keeps the session from moving.
func TestAgent_AStatementThatTheServerRefusedKeepsNothing(t *testing.T) {
	n := startRehomeNetwork(t, "rehome_refused", registry.DbAuthOwner)
	for _, statement := range []string{"SET max_threads = 3", "CREATE TEMPORARY TABLE mine AS SELECT toUInt64(7) AS v"} {
		conn := n.session(t, n.dbA)
		requireRefused(t, conn, statement, 403)
		mustSessionExec(t, conn, "USE "+n.dbB)
		requireMarker(t, conn, "after USE "+n.dbB, 2)
	}
}

// TestAgent_ServerStateKeepsTheSession: a session with state that only its
// server holds refuses to leave it, keeps the state, and says how to go on. The
// servers have auth off here, and take statements that they do not know.
func TestAgent_ServerStateKeepsTheSession(t *testing.T) {
	n := startRehomeNetwork(t, "rehome_state", registry.DbAuthOwner,
		testenv.WithConfigMutator(func(cfg *config.Config) { cfg.Auth.Enabled = false }))
	noTraces := clickhouse.Settings{"calculate_text_stack_trace": 0}
	for _, tc := range []struct {
		name, statement string
		fails           int32 // the code of its exception
		state           string
		read            string
		want            uint64
	}{
		{"a setting", "SET max_threads = 3", 0, "(SET)", "SELECT toUInt64(getSetting('max_threads'))", 3},
		{"a setting before one that failed", "SET max_threads = 5, compatibility = 'x'", 36,
			"(a SET of several settings, which failed but may have had an effect)", "SELECT toUInt64(getSetting('max_threads'))", 5},
		{"a setting next to another statement", "OPTIMIZE TABLE marker PARALLEL WITH SET max_threads = 4", 0,
			"(a PARALLEL WITH statement)", "SELECT toUInt64(getSetting('max_threads'))", 4},
		{"a temporary table", "CREATE TEMPORARY TABLE mine AS SELECT toUInt64(7) AS v", 0, "(a temporary table)", "SELECT v FROM mine", 7},
		{"a temporary table whose creation failed", "CREATE TEMPORARY TABLE mine AS SELECT throwIf(number = 3) AS v FROM numbers(5)", 395,
			"(a temporary table, which its failed creation may have left)", "EXISTS TEMPORARY TABLE mine", 1},
		{"a temporary table behind a comment in a comment", "CREATE /* /* */ */ TEMPORARY TABLE mine AS SELECT throwIf(number = 3) AS v FROM numbers(5)", 395,
			"(a statement the agent cannot read, which failed but may have had an effect)", "EXISTS TEMPORARY TABLE mine", 1},
		// The code and the words with which ClickHouse makes no temporary table.
		{"a temporary table whose creation failed with code 442", "CREATE TEMPORARY TABLE mine AS SELECT throwIf(number = 3, 'Temporary tables cannot be inside a database', toInt32(442)) AS v FROM numbers(5) SETTINGS allow_custom_error_code_in_throwif = 1", 442,
			"(a temporary table, which its failed creation may have left)", "EXISTS TEMPORARY TABLE mine", 1},
		{"a temporary table whose creation failed with a syntax error", "CREATE TEMPORARY TABLE mine AS SELECT formatQuery(if(number = 3, 'selec 1', 'select 1')) AS v FROM numbers(5)", 62,
			"(a temporary table, which its failed creation may have left)", "EXISTS TEMPORARY TABLE mine", 1},
		// The code of a housegate refusal, from ClickHouse, and without a stack
		// trace: the table exists.
		{"a temporary table whose creation failed with code 403", "CREATE TEMPORARY TABLE mine (v UInt64) AS SELECT a.number FROM numbers(3) AS a LEFT JOIN numbers(3) AS b ON a.number", 403,
			"(a temporary table, which its failed creation may have left)", "EXISTS TEMPORARY TABLE mine", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := n.sessionWith(t, n.dbA, noTraces)
			if tc.fails != 0 {
				requireRefused(t, conn, tc.statement, tc.fails)
			} else {
				mustSessionExec(t, conn, tc.statement)
			}
			requireRefused(t, conn, "USE "+n.dbB, chproto.CodeQueryIsProhibited, tc.state, "reconnect with --database "+n.dbB)
			requireMarker(t, conn, "after the refused USE", 1)
			var got uint64
			if err := conn.QueryRowContext(context.Background(), tc.read).Scan(&got); err != nil || got != tc.want {
				t.Errorf("%s = %d, %v; want %d", tc.read, got, err, tc.want)
			}
		})
	}

	// Without state the same session moves, and the advice works. ClickHouse makes
	// no temporary table in a database, which is where some rewriters put it.
	conn := n.session(t, n.dbA)
	requireRefused(t, conn, "CREATE TEMPORARY TABLE default.mine AS SELECT toUInt64(7) AS v", 442)
	requireRefused(t, conn, "SET compatibility = 'x, y'", 36)
	requireRefused(t, conn, "CRAETE TABLE mine (v UInt64) ENGINE = Memory", 62)
	mustSessionExec(t, conn, "USE "+n.dbB)
	requireMarker(t, conn, "after USE "+n.dbB, 2)
	requireMarker(t, n.session(t, n.dbB), "in a new session", 2)
}

// TestAgent_UseWithTheOfficialClient runs clickhouse-client, which names its
// current database in a setting of every query, the USE included, since 26.8.
func TestAgent_UseWithTheOfficialClient(t *testing.T) {
	bin := testenv.ClickHouseCLI(t)
	testenv.CLIVersion(t)
	n := startRehomeNetwork(t, "rehome_cli", registry.DbAuthOwner)
	const read = "SELECT v FROM marker WHERE v < 10"
	useA, useB, useDown := "USE "+n.dbA, "USE "+n.dbB, "USE "+n.dbDown

	for _, tc := range []struct {
		name, database string
		statements     []string
		want           string
	}{
		{"from the host of --database", n.dbA, []string{read, useB, read, useB, read, useA, read}, "1\n2\n2\n1"},
		{"without a database", "", []string{useB, read, useA, read, useB, read}, "2\n1\n2"},
	} {
		for compression, run := range map[string]func(*testing.T, string, string, string, string) (string, error){
			"compressed": testenv.RunCLICompressedMultiquery,
			"plain": func(t *testing.T, bin, addr, database, query string) (string, error) {
				return testenv.RunCLIMultiqueryIgnoreError(t, bin, addr, database, query)
			},
		} {
			t.Run(tc.name+", "+compression, func(t *testing.T) {
				out, err := run(t, bin, n.agent.Addr, tc.database, strings.Join(tc.statements, "; "))
				if err != nil || out != tc.want {
					t.Fatalf("%v; output:\n%s\nwant:\n%s", err, out, tc.want)
				}
			})
		}
	}

	t.Run("a USE that cannot move", func(t *testing.T) {
		// --ignore-error goes on after the refusal, and reports success.
		out, err := testenv.RunCLIMultiqueryIgnoreError(t, bin, n.agent.Addr, n.dbA, strings.Join([]string{read, useDown, read, useB, read}, "; "))
		lines := strings.Split(out, "\n")
		if len(lines) < 4 || lines[0] != "1" || !slices.Equal(lines[len(lines)-2:], []string{"1", "2"}) ||
			!strings.Contains(out, "Code: 210") || !strings.Contains(out, "reconnect with --database "+n.dbDown) {
			t.Fatalf("%v; output:\n%s\nwant 1, the refusal with its reason, 1 and, after another USE, 2", err, out)
		}
	})
}
