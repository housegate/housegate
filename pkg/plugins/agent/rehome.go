package agent

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/sqlsurface"
)

// defaultRehomeTimeout is Rehomer.Timeout when it is zero.
const defaultRehomeTimeout = 10 * time.Second

// rehomeRefusalLogEvery throttles the log line of a USE that could not move
// its session: a client may repeat it in a loop.
const rehomeRefusalLogEvery = time.Minute

// Rehomer moves a session of an agent that discovers its upstream to the
// indexer hosting the database that a standalone USE names, over a connection
// the agent opens itself. Left to the indexer the session is on, such a USE
// would be relayed to the host with a __peer__ login, which a server whose
// registry trusts no indexer signer refuses.
//
// OnQuery only decides. A USE that has to move the session gets a MoveUpstream
// plan (plugin.QueryContext), which the relay runs in place of forwarding it,
// once the plugins after this one have signed it: the plan opens the connection
// and sends the client's own USE there, and the session switches to it only when
// the host accepts that USE. So the USE runs once, and every failure ends that
// one USE and leaves the session on its indexer, in its database.
//
// The database is the only thing a move can restore, so a session that may hold
// other state on its server (serverState) does not move: its USE is refused and
// the client is told to open a new connection with the database instead.
//
// Only a standalone USE moves a session. A statement that names a table of
// another database (SELECT ... FROM db2.t) is forwarded as before.
type Rehomer struct {
	// Selector finds the host. The session dialer chooses with the same one.
	Selector *Selector
	// Dial connects to a housegate over the transport of the session dialer,
	// so that the host's certificate is checked like a first upstream's. The
	// connection reports the address it was dialed with (UpstreamAddress).
	Dial func(ctx context.Context, addr string) (*chproto.Codec, error)
	// Timeout bounds the lookup of the host, and then the move: the dial, the
	// handshake and the host's answer. Zero means defaultRehomeTimeout.
	Timeout time.Duration

	mu       sync.Mutex
	sessions map[int64]*rehomeState
}

// rehomeState is what the Rehomer knows about one session.
type rehomeState struct {
	// holds names the first state that a statement left on the server, or may
	// have left. It stays for the life of the session: whether a transaction
	// ended or a temporary table was dropped is not followed.
	holds string
	// last is the statement under way, the one OnQuery let through last.
	last rehomeStatement
}

// rehomeStatement is a statement under way: the database it selects, for a USE
// the agent can follow, or the state it leaves on the server (serverState), if
// that is what holds names.
type rehomeStatement struct{ queryID, use, leaves string }

// OnQuery follows a standalone USE to the indexer hosting its database and
// notes what every other statement leaves on the server.
func (h *Rehomer) OnQuery(ctx context.Context, qctx *plugin.QueryContext) error {
	if qctx == nil || qctx.Query == nil || qctx.Session == nil {
		return nil
	}
	id := qctx.Session.ID()
	h.mu.Lock()
	st := h.state(id)
	st.last = rehomeStatement{} // it has ended
	holds := st.holds
	h.mu.Unlock()

	stmt := rehomeStatement{queryID: qctx.Query.ID}
	// A USE that cannot be read exactly is not followed: it is forwarded, and
	// counts as state like that of any other statement.
	if db, isUse, err := sqlsurface.ParseUseDatabaseStrict(qctx.Query.Body); err == nil && isUse {
		if err := h.follow(ctx, qctx, db, holds); err != nil {
			return err
		}
		stmt.use = db
	} else if holds == "" {
		stmt.leaves = serverState(qctx.Query.Body)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	st = h.state(id)
	st.last = stmt
	if stmt.leaves != "" {
		// From now on, and not from its success on: a canceled statement may
		// have taken effect. OnException and OnQueryAbort take it back.
		st.holds = stmt.leaves
	}
	return nil
}

// follow has the relay move the session to the indexer hosting db (move),
// unless the session is there already or the registry does not host db: the
// server the session is on then answers the USE as it came. holds is the state
// that keeps the session where it is, if any. An error is the refusal that the
// client gets.
func (h *Rehomer) follow(ctx context.Context, qctx *plugin.QueryContext, db, holds string) error {
	sess := qctx.Session
	// A session that is in db already has nothing to lose when it cannot move
	// to the host (a replica serves it while the owner is down, say): the USE
	// is left to the server it is on. Not so with state, which is lost if that
	// server relays the session to the host.
	stays := holds == "" && sess.State().LogicalDatabaseName() == db

	lookup, cancel := h.bounded(ctx)
	defer cancel()
	host, err := h.Selector.HostOf(lookup, db)
	if err != nil {
		return h.cannotMove(ctx, db, stays, chproto.CodeNetworkError, fmt.Sprintf("USE %s: %v; the session is unchanged", db, err))
	}
	if !host.IsHost || host.Addr() == upstreamAddress(sess.Upstream()) {
		return nil
	}
	if holds != "" {
		return h.cannotMove(ctx, db, stays, chproto.CodeQueryIsProhibited, fmt.Sprintf(
			"USE %s: indexer %d hosts the database, and the session cannot move there without losing state on its current server (%s); reconnect with --database %s",
			db, host.IndexerId, holds, db))
	}
	qctx.Query.Settings = withoutDatabase(qctx.Query.Settings)
	qctx.MoveUpstream = func(ctx context.Context) (bool, error) {
		return h.move(ctx, qctx, db, host, stays)
	}
	return nil
}

// cannotMove reports a USE of db whose session stays where it is. It returns
// the refusal for the client, or nil when the server the session is on answers
// the USE (stays).
func (h *Rehomer) cannotMove(ctx context.Context, db string, stays bool, code int32, message string) error {
	_, logger := log.FromContext(ctx)
	logger.InfoEvery(fmt.Sprintf("agent-rehome-refused-%d", code), rehomeRefusalLogEvery,
		"agent: a USE could not move its session to the indexer hosting the database",
		"database", db, "left_to_current_upstream", stays, "reason", message)
	if stays {
		return nil
	}
	return &chproto.ClientError{Code: code, Message: message}
}

// move is the MoveUpstream plan of a USE of db: it runs the USE on host, and
// moves the session there if host accepts it. stays is as in cannotMove.
func (h *Rehomer) move(ctx context.Context, qctx *plugin.QueryContext, db string, host Choice, stays bool) (moved bool, err error) {
	sess := qctx.Session
	from := upstreamAddress(sess.Upstream())
	err = h.switchTo(ctx, sess, db, host.Addr(), qctx.Query)
	var refusal *chproto.ClientError
	switch {
	case errors.As(err, &refusal): // the host's own
		return false, refusal
	case err != nil:
		return false, h.cannotMove(ctx, db, stays, chproto.CodeNetworkError, fmt.Sprintf(
			"USE %s: cannot move the session to indexer %d (%s), which hosts the database: %v; the session is unchanged; reconnect with --database %s",
			db, host.IndexerId, host.Addr(), err, db))
	}
	// The relay opens its completion probes in this database.
	sess.State().SetDatabase(db)
	_, logger := log.FromContext(ctx)
	logger.Infow("agent: session moved to the indexer hosting its database",
		"database", db, "indexer_id", host.IndexerId, "from", from, "upstream", host.Addr())
	return true, nil
}

// switchTo opens the session in db on the housegate at addr and switches to it
// once that housegate has completed use. A *chproto.ClientError is its refusal
// of use.
func (h *Rehomer) switchTo(ctx context.Context, sess chsession.Session, db, addr string, use *chproto.Query) error {
	hello := sess.State().UpstreamHello() // a clone
	switcher, ok := sess.(chsession.ConfirmedSwitcher)
	if hello == nil || !ok {
		return errors.New("the session has no handshake to repeat")
	}
	hello.Database = db
	ctx, cancel := h.bounded(ctx)
	defer cancel()
	up, err := h.Dial(ctx, addr)
	if err != nil {
		return err
	}
	return switcher.SwitchUpstreamConfirmed(ctx, up, hello, func(_ context.Context, up *chproto.Codec) error {
		return complete(up, use)
	})
}

func (h *Rehomer) bounded(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := h.Timeout
	if timeout <= 0 {
		timeout = defaultRehomeTimeout
	}
	return context.WithTimeout(ctx, timeout)
}

// complete sends use, which has no input and no result, over up and reads the
// answer to its end. nil means that the server completed it, and a
// *chproto.ClientError carries the code and the text of the server's Exception.
func complete(up *chproto.Codec, use *chproto.Query) error {
	up.SetCompression(use.Compression)
	if err := up.WriteQuery(use); err != nil {
		return fmt.Errorf("send USE: %w", err)
	}
	if err := up.WriteEmptyDataBlock(); err != nil {
		return fmt.Errorf("end the input of USE: %w", err)
	}
	for {
		pkt, err := up.ReadPacket(uint64(chproto.ServerExceptionCode))
		if err != nil {
			return fmt.Errorf("read the answer to USE: %w", err)
		}
		switch pkt.Type {
		case uint64(chproto.ServerEndOfStreamCode):
			return nil
		case uint64(chproto.ServerExceptionCode):
			exc, ok := pkt.Decoded.(*chproto.Exception)
			if !ok {
				return fmt.Errorf("read the answer to USE: %w: exception decoded as %T", chproto.ErrDecode, pkt.Decoded)
			}
			return &chproto.ClientError{Code: int32(exc.Code), Message: exc.Message}
		}
	}
}

// OnQuerySuccess makes the database of a USE that took effect the session's. A
// replica failover looks up the replicas of that database and opens the
// session in it.
func (h *Rehomer) OnQuerySuccess(_ context.Context, sess chsession.Session, queryID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := h.state(sess.ID())
	if st.last.queryID != queryID {
		return
	}
	if st.last.use != "" {
		sess.State().SetLogicalDatabase(st.last.use)
	}
	st.last = rehomeStatement{}
}

// OnException takes back the state of a statement that failed, unless ClickHouse
// may have kept it: the table of a CREATE ... AS SELECT whose SELECT failed, or
// what the other statements of a PARALLEL WITH did. Only a refusal by the server's
// housegate shows that the statement never reached ClickHouse.
func (h *Rehomer) OnException(_ context.Context, sess chsession.Session, exc *chproto.Exception) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := h.state(sess.ID())
	refusedByHousegate := int32(exc.Code) == chproto.CodePluginRefusal && !strings.HasPrefix(exc.Message, "DB::Exception")
	switch leaves := st.last.leaves; {
	case leaves == "": // and what an earlier statement left stays
	case refusedByHousegate || (leaves != temporaryTable && leaves != statementChain):
		st.holds = ""
	case leaves == temporaryTable:
		st.holds = temporaryTable + ", which its failed creation may have left"
	}
	st.last = rehomeStatement{}
	return nil
}

// OnQueryAbort takes back the state of a statement that a plugin of the agent
// refused.
func (h *Rehomer) OnQueryAbort(_ context.Context, qctx *plugin.QueryContext) {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := h.state(qctx.Session.ID())
	if st.last.queryID != qctx.Query.ID {
		return
	}
	if st.last.leaves != "" {
		st.holds = ""
	}
	st.last = rehomeStatement{}
}

// OnClose forgets the session.
func (h *Rehomer) OnClose(sess chsession.Session) {
	h.mu.Lock()
	delete(h.sessions, sess.ID())
	h.mu.Unlock()
}

// state returns the entry of session id, created on first use. The caller holds
// h.mu.
func (h *Rehomer) state(id int64) *rehomeState {
	st := h.sessions[id]
	if st == nil {
		if h.sessions == nil {
			h.sessions = make(map[int64]*rehomeState)
		}
		st = &rehomeState{}
		h.sessions[id] = st
	}
	return st
}

// The states (serverState) that a statement can leave although it failed.
const (
	temporaryTable = "a temporary table"
	statementChain = "a PARALLEL WITH statement"
)

// What leaves nothing in the server's session: statements, by their first word,
// and what a CREATE, an ATTACH or a REPLACE makes. These are all the words that
// ClickHouse 25.8 and 26.8 take in these places, except those that serverState
// names as state.
var (
	harmlessStatements = strings.Fields(`ALTER BACKUP CHECK COMMIT COPY DELETE DESC DESCRIBE DETACH
		DROP EXCHANGE EXISTS EXPLAIN FROM GRANT INSERT KILL MOVE OPTIMIZE RENAME REVOKE ROLLBACK
		SELECT SHOW SNAPSHOT SYSTEM TRUNCATE UNDROP UPDATE WATCH WITH`)
	harmlessObjects = strings.Fields(`DATABASE DEFINER DICTIONARY FUNCTION HANDLER INDEX LIVE MASKING
		MATERIALIZED NAMED POLICY PROFILE QUOTA RESOURCE ROLE ROW SETTINGS SQL TABLE UNIQUE USER VIEW
		WINDOW WORKLOAD`)
)

// serverState names what sql can leave in the server's session, where it cannot
// be rebuilt on another server: a setting, a temporary table, a transaction. It
// returns "" only for a statement known to leave nothing. One that the agent
// does not know or cannot read keeps the session too, since refusing a later
// move loses nothing. A USE gets here only when ParseUseDatabaseStrict does not
// take it (USE DATABASE db), so the database it selects is unknown.
func serverState(sql string) string {
	const unreadable = "a statement the agent cannot read"
	if chain, err := isChain(sql); err != nil {
		return unreadable
	} else if chain {
		return statementChain
	}
	words, err := sqlsurface.LeadingKeywords(sql, 1)
	switch {
	case err != nil:
		return unreadable
	case len(words) == 0 || slices.Contains(harmlessStatements, words[0]): // (SELECT 1) starts with no word
		return ""
	case words[0] == "USE":
		return "a USE the agent cannot follow"
	case words[0] != "CREATE" && words[0] != "ATTACH" && words[0] != "REPLACE":
		return words[0]
	}
	words, err = sqlsurface.LeadingKeywords(sql, 4)
	if err != nil {
		return unreadable
	}
	object := words[1:]
	if len(object) > 2 && object[0] == "OR" { // OR REPLACE
		object = object[2:]
	}
	switch {
	case len(object) == 0:
		return words[0]
	case object[0] == "TEMPORARY":
		return temporaryTable
	case slices.Contains(harmlessObjects, object[0]):
		return ""
	}
	return words[0] + " " + object[0]
}

// isChain reports whether sql is several statements in one, <statement> PARALLEL
// WITH <statement>. Any statement can be part of it, a SET or a USE too, and has
// its effect even if another one fails.
func isChain(sql string) (bool, error) {
	if !strings.Contains(strings.ToUpper(sql), "PARALLEL") {
		return false, nil // without reading all of it
	}
	surfaces, err := sqlsurface.ScanWith(sql, sqlsurface.Options{AllowStringEscapes: true, DecodeIdentifierEscapes: true})
	if err != nil {
		return false, err
	}
	isWord := func(t sqlsurface.Token, word string) bool {
		return t.Kind == sqlsurface.TokenWord && strings.EqualFold(t.Text, word)
	}
	for i, token := range surfaces.Tokens {
		if i > 0 && isWord(surfaces.Tokens[i-1], "PARALLEL") && isWord(token, "WITH") {
			return true, nil
		}
	}
	return false, nil
}

// withoutDatabase returns a copy of settings without the database setting.
// clickhouse-client 26.8 sends its current database in it with every query, a
// USE included, which then names the previous database. The host's session is in
// the new one, and a server refuses the setting unless it names the database
// its session is in (querysettings).
func withoutDatabase(settings []chproto.Setting) []chproto.Setting {
	return slices.DeleteFunc(slices.Clone(settings), func(s chproto.Setting) bool { return s.Key == "database" })
}

// upstreamAddress is the address up was dialed with, or "" when its connection
// does not report one.
func upstreamAddress(up *chproto.Codec) string {
	if up == nil {
		return ""
	}
	if named, ok := up.Conn().(interface{ UpstreamAddress() string }); ok {
		return named.UpstreamAddress()
	}
	return ""
}

var (
	_ plugin.QueryPlugin        = (*Rehomer)(nil)
	_ plugin.ExceptionPlugin    = (*Rehomer)(nil)
	_ plugin.QueryAbortPlugin   = (*Rehomer)(nil)
	_ plugin.QuerySuccessPlugin = (*Rehomer)(nil)
	_ plugin.ClosePlugin        = (*Rehomer)(nil)
)
