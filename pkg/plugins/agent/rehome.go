package agent

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/sqlsurface"
)

// defaultRehomeTimeout bounds one move when Rehomer.Timeout is zero.
const defaultRehomeTimeout = 10 * time.Second

// rehomeRefusalLogEvery throttles the log line of a USE that could not move
// its session: a client may repeat it in a loop.
const rehomeRefusalLogEvery = time.Minute

// Rehomer moves a session of an agent that discovers its upstream to the
// indexer hosting the database that a standalone USE names, over a connection
// the agent opens and signs itself. Left to the indexer the session is on,
// such a USE would be relayed to the host with a __peer__ login, which a server
// whose registry trusts no indexer signer refuses.
//
// The host answers the USE before the session moves: the agent first sends its
// own copy on the new connection, and only when the host accepts that copy does
// the session switch and the client's USE follow it. Every failure ends that
// one USE and leaves the session on its indexer, in its database.
//
// The database is the only thing a move can restore, so a session that holds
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
	// Signer signs the agent's copy of the USE like every query of the client.
	Signer *Plugin
	// Timeout bounds one move: the lookup, the dial, the handshake and the
	// host's answer. Zero means defaultRehomeTimeout.
	Timeout time.Duration

	mu       sync.Mutex
	sessions map[int64]*rehomeState
}

// rehomeState is what the Rehomer knows about one session.
type rehomeState struct {
	// last is the statement OnQuery let through last. What it changes counts
	// once it has succeeded.
	last rehomeStatement
	// holds names the first state a statement left on the server. It stays for
	// the life of the session: whether a transaction ended or a temporary
	// table was dropped is not followed.
	holds string
	// unsettled is the database the session moved into while no USE of the
	// client has succeeded since. The host accepted the agent's copy, so its
	// session is in that database; the client, whose own USE failed or was
	// canceled, may believe it is still in the previous one.
	unsettled string
}

// rehomeStatement is a statement under way: the database it selects, for a USE
// the agent can follow, or else the state it leaves on the server (serverState).
type rehomeStatement struct{ queryID, use, leaves string }

// OnQuery follows a standalone USE to the indexer hosting its database and
// notes what every other statement would leave on the server.
func (h *Rehomer) OnQuery(ctx context.Context, qctx *plugin.QueryContext) error {
	if qctx == nil || qctx.Query == nil || qctx.Session == nil {
		return nil
	}
	id := qctx.Session.ID()
	h.mu.Lock()
	known := *h.state(id)
	h.mu.Unlock()

	stmt := rehomeStatement{queryID: qctx.Query.ID}
	// A USE that cannot be read exactly is not followed: it is forwarded, and
	// its success counts as state like that of any other statement.
	if db, isUse, err := sqlsurface.ParseUseDatabaseStrict(qctx.Query.Body); err == nil && isUse {
		moved, err := h.follow(ctx, qctx, db, known)
		if err != nil {
			return err
		}
		if moved || known.unsettled != "" {
			qctx.Query.Settings = withoutDatabase(qctx.Query.Settings)
		}
		stmt.use = db
	} else if known.unsettled != "" {
		return &chproto.ClientError{Code: chproto.CodeQueryIsProhibited, Message: fmt.Sprintf(
			"the session moved to the indexer hosting %[1]s, but its USE %[1]s did not complete there; send a USE again, or reconnect with --database %[1]s",
			known.unsettled)}
	} else {
		stmt.leaves = serverState(qctx.Query.Body)
	}

	h.mu.Lock()
	h.state(id).last = stmt
	h.mu.Unlock()
	return nil
}

// follow moves the session to the indexer hosting db, unless it is there
// already or the registry does not host db: the client's USE then goes to the
// server the session is on, which answers it. known is what OnQuery found
// recorded about the session. An error is the refusal the client gets; the
// session is then where it was.
func (h *Rehomer) follow(ctx context.Context, qctx *plugin.QueryContext, db string, known rehomeState) (moved bool, err error) {
	sess := qctx.Session
	_, logger := log.FromContext(ctx)
	// A session that cannot move to the host of the database it is in already
	// (a replica serves it while the owner is down, say) has lost nothing: the
	// server it is on answers.
	inDatabase := known.unsettled == "" && sess.State().LogicalDatabaseName() == db
	refuse := func(code int32, message string) (bool, error) {
		logger.InfoEvery(fmt.Sprintf("agent-rehome-refused-%d", code), rehomeRefusalLogEvery,
			"agent: a USE could not move its session to the indexer hosting the database",
			"database", db, "left_to_current_upstream", inDatabase, "reason", message)
		if inDatabase {
			return false, nil
		}
		return false, &chproto.ClientError{Code: code, Message: message}
	}

	timeout := h.Timeout
	if timeout <= 0 {
		timeout = defaultRehomeTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	host, err := h.Selector.HostOf(ctx, db)
	if err != nil {
		return refuse(chproto.CodeNetworkError, fmt.Sprintf("USE %s: %v; the session is unchanged", db, err))
	}
	from := upstreamAddress(sess.Upstream())
	if !host.IsHost || host.Addr() == from {
		return false, nil
	}
	if known.holds != "" {
		return refuse(chproto.CodeQueryIsProhibited, fmt.Sprintf(
			"USE %s: indexer %d hosts the database, and the session cannot move there without losing state on its current server (%s); reconnect with --database %s",
			db, host.IndexerId, known.holds, db))
	}

	err = h.move(ctx, qctx, db, host.Addr())
	var refused *hostRefusal
	switch {
	case errors.As(err, &refused):
		return false, &chproto.ClientError{Code: int32(refused.exc.Code), Message: refused.exc.Message}
	case err != nil:
		return refuse(chproto.CodeNetworkError, fmt.Sprintf(
			"USE %s: cannot move the session to indexer %d (%s), which hosts the database: %v; the session is unchanged; reconnect with --database %s",
			db, host.IndexerId, host.Addr(), err, db))
	}
	// The relay opens its completion probes in this database.
	sess.State().SetDatabase(db)
	h.mu.Lock()
	h.state(sess.ID()).unsettled = db
	h.mu.Unlock()
	logger.Infow("agent: session moved to the indexer hosting its database",
		"database", db, "indexer_id", host.IndexerId, "from", from, "upstream", host.Addr())
	return true, nil
}

// move connects to the housegate at addr, opens the session there in db and
// switches to it once it has accepted the agent's copy of the client's USE. A
// *hostRefusal is its refusal of that copy.
func (h *Rehomer) move(ctx context.Context, qctx *plugin.QueryContext, db, addr string) error {
	sess := qctx.Session
	hello := sess.State().UpstreamHello() // a clone
	switcher, ok := sess.(chsession.ConfirmedSwitcher)
	if hello == nil || !ok {
		return errors.New("the session has no handshake to repeat")
	}
	hello.Database = db
	up, err := h.Dial(ctx, addr)
	if err != nil {
		return err
	}
	return switcher.SwitchUpstreamConfirmed(ctx, up, hello, func(ctx context.Context, up *chproto.Codec) error {
		return h.confirmUse(ctx, sess, qctx.Query, up)
	})
}

// hostRefusal is a host's own refusal of a USE.
type hostRefusal struct{ exc *chproto.Exception }

func (e *hostRefusal) Error() string {
	return fmt.Sprintf("refused: code=%d %s", e.exc.Code, e.exc.Message)
}

// confirmUse sends the agent's own signed copy of the client's USE over up and
// reads the answer to its end. nil means the host accepted it.
func (h *Rehomer) confirmUse(ctx context.Context, sess chsession.Session, clientUse *chproto.Query, up *chproto.Codec) error {
	use := *clientUse
	use.ID = fmt.Sprintf("__housegate_rehome_%d_%d", sess.ID(), time.Now().UnixNano())
	use.Info.InitialQueryID = use.ID
	use.Compression = proto.CompressionDisabled
	use.Settings = withoutDatabase(clientUse.Settings)
	if err := h.Signer.OnQuery(ctx, &plugin.QueryContext{Session: sess, OriginalSQL: use.Body, Query: &use, Values: make(map[string]any)}); err != nil {
		return err
	}
	up.SetCompression(use.Compression)
	if err := up.WriteQuery(&use); err != nil {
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
			return &hostRefusal{exc: exc}
		}
	}
}

// OnQuerySuccess records what the statement changed, now that the server has
// completed it.
func (h *Rehomer) OnQuerySuccess(_ context.Context, sess chsession.Session, queryID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := h.state(sess.ID())
	if st.last.queryID != queryID {
		return
	}
	if use := st.last.use; use != "" {
		st.unsettled = ""
		// A replica failover looks up the replicas of this database and opens
		// the session in it.
		sess.State().SetLogicalDatabase(use)
	} else if st.holds == "" {
		st.holds = st.last.leaves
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

// serverState names what sql, once it succeeds, leaves in the server's session
// that cannot be rebuilt on another server, or returns "". ClickHouse 25.8 and
// 26.8 keep settings and roles (SET), temporary tables and views, a
// transaction, the user of an EXECUTE AS and the current database. A USE gets
// here only when ParseUseDatabaseStrict does not take it (USE DATABASE db), so
// the database it selects is unknown. A statement whose first words cannot be
// read counts as state: refusing a later move loses nothing.
func serverState(sql string) string {
	const unreadable = "a statement the agent cannot read"
	first, err := sqlsurface.LeadingKeywords(sql, 1)
	if err != nil {
		return unreadable
	}
	if len(first) == 0 {
		return ""
	}
	switch first[0] {
	case "SET":
		return "SET"
	case "USE":
		return "a USE the agent cannot follow"
	case "BEGIN", "START":
		return "a transaction"
	case "EXECUTE":
		return "EXECUTE AS"
	case "CREATE", "REPLACE", "ATTACH":
		words, err := sqlsurface.LeadingKeywords(sql, 4)
		if err != nil {
			return unreadable
		}
		words = words[1:]
		if len(words) > 1 && words[0] == "OR" { // OR REPLACE
			words = words[2:]
		}
		if len(words) > 0 && words[0] == "TEMPORARY" {
			return "a temporary table"
		}
	}
	return ""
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
	_ plugin.QuerySuccessPlugin = (*Rehomer)(nil)
	_ plugin.ClosePlugin        = (*Rehomer)(nil)
)
