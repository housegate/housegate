package sitablestate_test

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/plugins/sitablestate"
	"github.com/housegate/housegate/pkg/proxy"
	"github.com/housegate/housegate/pkg/sitable"
	"github.com/housegate/housegate/pkg/sitable/querysnapshot"
	"github.com/housegate/housegate/pkg/sqlmeta"
)

// These tests drive the real table-state gate and query snapshot through a real
// relay. The relay's half of both properties is tested without them in
// pkg/proxy/relay_terminal_hooks_test.go.

// relayTestRev is below the addendum, so the hello is one packet each way.
const relayTestRev = 54453

// relayClient is the client end of one session through a proxy.Relay.
type relayClient struct {
	t     *testing.T
	codec *chproto.Codec
	// end closes the connection and waits until the relay ended the session.
	end func()
}

// startRelay runs a relay with chain and completes the client's hello.
// The upstream answers every query with EndOfStream, after answering(n) for the
// n-th one (nil: at once).
func startRelay(t *testing.T, chain plugin.Hooks, answering func(n int)) *relayClient {
	t.Helper()
	upstreamEnd, proxyUpstream := net.Pipe()
	t.Cleanup(func() { _ = upstreamEnd.Close() })
	go func() {
		up := chproto.NewCodec(upstreamEnd, chproto.DirFromClient)
		if _, err := up.ReadPacket(uint64(chproto.ClientHelloCode)); err != nil {
			return
		}
		var b proto.Buffer
		(&proto.ServerHello{Name: "upstream", Major: 24, Minor: 1, Revision: relayTestRev, Timezone: "UTC", DisplayName: "upstream"}).EncodeAware(&b, relayTestRev)
		if _, err := upstreamEnd.Write(b.Buf); err != nil {
			return
		}
		up.SetRevision(relayTestRev)
		up.SetCompression(proto.CompressionDisabled)
		for n := 1; ; n++ {
			if _, err := up.ReadPacket(uint64(chproto.ClientQueryCode)); err != nil {
				return
			}
			if _, err := up.ReadPacket(); err != nil { // the empty Data block
				return
			}
			if answering != nil {
				answering(n)
			}
			if err := up.WriteRawPacket([]byte{byte(chproto.ServerEndOfStreamCode)}); err != nil {
				return
			}
		}
	}()

	clientEnd, proxyClient := net.Pipe()
	deadline := time.Now().Add(20 * time.Second)
	_ = clientEnd.SetDeadline(deadline)
	_ = upstreamEnd.SetDeadline(deadline)
	relay := proxy.NewRelay(chsession.New(1, proxyClient), chain, nil, func(context.Context, chsession.Session) (*chproto.Codec, error) {
		return chproto.NewCodec(proxyUpstream, chproto.DirToUpstream), nil
	})
	ended := make(chan struct{})
	go func() { _ = relay.Run(context.Background()); close(ended) }()
	c := &relayClient{t: t, codec: chproto.NewCodec(clientEnd, chproto.DirToUpstream)}
	c.end = func() {
		_ = clientEnd.Close()
		select {
		case <-ended:
		case <-time.After(10 * time.Second):
			t.Error("the session did not end")
		}
	}
	t.Cleanup(c.end)

	if err := c.codec.WriteClientHello(&chproto.ClientHello{Name: "client", Major: 24, Minor: 1, ProtocolVersion: relayTestRev, Database: "db2", User: "default"}); err != nil {
		t.Fatal(err)
	}
	c.codec.SetServerHelloRevisionHint(relayTestRev)
	if pkt, err := c.codec.ReadPacket(uint64(chproto.ServerHelloCode)); err != nil || pkt.Type != uint64(chproto.ServerHelloCode) {
		t.Fatalf("hello answered %+v (%v), want a ServerHello", pkt, err)
	}
	c.codec.SetRevision(relayTestRev)
	c.codec.SetCompression(proto.CompressionDisabled)
	return c
}

// sendQuery writes a Query packet; the empty Data block that completes its
// input is the caller's to send.
func (c *relayClient) sendQuery(id, sql string) {
	c.t.Helper()
	if err := c.codec.WriteQuery(&chproto.Query{
		ID: id, Body: sql, Stage: proto.StageComplete, Compression: proto.CompressionDisabled,
		Info: proto.ClientInfo{ProtocolVersion: relayTestRev, Major: 24, Minor: 1, Interface: proto.InterfaceTCP, Query: proto.ClientQueryInitial},
	}); err != nil {
		c.t.Fatalf("write query %s: %v", id, err)
	}
}

func (c *relayClient) send(id, sql string) {
	c.t.Helper()
	c.sendQuery(id, sql)
	if err := c.codec.WriteEmptyDataBlock(); err != nil {
		c.t.Fatalf("write the empty Data block of %s: %v", id, err)
	}
}

// answer reads up to the next terminal packet and returns its Exception, if it
// is one.
func (c *relayClient) answer() (*chproto.Exception, error) {
	for {
		pkt, err := c.codec.ReadPacket(uint64(chproto.ServerExceptionCode))
		if err != nil {
			return nil, err
		}
		switch pkt.Type {
		case uint64(chproto.ServerEndOfStreamCode):
			return nil, nil
		case uint64(chproto.ServerExceptionCode):
			return pkt.Decoded.(*chproto.Exception), nil
		}
	}
}

// replicaPlanner stands in for rewrite: it plans every query as a read of
// the copy db2.a under snapshot. It reports the ID of each query it sees.
type replicaPlanner struct {
	snapshot sitable.Snapshot
	entered  chan string
}

func (p replicaPlanner) OnQuery(_ context.Context, qctx *plugin.QueryContext) error {
	qctx.StatementType = sqlmeta.StatementTypeSelect
	qctx.AccessedTables = []sqlmeta.AccessedTable{{OriginalDatabase: "db2", OriginalTable: "a"}}
	querysnapshot.Attach(qctx, p.snapshot)
	p.entered <- qctx.Query.ID
	return nil
}

// completeBlocker holds the first OnQueryComplete, which the chain runs
// before the gate's, until release is closed.
type completeBlocker struct {
	once       sync.Once
	completing chan struct{}
	release    chan struct{}
}

func (b *completeBlocker) OnQueryComplete(context.Context, chsession.Session) {
	b.once.Do(func() {
		close(b.completing)
		<-b.release
	})
}

// completeSignal reports each OnQueryComplete after the gate's has run.
type completeSignal chan struct{}

func (s completeSignal) OnQueryComplete(context.Context, chsession.Session) { s <- struct{}{} }

// receive returns the next value of c, or the zero value once c is closed, and
// fails the test when neither happens in time.
func receive[T any](t *testing.T, c <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// TestReplicaReadStaysCountedUntilItsOwnTerminal is the reviewer's
// interleaving on a real relay with the real sitablestate gate: q1's
// terminal is consumed and its complete chain is still running when q2
// arrives. q2 must never reach the upstream uncounted, which it did when it
// entered OnQuery there: q1's late complete then ended q2's registration and
// left InFlight("db2") at 0 while q2 awaited its terminal.
func TestReplicaReadStaysCountedUntilItsOwnTerminal(t *testing.T) {
	table := sitable.Table{ID: "db2.a", Status: sitable.Replica, CopyTable: sitable.CopyTable("db2.a", 1), ReplicaOf: 2}
	reads := sitable.NewReplicaReads()
	reads.ServeUntil("db2", time.Now().Add(time.Hour))
	gate := &sitablestate.Plugin{ReplicaReads: reads, TableState: sitable.NewFake(sitable.Ordinary, table)}
	blocker := &completeBlocker{completing: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(blocker.release) })
	completed := make(completeSignal, 4)
	entered := make(chan string, 4)
	chain := &plugin.PluginChain{
		QueryPlugins:         []plugin.QueryPlugin{replicaPlanner{sitable.NewSnapshot(1, sitable.Ordinary, []sitable.Table{table}), entered}, gate},
		QueryCompletePlugins: []plugin.QueryCompletePlugin{blocker, gate, completed},
		ClosePlugins:         []plugin.ClosePlugin{gate},
	}
	inFlight := make(chan int, 2) // db2's reads while the upstream holds the n-th one
	c := startRelay(t, chain, func(n int) {
		if n == 2 {
			// q1's complete chain has finished before q2's terminal.
			select {
			case <-completed:
			case <-time.After(10 * time.Second):
			}
		}
		inFlight <- reads.InFlight("db2")
	})
	// Registered after startRelay's cleanup, so it runs first: the session
	// cannot end while a hook is held.
	t.Cleanup(release)
	c.send("q1", "SELECT * FROM db2.a")
	if n := receive(t, inFlight, "q1 at the upstream"); n != 1 {
		t.Fatalf("db2 in flight while q1 ran = %d, want q1 counted", n)
	}
	receive(t, entered, "q1 in OnQuery")
	receive(t, blocker.completing, "q1's OnQueryComplete")
	answer := make(chan *chproto.Exception, 1)
	go func() {
		for { // past q1's EndOfStream, to an Exception or the end
			if exc, err := c.answer(); exc != nil || err != nil {
				answer <- exc
				return
			}
		}
	}()
	c.sendQuery("q2", "SELECT * FROM db2.a")
	// A rejected q2 ends the session, so its terminator may never be read.
	go func() { _ = c.codec.WriteEmptyDataBlock() }()
	// q1's complete chain stays held until the relay has decided about q2.
	select {
	case id := <-entered:
		release()
		select {
		case n := <-inFlight:
			t.Fatalf("%s entered OnQuery during q1's complete chain and reached the upstream with db2 in flight = %d, want its own read counted", id, n)
		case <-time.After(10 * time.Second):
			t.Fatalf("%s entered OnQuery during q1's complete chain", id)
		}
	case exc := <-answer:
		if exc == nil || !strings.Contains(exc.Message, `before upstream completed query "q1"`) {
			t.Fatalf("q2 answered %v, want the rejection of a query sent before q1's terminal", exc)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("q2 was neither admitted nor rejected")
	}
	release()
	c.end()
	if got := reads.Counts(); len(got) != 0 {
		t.Fatalf("in flight after the session closed = %v, want empty", got)
	}
}

// firstQuerySnapshot stands in for rewrite on a session where it runs for the
// first query only (a later query is skipped by a chain filter, say): it
// attaches snapshot to the first query it sees and nothing to any later one.
type firstQuerySnapshot struct {
	snapshot sitable.Snapshot
	queries  int
}

func (p *firstQuerySnapshot) OnQuery(_ context.Context, qctx *plugin.QueryContext) error {
	p.queries++
	if p.queries == 1 {
		querysnapshot.Attach(qctx, p.snapshot)
	}
	return nil
}

// snapshotReader reports the snapshot each query carries when a plugin after
// the writer reads it.
type snapshotReader chan sitable.Snapshot

func (r snapshotReader) OnQuery(_ context.Context, qctx *plugin.QueryContext) error {
	r <- querysnapshot.From(qctx)
	return nil
}

// TestRelayQuerySnapshotDoesNotOutliveItsQuery: the table snapshot a plugin
// attaches to a query lives in that query's Values, and Relay gives every
// Query packet a new QueryContext with a new Values map. So a second query on
// the same session that no plugin attaches a snapshot to carries none, not
// the first query's.
func TestRelayQuerySnapshotDoesNotOutliveItsQuery(t *testing.T) {
	snapshot := sitable.NewSnapshot(1, sitable.Ordinary, []sitable.Table{{ID: "db1.t", Status: sitable.Active}})
	seen := make(snapshotReader, 2)
	c := startRelay(t, &plugin.PluginChain{
		QueryPlugins: []plugin.QueryPlugin{&firstQuerySnapshot{snapshot: snapshot}, seen},
	}, nil)
	for _, id := range []string{"q1", "q2"} {
		c.send(id, "SELECT 1")
		if exc, err := c.answer(); err != nil || exc != nil {
			t.Fatalf("%s: exception %v, err %v; want it answered", id, exc, err)
		}
	}
	if first := <-seen; first != snapshot {
		t.Fatalf("q1 carried %v, want the snapshot attached to it", first)
	}
	if second := <-seen; second != nil {
		t.Fatalf("q2 carried version %d, the snapshot of q1; want none", second.Version())
	}
}
