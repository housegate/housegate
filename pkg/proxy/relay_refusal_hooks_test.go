package proxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/plugin"
)

const refusedInOnQuery = "refused before any input"

// refusalLaneHooks puts every INSERT on the deferred lane, refuses in OnQuery a
// query whose body starts with "REFUSE", and forwards everything else.
type refusalLaneHooks struct {
	*deferredInsertHooks
}

func (h refusalLaneHooks) OnQuery(ctx context.Context, qctx *plugin.QueryContext) error {
	switch {
	case strings.HasPrefix(qctx.Query.Body, "REFUSE"):
		return errors.New(refusedInOnQuery)
	case strings.HasPrefix(qctx.Query.Body, "INSERT"):
		return h.deferredInsertHooks.OnQuery(ctx, qctx)
	}
	return nil
}

// lateRefusalUpstream reads a complete INSERT, answers it with exc, and serves
// every later query.
func lateRefusalUpstream(t *testing.T, exc *chproto.Exception) func(*fakeConn) {
	return func(c *fakeConn) {
		if !c.hello("upstream") {
			return
		}
		if _, ok := c.query(); !ok || !c.data() { // Query and external-tables marker
			return
		}
		if _, err := c.conn.Write(encodeServerSampleDataPacket(t, deferredTestRev)); err != nil {
			return
		}
		if !c.data() || !c.data() { // payload and terminator
			return
		}
		if err := c.codec.WriteException(exc); err != nil {
			return
		}
		for {
			if _, ok := c.query(); !ok || !c.data() {
				return
			}
			c.endOfStream()
		}
	}
}

// startRefusalSession serves one client connection through srv, as Serve does
// for an accepted one, and returns the client end after the handshake. The
// client's done channel delivers once the session has ended.
func startRefusalSession(t *testing.T, srv *Server, upstream *fakeUpstream) *failoverClient {
	t.Helper()
	srv.Hooks = refusalLaneHooks{&deferredInsertHooks{}}
	srv.UpstreamDialer = func(ctx context.Context, _ chsession.Session) (*chproto.Codec, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", upstream.addr)
		if err != nil {
			return nil, err
		}
		return chproto.NewCodec(conn, chproto.DirToUpstream), nil
	}
	clientEnd, serverEnd := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(func() {
		cancel()
		_ = clientEnd.Close()
	})
	c := &failoverClient{t: t, conn: clientEnd, codec: chproto.NewCodec(clientEnd, chproto.DirToUpstream), done: make(chan error, 1)}
	go func() {
		srv.handle(ctx, serverEnd)
		c.done <- nil
	}()
	c.mustHello("upstream")
	return c
}

// refusedInsert sends a complete INSERT and returns the Exception that answers it.
func (c *failoverClient) refusedInsert() *chproto.Exception {
	c.t.Helper()
	c.sendQuery("insert", "INSERT INTO db.t FORMAT Native")
	if got := readExact(c.t, c.conn, len(encodeServerSampleDataPacket(c.t, deferredTestRev))); len(got) == 0 {
		c.t.Fatal("no sample block")
	}
	writeAllConn(c.t, c.conn, encodeEmptyClientData(c.t))
	writeAllConn(c.t, c.conn, encodeNonEmptyClientDataPacket(c.t, deferredTestRev))
	writeAllConn(c.t, c.conn, encodeEmptyClientData(c.t))
	return c.mustException()
}

func (c *failoverClient) mustException() *chproto.Exception {
	c.t.Helper()
	_, exc, err := c.answer()
	if err != nil || exc == nil {
		c.t.Fatalf("answer = %v, %v; want an Exception", exc, err)
	}
	return exc
}

// mustBeClosed fails if the session still serves a query. The upstream of these
// tests answers every query after the refused one, so an open session is seen
// by its answer and not by a missing one.
func (c *failoverClient) mustBeClosed() {
	c.t.Helper()
	q := &chproto.Query{ID: "after", Body: "SELECT 1", Stage: proto.StageComplete, Compression: proto.CompressionDisabled}
	err := c.codec.WriteQuery(q)
	if err == nil {
		err = c.codec.WriteEmptyDataBlock()
	}
	if err == nil {
		_, _, err = c.answer()
	}
	if err == nil {
		c.t.Fatal("the session is still open")
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		c.t.Fatalf("the session neither ended nor answered: %v", err)
	}
	<-c.done
}

// A Server without the two refusal hooks treats every late Exception of a
// deferred INSERT as fatal and renders its own refusals as they are, whatever
// their text and whatever settings the query carries.
func TestRelay_NilHooksCloseSessionAndLeaveErrorUnmarked(t *testing.T) {
	t.Run("a late exception closes the session", func(t *testing.T) {
		refusal := &chproto.Exception{Code: proto.Error(chproto.CodeTooManyParts), Name: "DB::Exception", Message: copiesBackpressureRefusal}
		c := startRefusalSession(t, &Server{}, startFakeUpstream(t, lateRefusalUpstream(t, refusal)))
		if exc := c.refusedInsert(); exc.Code != refusal.Code || exc.Message != refusal.Message {
			t.Fatalf("client got %d %q, want the upstream's refusal unchanged", exc.Code, exc.Message)
		}
		c.mustBeClosed()
	})
	t.Run("a refusal of a signed query is unmarked", func(t *testing.T) {
		c := startRefusalSession(t, &Server{}, startFakeUpstream(t, func(c *fakeConn) { c.hello("upstream"); c.drain() }))
		c.sendQuery("signed", "REFUSE", signedSettings()...)
		if exc := c.mustException(); exc.Message != refusedInOnQuery {
			t.Fatalf("message = %q, want %q", exc.Message, refusedInOnQuery)
		}
	})
}

// The hooks set on a Server reach the relay of its sessions, and they alone
// decide: the texts and codes here mean nothing to the relay.
func TestRelay_HookDecidesSessionPreservation(t *testing.T) {
	for _, keep := range []bool{true, false} {
		t.Run(fmt.Sprintf("keep=%v", keep), func(t *testing.T) {
			refusal := &chproto.Exception{Code: 4321, Name: "DB::Exception", Message: "any text"}
			var mu sync.Mutex
			var asked []string
			srv := &Server{KeepsSessionOnException: func(exc *chproto.Exception) bool {
				mu.Lock()
				defer mu.Unlock()
				asked = append(asked, fmt.Sprintf("%d %s", exc.Code, exc.Message))
				return keep
			}}
			c := startRefusalSession(t, srv, startFakeUpstream(t, lateRefusalUpstream(t, refusal)))
			if exc := c.refusedInsert(); exc.Code != refusal.Code || exc.Message != refusal.Message {
				t.Fatalf("client got %d %q, want the upstream's refusal unchanged", exc.Code, exc.Message)
			}
			if keep {
				if _, exc, err := c.run("next", "SELECT 1"); err != nil || exc != nil {
					t.Fatalf("next query = %v, %v; want the session to serve it", exc, err)
				}
			} else {
				c.mustBeClosed()
			}
			mu.Lock()
			defer mu.Unlock()
			if want := []string{"4321 any text"}; !slices.Equal(asked, want) {
				t.Fatalf("hook asked about %q, want %q", asked, want)
			}
		})
	}
	t.Run("the client sees the refusal the marking hook returned", func(t *testing.T) {
		srv := &Server{MarkPreInputRefusal: func(q *chproto.Query, err error) error {
			return fmt.Errorf("marked %s: %w", q.ID, chproto.MarkSeqUnspent(err))
		}}
		c := startRefusalSession(t, srv, startFakeUpstream(t, func(c *fakeConn) { c.hello("upstream"); c.drain() }))
		c.sendQuery("q1", "REFUSE")
		if exc, want := c.mustException(), "marked q1: "+refusedInOnQuery+chproto.SeqUnspentSuffix; exc.Message != want {
			t.Fatalf("message = %q, want %q", exc.Message, want)
		}
	})
	t.Run("a packet that holds no Exception never reaches the hook", func(t *testing.T) {
		r := &Relay{keepsSessionHook: func(*chproto.Exception) bool { return true }}
		for _, decoded := range []any{nil, (*chproto.Exception)(nil), "not an exception"} {
			if r.keepsSessionOnException(decoded) {
				t.Errorf("%#v keeps the session", decoded)
			}
		}
	})
}
