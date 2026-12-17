package proxy

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/plugin"
)

func TestConnWatchdog_Expired(t *testing.T) {
	start := time.Unix(1_000, 0)
	client, peer := net.Pipe()
	defer client.Close()
	defer peer.Close()
	conn := newActivityConn(client, start)

	var handshake, busy atomic.Bool
	w := &connWatchdog{
		limits:    ConnLimits{HandshakeTimeout: 10 * time.Second, IdleTimeout: time.Minute, MaxLifetime: time.Hour},
		conn:      conn,
		start:     start,
		handshake: handshake.Load,
		busy:      busy.Load,
	}

	if got := w.expired(start.Add(5 * time.Second)); got != "" {
		t.Fatalf("fresh connection expired: %s", got)
	}
	if got := w.expired(start.Add(11 * time.Second)); got != "handshake timeout" {
		t.Fatalf("stalled handshake: got %q, want handshake timeout", got)
	}

	handshake.Store(true)
	if got := w.expired(start.Add(11 * time.Second)); got != "" {
		t.Fatalf("completed handshake expired: %s", got)
	}
	if got := w.expired(start.Add(61 * time.Second)); got != "idle timeout" {
		t.Fatalf("idle connection: got %q, want idle timeout", got)
	}

	// A query in flight is never idle, however long it is silent.
	busy.Store(true)
	if got := w.expired(start.Add(30 * time.Minute)); got != "" {
		t.Fatalf("busy connection expired: %s", got)
	}
	// Once it ends, the connection gets a full idle period from the last
	// check that saw it busy, not from its last byte.
	busy.Store(false)
	if got := w.expired(start.Add(30*time.Minute + 59*time.Second)); got != "" {
		t.Fatalf("connection expired right after a long query: %s", got)
	}
	if got := w.expired(start.Add(31*time.Minute + time.Second)); got != "idle timeout" {
		t.Fatalf("idle after a long query: got %q", got)
	}
	// The lifetime cap applies regardless.
	busy.Store(true)
	if got := w.expired(start.Add(time.Hour)); got != "max connection lifetime reached" {
		t.Fatalf("lifetime: got %q", got)
	}

	// Activity resets the idle clock.
	busy.Store(false)
	conn.touch(start)
	conn.touch(start.Add(50 * time.Second))
	if got := w.expired(start.Add(61 * time.Second)); got != "" {
		t.Fatalf("recently active connection expired: %s", got)
	}
}

func TestWatchdogTick(t *testing.T) {
	if got := watchdogTick(ConnLimits{IdleTimeout: 5 * time.Minute}); got != time.Second {
		t.Fatalf("tick for 5m idle = %s, want 1s", got)
	}
	if got := watchdogTick(ConnLimits{HandshakeTimeout: 50 * time.Millisecond}); got != 10*time.Millisecond {
		t.Fatalf("tick for 50ms handshake = %s, want 10ms floor", got)
	}
}

// TestServer_HandshakeTimeoutClosesSilentConnection pins housegate audit
// F-1915c52d6c: a connection that never sends its hello is closed once the
// handshake deadline passes instead of holding the proxy indefinitely.
func TestServer_HandshakeTimeoutClosesSilentConnection(t *testing.T) {
	dialed := make(chan struct{}, 1)
	srv := NewServer(nil, func(context.Context, chsession.Session) (*chproto.Codec, error) {
		dialed <- struct{}{}
		return nil, errors.New("must not dial")
	})
	srv.Limits = ConnLimits{HandshakeTimeout: 100 * time.Millisecond}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Serve(ctx, ln) }()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("read on a silent connection = %v, want EOF from the proxy closing it", err)
	}
	select {
	case <-dialed:
		t.Fatal("proxy dialed upstream for a connection that sent no hello")
	default:
	}
}

// TestServer_SessionIDsAreUniqueAcrossServers pins housegate audit
// F-61b686ce70: the external and internal listeners share one plugin chain,
// so two Servers must never hand out the same Session.ID().
func TestServer_SessionIDsAreUniqueAcrossServers(t *testing.T) {
	var (
		mu  sync.Mutex
		ids = map[int64]int{}
	)
	record := &sessionIDRecorder{record: func(id int64) {
		mu.Lock()
		ids[id]++
		mu.Unlock()
	}}
	dial := func(context.Context, chsession.Session) (*chproto.Codec, error) {
		return nil, errors.New("no upstream")
	}
	external := NewServer(record, dial)
	internal := NewServer(record, dial)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var addrs []string
	for _, srv := range []*Server{external, internal} {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		addrs = append(addrs, ln.Addr().String())
		go func(srv *Server, ln net.Listener) { _ = srv.Serve(ctx, ln) }(srv, ln)
	}

	const perServer = 5
	for _, addr := range addrs {
		for i := 0; i < perServer; i++ {
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			_ = conn.Close()
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := 0
		for _, c := range ids {
			n += c
		}
		dup := false
		for _, c := range ids {
			if c > 1 {
				dup = true
			}
		}
		mu.Unlock()
		if dup {
			t.Fatalf("session ids reused across servers: %v", ids)
		}
		if n == 2*perServer {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("saw %d sessions, want %d", n, 2*perServer)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type sessionIDRecorder struct {
	plugin.NoopHooks
	record func(int64)
}

func (r *sessionIDRecorder) OnConnect(_ context.Context, sess chsession.Session) error {
	r.record(sess.ID())
	return errors.New("stop after recording")
}

// blockingQueryHooks holds OnQuery until release is closed.
type blockingQueryHooks struct {
	plugin.NoopHooks
	entered chan struct{}
	release chan struct{}
}

func (h *blockingQueryHooks) OnQuery(context.Context, *plugin.QueryContext) error {
	close(h.entered)
	<-h.release
	return errors.New("rejected after a long OnQuery")
}

// A query is busy for the connection watchdog while its query plugins run,
// before it is active upstream (AgentConnect review of PR 378).
func TestRelay_QueryInFlightCoversQueryPlugins(t *testing.T) {
	clientProxy, proxyClient := net.Pipe()
	upstreamProxy, proxyUpstream := net.Pipe()
	defer clientProxy.Close()
	defer upstreamProxy.Close()
	const rev = 54453
	sess := chsession.New(1, proxyClient)
	sess.Client().SetRevision(rev)
	up := chproto.NewCodec(proxyUpstream, chproto.DirToUpstream)
	up.SetRevision(rev)
	if err := sess.BindUpstream(context.Background(), up); err != nil {
		t.Fatalf("BindUpstream: %v", err)
	}
	hooks := &blockingQueryHooks{entered: make(chan struct{}), release: make(chan struct{})}
	r := withIngressRefusalHooks(&Relay{sess: sess, hooks: hooks})
	done := make(chan error, 1)
	go func() { done <- r.clientToUpstream(context.Background()) }()
	go func() { // drain whatever the relay writes back
		buf := make([]byte, 4096)
		for {
			if _, err := clientProxy.Read(buf); err != nil {
				return
			}
		}
	}()

	if r.queryInFlight() {
		t.Fatal("idle relay reported a query in flight")
	}
	var qb proto.Buffer
	(&proto.Query{ID: "q", Body: "SELECT 1", Info: proto.ClientInfo{ProtocolVersion: rev, Major: 24, Minor: 1, Interface: proto.InterfaceTCP, Query: proto.ClientQueryInitial}}).EncodeAware(&qb, rev)
	go func() { _, _ = clientProxy.Write(qb.Buf) }()
	select {
	case <-hooks.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("OnQuery never ran")
	}
	if !r.queryInFlight() {
		t.Fatal("a query in its plugins was reported idle")
	}
	close(hooks.release)
	deadline := time.Now().Add(5 * time.Second)
	for r.queryInFlight() {
		if time.Now().After(deadline) {
			t.Fatal("a rejected query stayed in flight")
		}
		time.Sleep(5 * time.Millisecond)
	}
	_ = clientProxy.Close()
	<-done
}

// The handshake refuses a connection whose first packet is not a ClientHello
// before decoding it (AgentConnect review of PR 378).
func TestRelay_HandshakeRefusesNonHelloFirstPacket(t *testing.T) {
	clientPeer, proxyClient := net.Pipe()
	defer clientPeer.Close()
	sess := chsession.New(1, proxyClient)
	dialed := false
	r := NewRelay(sess, plugin.NoopHooks{}, nil, func(context.Context, chsession.Session) (*chproto.Codec, error) {
		dialed = true
		return nil, errors.New("must not dial")
	})
	var b proto.Buffer
	b.PutUVarInt(uint64(proto.ClientCodeData))
	b.PutString("")
	(proto.BlockInfo{BucketNum: -1}).Encode(&b)
	b.PutUVarInt(1)
	b.PutUVarInt(1 << 26)
	go func() { _, _ = clientPeer.Write(b.Buf) }()
	err := r.handshake(context.Background())
	if !errors.Is(err, chproto.ErrMalformed) {
		t.Fatalf("handshake err = %v, want ErrMalformed for a non-hello first packet", err)
	}
	if dialed {
		t.Fatal("dialed upstream for a connection that sent no hello")
	}
}
