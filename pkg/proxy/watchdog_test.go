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
