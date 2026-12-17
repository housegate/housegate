package proxy

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/housegate/housegate/pkg/log"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/endpointtls"
	"github.com/housegate/housegate/pkg/plugin"
)

// Server accepts TCP connections, constructs a Session per connection, and
// hands it to Relay.
//
// UpstreamDialer is mode-specific (server / agent) and supplied at
// construction time. Hooks is the composed plugin chain.
//
// Design: internal design doc 2026-04-21-clickhouse-tcp-conn-interface-design
type Server struct {
	Hooks          plugin.Hooks
	UpstreamDialer func(ctx context.Context, sess chsession.Session) (*chproto.Codec, error)

	// Observer receives per-packet and per-byte wire-level metrics from
	// Relay. Optional — may be nil in tests. Kept separate from Hooks
	// because these fire at 10^4-10^6 Hz and should not traverse a
	// variadic plugin dispatch.
	Observer PacketObserver

	// PreflagSession, if non-nil, is invoked on the freshly-created
	// SessionState immediately after the connection is accepted, before
	// OnConnect/OnHello run. Intended for listener-level state injection
	// (e.g. marking internal-port sessions IsInternalPort). It must not
	// grant trust: a listener cannot authenticate its peers.
	PreflagSession func(*chsession.SessionState)

	// ShutdownTimeout bounds how long Serve waits for in-flight sessions to
	// finish after ctx is cancelled. Zero means wait indefinitely (sessions
	// are given unlimited time to drain). Callers typically populate this
	// from config.ShutdownTimeout (default 30s).
	ShutdownTimeout time.Duration

	// UpstreamFailover, if non-nil, lets each session's relay move to a
	// replica host when its owner refuses a read as quarantined or cannot
	// be reached (spec 2026-10-14 §11, Plan S3-C4 K46). Only the agent sets
	// it, and only with an RPC network state; nil keeps every relay exactly
	// as before.
	UpstreamFailover UpstreamFailover

	// FailoverTLS is how the relay dials a replica host the failover picked:
	// nil dials plaintext, as before endpoint TLS existed.
	FailoverTLS *endpointtls.Config

	// KeepsSessionOnException, if non-nil, decides whether a session outlives
	// an upstream Exception that ends an INSERT whose input the relay feeds
	// upstream itself (plugin.DeferredInsertPlan, plugin.SynthesizedInsertPlan).
	// Such an Exception does not by itself show that the upstream consumed the
	// complete input, so the relay closes the session unless the hook reports
	// that this one does. exc is the decoded Exception and never nil. The relay
	// does not ask about a query the client canceled, nor about an Exception
	// that arrives in place of the sample block once the external-tables marker
	// is written; neither closes the session. A nil hook answers false.
	//
	// Both hooks must be set before Serve and not changed afterwards: each
	// session's relay takes a copy when its connection is accepted. They are
	// called concurrently, from the goroutines of every session.
	KeepsSessionOnException func(exc *chproto.Exception) bool

	// MarkPreInputRefusal, if non-nil, may mark a refusal of q that the relay
	// is about to write to the client (see chproto.MarkSeqUnspent). The relay
	// calls it with a non-nil err, only for refusals raised while nothing of q
	// had reached OnQueryInputCompleteStrict, and uses the error it returns,
	// which must not be nil, in place of err. Not every such refusal passes
	// through it. Nil leaves every refusal as it is. Set it before Serve; it is
	// called concurrently, like KeepsSessionOnException.
	MarkPreInputRefusal func(q *chproto.Query, err error) error

	// Limits bounds how long each client connection may live, stay idle,
	// or take to complete its handshake. The zero value imposes none.
	Limits ConnLimits

	wg sync.WaitGroup
}

// nextSessionID allocates Session.ID() for every Server in the process.
// Stateful plugins key per-session state by this id, and one PluginChain is
// shared by several Servers (the external and internal listeners), so a
// per-Server counter would hand two live sessions the same id and let one
// session's close or completion clear the other's state.
var nextSessionID atomic.Int64

// NewServer constructs a Server with the given hooks and upstream-dialer.
// The dialer is called once per client connection to produce the session's
// upstream codec. If hooks is nil, plugin.NoopHooks is used.
func NewServer(hooks plugin.Hooks, dial func(ctx context.Context, sess chsession.Session) (*chproto.Codec, error)) *Server {
	if hooks == nil {
		hooks = plugin.NoopHooks{}
	}
	return &Server{Hooks: hooks, UpstreamDialer: dial}
}

// NewServerWithObserver is a convenience wrapper that also attaches a
// wire-level PacketObserver. Callers may achieve the same effect by
// setting s.Observer on a zero-initialised Server.
func NewServerWithObserver(hooks plugin.Hooks, dial func(ctx context.Context, sess chsession.Session) (*chproto.Codec, error), obs PacketObserver) *Server {
	s := NewServer(hooks, dial)
	s.Observer = obs
	return s
}

// Serve accepts connections from ln and handles each in its own goroutine.
// When ctx is cancelled, the listener is closed so Accept unblocks, and Serve
// waits for all in-flight sessions to finish (bounded by ShutdownTimeout) before
// returning ctx.Err().
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	// Close the listener when ctx is cancelled so Accept returns immediately.
	acceptDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = ln.Close()
		case <-acceptDone:
		}
	}()
	defer close(acceptDone)

	for {
		c, err := ln.Accept()
		if err != nil {
			// After ctx.Done() the listener is closed; Accept returns an error.
			// Wait for in-flight sessions (bounded by ShutdownTimeout) then return.
			if ctx.Err() != nil {
				s.waitForDrain()
				return ctx.Err()
			}
			return err
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handle(ctx, c)
		}()
	}
}

// waitForDrain blocks until all in-flight sessions finish or ShutdownTimeout
// elapses. Zero ShutdownTimeout means wait indefinitely (same as WaitGroup
// with no timeout).
func (s *Server) waitForDrain() {
	if s.ShutdownTimeout == 0 {
		s.wg.Wait()
		return
	}
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(s.ShutdownTimeout):
		log.Warnw("server: shutdown timeout reached; abandoning in-flight sessions",
			"timeout", s.ShutdownTimeout,
		)
	}
}

// handle processes one client TCP connection: build a Session, enrich ctx
// with a session-scoped logger, dial upstream, bind, run Relay, close.
//
// The enriched ctx flows into the UpstreamDialer, BindUpstream, and
// Relay.Run — anything downstream that calls log.FromContext(ctx) gets a
// logger pre-populated with session and remote_addr fields, so per-session
// logs are trivially filterable in downstream tooling.
func (s *Server) handle(ctx context.Context, c net.Conn) {
	id := nextSessionID.Add(1)
	var activity *activityConn
	if s.Limits.enabled() {
		activity = newActivityConn(c, time.Now())
		c = activity
	}
	sess := chsession.New(id, c)
	defer func() { _ = sess.Close() }()

	if s.PreflagSession != nil {
		s.PreflagSession(sess.State())
	}

	ctx, logger := log.FromContext(ctx, "session", id, "remote_addr", c.RemoteAddr().String())

	// OnConnect / OnDisconnect frame the entire TCP-connection lifetime and
	// fire regardless of whether the upstream dial or handshake succeeds.
	// That's what keeps connection-lifecycle metrics (active gauge,
	// error counters on dial failure) balanced — the alternative of
	// relying on OnClose would leak Inc()'s for every failed dial, since
	// OnClose is only called by Relay.Run after BindUpstream succeeds.
	if err := s.Hooks.OnConnect(ctx, sess); err != nil {
		logger.Warne(err, "OnConnect rejected connection")
		s.Hooks.OnDisconnect(sess)
		return
	}
	defer s.Hooks.OnDisconnect(sess)

	logger.Debugw("session started")
	// Dial happens inside Relay.handshake AFTER OnHello so routing
	// plugins can populate SessionState.RouteTarget before the dialer
	// reads it. Wrapping it as the closure passed in keeps the
	// per-mode dialer signature stable (server / agent / forwarding
	// each plug their own).
	r := NewRelay(sess, s.Hooks, s.Observer, UpstreamDialer(s.UpstreamDialer))
	r.failover = s.UpstreamFailover
	r.failoverTLS = s.FailoverTLS
	r.keepsSessionHook = s.KeepsSessionOnException
	r.markRefusalHook = s.MarkPreInputRefusal
	if activity != nil {
		// Expiry cancels the session's context (aborting upstream dials and
		// peer handshakes that honour it) and closes the session, which
		// closes the bound upstream too, so nothing the relay waits on
		// outlives the limit.
		connCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		ctx = connCtx
		watchdog := startConnWatchdog(s.Limits, activity, time.Now(), r.handshakeComplete, r.queryInFlight, func() {
			cancel()
			_ = sess.Close()
		})
		defer watchdog.Stop()
	}
	if err := r.Run(ctx); err != nil {
		logger.Warne(err, "relay run ended")
	}
}
