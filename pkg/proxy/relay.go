package proxy

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/housegate/housegate/pkg/log"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/endpointtls"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/sqlsurface"
)

// PacketObserver is the narrow, wire-level metrics surface the Relay
// calls at codec boundaries. It is deliberately separate from the
// plugin-chain Hooks: per-packet and per-byte events fire at 10^4-10^6
// Hz and must not go through a variadic plugin dispatch. Hooks express
// semantic events ("a query passed all plugins"); PacketObserver
// expresses wire-level counters ("a Data packet was read").
//
// *MetricsObserver satisfies this interface; the interface lives here
// so Relay can be unit-tested with a tiny fake.
type PacketObserver interface {
	ClientPacket(pktType string)
	ServerPacket(pktType string)
	BytesTransferred(direction string, bytes float64)
	StreamingDataBlock(mode string)
}

// Relay drives the bidirectional packet loop between a client and its
// bound upstream. It is constructed once per session and never shared.
//
// Design: internal design doc 2026-04-21-clickhouse-tcp-conn-interface-design
type Relay struct {
	sess   chsession.Session
	hooks  plugin.Hooks
	obs    PacketObserver
	dialer UpstreamDialer

	queryMu       sync.Mutex
	activeQuery   bool
	activeQueryID string
	queryCanceled bool
	// terminalHooksQueryID is the query whose upstream terminal was consumed
	// and whose terminal hooks (OnQuerySuccess, OnQueryComplete) are still
	// running; empty otherwise. Until they return its terminal has not
	// reached the client, so a Query arriving meanwhile is rejected as one
	// sent before the upstream completed this query, and never enters
	// OnQuery while the previous query's completion still runs. Guarded by
	// queryMu.
	terminalHooksQueryID string
	// queryOnlyLateMarkerAllowed is set by a local query-only completion. The
	// client may still deliver this operation's empty external-table marker;
	// exactly one such marker is drained before the next Query packet, and any
	// Query packet clears the allowance (plan D2). Guarded by queryMu.
	queryOnlyLateMarkerAllowed bool
	// agentGeneration is allocated before an AgentPrepare worker starts.  It
	// distinguishes a late result from a subsequent query which reused a client
	// query ID.
	agentGeneration uint64
	// agentForwardGeneration is non-zero only after the serialized forward gate
	// has won.  Cancellation before this transition wins permanently; a later
	// cancellation closes delivery but cannot retroactively revoke a durable
	// authorization which the gate already permitted.
	agentForwardGeneration uint64
	// pendingRejection replaces the terminal packet of a query that Housegate
	// rejected locally after its input was complete. The staged payload was
	// withheld, but upstream still has to finish its zero-row INSERT before the
	// connection is reusable. Guarded by queryMu.
	pendingRejectionID  string
	pendingRejectionExc *chproto.Exception
	// signedQueryWriteID is the ID of the signed-lane query whose upstream
	// WriteQuery has begun; abortUnsentQuery refuses to vouch for it (spec
	// 2026-10-09 §6.5): from that point a failure may already have handed
	// bytes upstream. Only the ID is kept, never the QueryContext, whose
	// synthesized plan owns the payload; forwardSignedInsert clears it when
	// the query reaches its terminal state.
	signedQueryWriteID atomic.Pointer[string]

	// completionProbe is replaceable in unit tests. Production uses
	// probeQueryCompletion, which watches the exact upstream server's
	// system.processes view on a short-lived auxiliary connection.
	completionProbe func(context.Context, string) error

	opaqueMu   sync.Mutex
	opaqueMode bool
	opaqueDone chan struct{}
	opaqueErr  error

	// deferredGate coordinates the deferred-INSERT sample step between the
	// two relay goroutines: clientToUpstream arms it right before writing the
	// deferred Query upstream; upstreamToClient settles it when the upstream
	// answers with its own sample Data block (consumed, never forwarded), an
	// Exception (forwarded to the client), or fails.
	deferredMu    sync.Mutex
	deferredGate  *deferredSampleGate
	deferredInput *deferredInputGate

	// prefetchedClient is owned by clientToUpstream. While a deferred INSERT
	// awaits its upstream terminal, that goroutine must keep observing client
	// Cancel/EOF. If the terminal wins concurrently with a legitimate next
	// packet, the already-framed packet is handed back to the outer loop here
	// rather than starting a second reader on the same Codec.
	prefetchedClient *clientPacketResult

	// failover is the agent's replica failover (spec 2026-10-14 §11, Plan
	// S3-C4 K46), set by Server.handle from Server.UpstreamFailover; nil keeps
	// the relay exactly as before. failoverMu guards failoverQuery and
	// serializes every client-to-upstream write of an armed query with a read
	// failover's upstream switch.
	failover UpstreamFailover
	// failoverTLS is how failover candidates are dialed; nil is plaintext.
	failoverTLS   *endpointtls.Config
	failoverMu    sync.Mutex
	failoverQuery *failoverQuery
	// keepsSessionHook and markRefusalHook are Server.KeepsSessionOnException
	// and Server.MarkPreInputRefusal, set by Server.handle before Run and only
	// read afterwards. Either may be nil; call them through
	// keepsSessionOnException and markPreInputRefusal.
	keepsSessionHook func(*chproto.Exception) bool
	markRefusalHook  func(*chproto.Query, error) error
	// closing is set once one of the two pump goroutines has returned and
	// runPostHandshake closes the session: an upstream read error after it is
	// the session's own teardown, never a reason to fail over.
	closing atomic.Bool
	// handshakeDone is set once Run has completed the client handshake.
	handshakeDone atomic.Bool
	// processingQuery is set while clientToUpstream handles a Query packet,
	// from its read until the loop is ready for the next packet.
	processingQuery atomic.Bool
}

// UpstreamDialer dials and returns the codec for this session's upstream.
// Called inside Relay.handshake AFTER OnHello so plugins (notably
// routeplugin.Stripper) get to populate SessionState — without that
// ordering the dialer would always see RouteTarget="" and routed
// sessions would silently fall through to cfg.Upstream.
type UpstreamDialer func(ctx context.Context, sess chsession.Session) (*chproto.Codec, error)

var errOpaqueConnectionNotReusable = errors.New(
	"legacy non-chunked opaque result connection cannot be safely reused",
)

// errQueryRejectedResume marks a deferred INSERT that Housegate rejected
// after consuming the client's complete input. Nothing reached upstream, so
// clientToUpstream can continue on the same packet boundary.
var errQueryRejectedResume = errors.New("query rejected without closing the session")

// NewRelay constructs a Relay.
//
// dialer is the post-OnHello upstream dialer. When dialer is nil the
// caller is responsible for having pre-bound an upstream via
// sess.BindUpstream — used by tests that exercise the relay loop in
// isolation. obs may be nil, in which case per-packet and per-byte
// metrics are not emitted.
func NewRelay(sess chsession.Session, hooks plugin.Hooks, obs PacketObserver, dialer UpstreamDialer) *Relay {
	return &Relay{sess: sess, hooks: hooks, obs: obs, dialer: dialer}
}

type deferredSampleGate struct {
	queryID string
	done    chan deferredSampleResult // buffered(1): settle never blocks
}

type deferredSampleResult struct {
	sampleRaw []byte             // Captured sample bytes; validation never changes forwarding bytes.
	exception *chproto.Exception // upstream rejected the Query at the sample step
	err       error              // transport / protocol failure; session closes
}

type clientPacketResult struct {
	pkt *chproto.Packet
	err error
}

// deferredInputGate coordinates the post-sample writer with terminal packets.
// done closes after the writer has either finished OnQueryInputComplete or
// observed a fatal terminal and stopped. terminal stops further writes;
// delivered keeps runDeferredInsert alive until upstreamToClient has exposed
// or rejected the terminal and completed the query lifecycle.
type deferredInputGate struct {
	cancelMu        sync.Mutex
	terminalDecoded bool
	cancelDone      chan struct{}
	cancelErr       error

	done           chan struct{}
	terminal       chan struct{}
	exposed        chan struct{}
	exposureDone   chan struct{}
	delivered      chan struct{}
	qctx           *plugin.QueryContext
	marker         atomic.Bool
	terminator     atomic.Bool
	lifecycleOwner atomic.Uint32
	terminalClaim  atomic.Bool
	doneOnce       sync.Once
	terminalOnce   sync.Once
	exposedOnce    sync.Once
	exposureOnce   sync.Once
	deliveredOnce  sync.Once
	abortOnce      sync.Once
	completeOnce   sync.Once
}

const (
	deferredLifecycleUnclaimed uint32 = iota
	deferredLifecycleUpstream
	deferredLifecycleWriter
)

func newDeferredInputGate(qctx *plugin.QueryContext) *deferredInputGate {
	return &deferredInputGate{
		done:         make(chan struct{}),
		terminal:     make(chan struct{}),
		exposed:      make(chan struct{}),
		exposureDone: make(chan struct{}),
		delivered:    make(chan struct{}),
		qctx:         qctx,
	}
}

func (g *deferredInputGate) finishWriter() { g.doneOnce.Do(func() { close(g.done) }) }
func (g *deferredInputGate) stopWriter()   { g.terminalOnce.Do(func() { close(g.terminal) }) }
func (g *deferredInputGate) claimUpstreamLifecycle() bool {
	return g.lifecycleOwner.CompareAndSwap(deferredLifecycleUnclaimed, deferredLifecycleUpstream) ||
		g.lifecycleOwner.Load() == deferredLifecycleUpstream
}
func (g *deferredInputGate) claimWriterLifecycle() bool {
	return g.lifecycleOwner.CompareAndSwap(deferredLifecycleUnclaimed, deferredLifecycleWriter) ||
		g.lifecycleOwner.Load() == deferredLifecycleWriter
}
func (g *deferredInputGate) publishUpstreamTerminal() { g.terminalClaim.Store(true) }
func (g *deferredInputGate) finishTerminalExposure(ok bool) {
	if ok {
		g.exposedOnce.Do(func() { close(g.exposed) })
	}
	g.exposureOnce.Do(func() { close(g.exposureDone) })
}
func (g *deferredInputGate) markDelivered() {
	g.deliveredOnce.Do(func() { close(g.delivered) })
}
func (g *deferredInputGate) markMarkerWritten()      { g.marker.Store(true) }
func (g *deferredInputGate) markerWritten() bool     { return g.marker.Load() }
func (g *deferredInputGate) markTerminatorWritten()  { g.terminator.Store(true) }
func (g *deferredInputGate) terminatorWritten() bool { return g.terminator.Load() }
func (g *deferredInputGate) abort(ctx context.Context, hooks plugin.Hooks) {
	g.abortOnce.Do(func() { hooks.OnQueryAbort(ctx, g.qctx) })
}
func (g *deferredInputGate) complete(ctx context.Context, hooks plugin.Hooks, sess chsession.Session) {
	g.completeOnce.Do(func() { hooks.OnQueryComplete(ctx, sess) })
}

func (g *deferredInputGate) terminalObserved() bool {
	select {
	case <-g.terminal:
		return true
	default:
		return false
	}
}

func (g *deferredInputGate) terminalExposed() bool {
	select {
	case <-g.exposed:
		return true
	default:
		return false
	}
}

func (g *deferredInputGate) terminalClaimed() bool {
	return g.terminalClaim.Load()
}

func (r *Relay) armDeferredSample(queryID string) <-chan deferredSampleResult {
	r.deferredMu.Lock()
	defer r.deferredMu.Unlock()
	g := &deferredSampleGate{queryID: queryID, done: make(chan deferredSampleResult, 1)}
	r.deferredGate = g
	return g.done
}

// settleDeferredSample delivers res to the armed gate (no-op when none) and
// disarms it. Returns whether a gate was armed.
func (r *Relay) settleDeferredSample(res deferredSampleResult) bool {
	r.deferredMu.Lock()
	defer r.deferredMu.Unlock()
	if r.deferredGate == nil {
		return false
	}
	r.deferredGate.done <- res
	r.deferredGate = nil
	return true
}

func (r *Relay) disarmDeferredSample() {
	r.deferredMu.Lock()
	r.deferredGate = nil
	r.deferredMu.Unlock()
}

func (r *Relay) deferredSampleArmed() bool {
	r.deferredMu.Lock()
	defer r.deferredMu.Unlock()
	return r.deferredGate != nil
}

func (r *Relay) armDeferredInput(qctx *plugin.QueryContext) *deferredInputGate {
	r.deferredMu.Lock()
	defer r.deferredMu.Unlock()
	g := newDeferredInputGate(qctx)
	r.deferredInput = g
	return g
}

func (r *Relay) finishDeferredInput(g *deferredInputGate) {
	if g == nil {
		return
	}
	g.finishWriter()
	// Keep the gate installed until the real upstream terminal arrives. Local
	// writes can complete into a kernel buffer before ClickHouse parses them;
	// clearing here would misclassify a later payload Exception as reusable.
}

func (r *Relay) clearDeferredInput(g *deferredInputGate) {
	if g == nil {
		return
	}
	r.deferredMu.Lock()
	if r.deferredInput == g {
		r.deferredInput = nil
	}
	r.deferredMu.Unlock()
}

func (r *Relay) stopDeferredInput(ctx context.Context, up *chproto.Codec, g *deferredInputGate) error {
	if g == nil {
		return nil
	}
	g.stopWriter()
	closeCodec(up)
	g.abort(ctx, r.hooks)
	select {
	case <-g.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Relay) deliverDeferredInput(g *deferredInputGate) {
	if g == nil {
		return
	}
	g.markDelivered()
	r.clearDeferredInput(g)
}

func (r *Relay) currentDeferredInput() *deferredInputGate {
	r.deferredMu.Lock()
	defer r.deferredMu.Unlock()
	return r.deferredInput
}

func (r *Relay) unblockDeferredInputOnServerExit(ctx context.Context) {
	if g := r.currentDeferredInput(); g != nil {
		if !g.claimUpstreamLifecycle() {
			// The writer already settled abort+complete. It deliberately kept the
			// gate as an ownership tombstone until this reader exited.
			<-g.done
			r.clearDeferredInput(g)
			return
		}
		g.stopWriter()
		closeCodec(r.sess.Upstream())
		g.abort(ctx, r.hooks)
		<-g.done
		r.sess.State().ClearActiveRewrite()
		r.takeActiveQuery()
		g.complete(ctx, r.hooks, r.sess)
		r.deliverDeferredInput(g)
	}
}

func (r *Relay) beginActiveQuery(queryID string) bool {
	r.queryMu.Lock()
	defer r.queryMu.Unlock()
	if r.activeQuery || r.terminalHooksQueryID != "" {
		return false
	}
	r.activeQuery = true
	r.activeQueryID = queryID
	r.queryCanceled = false
	return true
}

func (r *Relay) takeActiveQuery() (string, bool) {
	queryID, _, active, _ := r.takeActiveQueryState()
	return queryID, active
}

// takeActiveQueryState ends the active query and consumes its terminal
// replacement under the same lock. Releasing queryMu between those actions
// would let the client reader begin and reject the next query, overwriting the
// single pending-rejection slot before the upstream reader took this one.
func (r *Relay) takeActiveQueryState() (queryID string, canceled, active bool, rejection *chproto.Exception) {
	r.queryMu.Lock()
	defer r.queryMu.Unlock()
	return r.takeActiveQueryStateLocked()
}

// takeActiveQueryStateLocked is takeActiveQueryState with queryMu held.
func (r *Relay) takeActiveQueryStateLocked() (queryID string, canceled, active bool, rejection *chproto.Exception) {
	if !r.activeQuery {
		return "", false, false, nil
	}
	queryID = r.activeQueryID
	canceled = r.queryCanceled
	r.activeQuery = false
	r.activeQueryID = ""
	r.queryCanceled = false
	if r.pendingRejectionExc != nil && r.pendingRejectionID == queryID {
		rejection = r.pendingRejectionExc
		r.pendingRejectionID, r.pendingRejectionExc = "", nil
	}
	return queryID, canceled, true, rejection
}

func (r *Relay) currentActiveQuery() (string, bool) {
	r.queryMu.Lock()
	defer r.queryMu.Unlock()
	if !r.activeQuery && r.terminalHooksQueryID != "" {
		return r.terminalHooksQueryID, true
	}
	return r.activeQueryID, r.activeQuery
}

// takeActiveQueryTerminal is takeActiveQueryState for the upstream terminal
// of the active query: in the same queryMu critical section it also marks
// that query's terminal hooks as running until endTerminalHooks, so the
// session is never observed idle between the two and no next Query is
// admitted or begun before the hooks return.
func (r *Relay) takeActiveQueryTerminal() (queryID string, canceled, active bool, rejection *chproto.Exception) {
	r.queryMu.Lock()
	defer r.queryMu.Unlock()
	queryID, canceled, active, rejection = r.takeActiveQueryStateLocked()
	if active {
		r.terminalHooksQueryID = queryID
	}
	return queryID, canceled, active, rejection
}

func (r *Relay) endTerminalHooks() {
	r.queryMu.Lock()
	r.terminalHooksQueryID = ""
	r.queryMu.Unlock()
}

func (r *Relay) cancelActiveQuery() (string, bool) {
	r.queryMu.Lock()
	defer r.queryMu.Unlock()
	if !r.activeQuery {
		return "", false
	}
	r.queryCanceled = true
	return r.activeQueryID, true
}

// rejectActiveQueryTerminal arms the terminal swap for queryID. It returns
// false when that query is no longer the active one, in which case the caller
// must fall back to closing the session.
func (r *Relay) rejectActiveQueryTerminal(queryID string, exc *chproto.Exception) bool {
	r.queryMu.Lock()
	defer r.queryMu.Unlock()
	if !r.activeQuery || r.activeQueryID != queryID || exc == nil {
		return false
	}
	r.pendingRejectionID = queryID
	r.pendingRejectionExc = exc
	return true
}

func (r *Relay) startOpaqueCompletionProbe(ctx context.Context, queryID string) error {
	r.opaqueMu.Lock()
	if r.opaqueMode {
		r.opaqueMu.Unlock()
		return fmt.Errorf("opaque result mode already active")
	}
	r.opaqueMode = true
	r.opaqueDone = make(chan struct{})
	r.opaqueErr = nil
	done := r.opaqueDone
	r.opaqueMu.Unlock()

	probe := r.completionProbe
	if probe == nil {
		probe = r.probeQueryCompletion
	}
	go func() {
		err := probe(ctx, queryID)
		if err == nil {
			r.sess.State().ClearActiveRewrite()
			if _, active := r.takeActiveQuery(); active {
				r.hooks.OnQueryComplete(ctx, r.sess)
			}
		} else {
			// Wake both relay directions. The normal read-error cleanup path
			// consumes any still-active query and releases plugin resources.
			_, logger := log.FromContext(ctx)
			logger.Warnw("opaque result completion probe failed",
				"query_id", queryID,
				"err", err,
			)
			_ = r.sess.Close()
		}

		r.opaqueMu.Lock()
		r.opaqueErr = err
		close(done)
		r.opaqueMu.Unlock()
	}()
	return nil
}

func (r *Relay) opaqueSnapshot() (active bool, done <-chan struct{}, err error) {
	r.opaqueMu.Lock()
	defer r.opaqueMu.Unlock()
	return r.opaqueMode, r.opaqueDone, r.opaqueErr
}

func (r *Relay) waitAndRejectOpaqueReuse(ctx context.Context) error {
	active, done, _ := r.opaqueSnapshot()
	if !active {
		return nil
	}
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	_, _, probeErr := r.opaqueSnapshot()
	if probeErr != nil {
		return fmt.Errorf("opaque result completion probe: %w", probeErr)
	}
	// The process probe proves only that ClickHouse stopped executing the
	// query. It does not prove that this connection's terminal packet has
	// reached Housegate: a pipelined client Query may arrive first. Since an
	// opaque Native value prevents authoritative packet framing, never resume
	// this upstream codec. Relay.Run closes the session on this error.
	return errOpaqueConnectionNotReusable
}

func (r *Relay) handshakeFreshUpstream(
	ctx context.Context,
	up *chproto.Codec,
	opts chproto.AddendumOpts,
) (*chproto.ClientHello, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hello := r.sess.State().UpstreamHello()
	if hello == nil {
		return nil, fmt.Errorf("missing stored upstream hello")
	}
	snap := r.sess.State().Snapshot()
	if !snap.IsForwarding && snap.RouteTarget == "" && snap.Database != "" {
		hello.Database = snap.Database
	}
	hello = chproto.ClientHelloForUpstream(hello)
	if err := up.WriteClientHello(hello); err != nil {
		return nil, fmt.Errorf("write hello: %w", err)
	}
	up.SetServerHelloRevisionHint(int(hello.ProtocolVersion))
	pkt, err := up.ReadPacket(uint64(chproto.ServerHelloCode), uint64(chproto.ServerExceptionCode))
	if err != nil {
		return nil, fmt.Errorf("read server hello: %w", err)
	}
	if exc, ok := pkt.Decoded.(*chproto.Exception); ok {
		return nil, fmt.Errorf("upstream rejected hello: code=%d %s: %s", exc.Code, exc.Name, exc.Message)
	}
	srv, ok := pkt.Decoded.(*chproto.ServerHello)
	if !ok {
		return nil, fmt.Errorf("unexpected hello packet type=%d", pkt.Type)
	}
	rev := int(hello.ProtocolVersion)
	if int(srv.Revision) < rev {
		rev = int(srv.Revision)
	}
	up.SetRevision(rev)
	up.SetCompression(proto.CompressionDisabled)
	if chproto.SupportsAddendum(rev) {
		res := up.ResolveUpstreamAddendum(chproto.AddendumResult{}, opts)
		if err := up.SendAddendum(res); err != nil {
			return nil, fmt.Errorf("send addendum: %w", err)
		}
	}
	return hello, nil
}

func (r *Relay) probeQueryCompletion(ctx context.Context, queryID string) error {
	up, err := r.dialExactCurrentUpstream(ctx)
	if err != nil {
		return err
	}
	defer closeCodec(up)
	conn, _ := up.Conn().(net.Conn)
	if conn != nil {
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	}
	if _, err := r.handshakeFreshUpstream(ctx, up, chproto.AddendumOpts{
		ProposedRecv: "notchunked",
		ProposedSend: "notchunked",
	}); err != nil {
		return err
	}

	for {
		if conn != nil {
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		}
		running, err := r.probeQueryRunning(up, queryID)
		if err != nil {
			return err
		}
		if !running {
			return nil
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()
		}
	}
}

func (r *Relay) probeQueryRunning(up *chproto.Codec, queryID string) (bool, error) {
	const runningMarker = "__HOUSEGATE_TARGET_QUERY_RUNNING__"
	targetHex := strings.ToUpper(hex.EncodeToString([]byte(queryID)))
	q := &chproto.Query{
		ID: fmt.Sprintf("__housegate_probe_%d", time.Now().UnixNano()),
		Info: chproto.ClientInfo{
			Query:           proto.ClientQueryInitial,
			InitialUser:     "housegate",
			InitialQueryID:  queryID,
			InitialAddress:  "127.0.0.1:0",
			Interface:       proto.InterfaceTCP,
			OSUser:          "housegate",
			ClientHostname:  "housegate",
			ClientName:      "housegate-probe",
			Major:           1,
			Minor:           0,
			ProtocolVersion: up.Revision(),
		},
		Stage:       proto.StageComplete,
		Compression: proto.CompressionDisabled,
		Body: fmt.Sprintf(
			"SELECT throwIf(count() > 0, '%s') FROM system.processes WHERE query_id = unhex('%s')",
			runningMarker,
			targetHex,
		),
	}
	if err := up.WriteQuery(q); err != nil {
		return false, fmt.Errorf("write completion probe: %w", err)
	}
	if err := up.WriteEmptyDataBlock(); err != nil {
		return false, fmt.Errorf("write completion probe terminator: %w", err)
	}
	for {
		pkt, err := up.ReadPacket(uint64(chproto.ServerExceptionCode))
		if err != nil {
			return false, fmt.Errorf("read completion probe: %w", err)
		}
		switch pkt.Type {
		case uint64(chproto.ServerEndOfStreamCode):
			return false, nil
		case uint64(chproto.ServerExceptionCode):
			exc, _ := pkt.Decoded.(*chproto.Exception)
			if exc != nil && strings.Contains(exc.Message, runningMarker) {
				return true, nil
			}
			if exc == nil {
				return false, fmt.Errorf("completion probe returned malformed exception")
			}
			return false, fmt.Errorf("completion probe rejected: code=%d %s: %s", exc.Code, exc.Name, exc.Message)
		}
	}
}

// exactRedialer is implemented by upstream connections that can open a new
// connection to the same resolved server under the same transport posture.
type exactRedialer interface {
	RedialExact(ctx context.Context, timeout time.Duration) (net.Conn, error)
}

func (r *Relay) dialExactCurrentUpstream(ctx context.Context) (*chproto.Codec, error) {
	current := r.sess.Upstream()
	if current != nil {
		// A connection that knows how it was dialed (TLS and server name
		// included) redials itself: a bare TCP redial of a TLS upstream
		// would speak plaintext to a TLS listener.
		if rd, ok := current.Conn().(exactRedialer); ok {
			conn, err := rd.RedialExact(ctx, 5*time.Second)
			if err != nil {
				return nil, fmt.Errorf("dial exact upstream: %w", err)
			}
			return chproto.NewCodec(conn, chproto.DirToUpstream), nil
		}
		if nc, ok := current.Conn().(net.Conn); ok && nc.RemoteAddr() != nil {
			network := nc.RemoteAddr().Network()
			if network == "" {
				network = "tcp"
			}
			conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, nc.RemoteAddr().String())
			if err != nil {
				return nil, fmt.Errorf("dial exact upstream %s: %w", nc.RemoteAddr(), err)
			}
			return chproto.NewCodec(conn, chproto.DirToUpstream), nil
		}
	}
	if r.dialer == nil {
		return nil, fmt.Errorf("no probe dialer")
	}
	return r.dialer(ctx, r.sess)
}

func closeCodec(codec *chproto.Codec) {
	if codec == nil {
		return
	}
	if closer, ok := codec.Conn().(io.Closer); ok {
		_ = closer.Close()
	}
}

// handshake performs the three-phase ClickHouse handshake:
//  1. Read the client's ClientHello; run OnHello hooks (which may inject
//     credentials, strip a __route__ prefix, etc.).
//  2. Forward the possibly-mutated hello to the upstream; read its
//     ServerHello; echo the ServerHello back to the client.
//  3. If the negotiated revision supports it, run addendum negotiation on
//     both sides.
//
// On completion, Codec revisions are set and SessionState is populated.
func (r *Relay) handshake(ctx context.Context) error {
	ctx, logger := log.FromContext(ctx)
	logger.Debugw("chsession starting handshake")
	start := time.Now()
	client := r.sess.Client()

	// Only a ClientHello may open the connection; anything else is refused
	// before its body is read, so unauthenticated Data never reaches the
	// Native block decoder.
	pkt, err := client.ReadExpectedPacket(uint64(chproto.ClientHelloCode))
	if err != nil {
		return fmt.Errorf("read client hello: %w", err)
	}
	hello, ok := pkt.Decoded.(*chproto.ClientHello)
	if !ok {
		// Per spec D8, fail-open on decode errors — but for Hello we cannot
		// proceed without valid fields, so close.
		return fmt.Errorf("client hello: %w", chproto.ErrDecode)
	}

	if err := r.hooks.OnHello(ctx, r.sess, hello); err != nil {
		return fmt.Errorf("on-hello: %w", err)
	}

	// Dial the upstream NOW, after OnHello has run. This is the only
	// point where SessionState reflects the post-Stripper RouteTarget,
	// so dialers that branch on it (production server-mode dialer
	// honours RouteTarget for routed sessions) see the right value.
	// Tests that pre-bind via sess.BindUpstream pass dialer=nil and
	// reuse the existing binding.
	upstream := r.sess.Upstream()
	// dialErr is kept only with a replica failover: phase 2 below then moves
	// the session to a replica host instead of failing (K46).
	var dialErr error
	if upstream == nil {
		if r.dialer == nil {
			return chsession.ErrNoUpstream
		}
		up, err := r.dialer(ctx, r.sess)
		switch {
		case err != nil && (r.failover == nil || errors.Is(err, plugin.ErrUpstreamNotResolved)):
			// Without a failover, or when no upstream was even chosen: a
			// failover answers an owner that cannot be reached, and none was
			// tried.
			return fmt.Errorf("dial upstream: %w", err)
		case err != nil:
			dialErr = fmt.Errorf("dial upstream: %w", err)
		default:
			if err := r.sess.BindUpstream(ctx, up); err != nil {
				if closer, ok := up.Conn().(interface{ Close() error }); ok {
					_ = closer.Close()
				}
				return fmt.Errorf("bind upstream: %w", err)
			}
			upstream = up
		}
	}

	state := r.sess.State()
	state.ClientHostname = hello.Name
	state.ClientVersion = chsession.VersionTriple{
		Major: int(hello.Major),
		Minor: int(hello.Minor),
		Patch: 0,
	}
	state.Database = hello.Database
	if state.MappedUser == "" { // plugins may have set it in OnHello
		state.MappedUser = hello.User
	}
	if state.MappedPassword == "" {
		state.MappedPassword = hello.Password
	}

	// When the forward plugin pivoted the session to a peer's internal-port
	// (IsForwarding=true), RebindToPeer already completed the full upstream
	// hello exchange (write ClientHello → read ServerHello → send addendum).
	// relay.handshake must NOT repeat those steps: the peer codec has advanced
	// past the hello phase and any re-write would be interpreted as a malformed
	// packet. Instead, use the raw ServerHello bytes and negotiated revision
	// stored by RebindToPeer, echo them to the client, and if the revision
	// supports addendum, drive only the client-side addendum negotiation
	// (upstream already received its addendum inside RebindToPeer).
	if state.IsForwarding {
		raw := state.PeerServerHelloRaw
		rev := state.PeerRevision
		client.SetRevision(rev)
		upstream.SetRevision(rev)
		state.ClientRevision = rev
		logger.Debugw("forwarding: using peer server hello from RebindToPeer",
			"upstream", upstreamAddr(upstream),
			"rev", rev, "raw_len", len(raw))
		if err := client.WriteRawPacket(raw); err != nil {
			return fmt.Errorf("forwarding: echo peer server hello: %w", err)
		}
		if chproto.SupportsAddendum(rev) {
			res, err := client.NegotiateAddendum(chproto.AddendumOpts{
				ProposedRecv: "chunked_optional",
				ProposedSend: "chunked_optional",
			})
			if err != nil {
				return fmt.Errorf("forwarding: client addendum: %w", err)
			}
			state.ChunkedRecv = res.NegotiatedRecv
			state.ChunkedSend = res.NegotiatedSend
			// Upstream addendum was already sent by RebindToPeer; do not repeat.
		}
	} else {
		var (
			upstreamHello *chproto.ClientHello
			srvPkt        *chproto.Packet
			srv           *chproto.ServerHello
			exc           *chproto.Exception
			err           = dialErr
		)
		if err == nil {
			upstreamHello, srvPkt, srv, exc, err = exchangeUpstreamHello(upstream, hello)
		}
		if err != nil && r.failover != nil {
			upstream, upstreamHello, srvPkt, srv, err = r.failoverAtHello(ctx, upstream, hello, err, exc)
		}
		if err != nil {
			return err
		}
		logger.Debugw("client hello forwarded and server hello received from upstream",
			"upstream", upstreamAddr(upstream),
			"client_hostname", state.ClientHostname,
			"client_version", state.ClientVersion,
			"database", state.Database,
			"mapped_user", state.MappedUser,
		)

		rev := int(upstreamHello.ProtocolVersion)
		if int(srv.Revision) < rev {
			rev = int(srv.Revision)
		}
		client.SetRevision(rev)
		upstream.SetRevision(rev)
		state.ClientRevision = rev
		state.ServerDisplayName = srv.DisplayName
		state.Timezone = srv.Timezone
		logger.Debugw("server hello processed",
			"server_display_name", state.ServerDisplayName,
			"timezone", state.Timezone,
		)

		// Echo the raw ServerHello bytes — NOT a re-encode via WriteServerHello.
		// ch-go's ServerHello struct stops at Patch (FeatureVersionPatch). Modern
		// ClickHouse (26.x) appends chunked-protocol, parallel-replicas, password-
		// rules, nonce, and other trailing fields that EncodeAware would silently
		// drop. If the client receives a truncated ServerHello it hangs in its own
		// receiveHello() and never sends the addendum, deadlocking NegotiateAddendum
		// below. srvPkt.Raw carries the exact bytes upstream wrote to the wire,
		// trailing fields included (see Codec.ReadPacket for the capture contract).
		if err := client.WriteRawPacket(srvPkt.Raw); err != nil {
			return fmt.Errorf("echo server hello: %w", err)
		}
		logger.Debugw("server hello echoed to client", "bytes", len(srvPkt.Raw))

		if chproto.SupportsAddendum(rev) {
			// Housegate terminates chunked transport on each leg. The client
			// result enables its codec; the upstream result is resolved
			// independently against the original ServerHello capabilities.
			res, err := client.NegotiateAddendum(chproto.AddendumOpts{
				ProposedRecv: "chunked_optional",
				ProposedSend: "chunked_optional",
			})
			if err != nil {
				return fmt.Errorf("client addendum: %w", err)
			}
			state.ChunkedRecv = res.NegotiatedRecv
			state.ChunkedSend = res.NegotiatedSend
			upstreamRes := upstream.ResolveUpstreamAddendum(res, chproto.AddendumOpts{
				ProposedRecv: "chunked_optional",
				ProposedSend: "chunked_optional",
			})
			if err := upstream.SendAddendum(upstreamRes); err != nil {
				return fmt.Errorf("upstream addendum: %w", err)
			}
		}
		state.SetUpstreamHello(upstreamHello)
	}

	if r.failover != nil {
		state.ReplicaFailoverEligible = true
	}
	elapsed := time.Since(start)
	logger.Infow("chsession handshake complete",
		"user", state.MappedUser,
		"database", state.Database,
		"upstream", upstreamAddr(upstream),
		"forwarding", state.IsForwarding,
		"revision", state.ClientRevision,
		"elapsed", elapsed,
	)
	r.hooks.OnHandshakeComplete(ctx, r.sess, elapsed)
	return nil
}

// Run performs the handshake, then drives two goroutines: client→upstream
// and upstream→client. Returns when either side terminates. Session is
// closed exactly once via defer.
func (r *Relay) Run(ctx context.Context) error {
	if err := r.handshake(ctx); err != nil {
		_ = r.sess.Close()
		r.hooks.OnClose(r.sess)
		return err
	}
	r.handshakeDone.Store(true)
	return r.runPostHandshake(ctx)
}

// handshakeComplete reports whether Run finished the client handshake.
func (r *Relay) handshakeComplete() bool { return r.handshakeDone.Load() }

// queryInFlight reports whether a query is being processed: from the moment
// its Query packet is read, through the query plugins, until its terminal
// reaches the client. Connection idle limits never fire while one is.
func (r *Relay) queryInFlight() bool {
	if r.processingQuery.Load() {
		return true
	}
	_, active := r.currentActiveQuery()
	return active
}

// runPostHandshake owns the lifetime of an already-bound session. Keeping the
// pump-and-close seam separate from handshake makes the fail-closed guarantee
// directly testable with codecs prepared at an exact protocol state.
func (r *Relay) runPostHandshake(ctx context.Context) error {
	defer func() {
		_ = r.sess.Close()
		r.hooks.OnClose(r.sess)
	}()

	errCh := make(chan error, 2)
	go func() { errCh <- r.clientToUpstream(ctx) }()
	go func() { errCh <- r.upstreamToClient(ctx) }()

	first := <-errCh
	r.closing.Store(true)
	_ = r.sess.Close() // nudge the second goroutine to exit
	<-errCh
	if errors.Is(first, io.EOF) || first == nil {
		return nil
	}
	return first
}

// clientToUpstream reads client packets, decoding Query for the OnQuery
// plugin chain; everything else is spliced through unchanged.
// refusedClientInputMaxBytes bounds a client Data or Scalar packet read while
// no admitted query consumes input (see ReadPacketRefusingData). Only an
// empty end-of-input block is legitimate there, which is a few bytes.
const refusedClientInputMaxBytes = 1 << 20

func (r *Relay) clientToUpstream(ctx context.Context) error {
	client := r.sess.Client()
	// curQctx is the QueryContext of the most recent successfully
	// forwarded Query — Data packets that follow belong to it. It is the
	// context handed to OnClientData; nil means "no query owns the data"
	// (rejected query, or data before any query) and the hook is skipped.
	var (
		curQctx                *plugin.QueryContext
		curQctxSawInitialEmpty bool
		curQctxSawPayload      bool
		curQctxRejected        bool
		rejectedQctx           *plugin.QueryContext
	)
	defer r.processingQuery.Store(false)
	for {
		// Whatever the previous iteration did with a Query is settled by
		// now: it was rejected, completed locally, or forwarded (then the
		// active-query state covers it).
		r.processingQuery.Store(false)
		up := r.sess.Upstream() // atomic: picks up rebinds (future C3)
		if up == nil {
			return chsession.ErrNoUpstream
		}

		limitQctx := curQctx
		if limitQctx == nil {
			limitQctx = rejectedQctx
		}
		limit, enforceLimit := r.hooks.ClientDataReadLimit(limitQctx)
		var (
			pkt    *chproto.Packet
			decErr error
		)
		if prefetched := r.prefetchedClient; prefetched != nil {
			r.prefetchedClient = nil
			pkt, decErr = prefetched.pkt, prefetched.err
		} else if curQctx == nil {
			// No admitted query is consuming input: this is the stream
			// before any query, after a rejected one, or between queries.
			// Only an empty end-of-input block is legitimate here, so a
			// block with rows is refused before its columns are decoded
			// and compressed frames are held to a small budget. The
			// sender may not have authenticated anything yet.
			pkt, decErr = client.ReadPacketRefusingData(refusedClientInputMaxBytes, uint64(chproto.ClientQueryCode))
		} else if enforceLimit {
			pkt, decErr = client.ReadPacketWithDataLimit(limit, uint64(chproto.ClientQueryCode))
		} else {
			pkt, decErr = client.ReadPacket(uint64(chproto.ClientQueryCode))
		}
		if errors.Is(decErr, chproto.ErrClientDataRefused) {
			// Same outcome as a Data packet with no query to own it: the
			// session ends. Any rejected query already got its Exception.
			return fmt.Errorf("client Data packet has no active query: %w", decErr)
		}
		if errors.Is(decErr, chproto.ErrPacketTooLarge) {
			var err error
			switch {
			case pkt != nil && pkt.Type != uint64(chproto.ClientDataCode) && pkt.Type != uint64(chproto.ClientScalar):
				err = fmt.Errorf("client packet type %d exceeds its size limit: %w", pkt.Type, decErr)
			case curQctx == nil:
				err = fmt.Errorf("client Data packet exceeds the %d-byte limit for input outside an admitted query: %w", refusedClientInputMaxBytes, decErr)
			default:
				err = fmt.Errorf("client Data packet exceeds remaining payload limit %d: %w", limit, decErr)
			}
			if limitQctx != nil {
				// limitQctx has not reached OnQueryInputCompleteStrict: curQctx
				// is cleared at its terminator and rejectedQctx never runs it.
				err = r.markPreInputRefusal(limitQctx.Query, err)
			}
			r.writeExceptionToClient(ctx, err)
			// A rejected query already ran its abort and completion hooks
			// when it was rejected; only an admitted one still owes them.
			if curQctx != nil {
				r.hooks.OnQueryAbort(ctx, curQctx)
				r.hooks.OnQueryComplete(ctx, r.sess)
			}
			return err
		}
		if errors.Is(decErr, io.EOF) {
			return io.EOF
		}
		if pkt == nil {
			return decErr
		}
		if decErr != nil && !errors.Is(decErr, chproto.ErrDecode) {
			return decErr
		}
		if errors.Is(decErr, chproto.ErrDecode) && pkt.Type == uint64(chproto.ClientQueryCode) && r.hooks.RejectUndecodableQuery(r.sess) {
			// Not marked: an undecodable Query exposes no settings, so Relay
			// cannot tell whether it was signed; its seq simply burns.
			err := fmt.Errorf("strict query decode: %w", decErr)
			r.writeExceptionToClient(ctx, err)
			return err
		}

		// Wire-level counters. Emit for every successful ReadPacket
		// regardless of whether the plugin chain later rejects the query
		// — these counters reflect what came off the socket, not what was
		// forwarded.
		if r.obs != nil {
			r.obs.ClientPacket(clientPacketName(pkt.Type))
			if pkt.RawLen > 0 {
				r.obs.BytesTransferred("client_to_upstream", float64(pkt.RawLen))
			}
			if pkt.Type == uint64(chproto.ClientDataCode) || pkt.Type == uint64(chproto.ClientScalar) {
				r.obs.StreamingDataBlock(compressionMode(client.Compression()))
			}
		}

		_, logger := log.FromContext(ctx)

		if drained, err := r.consumeQueryOnlyLateMarker(pkt); err != nil {
			return err
		} else if drained {
			continue
		}

		if decErr == nil && pkt.Decoded != nil && pkt.Type == uint64(chproto.ClientQueryCode) {
			// The query plugins (rewrite, inline VALUES evaluation, a USE
			// rebind) can run for a while before the query becomes active
			// upstream; the connection is busy, not idle, meanwhile.
			r.processingQuery.Store(true)
			q := pkt.Decoded.(*chproto.Query)
			if q.ID == "" {
				q.ID = fmt.Sprintf("__housegate_query_%d_%d", r.sess.ID(), time.Now().UnixNano())
			}
			clientCompression := q.Compression
			// ClientData framing is declared by the Query packet even when the
			// query is rejected and its remaining input must only be drained.
			client.SetCompression(clientCompression)
			qctx := &plugin.QueryContext{
				Session:     r.sess,
				OriginalSQL: q.Body,
				Query:       q,
				Values:      make(map[string]any),
			}
			logger.Debugw("client query received",
				"query_id", q.ID,
				"sql_len", len(q.Body),
				"settings", len(q.Settings),
			)
			if curQctx != nil {
				// Neither query reached OnQueryInputCompleteStrict and q was not
				// forwarded, so a signed q is unspent.
				err := r.markPreInputRefusal(q, fmt.Errorf("client sent query %q before completing input for query %q", q.ID, curQctx.Query.ID))
				r.writeExceptionToClient(ctx, err)
				r.hooks.OnQueryAbort(ctx, curQctx)
				r.hooks.OnQueryComplete(ctx, r.sess)
				return err
			}
			if rejectedQctx != nil {
				err := r.markPreInputRefusal(q, fmt.Errorf("client sent query %q before completing rejected input for query %q", q.ID, rejectedQctx.Query.ID))
				r.writeExceptionToClient(ctx, err)
				return err
			}
			// A previous legacy non-chunked result entered opaque raw mode.
			// Even after its process probe completes, a new client Query does
			// not prove that the old EndOfStream crossed this connection.
			// Fail the session closed instead of risking attribution of that
			// terminal packet to the new query.
			if err := r.waitAndRejectOpaqueReuse(ctx); err != nil {
				if !errors.Is(err, errOpaqueConnectionNotReusable) {
					r.writeExceptionToClient(ctx, r.markPreInputRefusal(q, err))
				}
				return err
			}
			if previousQueryID, active := r.currentActiveQuery(); active {
				err := r.markPreInputRefusal(q, fmt.Errorf("client sent query %q before upstream completed query %q", q.ID, previousQueryID))
				r.writeExceptionToClient(ctx, err)
				return err
			}
			if err := r.hooks.OnQuery(ctx, qctx); err != nil {
				err = r.markPreInputRefusal(qctx.Query, err)
				r.writeExceptionToClient(ctx, err)
				// Chain rejected the query — its lifecycle ends here.
				r.hooks.OnQueryAbort(ctx, qctx)
				r.hooks.OnQueryComplete(ctx, r.sess)
				rejectedQctx = qctx
				continue
			}
			if r.failover != nil {
				r.noteFailoverStatement(qctx)
			}
			if qctx.SynthesizedInsert != nil && (qctx.AgentPrepare != nil || qctx.QueryOnly != nil || qctx.DeferredInsert != nil || qctx.SuppressUpstreamExecution || qctx.AbortWithSuccess) {
				err := r.markPreInputRefusal(qctx.Query, fmt.Errorf("query %q: SynthesizedInsert conflicts with another ownership plan", q.ID))
				r.hooks.OnQueryAbort(ctx, qctx)
				r.hooks.OnQueryComplete(ctx, r.sess)
				r.writeExceptionToClient(ctx, err)
				rejectedQctx = qctx
				continue
			}
			var agentPrepared *agentPrepareResult
			if qctx.AgentPrepare != nil {
				continuationHooks, supported := r.hooks.(plugin.QueryContinuationSupport)
				if !supported || !continuationHooks.SupportsQueryContinuation() {
					err := r.markPreInputRefusal(qctx.Query, fmt.Errorf("query %q: hooks do not support agent preparation continuation", q.ID))
					r.writeExceptionToClient(ctx, err)
					r.hooks.OnQueryAbort(ctx, qctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					return err
				}
				if qctx.QueryOnly != nil || qctx.DeferredInsert != nil || qctx.SynthesizedInsert != nil || qctx.SuppressUpstreamExecution || qctx.AbortWithSuccess {
					err := r.markPreInputRefusal(qctx.Query, fmt.Errorf("query %q: AgentPrepare conflicts with another ownership plan", q.ID))
					r.writeExceptionToClient(ctx, err)
					r.hooks.OnQueryAbort(ctx, qctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					rejectedQctx = qctx
					continue
				}
				if !r.beginActiveQuery(q.ID) {
					err := r.markPreInputRefusal(qctx.Query, fmt.Errorf("query %q raced with another active query", q.ID))
					r.writeExceptionToClient(ctx, err)
					r.hooks.OnQueryAbort(ctx, qctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					return err
				}
				// Refusals from here on are not marked: the preparation and the
				// forward authorization may sequence the statement upstream.
				generation := r.nextAgentPrepareGeneration()
				var prepareErr error
				agentPrepared, prepareErr = r.waitAgentPrepare(ctx, qctx, generation)
				if prepareErr != nil {
					r.takeActiveQuery()
					if errors.Is(prepareErr, errAgentPrepareCanceled) {
						r.hooks.OnQueryAbort(ctx, qctx)
						r.hooks.OnQueryComplete(ctx, r.sess)
						continue
					}
					if errors.Is(prepareErr, io.EOF) {
						return io.EOF
					}
					r.writeExceptionToClient(ctx, prepareErr)
					r.hooks.OnQueryAbort(ctx, qctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					rejectedQctx = qctx
					continue
				}
				if err := r.applyAgentPrepare(ctx, qctx, agentPrepared); err != nil {
					r.takeActiveQuery()
					if errors.Is(err, errAgentPrepareCanceled) {
						r.reconcileAgentPrepareCancel(agentPrepared.plan)
						r.hooks.OnQueryAbort(ctx, qctx)
						r.hooks.OnQueryComplete(ctx, r.sess)
						continue
					}
					r.writeExceptionToClient(ctx, err)
					r.hooks.OnQueryAbort(ctx, qctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					return err
				}
			}
			if qctx.QueryOnly != nil {
				if agentPrepared != nil || qctx.DeferredInsert != nil || qctx.SynthesizedInsert != nil || qctx.SuppressUpstreamExecution || qctx.AbortWithSuccess {
					err := fmt.Errorf("query %q: query-only conflicts with another ownership plan", q.ID)
					if agentPrepared != nil {
						r.takeActiveQuery()
					} else {
						// Without a completed preparation nothing of q left Relay.
						err = r.markPreInputRefusal(qctx.Query, err)
					}
					r.writeExceptionToClient(ctx, err)
					r.hooks.OnQueryAbort(ctx, qctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					continue
				}
				if err := r.runQueryOnly(ctx, qctx); err != nil {
					if errors.Is(err, io.EOF) {
						return io.EOF
					}
					if errors.Is(err, errQueryOnlyLifecycleFinalized) {
						// runQueryOnly already fired the terminal lifecycle hooks.
						// The client write failed, so an Exception cannot be delivered
						// either; close without repeating durable cleanup.
						return err
					}
					r.writeExceptionToClient(ctx, err)
					r.hooks.OnQueryAbort(ctx, qctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					if errors.Is(err, errQueryOnlySessionDesynchronized) {
						// The control read stopped inside a packet body, so the
						// client codec is no longer on a packet boundary. The
						// Exception above is the last thing this session emits.
						return err
					}
				}
				continue
			}
			if qctx.SynthesizedInsert != nil {
				// A preparation continuation can install a competing plan after OnQuery.
				if agentPrepared != nil || qctx.AgentPrepare != nil || qctx.DeferredInsert != nil || qctx.SuppressUpstreamExecution || qctx.AbortWithSuccess {
					err := fmt.Errorf("query %q: SynthesizedInsert conflicts with another ownership plan", q.ID)
					if agentPrepared != nil {
						r.takeActiveQuery()
					} else {
						// Without a completed preparation nothing of q left Relay.
						err = r.markPreInputRefusal(qctx.Query, err)
					}
					r.hooks.OnQueryAbort(ctx, qctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					r.writeExceptionToClient(ctx, err)
					return err
				}
				if err := r.runSynthesizedInsert(ctx, qctx, clientCompression); err != nil {
					if errors.Is(err, errQueryRejectedResume) {
						continue
					}
					return err
				}
				continue
			}
			// AbortWithSuccess: a plugin (commitgate via ErrAbortWithSuccess)
			// handled the statement out-of-band and signalled the relay to
			// reply success without contacting upstream. Synthesize a
			// single-byte EndOfStream packet, fire OnQueryComplete to release
			// per-query state, and skip forwarding.
			if qctx.AbortWithSuccess {
				r.hooks.OnQueryAbort(ctx, qctx)
				if err := client.WriteRawPacket([]byte{byte(chproto.ServerEndOfStreamCode)}); err != nil {
					// Transport-level failure on the client socket; treat
					// the same as any other unrecoverable client write —
					// the connection is dead. Match the existing pattern
					// in this loop (return wrapped error).
					r.hooks.OnQueryComplete(ctx, r.sess)
					return fmt.Errorf("write end-of-stream: %w", err)
				}
				r.hooks.OnQueryComplete(ctx, r.sess)
				rejectedQctx = qctx
				continue
			}
			if qctx.DeferredInsert != nil {
				// A preparation continuation can install a competing plan after
				// OnQuery; the prepared query already holds the active slot and may
				// have been sequenced, so it must not reach the deferred lane, whose
				// pre-send refusals vouch that nothing left Relay.
				if agentPrepared != nil || qctx.AgentPrepare != nil {
					err := fmt.Errorf("query %q: DeferredInsert conflicts with another ownership plan", q.ID)
					if agentPrepared != nil {
						r.takeActiveQuery()
					} else {
						// Without a completed preparation nothing of q left Relay.
						err = r.markPreInputRefusal(qctx.Query, err)
					}
					r.hooks.OnQueryAbort(ctx, qctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					r.writeExceptionToClient(ctx, err)
					return err
				}
				if qctx.SuppressUpstreamExecution {
					err := r.markPreInputRefusal(qctx.Query, fmt.Errorf("query %q: DeferredInsert and SuppressUpstreamExecution are mutually exclusive", q.ID))
					r.hooks.OnQueryAbort(ctx, qctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					r.writeExceptionToClient(ctx, err)
					rejectedQctx = qctx
					continue
				}
				if err := r.runDeferredInsert(ctx, qctx, clientCompression); err != nil {
					if errors.Is(err, errQueryRejectedResume) {
						logger.Infow("deferred INSERT rejected without closing the session",
							"query_id", q.ID, "err", err)
						continue
					}
					return err
				}
				continue
			}
			// Re-fetch upstream after OnQuery: a USE-triggered pivot
			// (forward plugin's OnQuery) calls RebindToPeer which atomically
			// swaps the upstream codec to the peer and closes the old one.
			// Using the stale `up` captured at the top of the loop would
			// write to a closed connection — always refresh here.
			up = r.sess.Upstream()
			if up == nil {
				r.hooks.OnQueryAbort(ctx, qctx)
				r.hooks.OnQueryComplete(ctx, r.sess)
				return chsession.ErrNoUpstream
			}
			// Raw ClientData is not transcoded, so plugins cannot change the
			// compression mode declared by the client Query.
			qctx.Query.Compression = clientCompression
			up.SetCompression(clientCompression)
			if agentPrepared == nil && !r.beginActiveQuery(q.ID) {
				err := r.markPreInputRefusal(qctx.Query, fmt.Errorf("query %q raced with another active upstream query", q.ID))
				r.writeExceptionToClient(ctx, err)
				r.hooks.OnQueryAbort(ctx, qctx)
				r.hooks.OnQueryComplete(ctx, r.sess)
				return err
			}
			if agentPrepared != nil {
				if err := r.authorizeAgentForward(ctx, agentPrepared); err != nil {
					if errors.Is(err, errAgentPrepareForwardUnknown) || errors.Is(err, errAgentPrepareForwardReconcileFailed) {
						// The gate and durable authorization won before delivery was
						// canceled.  The journal now owns reconciliation; never
						// misclassify this as an ordinary abort/release.
						return err
					}
					r.takeActiveQuery()
					if errors.Is(err, errAgentPrepareCanceled) {
						r.reconcileAgentPrepareCancel(agentPrepared.plan)
						r.hooks.OnQueryAbort(ctx, qctx)
						r.hooks.OnQueryComplete(ctx, r.sess)
						continue
					}
					r.writeExceptionToClient(ctx, err)
					r.hooks.OnQueryAbort(ctx, qctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					return err
				}
			}
			if err := r.writeQuery(up, qctx); err != nil {
				r.takeActiveQuery()
				// Forwarding failed — fire OnQueryComplete so per-query
				// resources held by plugins are released before we tear down.
				r.hooks.OnQueryAbort(ctx, qctx)
				r.hooks.OnQueryComplete(ctx, r.sess)
				return fmt.Errorf("forward query to %s: %w", upstreamAddr(up), err)
			}
			// Do NOT proactively write an empty-Data terminator here.
			// Both real CH clients and inter-server Connection emit one
			// inline; injecting our own duplicates the marker, and CH's
			// runImpl post-executeQuery main loop treats the second
			// empty Data as an unexpected packet and drops the
			// connection (clickhouse-client then reconnects between
			// every query). The previously observed CH-B hang on
			// remote() was actually caused by SQL_x_auth_token going
			// out without Custom=true + Field-dump quoting, which
			// failed setting application before executeQuery — fixed in
			// the route/agent Signer.
			logger.Debugw("query forwarded to upstream",
				"query_id", q.ID,
				"upstream", upstreamAddr(up),
			)
			curQctx = qctx
			curQctxSawInitialEmpty = false
			curQctxSawPayload = false
			continue
		}

		// A Scalar only belongs to an admitted query; one arriving without
		// such a query (for example handed over as a prefetched packet) is
		// never spliced upstream.
		if pkt.Type == uint64(chproto.ClientScalar) && curQctx == nil {
			return fmt.Errorf("client Scalar packet has no active query")
		}

		// Data packets belong to the most recent forwarded query. Strict
		// capture hooks run before splice and may fail closed; legacy
		// DataPlugins remain fail-open observers.
		inputComplete := false
		initialEmptyMarker := false
		if pkt.Type == uint64(chproto.ClientDataCode) {
			var err error
			inputComplete, err = chproto.ClientDataPacketIsEmpty(pkt.Raw, client.Compression())
			if err != nil {
				if curQctx != nil {
					r.hooks.OnQueryAbort(ctx, curQctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
				}
				return fmt.Errorf("classify client data packet: %w", err)
			}
			if rejectedQctx != nil {
				if inputComplete {
					rejectedQctx = nil
				}
				continue
			}
			if curQctx == nil {
				return fmt.Errorf("client Data packet has no active query")
			}
			deferInputComplete := inputComplete &&
				queryMayStreamClientData(curQctx) &&
				!curQctxSawPayload &&
				!curQctxSawInitialEmpty
			if deferInputComplete {
				curQctxSawInitialEmpty = true
				initialEmptyMarker = true
				inputComplete = false
			} else if !inputComplete {
				curQctxSawPayload = true
				if err := r.hooks.OnClientDataStrict(ctx, curQctx, pkt.Raw); err != nil {
					err = r.markPreInputRefusal(curQctx.Query, err)
					r.writeExceptionToClient(ctx, err)
					r.hooks.OnQueryAbort(ctx, curQctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					return fmt.Errorf("client data strict hook: %w", err)
				}
				if err := r.hooks.OnClientData(ctx, curQctx, pkt.Raw); err != nil {
					logger.Warnw("client data hook failed (fail-open)",
						"raw_len", pkt.RawLen,
						"err", err,
					)
				}
			}
		}

		// At the terminating empty Data block, run the strict end-of-input chain
		// before any commit boundary. An error here is fail-closed: the normal
		// path does not forward the terminator, and the staged-input path never
		// lets a captured payload reach ordinary upstream. On success, both paths
		// continue to the ordinary splice below for the terminator; for staged
		// input this closes the upstream's sample-block negotiation with zero
		// ordinary rows, and the upstream EndOfStream remains the client-visible
		// success.
		if inputComplete && curQctx != nil {
			// Not marked by Relay: this hook may have submitted the statement,
			// so only the ingress can tell an unspent refusal (spec §6.6 (2)).
			if err := r.hooks.OnQueryInputCompleteStrict(ctx, curQctx); err != nil {
				if chproto.KeepsSession(err) && curQctx.SuppressUpstreamExecution &&
					r.rejectActiveQueryTerminal(curQctx.Query.ID, exceptionForPluginError(err)) {
					// The staged payload never reached upstream. Forwarding the
					// terminator below completes its zero-row negotiation; the server
					// loop then swaps that terminal for our local Exception.
					r.hooks.OnQueryAbort(ctx, curQctx)
					curQctxRejected = true
					logger.Infow("query rejected without closing the session",
						"query_id", curQctx.Query.ID, "err", err)
				} else {
					r.writeExceptionToClient(ctx, err)
					r.hooks.OnQueryAbort(ctx, curQctx)
					r.hooks.OnQueryComplete(ctx, r.sess)
					return fmt.Errorf("query input complete strict hook: %w", err)
				}
			}
		}

		if pkt.Type == uint64(chproto.ClientDataCode) && curQctx != nil && curQctx.SuppressUpstreamExecution {
			if inputComplete || initialEmptyMarker {
				logger.Debugw("staged client data control packet forwarded to upstream",
					"query_id", curQctx.Query.ID,
					"initial_marker", initialEmptyMarker,
					"raw_len", pkt.RawLen,
				)
			} else {
				logger.Debugw("staged client data payload suppressed",
					"query_id", curQctx.Query.ID,
					"raw_len", pkt.RawLen,
				)
				continue
			}
		}

		// ClickHouse serializes QUERY_WAS_CANCELLED_BY_CLIENT as EndOfStream,
		// not Exception. Mark the active query before forwarding Cancel so that
		// terminal packet performs cleanup without being mistaken for success.
		if pkt.Type == uint64(chproto.ClientCancelCode) {
			if queryID, active := r.cancelActiveQuery(); active {
				logger.Debugw("active query marked canceled",
					"query_id", queryID,
				)
			}
		}

		// Splice any non-decoded / decode-failed packet.
		logger.Debugw("client packet spliced to upstream",
			"type", pkt.Type,
			"name", clientPacketName(pkt.Type),
			"raw_len", pkt.RawLen,
		)
		if err := r.spliceClientPacket(up, pkt, inputComplete); err != nil {
			return fmt.Errorf("splice client→upstream type=%d: %w", pkt.Type, err)
		}
		if inputComplete {
			if !curQctxRejected {
				r.hooks.OnQueryInputComplete(ctx, curQctx)
			}
			curQctx = nil
			curQctxRejected = false
			curQctxSawInitialEmpty = false
			curQctxSawPayload = false
		}
	}
}

// runDeferredInsert drives the deferred-INSERT protocol (spec 2026-08-18
// signed envelope v2 §5.2) for one query whose OnQuery chain set
// qctx.DeferredInsert:
//
//  1. write the plan's 0-row sample block to the client (the Query is NOT
//     forwarded yet);
//  2. read client packets: a first empty Data before any payload is always the
//     end-of-external-tables marker; non-empty Data may instead arrive first
//     when the marker was omitted. Non-empty Data runs
//     OnClientDataStrict/OnClientData and is buffered under MaxPayloadBytes;
//     the next empty Data is the terminator and runs
//     OnQueryInputCompleteStrict. This state rule is deterministic: packet
//     timing never changes how a valid producer is parsed. A markerless
//     zero-row stream is inherently ambiguous and therefore remains pending
//     until the client sends a terminator, Cancel, or closes.
//  3. forward Query plus exactly one external-tables marker (synthesized from
//     the terminator when the client omitted it), wait for upstreamToClient to
//     consume the upstream's own sample block (or forward its Exception),
//     then forward every buffered Data packet and the terminator via
//     WriteRawPacket, and fire OnQueryInputComplete. The ordinary
//     upstreamToClient loop delivers the terminal EndOfStream/Exception.
//
// A nil return means the session stays usable (success, upstream Exception,
// or client Cancel); a non-nil return closes the session (fail-closed on
// strict-hook errors, limits, protocol violations, transport errors). The
// buffer is a local variable and is released on every path.
func (r *Relay) runDeferredInsert(ctx context.Context, qctx *plugin.QueryContext, compression proto.Compression) error {
	_, logger := log.FromContext(ctx)
	client := r.sess.Client()
	plan := qctx.DeferredInsert
	q := qctx.Query
	if plan.MaxPayloadBytes == 0 {
		err := fmt.Errorf("query %q: deferred INSERT plan requires MaxPayloadBytes > 0", q.ID)
		r.abortUnsentQuery(ctx, qctx)
		r.writeExceptionToClient(ctx, err)
		return err
	}
	// Refusals on this agent-side lane are not marked unspent: the marker is a
	// server-to-agent signal, and the agent releases its own failures directly.
	// Both closures run only before forwardSignedInsert starts WriteQuery, so
	// they carry Relay's UpstreamQueryUnsent proof (spec 2026-10-09 §6.5).
	rejectClose := func(err error) error {
		r.abortUnsentQuery(ctx, qctx)
		r.writeExceptionToClient(ctx, err)
		return err
	}
	// The complete terminator has already been consumed and nothing has been
	// written upstream, so a retryable admission rejection can end only this
	// query while leaving both packet streams on a clean boundary.
	rejectResume := func(err error) error {
		r.abortUnsentQuery(ctx, qctx)
		r.writeExceptionToClient(ctx, err)
		return fmt.Errorf("%w: %w", errQueryRejectedResume, err)
	}
	if err := client.WriteSampleBlock(plan.SampleColumns); err != nil {
		r.abortUnsentQuery(ctx, qctx)
		return fmt.Errorf("write deferred sample block: %w", err)
	}

	var (
		buffered        [][]byte
		bufferedBytes   uint64
		initialEmptyRaw []byte
		terminatorRaw   []byte
		sawPayload      bool
	)
	for terminatorRaw == nil {
		remaining := plan.MaxPayloadBytes - bufferedBytes
		if limit, enforce := r.hooks.ClientDataReadLimit(qctx); enforce && limit < remaining {
			remaining = limit
		}
		// Empty Data control packets (external-tables marker + terminator) do
		// not belong to the signed payload. Permit one small, bounded parsing
		// allowance so they remain classifiable even when payload bytes have
		// reached the exact limit; a non-empty packet is still rejected below
		// whenever its full on-wire size exceeds remaining.
		const controlPacketAllowance uint64 = 4 << 10
		readLimit := remaining
		if ^uint64(0)-readLimit < controlPacketAllowance {
			readLimit = ^uint64(0)
		} else {
			readLimit += controlPacketAllowance
		}
		pkt, decErr := client.ReadPacketWithDataLimit(readLimit, uint64(chproto.ClientQueryCode))
		if errors.Is(decErr, chproto.ErrPacketTooLarge) {
			return rejectClose(fmt.Errorf("deferred INSERT %q payload exceeds limit of %d bytes: %w", q.ID, plan.MaxPayloadBytes, decErr))
		}
		if pkt == nil || (decErr != nil && !errors.Is(decErr, chproto.ErrDecode)) {
			r.abortUnsentQuery(ctx, qctx)
			if decErr == nil {
				decErr = io.EOF
			}
			return decErr
		}
		if r.obs != nil {
			r.obs.ClientPacket(clientPacketName(pkt.Type))
			if pkt.RawLen > 0 {
				r.obs.BytesTransferred("client_to_upstream", float64(pkt.RawLen))
			}
		}
		switch pkt.Type {
		case uint64(chproto.ClientDataCode):
			info, err := chproto.InspectClientDataPacket(pkt.Raw, compression)
			if err != nil {
				r.abortUnsentQuery(ctx, qctx)
				return fmt.Errorf("classify deferred client data packet: %w", err)
			}
			if info.BlockName != "" {
				// A named block is external-temporary-table data (or that
				// table's own zero-row terminator). Folding it into
				// payload_hash would sign bytes the ingress never stores, and
				// consuming its terminator would strand the real payload, so
				// the signed lane refuses it outright.
				return rejectClose(fmt.Errorf(
					"deferred INSERT %q received external table block %q; external tables are not supported on the storage-integrity signed lane",
					q.ID, info.BlockName))
			}
			switch {
			case info.Empty && !sawPayload && initialEmptyRaw == nil:
				// Protocol state, never a timeout, identifies the first empty
				// packet as the external-tables marker. A standard zero-row
				// producer sends a second empty packet as its terminator.
				initialEmptyRaw = append([]byte(nil), pkt.Raw...)
			case info.Empty:
				terminatorRaw = append([]byte(nil), pkt.Raw...)
			default:
				// The client-side marker is optional. When absent, terminatorRaw is
				// later replayed once before the sample and once after payload.
				sawPayload = true
				if uint64(len(pkt.Raw)) > remaining {
					return rejectClose(fmt.Errorf("deferred INSERT %q payload exceeds limit (remaining %d bytes): %w", q.ID, remaining, chproto.ErrPacketTooLarge))
				}
				if err := r.hooks.OnClientDataStrict(ctx, qctx, pkt.Raw); err != nil {
					return rejectClose(fmt.Errorf("client data strict hook: %w", err))
				}
				if err := r.hooks.OnClientData(ctx, qctx, pkt.Raw); err != nil {
					logger.Warnw("client data hook failed (fail-open)", "raw_len", pkt.RawLen, "err", err)
				}
				bufferedBytes += uint64(len(pkt.Raw))
				if bufferedBytes > plan.MaxPayloadBytes {
					return rejectClose(fmt.Errorf("deferred INSERT %q payload exceeds limit of %d bytes", q.ID, plan.MaxPayloadBytes))
				}
				buffered = append(buffered, append([]byte(nil), pkt.Raw...))
			}
		case uint64(chproto.ClientCancelCode):
			// Nothing reached upstream. ClickHouse answers a cancelled query
			// with EndOfStream; do the same locally and drop the buffer.
			r.abortUnsentQuery(ctx, qctx)
			if err := client.WriteRawPacket([]byte{byte(chproto.ServerEndOfStreamCode)}); err != nil {
				return fmt.Errorf("write end-of-stream after deferred cancel: %w", err)
			}
			logger.Debugw("deferred INSERT cancelled by client before forwarding", "query_id", q.ID)
			return nil
		default:
			return rejectClose(fmt.Errorf("client sent packet type %d (%s) while deferred INSERT %q was collecting its payload", pkt.Type, clientPacketName(pkt.Type), q.ID))
		}
	}
	markerRaw := initialEmptyRaw
	if markerRaw == nil {
		markerRaw = terminatorRaw
	}
	return r.forwardSignedInsert(ctx, qctx, signedInsertForward{
		lane: "deferred INSERT", compression: compression, markerRaw: markerRaw, terminatorRaw: terminatorRaw,
		payload: buffered, payloadBytes: bufferedBytes, rejectClose: rejectClose, rejectResume: rejectResume,
	})
}

// abortUnsentQuery terminates a signed-INSERT-lane query that never reached
// the upstream writer: it records UpstreamQueryUnsent before firing the abort
// and completion hooks, so an abort hook may treat the termination as proof
// that no byte of the Query left Housegate (spec 2026-10-09 §6.5: sistatement
// releases the client_seq it reserved in the strict input-complete hook).
// Only call sites that run before forwardSignedInsert starts WriteQuery may
// use it; once a write began, a failure is ambiguous and must take the
// ordinary abort path, which leaves the flag unset.
func (r *Relay) abortUnsentQuery(ctx context.Context, qctx *plugin.QueryContext) {
	if id := r.signedQueryWriteID.Load(); id != nil && qctx.Query != nil && *id == qctx.Query.ID {
		// A caller broke the pre-send-only contract. Vouching here could let a
		// plugin recycle a client_seq the upstream may already hold, so fall
		// back to the ordinary abort, which leaves the reservation burned.
		_, logger := log.FromContext(ctx)
		logger.Errorw("relay: pre-send abort requested after the upstream Query write began; not marking the query unsent",
			"query_id", qctx.Query.ID)
		r.hooks.OnQueryAbort(ctx, qctx)
		r.hooks.OnQueryComplete(ctx, r.sess)
		return
	}
	qctx.UpstreamQueryUnsent = true
	r.hooks.OnQueryAbort(ctx, qctx)
	r.hooks.OnQueryComplete(ctx, r.sess)
}

// markSignedQueryWriteBegun records that the upstream WriteQuery of queryID is
// about to start. It must run before the first byte is handed to the upstream
// codec; from then on abortUnsentQuery falls back to the ordinary abort for
// that query. The returned done clears the record (only if it is still this
// one) once the query is terminal, so nothing outlives the lifecycle.
func (r *Relay) markSignedQueryWriteBegun(queryID string) (done func()) {
	id := &queryID
	r.signedQueryWriteID.Store(id)
	return func() { r.signedQueryWriteID.CompareAndSwap(id, nil) }
}

// queryMayStreamClientData reports whether the client of an INSERT sends its
// rows as Data blocks after the query: the first empty block that follows the
// Query then only ends the external tables, and the input ends at the second.
// It does when the server reads the text as an INSERT whose rows are not in
// it:
//
//	INSERT INTO [TABLE] name[.name] | [TABLE] FUNCTION f(...)
//	    [(columns)] [FROM INFILE 'file' [COMPRESSION 'method']]
//	    [SETTINGS name = value, ...]
//	    VALUES | FORMAT name
//
// with no rows after VALUES or after the format name. Any other text streams
// nothing: an INSERT with a SELECT, one whose rows are in the text, and one
// the server does not take, which it answers with an error after the first
// block. A client older than 26.3 cuts the text at its rows, so its
// INSERT ... VALUES arrives as "INSERT INTO t VALUES" followed by the rows as
// blocks; a newer one sends the rows in the text and no block.
//
// The text is read with the server's lexical rules (sqlsurface.Cursor), and a
// text they do not cover, such as one with an unclosed comment or string or
// with a non-ASCII byte between two tokens, streams nothing.
func queryMayStreamClientData(qctx *plugin.QueryContext) bool {
	if qctx == nil || qctx.Query == nil {
		return false
	}
	p := insertText{cur: sqlsurface.Cursor{
		SQL:  qctx.Query.Body,
		Opts: sqlsurface.Options{AllowStringEscapes: true, DecodeIdentifierEscapes: true},
	}}
	if !p.word("INSERT") || !p.word("INTO") {
		return false
	}
	// The name of the table is no keyword, whatever it is called, and has
	// one part or two.
	p.word("TABLE")
	if p.word("FUNCTION") {
		if !p.name() || !p.group('(', ')') {
			return false
		}
	} else if !p.name() || p.punct('.') && !p.name() {
		return false
	}
	if p.punct('(') && !p.columns() {
		return false
	}
	// The client reads the file of FROM INFILE and sends its rows as blocks;
	// the format may be left to the file's name.
	infile := false
	if p.word("FROM") {
		if !p.word("INFILE") || !p.str() || p.word("COMPRESSION") && !p.str() {
			return false
		}
		infile = true
	}
	if p.word("SETTINGS") {
		for {
			if !p.name() || !p.punct('=') || !p.settingValue() {
				return false
			}
			if !p.punct(',') {
				break
			}
		}
	}
	switch {
	case p.word("FORMAT"):
		if !p.name() {
			return false
		}
		if infile {
			return p.nothingFollows()
		}
		// The rows of a format begin right after its name: the server skips
		// blanks, one carriage return and one line feed, and reads the rest
		// as rows, a comment or a semicolon included.
		rest := strings.TrimLeft(p.cur.SQL[p.cur.Pos:], " \t\f")
		rest = strings.TrimPrefix(rest, "\r")
		return rest == "" || rest == "\n"
	case p.word("VALUES"):
		// A client that streams its rows cuts the text where they begin, so
		// blanks and comments before them are still there, and are nothing.
		return !infile && p.nothingFollows()
	default:
		return infile && p.nothingFollows()
	}
}

// insertText reads the tokens of an INSERT, one ahead. Every method that
// takes a token reports false, and takes nothing, when the next token is not
// the one it asks for, when there is none, and when the text cannot be lexed.
type insertText struct {
	cur    sqlsurface.Cursor
	tok    sqlsurface.Token
	loaded bool // tok is the next token; it began at or after start
	start  int
	failed bool
}

func (p *insertText) peek() (sqlsurface.Token, bool) {
	if !p.loaded && !p.failed {
		p.start = p.cur.Pos
		tok, ok, err := p.cur.Next()
		if err != nil || !ok {
			p.failed = true
		}
		p.tok, p.loaded = tok, ok && err == nil
	}
	return p.tok, p.loaded
}

func (p *insertText) take() { p.loaded = false }

// word takes the unquoted keyword w.
func (p *insertText) word(w string) bool {
	tok, ok := p.peek()
	if !ok || tok.Kind != sqlsurface.TokenWord || !strings.EqualFold(tok.Text, w) {
		return false
	}
	p.take()
	return true
}

func (p *insertText) isPunct(b byte) bool {
	tok, ok := p.peek()
	return ok && tok.Kind == sqlsurface.TokenPunct && tok.Text[0] == b
}

func (p *insertText) punct(b byte) bool {
	if !p.isPunct(b) {
		return false
	}
	p.take()
	return true
}

// name takes an identifier: a word that does not begin with a digit, or a
// quoted name that is not empty.
func (p *insertText) name() bool {
	tok, ok := p.peek()
	switch {
	case !ok || tok.Text == "":
		return false
	case tok.Kind == sqlsurface.TokenWord && sqlsurface.IsIdentifierStartByte(tok.Text[0]):
	case tok.Kind == sqlsurface.TokenQuoted:
	default:
		return false
	}
	p.take()
	return true
}

// str takes a string literal.
func (p *insertText) str() bool {
	tok, ok := p.peek()
	if !ok || tok.Kind != sqlsurface.TokenString {
		return false
	}
	p.take()
	return true
}

// group takes a bracketed run of tokens, with the brackets inside it paired.
func (p *insertText) group(open, closing byte) bool {
	if !p.punct(open) {
		return false
	}
	for depth := 1; depth > 0; p.take() {
		switch {
		case p.isPunct(open):
			depth++
		case p.isPunct(closing):
			depth--
		default:
			if _, ok := p.peek(); !ok {
				return false
			}
		}
	}
	return true
}

// columns takes the rest of a column list whose opening parenthesis has been
// taken: columns separated by commas, the last of which a comma may follow.
// A subquery in parentheses is no column list.
func (p *insertText) columns() bool {
	for {
		if !p.column() {
			return false
		}
		if p.punct(')') {
			return true
		}
		if !p.punct(',') {
			return false
		}
		if p.punct(')') {
			return true
		}
	}
}

// column takes a name of one part or more, or one of the matchers "*",
// "name.*" and "COLUMNS(...)" with what modifies it (EXCEPT, APPLY, REPLACE),
// which runs to the next comma or to the end of the list.
func (p *insertText) column() bool {
	matcher := p.punct('*')
	if !matcher {
		tok, _ := p.peek()
		if !p.name() {
			return false
		}
		matcher = tok.Kind == sqlsurface.TokenWord && strings.EqualFold(tok.Text, "COLUMNS") && p.group('(', ')')
		for !matcher && p.punct('.') {
			if matcher = p.punct('*'); !matcher && !p.name() {
				return false
			}
		}
	}
	for matcher && !p.isPunct(',') && !p.isPunct(')') {
		if p.isPunct('(') {
			if !p.group('(', ')') {
				return false
			}
			continue
		}
		if _, ok := p.peek(); !ok {
			return false
		}
		p.take()
	}
	return true
}

// settingValue takes the value of a setting as the server reads one in an
// INSERT: DEFAULT, true or false, a string, a map in braces, or a number
// with one sign before it or none.
func (p *insertText) settingValue() bool {
	if p.word("DEFAULT") || p.word("TRUE") || p.word("FALSE") || p.str() || p.group('{', '}') {
		return true
	}
	if !p.punct('-') {
		p.punct('+')
	}
	// A number is one token to the server and several to the cursor, whose
	// words stop at a dot and at the sign of an exponent, so it is read
	// from the text: from where the next token begins, and up to a byte
	// that cannot continue it.
	if p.failed {
		return false
	}
	if p.loaded {
		p.cur.Pos, p.loaded = p.start, false
	}
	if p.cur.SkipIgnored() != nil {
		return false
	}
	end := p.cur.Pos + len(settingNumber.FindString(p.cur.SQL[p.cur.Pos:]))
	if end == p.cur.Pos || end < len(p.cur.SQL) && sqlsurface.IsIdentifierByte(p.cur.SQL[end]) {
		return false
	}
	p.cur.Pos = end
	return true
}

// settingNumber matches a number as the server's lexer takes one: hexadecimal
// after "0x" with an optional fraction and "p" exponent, binary after "0b",
// or decimal, where single underscores may part the digits before the point,
// with an optional fraction and "e" exponent.
var settingNumber = regexp.MustCompile(`^(?:0[xX][0-9a-fA-F]+(?:\.[0-9a-fA-F]*)?(?:[pP][+-]?[0-9]+)?|0b[01]+|(?:[0-9]+(?:_[0-9]+)*\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?)`)

// nothingFollows reports whether the rest of the text, from the end of the
// last token taken, holds only what ends a statement: whitespace, closed
// comments, and semicolons. Anything else is something, an open comment and
// a byte the lexer does not skip included. It reads none of a token.
func (p *insertText) nothingFollows() bool {
	rest := p.cur
	if p.loaded || p.failed {
		rest.Pos = p.start
	}
	for {
		if err := rest.SkipIgnored(); err != nil {
			return false
		}
		if rest.Pos >= len(rest.SQL) {
			return true
		}
		if rest.SQL[rest.Pos] != ';' {
			return false
		}
		rest.Pos++
	}
}

// upstreamToClient frames every server packet before relaying it. Query
// lifecycle hooks are therefore driven by decoded packet types, not TCP read
// boundaries: a payload byte equal to EndOfStream cannot be mistaken for
// success, and coalesced Progress+EndOfStream packets remain two events.
func (r *Relay) upstreamToClient(ctx context.Context) error {
	client := r.sess.Client()
	// A deferred INSERT may be waiting for this loop to consume the upstream
	// sample block; never leave it parked when this loop exits.
	defer func() {
		// Settle the sample first so runDeferredInsert can relinquish writer
		// ownership before the terminal fallback waits for done.
		r.settleDeferredSample(deferredSampleResult{err: errors.New("upstream relay loop exited")})
		r.unblockDeferredInputOnServerExit(ctx)
	}()
	for {
		up := r.sess.Upstream()
		if up == nil {
			return chsession.ErrNoUpstream
		}

		pkt, err := up.ReadPacket(uint64(chproto.ServerExceptionCode))
		if r.failover != nil {
			var moved bool
			if moved, pkt, err = r.failoverRead(ctx, up, pkt, err); moved {
				continue
			}
		}
		if err != nil {
			if errors.Is(err, chproto.ErrUnsupportedResultType) && pkt != nil {
				err = r.relayOpaqueResult(ctx, up, pkt)
			}
			// A non-EOF read error on the current upstream codec may have been
			// caused by a planned rebind: RebindToPeer closes the old upstream
			// codec (asynchronously) while clientToUpstream's OnQuery is
			// pivoting the session to a peer. If the session now holds a
			// different upstream codec, the close was intentional — continue
			// reading from the new upstream instead of tearing down the
			// session.
			if newUp := r.sess.Upstream(); newUp != nil && newUp != up {
				_, logger := log.FromContext(ctx)
				logger.Debugw("upstreamToClient: upstream replaced mid-read (USE rebind), continuing with new upstream",
					"old_up_addr", upstreamAddr(up),
					"new_up_addr", upstreamAddr(newUp),
				)
				continue
			}
			if g := r.currentDeferredInput(); g != nil {
				if !g.claimUpstreamLifecycle() {
					return fmt.Errorf("upstream read failed after deferred writer owned lifecycle: %w", err)
				}
				// Wake a writer that is still negotiating the sample before
				// waiting for it. Fatal ordering is always abort -> writer stopped
				// -> one complete; never complete -> abort.
				r.settleDeferredSample(deferredSampleResult{err: err})
				if stopErr := r.stopDeferredInput(ctx, up, g); stopErr != nil {
					return stopErr
				}
				r.sess.State().ClearActiveRewrite()
				r.takeActiveQuery()
				g.complete(ctx, r.hooks, r.sess)
				r.deliverDeferredInput(g)
				if errors.Is(err, io.EOF) {
					return io.EOF
				}
				return fmt.Errorf("upstream read packet: %w", err)
			}
			if _, active := r.takeActiveQuery(); active {
				r.sess.State().ClearActiveRewrite()
				r.hooks.OnQueryComplete(ctx, r.sess)
			}
			if errors.Is(err, io.EOF) {
				return io.EOF
			}
			return fmt.Errorf("upstream read packet: %w", err)
		}

		// The packet decode boundary is the lifecycle arbitration boundary. Once
		// EOS/Exception has been identified, claim upstream ownership before any
		// logging, metrics observer, hook, or writer wait can block. Conversely,
		// a writer abort that won before decode makes this terminal a loser that
		// must never be forwarded or treated as reusable success.
		waitingDeferredSample := r.deferredSampleArmed()
		inputGateAtPacket := r.currentDeferredInput()
		deferredTerminatorAtDecode := inputGateAtPacket != nil && inputGateAtPacket.terminatorWritten()
		isEndOfStream := pkt.Type == uint64(chproto.ServerEndOfStreamCode)
		isException := pkt.Type == uint64(chproto.ServerExceptionCode)
		var deferredCanceledAtDecode bool
		if inputGateAtPacket != nil && (isEndOfStream || isException) {
			var cancelErr error
			deferredCanceledAtDecode, cancelErr = inputGateAtPacket.terminalCancel(ctx)
			if !inputGateAtPacket.claimUpstreamLifecycle() {
				return fmt.Errorf("deferred writer owned lifecycle before upstream %s decode", serverPacketName(pkt.Type))
			}
			if cancelErr != nil {
				r.settleDeferredSample(deferredSampleResult{err: cancelErr})
				if err := r.stopDeferredInput(ctx, up, inputGateAtPacket); err != nil {
					return err
				}
				r.sess.State().ClearActiveRewrite()
				r.takeActiveQuery()
				inputGateAtPacket.complete(ctx, r.hooks, r.sess)
				r.deliverDeferredInput(inputGateAtPacket)
				return fmt.Errorf("signed INSERT cancel write failed: %w", cancelErr)
			}
			if isException || isEndOfStream && (deferredCanceledAtDecode || !waitingDeferredSample && deferredTerminatorAtDecode) {
				inputGateAtPacket.publishUpstreamTerminal()
			}
		}

		packetName := serverPacketName(pkt.Type)
		_, logger := log.FromContext(ctx)
		logger.Debugw("upstream packet relayed to client",
			"bytes", pkt.RawLen,
			"type", packetName,
		)
		if r.obs != nil {
			r.obs.BytesTransferred("upstream_to_client", float64(pkt.RawLen))
			r.obs.ServerPacket(packetName)
		}

		if waitingDeferredSample {
			switch pkt.Type {
			case uint64(chproto.ServerDataCode):
				// Consume the upstream sample for either signed INSERT lane. The
				// deferred client already saw a local sample; synthesized clients
				// have no data phase. Keep captured bytes for schema validation.
				r.settleDeferredSample(deferredSampleResult{sampleRaw: append([]byte(nil), pkt.Raw...)})
				logger.Debugw("deferred INSERT upstream sample block consumed")
				continue
			case uint64(chproto.ServerTableColumnsCode):
				// ClickHouse sends TableColumns ahead of the sample when
				// input_format_defaults_for_omitted_fields is on; the client
				// would treat it as an unexpected packet after its data phase.
				continue
			case uint64(chproto.ServerEndOfStreamCode):
				if deferredCanceledAtDecode {
					r.settleDeferredSample(deferredSampleResult{})
					break
				}
				err := fmt.Errorf("%w: upstream ended a deferred INSERT before its sample block", chproto.ErrMalformed)
				r.settleDeferredSample(deferredSampleResult{err: err})
				if inputGateAtPacket != nil {
					if stopErr := r.stopDeferredInput(ctx, up, inputGateAtPacket); stopErr != nil {
						return stopErr
					}
					r.sess.State().ClearActiveRewrite()
					r.takeActiveQuery()
					inputGateAtPacket.complete(ctx, r.hooks, r.sess)
					r.deliverDeferredInput(inputGateAtPacket)
				} else if _, active := r.takeActiveQuery(); active {
					r.hooks.OnQueryComplete(ctx, r.sess)
				}
				return err
			case uint64(chproto.ServerExceptionCode):
				if exc, ok := pkt.Decoded.(*chproto.Exception); ok {
					r.settleDeferredSample(deferredSampleResult{exception: exc})
				} else {
					r.settleDeferredSample(deferredSampleResult{err: fmt.Errorf("upstream exception packet decoded as %T", pkt.Decoded)})
				}
				// Fall through: the Exception is forwarded to the client and the
				// terminal hooks run exactly as for any other query.
			}
		}

		deferredTerminal := inputGateAtPacket
		deferredTerminalFatal := false
		if isException && deferredTerminal != nil {
			if deferredCanceledAtDecode {
				// A successfully forwarded Cancel owns no abort hook. Its genuine
				// framed terminal completes the canceled query, as on the ordinary lane.
				select {
				case <-deferredTerminal.done:
				case <-ctx.Done():
					return ctx.Err()
				}
			} else if waitingDeferredSample && deferredTerminal.markerWritten() {
				// A sample-step rejection is recoverable: no payload write began.
				// The complete marker write proves no client→upstream write is
				// still blocked behind the Exception. Abort before completion,
				// wake runDeferredInsert through the sample gate above, then wait
				// for its writer ownership to end.
				deferredTerminal.abort(ctx, r.hooks)
				select {
				case <-deferredTerminal.done:
				case <-ctx.Done():
					deferredTerminal.stopWriter()
					closeCodec(up)
					deferredTerminal.abort(ctx, r.hooks)
					return ctx.Err()
				}
			} else if r.keepsSessionOnException(pkt.Decoded) {
				// The host's hook vouches that the upstream raised this Exception
				// only after it consumed the complete staged input and returned its
				// own upstream connection to a framed terminal boundary. Wait for our
				// writer-side input hook, then abort this query without poisoning the
				// agent session. Every other payload exception remains fatal below.
				select {
				case <-deferredTerminal.done:
				case <-ctx.Done():
					deferredTerminal.stopWriter()
					closeCodec(up)
					deferredTerminal.abort(ctx, r.hooks)
					return ctx.Err()
				}
				deferredTerminal.abort(ctx, r.hooks)
			} else {
				// An Exception before the marker write completes can deadlock a
				// backpressured writer just like a post-sample Exception. Neither
				// case proves that ClickHouse consumed a complete input stream, so
				// stop/close the writer and fail the session.
				if err := r.stopDeferredInput(ctx, up, deferredTerminal); err != nil {
					return err
				}
				deferredTerminalFatal = true
			}
		}
		if isEndOfStream && deferredTerminal != nil {
			if !deferredTerminatorAtDecode && !deferredCanceledAtDecode {
				// The decode-time snapshot is authoritative. A write that happens
				// to finish later cannot turn an already-observed premature EOS
				// into success.
				err := fmt.Errorf("%w: upstream ended deferred INSERT before the terminator was written", chproto.ErrMalformed)
				if stopErr := r.stopDeferredInput(ctx, up, deferredTerminal); stopErr != nil {
					return stopErr
				}
				r.sess.State().ClearActiveRewrite()
				r.takeActiveQuery()
				deferredTerminal.complete(ctx, r.hooks, r.sess)
				r.deliverDeferredInput(deferredTerminal)
				return err
			}
			// The decode-time terminal decision owns the query before waiting for
			// the writer's input-complete hook. Client EOF/Cancel in that window
			// must not install a contradictory abort outcome.
			// A fast upstream can send EOS immediately after the local
			// terminator write. Wait for input-complete before success/completion.
			select {
			case <-deferredTerminal.done:
			case <-ctx.Done():
				deferredTerminal.stopWriter()
				closeCodec(up)
				deferredTerminal.abort(ctx, r.hooks)
				return ctx.Err()
			}
		}
		var rewrittenException *chproto.Exception
		if isException {
			exc, ok := pkt.Decoded.(*chproto.Exception)
			if !ok {
				// Keep this defensive branch resource-safe even though Codec
				// currently guarantees decoded Exception packets have this type.
				r.sess.State().ClearActiveRewrite()
				if deferredTerminal != nil {
					deferredTerminal.abort(ctx, r.hooks)
					r.takeActiveQuery()
					deferredTerminal.complete(ctx, r.hooks, r.sess)
					deferredTerminal.finishTerminalExposure(false)
					r.deliverDeferredInput(deferredTerminal)
				} else if _, active := r.takeActiveQuery(); active {
					r.hooks.OnQueryComplete(ctx, r.sess)
				}
				return fmt.Errorf("upstream exception packet decoded as %T", pkt.Decoded)
			}
			rewrittenException = exc
		}
		if rewrittenException != nil {
			if err := r.hooks.OnException(ctx, r.sess, rewrittenException); err != nil {
				logger.Warne(err, "OnException hook returned error")
			}
		}

		if isEndOfStream || isException {
			r.sess.State().ClearActiveRewrite()
			queryID, canceled, active, rejection := r.takeActiveQueryTerminal()
			if active && isEndOfStream && !canceled && rejection == nil {
				r.hooks.OnQuerySuccess(ctx, r.sess, queryID)
			}
			if deferredTerminal != nil {
				deferredTerminal.complete(ctx, r.hooks, r.sess)
			} else if active {
				r.hooks.OnQueryComplete(ctx, r.sess)
			}
			if active {
				r.endTerminalHooks()
			}
			if rejection != nil {
				if rewrittenException != nil {
					logger.Debugw("upstream exception superseded by a local rejection",
						"query_id", queryID, "upstream_code", rewrittenException.Code)
				}
				rewrittenException = rejection
			}
		}

		// Terminal hooks run before terminal bytes are exposed to the client.
		// A client may submit its next query immediately after reading them.
		if rewrittenException != nil {
			if err := client.WriteException(rewrittenException); err != nil {
				if deferredTerminal != nil {
					deferredTerminal.finishTerminalExposure(false)
					r.deliverDeferredInput(deferredTerminal)
				}
				return fmt.Errorf("write rewritten exception to client: %w", err)
			}
			if deferredTerminal != nil {
				deferredTerminal.finishTerminalExposure(true)
				r.deliverDeferredInput(deferredTerminal)
				if deferredTerminalFatal {
					return fmt.Errorf("deferred INSERT upstream terminated after sample: code=%d %s", rewrittenException.Code, rewrittenException.Message)
				}
			}
			continue
		}
		if err := client.WriteRawPacket(pkt.Raw); err != nil {
			if deferredTerminal != nil {
				if isEndOfStream {
					deferredTerminal.finishTerminalExposure(false)
				}
				if !isEndOfStream && !isException {
					// A post-sample Progress/Profile/Data packet is part of the
					// active deferred query. If it cannot be exposed to the client,
					// the connection is no longer recoverable: stop the upstream,
					// abort, and complete exactly once before releasing the gate.
					if !deferredTerminal.claimUpstreamLifecycle() {
						return fmt.Errorf("splice upstream packet after deferred writer owned lifecycle: %w", err)
					}
					if waitingDeferredSample {
						r.settleDeferredSample(deferredSampleResult{err: fmt.Errorf("forward pre-sample server packet to client: %w", err)})
					}
					if stopErr := r.stopDeferredInput(ctx, up, deferredTerminal); stopErr != nil {
						return stopErr
					}
					r.sess.State().ClearActiveRewrite()
					r.takeActiveQuery()
					deferredTerminal.complete(ctx, r.hooks, r.sess)
				}
				r.deliverDeferredInput(deferredTerminal)
			}
			return fmt.Errorf("splice upstream packet to client: %w", err)
		}
		if isEndOfStream && deferredTerminal != nil {
			deferredTerminal.finishTerminalExposure(true)
			r.deliverDeferredInput(deferredTerminal)
		}
	}
}

func (r *Relay) relayOpaqueResult(ctx context.Context, up *chproto.Codec, first *chproto.Packet) error {
	queryID, active := r.currentActiveQuery()
	if !active {
		return fmt.Errorf("opaque result without an active query")
	}
	if r.sess.State().Snapshot().CommitGateEvent != nil {
		// Do not wrap ErrUnsupportedResultType here: the caller uses that
		// sentinel to enter this fallback, so exposing it again makes a future
		// refactor vulnerable to recursively re-entering opaque mode.
		return fmt.Errorf(
			"%w: opaque result for commit-gated query %q (%v)",
			chproto.ErrMalformed,
			queryID,
			chproto.ErrUnsupportedResultType,
		)
	}
	client := r.sess.Client()
	if client.ChunkedSendEnabled() {
		return fmt.Errorf("%w: opaque result cannot enter raw mode on a chunked downstream", chproto.ErrMalformed)
	}
	if err := r.startOpaqueCompletionProbe(ctx, queryID); err != nil {
		return err
	}

	if len(first.Raw) == 0 {
		return fmt.Errorf("opaque result has no captured prefix")
	}
	if err := writeAll(client.Conn(), first.Raw); err != nil {
		return fmt.Errorf("write opaque result prefix: %w", err)
	}
	if r.obs != nil {
		r.obs.BytesTransferred("upstream_to_client", float64(len(first.Raw)))
		r.obs.ServerPacket(serverPacketName(first.Type))
	}

	buf := make([]byte, 128*1024)
	for {
		n, readErr := up.ReadRaw(buf)
		if n > 0 {
			if err := writeAll(client.Conn(), buf[:n]); err != nil {
				return fmt.Errorf("write opaque result stream: %w", err)
			}
			if r.obs != nil {
				r.obs.BytesTransferred("upstream_to_client", float64(n))
			}
		}
		if readErr != nil {
			return readErr
		}
	}
}

func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}

// upstreamAddr returns the remote address of the codec's underlying
// connection ("" if the codec is nil or its conn is not a net.Conn).
// Used by Relay log lines so operators can see which physical CH /
// peer-housegate the session is currently bound to — including after
// a USE-triggered rebind.
func upstreamAddr(up *chproto.Codec) string {
	if up == nil {
		return ""
	}
	if nc, ok := up.Conn().(net.Conn); ok {
		return nc.RemoteAddr().String()
	}
	return ""
}

// clientPacketName resolves a ClientCode value to the label the Relay
// emits for per-type counters via the shared packetNames map.
func clientPacketName(typ uint64) string {
	if name, ok := packetNames[typ]; ok {
		return name
	}
	if typ < 32 {
		return fmt.Sprintf("type_%d", typ)
	}
	return "unknown"
}

// compressionMode returns the label used for the streaming_data_blocks
// counter ("compressed" / "uncompressed").
func compressionMode(c proto.Compression) string {
	if c == proto.CompressionEnabled {
		return "compressed"
	}
	return "uncompressed"
}

// exceptionForPluginError maps a plugin error to the synthetic Exception the
// client sees. ClientError selects an explicit code and message; all other
// plugin rejections keep the generic 403 behavior. A refusal flagged unspent
// gets chproto.SeqUnspentSuffix exactly once — the only place it is rendered;
// an unflagged refusal is rendered without it even when its text ends with it.
func exceptionForPluginError(pluginErr error) *chproto.Exception {
	exception := &chproto.Exception{Code: 403, Name: "DB::Exception", Message: pluginErr.Error()} // 403 = AUTHENTICATION_FAILED; generic plugin-reject
	var clientErr *chproto.ClientError
	if errors.As(pluginErr, &clientErr) {
		exception.Code = proto.Error(clientErr.Code)
		exception.Message = clientErr.Message
	}
	if chproto.IsSeqUnspent(pluginErr) {
		if !chproto.HasSeqUnspentSuffix(exception.Message) {
			exception.Message += chproto.SeqUnspentSuffix
		}
		return exception
	}
	// Only the typed flag may produce the marker: an unflagged message that
	// already ends with it (user-controlled text quoted last) loses it, so a
	// refusal that may follow a submission never tells the agent to recycle.
	for chproto.HasSeqUnspentSuffix(exception.Message) {
		exception.Message = chproto.TrimSeqUnspentSuffix(exception.Message)
	}
	return exception
}

// keepsSessionOnException asks the host's hook whether the session outlives
// the upstream Exception decoded (see Server.KeepsSessionOnException). Without
// a hook, or when decoded holds no Exception, it does not.
func (r *Relay) keepsSessionOnException(decoded any) bool {
	exc, ok := decoded.(*chproto.Exception)
	return ok && exc != nil && r.keepsSessionHook != nil && r.keepsSessionHook(exc)
}

// markPreInputRefusal passes err, the refusal of q, through the host's marking
// hook (see Server.MarkPreInputRefusal); without one it returns err. Callers
// use it only where nothing of the refused query has reached
// OnQueryInputCompleteStrict. The refusals of that hook do not go through it,
// because a plugin may already have submitted the statement there; the plugin
// marks its own. The agent-side signed lanes (runDeferredInsert,
// runSynthesizedInsert) do not use it either: the marker is a server-to-agent
// signal, and the agent releases its own pre-forward failures directly.
func (r *Relay) markPreInputRefusal(q *chproto.Query, err error) error {
	if r.markRefusalHook == nil {
		return err
	}
	return r.markRefusalHook(q, err)
}

// writeExceptionToClient converts a plugin error into a synthetic ClickHouse
// Exception and writes it to the client side.
func (r *Relay) writeExceptionToClient(ctx context.Context, pluginErr error) {
	if err := r.sess.Client().WriteException(exceptionForPluginError(pluginErr)); err != nil {
		_, logger := log.FromContext(ctx)
		logger.Warne(err, "failed to write plugin-error exception")
	}
}
