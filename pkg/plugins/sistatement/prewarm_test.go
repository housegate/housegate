package sistatement

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/replay/payloadexec"
	"github.com/housegate/housegate/pkg/siauth"
	"github.com/housegate/housegate/pkg/sinetwork"
)

// rendezvous releases every caller once want callers have arrived, and fails
// them all after a bound: lookups issued one after another never all arrive.
type rendezvous struct {
	want    int
	mu      sync.Mutex
	arrived int
	all     chan struct{}
}

func newRendezvous(want int) *rendezvous {
	return &rendezvous{want: want, all: make(chan struct{})}
}

// openRendezvous releases every caller at once.
func openRendezvous() *rendezvous {
	r := &rendezvous{want: -1, all: make(chan struct{})}
	close(r.all)
	return r
}

func (r *rendezvous) arrive() error {
	r.mu.Lock()
	r.arrived++
	if r.arrived == r.want {
		close(r.all)
	}
	r.mu.Unlock()
	select {
	case <-r.all:
		return nil
	case <-time.After(2 * time.Second):
		return errors.New("rendezvous: the other lookups never started")
	}
}

type rendezvousStatuses struct {
	r      *rendezvous
	status sinetwork.TableStatus
}

func (s *rendezvousStatuses) StorageIntegrityTableStatus(context.Context, string, string) (sinetwork.TableStatus, error) {
	if err := s.r.arrive(); err != nil {
		return sinetwork.TableStatus{}, err
	}
	return s.status, nil
}

type rendezvousDiscovery struct {
	r      *rendezvous
	info   sinetwork.StorageIntegrityInfo
	writer bool
	err    error
}

func (d *rendezvousDiscovery) StorageIntegrityInfo(context.Context, string) (sinetwork.StorageIntegrityInfo, error) {
	if err := d.r.arrive(); err != nil {
		return sinetwork.StorageIntegrityInfo{}, err
	}
	return d.info, nil
}

func (d *rendezvousDiscovery) StorageIntegrityWriterCheck(context.Context, string, string) (bool, error) {
	if err := d.r.arrive(); err != nil {
		return false, err
	}
	return d.writer, d.err
}

func lookupPlugin(t *testing.T, statuses sinetwork.TableStatuses, d sinetwork.StorageIntegrityDiscovery, metrics Observer, opts ...func(*Options)) *Plugin {
	t.Helper()
	signer, err := auth.NewRelaySigner(testKey)
	if err != nil {
		t.Fatal(err)
	}
	seq, err := OpenSeqCounter(t.TempDir(), signer.Address())
	if err != nil {
		t.Fatal(err)
	}
	o := Options{
		Signer: siauth.NewSigner(signer), Statuses: statuses, Discovery: d, WriterPrecheck: true, Seq: seq,
		MaxPayloadBytes: 1 << 20, Observer: metrics,
	}
	for _, opt := range opts {
		opt(&o)
	}
	p, err := New(o)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func activeTestStatus(t *testing.T) sinetwork.TableStatus {
	return activeStatus(t, testSchema(), payloadexec.TableSchemaHash(testNetworkID, testSchema()))
}

// The table status, the SI info and the writer pre-check of one INSERT are
// independent round trips to the hosting indexer; they run at the same time.
func TestPlugin_InsertLookupsRunConcurrently(t *testing.T) {
	r := newRendezvous(3)
	p := lookupPlugin(t, &rendezvousStatuses{r: r, status: activeTestStatus(t)},
		&rendezvousDiscovery{r: r, info: goodInfo(), writer: true}, &discoveryMetrics{})
	start := time.Now()
	q := insertQctx(newSession(1, ""), lateSQL)
	if err := p.OnQuery(context.Background(), q); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}
	if q.DeferredInsert == nil {
		t.Fatal("the Active INSERT was not claimed")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("lookups took %v; they ran one after another", elapsed)
	}
}

// A writer pre-check answered for a target that turns out not Active is
// discarded: no refusal and no discovery failure counted.
func TestPlugin_SpeculativeWriterAnswerIsIgnoredForAnInactiveTarget(t *testing.T) {
	for _, tc := range []struct {
		name   string
		writer bool
		err    error
	}{
		{"no", false, nil},
		{"failure", false, errors.New("method not found")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := openRendezvous()
			metrics := &discoveryMetrics{}
			p := lookupPlugin(t, &scriptedStatuses{status: sinetwork.TableStatus{Status: sinetwork.TableStatusOrdinary}},
				&rendezvousDiscovery{r: r, info: goodInfo(), writer: tc.writer, err: tc.err}, metrics)
			q := insertQctx(newSession(1, ""), lateSQL)
			if err := p.OnQuery(context.Background(), q); err != nil {
				t.Fatalf("an Ordinary target must pass through: %v", err)
			}
			if q.DeferredInsert != nil {
				t.Fatal("an Ordinary target was claimed")
			}
			metrics.mu.Lock()
			defer metrics.mu.Unlock()
			if metrics.failed["precheck"] != 0 {
				t.Fatalf("a discarded pre-check counted as a discovery failure: %v", metrics.failed)
			}
		})
	}
}

// A "no" still refuses an Active target after the lookups ran together.
func TestPlugin_ConcurrentWriterNoStillRefuses(t *testing.T) {
	r := newRendezvous(3)
	p := lookupPlugin(t, &rendezvousStatuses{r: r, status: activeTestStatus(t)},
		&rendezvousDiscovery{r: r, info: goodInfo(), writer: false}, &discoveryMetrics{})
	q := insertQctx(newSession(1, ""), lateSQL)
	if err := p.OnQuery(context.Background(), q); err == nil || q.DeferredInsert != nil {
		t.Fatalf("err = %v deferred = %v, want a local writer refusal", err, q.DeferredInsert)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (f *fakeDiscovery) counts() (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.infoCalls, len(f.checked)
}

// A session that connects with a database warms that database's SI info and
// writer answer, so its first INSERT does not wait for them.
func TestPlugin_HandshakePrewarmsTheSessionDatabase(t *testing.T) {
	d := &fakeDiscovery{info: goodInfo(), writer: true}
	p, _, _ := discoveryPlugin(t, d, "", true)
	sess := newSession(1, "shop")
	p.OnHandshakeComplete(context.Background(), sess, 0)
	waitFor(t, "the prewarm lookups", func() bool { info, checked := d.counts(); return info == 1 && checked == 1 })
	q := insertQctx(sess, lateSQL)
	if err := p.OnQuery(context.Background(), q); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}
	if info, checked := d.counts(); info != 1 || checked != 1 {
		t.Fatalf("the INSERT repeated warmed lookups: info=%d writer=%d", info, checked)
	}
}

// USE warms the database it names.
func TestPlugin_UsePrewarmsTheNamedDatabase(t *testing.T) {
	d := &fakeDiscovery{info: goodInfo(), writer: true}
	p, _, _ := discoveryPlugin(t, d, "", true)
	if err := p.OnQuery(context.Background(), insertQctx(newSession(1, ""), "USE shop")); err != nil {
		t.Fatalf("USE: %v", err)
	}
	waitFor(t, "the prewarm lookups", func() bool { info, checked := d.counts(); return info == 1 && checked == 1 })
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.checked[0] != "shop/"+p.account {
		t.Fatalf("pre-checked %v", d.checked)
	}
}

// A session without a database warms nothing.
func TestPlugin_HandshakeWithoutDatabaseWarmsNothing(t *testing.T) {
	d := &fakeDiscovery{info: goodInfo(), writer: true}
	p, _, _ := discoveryPlugin(t, d, "", true)
	p.OnHandshakeComplete(context.Background(), newSession(1, ""), 0)
	time.Sleep(50 * time.Millisecond)
	if info, checked := d.counts(); info != 0 || checked != 0 {
		t.Fatalf("info=%d writer=%d, want no lookup", info, checked)
	}
}

// ctxBlockingDiscovery holds every lookup until its context ends.
type ctxBlockingDiscovery struct{ started chan struct{} }

func (b *ctxBlockingDiscovery) StorageIntegrityInfo(ctx context.Context, _ string) (sinetwork.StorageIntegrityInfo, error) {
	select {
	case b.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return sinetwork.StorageIntegrityInfo{}, ctx.Err()
}

func (b *ctxBlockingDiscovery) StorageIntegrityWriterCheck(ctx context.Context, _, _ string) (bool, error) {
	<-ctx.Done()
	return false, ctx.Err()
}

// Close cancels prewarm lookups still in flight and waits for them.
func TestPlugin_CloseCancelsPrewarm(t *testing.T) {
	d := &ctxBlockingDiscovery{started: make(chan struct{}, 1)}
	p := lookupPlugin(t, &scriptedStatuses{}, d, &discoveryMetrics{})
	p.OnHandshakeComplete(context.Background(), newSession(1, "shop"), 0)
	select {
	case <-d.started:
	case <-time.After(2 * time.Second):
		t.Fatal("prewarm never started")
	}
	done := make(chan struct{})
	go func() { _ = p.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not cancel the prewarm")
	}
}

// warmingEvaluator records Warm and answers Evaluate like fakeEvaluator.
type warmingEvaluator struct {
	warmed chan ValuesEvaluation
	blocks [][]proto.InputColumn
	calls  atomic.Int32
}

func (w *warmingEvaluator) Evaluate(context.Context, ValuesEvaluation) ([][]proto.InputColumn, error) {
	w.calls.Add(1)
	return w.blocks, nil
}

func (w *warmingEvaluator) Warm(_ context.Context, req ValuesEvaluation) {
	w.warmed <- req
}

// warmGatedStatuses answers only after the evaluator was asked to warm.
type warmGatedStatuses struct {
	warmed <-chan ValuesEvaluation
	status sinetwork.TableStatus
	got    ValuesEvaluation
}

func (s *warmGatedStatuses) StorageIntegrityTableStatus(context.Context, string, string) (sinetwork.TableStatus, error) {
	select {
	case s.got = <-s.warmed:
		return s.status, nil
	case <-time.After(2 * time.Second):
		return sinetwork.TableStatus{}, errors.New("the evaluator was not warmed during the lookups")
	}
}

// An inline VALUES INSERT opens its evaluation connection while the lookups
// run, to the session's current upstream with the evaluation's identity.
func TestPlugin_InlineInsertWarmsTheEvaluatorDuringLookups(t *testing.T) {
	ev := &warmingEvaluator{warmed: make(chan ValuesEvaluation, 1), blocks: [][]proto.InputColumn{evaluatedBlock(1, "eu", 1.5)}}
	statuses := &warmGatedStatuses{warmed: ev.warmed, status: activeTestStatus(t)}
	p, _, _ := newStatusPlugin(t, statuses, true, ev)
	q := inlineQctx(newSession(1, ""), "INSERT INTO shop.orders (id, region, amount) VALUES (1, 'eu', 1.5)")
	if err := p.OnQuery(context.Background(), q); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}
	if q.SynthesizedInsert == nil || ev.calls.Load() != 1 {
		t.Fatalf("synthesized=%v evaluations=%d", q.SynthesizedInsert, ev.calls.Load())
	}
	if statuses.got.UpstreamAddress == "" || statuses.got.Hello == nil || statuses.got.Hello.User != "writer" || statuses.got.Account != p.account {
		t.Fatalf("warm request = %+v", statuses.got)
	}
}

// A non-inline INSERT opens no evaluation connection.
func TestPlugin_DeferredInsertDoesNotWarmTheEvaluator(t *testing.T) {
	ev := &warmingEvaluator{warmed: make(chan ValuesEvaluation, 1)}
	p, _, _ := newStatusPlugin(t, &scriptedStatuses{status: activeTestStatus(t)}, true, ev)
	q := inlineQctx(newSession(1, ""), lateSQL)
	if err := p.OnQuery(context.Background(), q); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}
	select {
	case req := <-ev.warmed:
		t.Fatalf("warmed %+v for a FORMAT Native INSERT", req)
	case <-time.After(50 * time.Millisecond):
	}
}

// Warm leaves one handshaken connection idle; the next evaluation uses it.
func TestUpstreamValuesEvaluator_WarmLeavesAnIdleConnection(t *testing.T) {
	ev, up, _ := newTestEvaluator(t, okReply)
	ev.Warm(context.Background(), evalRequest())
	if up.handshakes.Load() != 1 || ev.idleCount != 1 {
		t.Fatalf("handshakes=%d idle=%d after Warm", up.handshakes.Load(), ev.idleCount)
	}
	ev.Warm(context.Background(), evalRequest())
	if up.handshakes.Load() != 1 {
		t.Fatalf("a second Warm with an idle connection dialled again (handshakes=%d)", up.handshakes.Load())
	}
	if _, err := ev.Evaluate(context.Background(), evalRequest()); err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if up.handshakes.Load() != 1 {
		t.Fatalf("Evaluate dialled again (handshakes=%d)", up.handshakes.Load())
	}
}

// An evaluation that starts while a Warm for the same identity is still
// dialling waits for that connection instead of dialling its own.
func TestUpstreamValuesEvaluator_EvaluateWaitsForAnInFlightWarm(t *testing.T) {
	ev, up, _ := newTestEvaluator(t, okReply)
	gate := make(chan struct{})
	var dials atomic.Int32
	ev.dial = func(ctx context.Context, addr string) (net.Conn, error) {
		dials.Add(1)
		<-gate
		return up.dial(ctx, addr)
	}
	warmed := make(chan struct{})
	go func() { ev.Warm(context.Background(), evalRequest()); close(warmed) }()
	waitFor(t, "the warm dial", func() bool { return dials.Load() == 1 })
	result := make(chan error, 1)
	go func() { _, err := ev.Evaluate(context.Background(), evalRequest()); result <- err }()
	time.Sleep(20 * time.Millisecond)
	close(gate)
	<-warmed
	if err := <-result; err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if dials.Load() != 1 || up.handshakes.Load() != 1 {
		t.Fatalf("dials=%d handshakes=%d, want the warmed connection reused", dials.Load(), up.handshakes.Load())
	}
}

// A failed Warm leaves nothing behind and the evaluation dials normally.
func TestUpstreamValuesEvaluator_FailedWarmIsHarmless(t *testing.T) {
	ev, up, _ := newTestEvaluator(t, okReply)
	failing := true
	ev.dial = func(ctx context.Context, addr string) (net.Conn, error) {
		if failing {
			return nil, errors.New("connection refused")
		}
		return up.dial(ctx, addr)
	}
	ev.Warm(context.Background(), evalRequest())
	if ev.idleCount != 0 {
		t.Fatalf("idle=%d after a failed Warm", ev.idleCount)
	}
	failing = false
	if _, err := ev.Evaluate(context.Background(), evalRequest()); err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
}

// A speculative info lookup that fails for a target that turns out not
// Active leaves nothing behind: once discovery recovers, the next Active
// INSERT asks again instead of reusing the failure.
func TestPlugin_SpeculativeInfoFailureIsNotRememberedForAnInactiveTarget(t *testing.T) {
	statuses := &scriptedStatuses{status: sinetwork.TableStatus{Status: sinetwork.TableStatusOrdinary}}
	d := &fakeDiscovery{infoErr: errors.New("transient"), writer: true}
	p := lookupPlugin(t, statuses, d, &discoveryMetrics{})
	if err := p.OnQuery(context.Background(), insertQctx(newSession(1, ""), lateSQL)); err != nil {
		t.Fatalf("an Ordinary target must pass through: %v", err)
	}
	waitFor(t, "the speculative info lookup", func() bool { info, _ := d.counts(); return info == 1 })
	time.Sleep(50 * time.Millisecond) // let the lookup's answer land
	d.mu.Lock()
	d.info, d.infoErr = goodInfo(), nil
	d.mu.Unlock()
	statuses.mu.Lock()
	statuses.status = activeTestStatus(t)
	statuses.mu.Unlock()
	q := insertQctx(newSession(2, ""), lateSQL)
	if err := p.OnQuery(context.Background(), q); err != nil || q.DeferredInsert == nil {
		t.Fatalf("err = %v deferred = %v, want the recovered discovery to be asked", err, q.DeferredInsert)
	}
}

// An INSERT into a target that is not Active does not wait for the
// speculative lookups.
func TestPlugin_InactiveInsertDoesNotWaitForSpeculativeLookups(t *testing.T) {
	d := &ctxBlockingDiscovery{started: make(chan struct{}, 1)}
	p := lookupPlugin(t, &scriptedStatuses{status: sinetwork.TableStatus{Status: sinetwork.TableStatusOrdinary}}, d, &discoveryMetrics{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- p.OnQuery(ctx, insertQctx(newSession(1, ""), lateSQL)) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("an Ordinary target must pass through: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("the Ordinary INSERT waited for the speculative lookups")
	}
	_ = p.Close()
}

// gatedInfoDiscovery holds its first info lookup until released and answers
// lookup n with infos[n] (the last one past the end).
type gatedInfoDiscovery struct {
	mu      sync.Mutex
	calls   int
	started chan struct{}
	release chan struct{}
	infos   []sinetwork.StorageIntegrityInfo
}

func (g *gatedInfoDiscovery) StorageIntegrityInfo(context.Context, string) (sinetwork.StorageIntegrityInfo, error) {
	g.mu.Lock()
	n := g.calls
	g.calls++
	g.mu.Unlock()
	if n == 0 {
		close(g.started)
		<-g.release
	}
	return g.infos[min(n, len(g.infos)-1)], nil
}

func (g *gatedInfoDiscovery) StorageIntegrityWriterCheck(context.Context, string, string) (bool, error) {
	return true, nil
}

func lanesInfo(enabled bool) sinetwork.StorageIntegrityInfo {
	info := goodInfo()
	info.ClientLanesEnabled = enabled
	return info
}

// startGatedPrewarm starts a prewarm of shop whose info lookup is held, runs
// between, then releases it and waits for the prewarm to finish.
func startGatedPrewarm(t *testing.T, g *gatedInfoDiscovery, between func(p *Plugin)) *Plugin {
	t.Helper()
	g.started, g.release = make(chan struct{}), make(chan struct{})
	p := lookupPlugin(t, &scriptedStatuses{}, g, &discoveryMetrics{})
	p.OnHandshakeComplete(context.Background(), newSession(1, "shop"), 0)
	select {
	case <-g.started:
	case <-time.After(2 * time.Second):
		t.Fatal("prewarm never started")
	}
	between(p)
	close(g.release)
	waitFor(t, "the prewarm", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		_, inFlight := p.warmUntil["shop"]
		return !inFlight
	})
	return p
}

// A prewarm answer that lands after a newer foreground answer does not
// replace it.
func TestPlugin_LatePrewarmDoesNotReplaceANewerAnswer(t *testing.T) {
	g := &gatedInfoDiscovery{infos: []sinetwork.StorageIntegrityInfo{lanesInfo(true), lanesInfo(false)}}
	p := startGatedPrewarm(t, g, func(p *Plugin) {
		if lk := p.siInfo(context.Background(), "shop"); lk.err != nil || lk.info.ClientLanesEnabled {
			t.Fatalf("foreground lookup = %+v", lk)
		}
	})
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.infos["shop"].info.ClientLanesEnabled {
		t.Fatal("the late prewarm answer replaced the newer one")
	}
}

// A prewarm answer that lands after the ingress refused the lane does not
// restore client_lanes_enabled.
func TestPlugin_LatePrewarmDoesNotUndoLaneExpiry(t *testing.T) {
	g := &gatedInfoDiscovery{infos: []sinetwork.StorageIntegrityInfo{lanesInfo(true)}}
	p := startGatedPrewarm(t, g, func(p *Plugin) {
		if lk := p.siInfo(context.Background(), "shop"); lk.err != nil {
			t.Fatalf("foreground lookup: %v", lk.err)
		}
		p.expireLanesInfo("shop")
	})
	p.mu.Lock()
	defer p.mu.Unlock()
	if e := p.infos["shop"]; e.info.ClientLanesEnabled || !e.at.IsZero() {
		t.Fatalf("the late prewarm answer undid the lane expiry: %+v", e)
	}
}

// deadlineDiscovery records whether its lookups carry a deadline.
type deadlineDiscovery struct {
	mu        sync.Mutex
	deadlines []bool
}

func (d *deadlineDiscovery) record(ctx context.Context) {
	_, ok := ctx.Deadline()
	d.mu.Lock()
	d.deadlines = append(d.deadlines, ok)
	d.mu.Unlock()
}

func (d *deadlineDiscovery) StorageIntegrityInfo(ctx context.Context, _ string) (sinetwork.StorageIntegrityInfo, error) {
	d.record(ctx)
	return goodInfo(), nil
}

func (d *deadlineDiscovery) StorageIntegrityWriterCheck(ctx context.Context, _, _ string) (bool, error) {
	d.record(ctx)
	return true, nil
}

// The lookups of an Active INSERT keep the statement's own budget: no
// deadline is added to a statement that has none.
func TestPlugin_ActiveLookupsKeepTheStatementBudget(t *testing.T) {
	d := &deadlineDiscovery{}
	p := lookupPlugin(t, &scriptedStatuses{status: activeTestStatus(t)}, d, &discoveryMetrics{})
	if err := p.OnQuery(context.Background(), insertQctx(newSession(1, ""), lateSQL)); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for i, has := range d.deadlines {
		if has {
			t.Fatalf("lookup %d of %v carried a deadline the statement did not set", i, d.deadlines)
		}
	}
}

// cancelDiscovery answers the writer check at once and holds the info lookup
// until its context ends.
type cancelDiscovery struct {
	writer   bool
	answered chan struct{}
}

func (c *cancelDiscovery) StorageIntegrityInfo(ctx context.Context, _ string) (sinetwork.StorageIntegrityInfo, error) {
	<-ctx.Done()
	return sinetwork.StorageIntegrityInfo{}, ctx.Err()
}

func (c *cancelDiscovery) StorageIntegrityWriterCheck(context.Context, string, string) (bool, error) {
	defer close(c.answered)
	return c.writer, nil
}

// A writer "no" that arrived before the statement was cancelled still
// refuses: cancellation ends the lookups instead of discarding their answers.
func TestPlugin_CancelledActiveInsertKeepsAnArrivedWriterNo(t *testing.T) {
	d := &cancelDiscovery{answered: make(chan struct{})}
	p := lookupPlugin(t, &scriptedStatuses{status: activeTestStatus(t)}, d, &discoveryMetrics{},
		func(o *Options) { o.NetworkID = testNetworkID })
	ctx, cancel := context.WithCancel(context.Background())
	go func() { <-d.answered; time.Sleep(20 * time.Millisecond); cancel() }()
	q := insertQctx(newSession(1, ""), lateSQL)
	err := p.OnQuery(ctx, q)
	var ce *chproto.ClientError
	if !errors.As(err, &ce) || ce.Code != chproto.CodeAccessDenied {
		t.Fatalf("err = %v, want the writer refusal", err)
	}
}

// A stale answer served while its refresh fails still counts as warmed:
// prewarm does not back off a database that has a usable answer.
func TestPlugin_PrewarmServedStaleIsWarmed(t *testing.T) {
	d := &fakeDiscovery{infoErr: errors.New("transient"), writer: true}
	p := lookupPlugin(t, &scriptedStatuses{}, d, &discoveryMetrics{})
	p.mu.Lock()
	p.infos["shop"] = infoEntry{info: goodInfo(), at: time.Now().Add(-2 * infoSuccessTTL)}
	p.mu.Unlock()
	p.prewarm("shop")
	waitFor(t, "the prewarm", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		info, checked := d.counts()
		_, pending := p.warmUntil["shop"]
		return info == 1 && checked == 1 && !pending
	})
}

// firstBlocksDiscovery holds its first info lookup until its context ends and
// answers later ones.
type firstBlocksDiscovery struct {
	mu      sync.Mutex
	calls   int
	started chan struct{}
}

func (f *firstBlocksDiscovery) StorageIntegrityInfo(ctx context.Context, _ string) (sinetwork.StorageIntegrityInfo, error) {
	f.mu.Lock()
	n := f.calls
	f.calls++
	f.mu.Unlock()
	if n == 0 {
		close(f.started)
		<-ctx.Done()
		return sinetwork.StorageIntegrityInfo{}, ctx.Err()
	}
	return goodInfo(), nil
}

func (f *firstBlocksDiscovery) StorageIntegrityWriterCheck(context.Context, string, string) (bool, error) {
	return true, nil
}

// A lookup cut short by its statement's cancellation is not a discovery
// failure: it is neither counted nor remembered, and the next INSERT asks
// again.
func TestPlugin_CancelledLookupIsNotADiscoveryFailure(t *testing.T) {
	d := &firstBlocksDiscovery{started: make(chan struct{})}
	metrics := &discoveryMetrics{}
	p := lookupPlugin(t, &scriptedStatuses{status: activeTestStatus(t)}, d, metrics)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { <-d.started; cancel() }()
	if err := p.OnQuery(ctx, insertQctx(newSession(1, ""), lateSQL)); err == nil {
		t.Fatal("the cancelled INSERT succeeded")
	}
	q := insertQctx(newSession(2, ""), lateSQL)
	if err := p.OnQuery(context.Background(), q); err != nil || q.DeferredInsert == nil {
		t.Fatalf("err = %v deferred = %v, want a fresh lookup", err, q.DeferredInsert)
	}
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	if metrics.failed["info"] != 0 {
		t.Fatalf("a cancelled lookup counted as a discovery failure: %v", metrics.failed)
	}
}
