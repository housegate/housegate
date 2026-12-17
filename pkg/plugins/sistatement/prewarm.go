package sistatement

import (
	"context"
	"sync"
	"time"

	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/sinetwork"
	sicore "github.com/housegate/housegate/pkg/storageintegrity"
)

// An agent far from the network pays a full round trip for every lookup an
// SI INSERT needs. The work below takes those round trips off the INSERT's
// path: the lookups of one INSERT run at the same time, the evaluation
// connection of an inline VALUES INSERT opens while they run, and a session's
// database is looked up as soon as the session names it.

// prewarmTimeout bounds one background prewarm of a database.
const prewarmTimeout = defaultSwitchTimeout

// targetLookups asks the target's status, the hosting indexer's SI info and
// the writer pre-check at the same time: they are independent round trips.
// The info and writer answers only count once the target is Active; until
// then nothing about them is observed or remembered (resolveNetworkID,
// precheckWriter).
//
// The info and writer lookups run detached from the statement, so a target
// that is not Active returns without waiting for them: they finish in the
// background, bounded by prewarmTimeout, and only cache good answers. For an
// Active target the statement waits for both answers and its own context
// (deadline and cancellation) is the lookups' only bound, as when they ran in
// line.
func (p *Plugin) targetLookups(ctx context.Context, target sicore.InsertTarget) (status sinetwork.TableStatus, active bool, info infoLookup, writer writerAnswer) {
	if p.discovery == nil {
		status, active = p.activeStatus(ctx, target)
		return status, active, info, writer
	}
	detached := context.WithoutCancel(ctx)
	var (
		lctx    context.Context
		lcancel context.CancelFunc
	)
	if d, ok := ctx.Deadline(); ok {
		lctx, lcancel = context.WithDeadline(detached, d)
	} else {
		lctx, lcancel = context.WithCancel(detached)
	}
	infoc, writerc := make(chan infoLookup, 1), make(chan writerAnswer, 1)
	lookups := func() {
		defer lcancel()
		var wg sync.WaitGroup
		wg.Add(1)
		go func() { defer wg.Done(); infoc <- p.siInfo(lctx, target.Database) }()
		writerc <- p.lookupWriter(lctx, target.Database)
		wg.Wait()
	}
	if !p.goBackground(func(bg context.Context) {
		stop := context.AfterFunc(bg, lcancel)
		defer stop()
		lookups()
	}) {
		go lookups() // closing: no background context to hang them on
	}
	status, active = p.activeStatus(ctx, target)
	if !active {
		time.AfterFunc(prewarmTimeout, lcancel)
		return status, active, info, writer
	}
	// Cancelling the statement ends the lookups; their answers, including one
	// that already arrived, are still used.
	stop := context.AfterFunc(ctx, lcancel)
	defer stop()
	return status, active, <-infoc, <-writerc
}

// warmEvaluator starts opening the evaluation connection of an inline VALUES
// INSERT on the session's current upstream; the evaluation waits for it
// instead of dialling its own. It is skipped when the hosting cache already
// says the target lives elsewhere: the session switches first and evaluates
// there.
func (p *Plugin) warmEvaluator(sess chsession.Session, sql, database string) {
	warmer, ok := p.evaluator.(ValuesWarmer)
	if !ok || !p.inline.Enabled || !IsInlineValuesCandidate(sql) {
		return
	}
	address, hello, err := p.evaluationEndpoint(sess)
	if err != nil {
		return
	}
	if p.hosting != nil && !p.pinnedUpstream {
		p.mu.Lock()
		e, cached := p.hostingCache[database]
		p.mu.Unlock()
		if cached && p.now().Before(e.until) && e.hosted && e.addr.Addr() != address {
			return
		}
	}
	req := ValuesEvaluation{
		UpstreamAddress: address, Hello: hello, Account: p.account, Owner: p.owner, IsDriver: p.isDriver,
		Timeout: p.inline.EvaluationTimeout,
	}
	p.goBackground(func(ctx context.Context) { warmer.Warm(ctx, req) })
}

// OnHandshakeComplete warms the database the session connected with.
func (p *Plugin) OnHandshakeComplete(_ context.Context, sess chsession.Session, _ time.Duration) {
	if p == nil || sess == nil {
		return
	}
	p.prewarm(p.sessionDatabase(sess))
}

// prewarm caches database's SI info and writer "yes" in the background, so
// the session's first INSERT does not wait for them. It skips a database
// whose answers are fresh, one being warmed, and one whose last prewarm
// failed within infoFailureTTL. Failures are neither counted nor remembered
// by the INSERT path: the database may never see an SI INSERT.
func (p *Plugin) prewarm(database string) {
	if p.discovery == nil || database == "" {
		return
	}
	now := p.now()
	p.mu.Lock()
	if p.answersFreshLocked(database, now) || now.Before(p.warmUntil[database]) {
		p.mu.Unlock()
		return
	}
	p.warmUntil[database] = now.Add(prewarmTimeout + time.Minute) // in flight
	p.mu.Unlock()
	started := p.goBackground(func(ctx context.Context) {
		ctx, cancel := context.WithTimeout(ctx, prewarmTimeout)
		defer cancel()
		var (
			wg     sync.WaitGroup
			warmed bool
		)
		wg.Add(1)
		go func() { defer wg.Done(); warmed = p.warmInfo(ctx, database) }()
		p.lookupWriter(ctx, database) // a "yes" is cached; anything else is asked again by the INSERT
		wg.Wait()
		p.mu.Lock()
		if warmed {
			delete(p.warmUntil, database)
		} else {
			p.warmUntil[database] = p.now().Add(infoFailureTTL)
		}
		p.mu.Unlock()
	})
	if !started {
		p.mu.Lock()
		delete(p.warmUntil, database)
		p.mu.Unlock()
	}
}

// answersFreshLocked reports whether database's info and, with the
// pre-check on, its writer "yes" are both cached and unexpired.
func (p *Plugin) answersFreshLocked(database string, now time.Time) bool {
	e, ok := p.infos[database]
	if !ok || now.Sub(e.at) >= infoSuccessTTL {
		return false
	}
	return !p.writerPrecheck || now.Before(p.writerUntil[database])
}

// warmInfo caches database's SI info through siInfo, sharing its refresh
// single-flight and generation fence, and reports whether a usable answer is
// cached: a stale answer served while its refresh fails counts, since siInfo
// already backs off that refresh. A failure is neither counted nor
// remembered.
func (p *Plugin) warmInfo(ctx context.Context, database string) bool {
	return p.siInfo(ctx, database).err == nil
}

// goBackground runs fn on the plugin's background context unless the plugin
// is closed, and reports whether it started.
func (p *Plugin) goBackground(fn func(context.Context)) bool {
	p.mu.Lock()
	if p.bgClosed {
		p.mu.Unlock()
		return false
	}
	p.bgWG.Add(1)
	p.mu.Unlock()
	go func() {
		defer p.bgWG.Done()
		fn(p.bgCtx)
	}()
	return true
}

// stopBackground cancels the background work and waits for it.
func (p *Plugin) stopBackground() {
	p.mu.Lock()
	p.bgClosed = true
	p.mu.Unlock()
	p.bgCancel()
	p.bgWG.Wait()
}
