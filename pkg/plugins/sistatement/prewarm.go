package sistatement

import (
	"context"
	"sync"
	"time"

	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/registry"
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
// precheckWriter). A target that is not Active does not wait for them: they
// finish in the background, bounded by prewarmTimeout, and only cache good
// answers.
func (p *Plugin) targetLookups(ctx context.Context, target sicore.InsertTarget) (status registry.TableStatus, active bool, info infoLookup, writer writerAnswer) {
	if p.discovery == nil {
		status, active = p.activeStatus(ctx, target)
		return status, active, info, writer
	}
	infoc, writerc := make(chan infoLookup, 1), make(chan writerAnswer, 1)
	lookups := func(ctx context.Context) {
		var wg sync.WaitGroup
		wg.Add(1)
		go func() { defer wg.Done(); infoc <- p.siInfo(ctx, target.Database) }()
		writerc <- p.lookupWriter(ctx, target.Database)
		wg.Wait()
	}
	if !p.goBackground(func(bg context.Context) {
		lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), prewarmTimeout)
		defer cancel()
		stop := context.AfterFunc(bg, cancel)
		defer stop()
		lookups(lctx)
	}) {
		go lookups(ctx) // closing: no background context to hang them on
	}
	status, active = p.activeStatus(ctx, target)
	if !active {
		return status, active, info, writer
	}
	for got := 0; got < 2; got++ {
		select {
		case info = <-infoc:
		case writer = <-writerc:
		case <-ctx.Done():
			// The statement is gone; neither answer is counted or remembered.
			return status, active, infoLookup{step: "info", err: ctx.Err()}, writerAnswer{}
		}
	}
	return status, active, info, writer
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
// single-flight and generation fence, and reports whether the lookup gave a
// good answer. A failure is neither counted nor remembered.
func (p *Plugin) warmInfo(ctx context.Context, database string) bool {
	lk := p.siInfo(ctx, database)
	return lk.err == nil && lk.failedStep == ""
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
