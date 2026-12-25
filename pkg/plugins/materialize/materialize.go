// Package materialize implements the agent-mode Phase-1 plugin that
// rewrites non-deterministic SQL functions (now()/rand()/generateUUIDv4()/…)
// to constants before the agent signer runs, so the signed and forwarded
// SQL are identical and deterministic. Fail-open: any materialization
// failure leaves the query body unchanged.
package materialize

import (
	"context"

	pb "github.com/housegate/rewriter-proto/gen/pb"

	"github.com/housegate/housegate/pkg/databaseauth"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/rewriter"
)

// Materializer is the SQL→SQL seam this plugin depends on. *rewriter's
// Materializer implementation satisfies it; tests inject a fake.
type Materializer interface {
	Materialize(ctx context.Context, sql string) (rewriter.MaterializeOutcome, error)
}

// Observer is the narrow metrics surface. *proxy.MetricsObserver satisfies
// it. Optional — a nil Observer disables metrics.
type Observer interface {
	MaterializeApplied()
	MaterializeNoop()
	MaterializeNonSuccess(code string)
	MaterializeCallError()
}

// Plugin rewrites qctx.Query.Body in place before the agent signer runs.
// A nil Materializer makes it a no-op.
type Plugin struct {
	Materializer Materializer
	Observer     Observer
	// Scope, when set, limits the plugin to the statements it accepts;
	// every other statement is left untouched and records no outcome. Nil
	// rewrites every query.
	Scope func(sql string) bool
}

func (p *Plugin) OnQuery(ctx context.Context, qctx *plugin.QueryContext) error {
	if p.Materializer == nil || qctx.Query == nil || qctx.Query.Body == "" {
		return nil
	}
	// Even a malformed prefix can carry a usable authorization. Never send
	// one to the materialization backend or include it in its diagnostics.
	if databaseauth.HasAuthorization(qctx.Query.Body) {
		return nil
	}
	if p.Scope != nil && !p.Scope(qctx.Query.Body) {
		return nil
	}
	_, logger := log.FromContext(ctx)
	out, err := p.Materializer.Materialize(ctx, qctx.Query.Body)
	if err != nil {
		if p.Observer != nil {
			p.Observer.MaterializeCallError()
		}
		recordOutcome(qctx, plugin.MaterializeOutcomeErrorPrefix+err.Error())
		logger.Warnw("materialize: call failed, forwarding original SQL", "err", err)
		return nil // fail-open
	}
	if out.Code != pb.MaterializeCode_MaterializeSuccess {
		if p.Observer != nil {
			p.Observer.MaterializeNonSuccess(out.Code.String())
		}
		recordOutcome(qctx, plugin.MaterializeOutcomeErrorPrefix+out.Code.String()+": "+out.Message)
		logf := logger.Warnw
		if out.Code == pb.MaterializeCode_MaterializeSyntaxError {
			// The engine's parser does not understand the statement (e.g.
			// clickhouse-client's viewIfPermitted(... ELSE ...) warnings
			// probe on connect). Nothing is rewritten and the metric above
			// counts it, so a Warn per such query is noise.
			logf = logger.Debugw
		}
		logf("materialize: engine non-success, forwarding original SQL",
			"code", out.Code.String(), "message", out.Message)
		return nil // fail-open
	}
	if out.Changed {
		qctx.Query.Body = out.SQL
		if p.Observer != nil {
			p.Observer.MaterializeApplied()
		}
		recordOutcome(qctx, plugin.MaterializeOutcomeApplied)
		logger.Debugw("materialize: applied", "sql_len", len(out.SQL))
		return nil
	}
	if p.Observer != nil {
		p.Observer.MaterializeNoop()
	}
	recordOutcome(qctx, plugin.MaterializeOutcomeNoop)
	return nil
}

// recordOutcome publishes this call's result for plugins that must fail closed
// on it (spec 2026-09-23 D2: the signed inline VALUES lane). The ordinary path
// never reads the key and keeps falling open.
func recordOutcome(qctx *plugin.QueryContext, outcome string) {
	if qctx.Values == nil {
		qctx.Values = make(map[string]any)
	}
	qctx.Values[plugin.ValuesKeyMaterialized] = outcome
}

var _ plugin.QueryPlugin = (*Plugin)(nil)
