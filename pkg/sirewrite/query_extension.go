package sirewrite

import (
	"context"
	"sync"

	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/plugins/rewrite"
	"github.com/housegate/housegate/pkg/sitable"
	"github.com/housegate/housegate/pkg/sitable/querysnapshot"
)

// NewQueryExtension returns the rewrite plugin's storage-integrity extension
// over state: it takes one table snapshot per query and scrubs upstream
// Exception text with the scrubber of the session's last query snapshot. A nil
// state returns nil, and a rewrite plugin without an extension takes no
// snapshot and scrubs nothing, which is what a server with storage integrity
// disabled does. Each rewrite plugin gets its own extension: the extension
// keeps per-session state and one scrubber cache.
func NewQueryExtension(state sitable.TableState) rewrite.QueryExtension {
	if state == nil {
		return nil
	}
	return &queryExtension{state: state}
}

type queryExtension struct {
	state sitable.TableState

	// snapshots keeps each session's last query snapshot for ScrubException.
	snapshots sync.Map // map[int64]sitable.Snapshot

	scrubbers StorageIntegrityScrubberCache
}

// BeginQuery takes the query's snapshot (spec 2026-09-24 H1: exactly one per
// query, taken here), attaches it to the query (querysnapshot.Attach) and to
// the returned context (WithTableSnapshot), and remembers it as the session's
// last one.
func (e *queryExtension) BeginQuery(ctx context.Context, qctx *plugin.QueryContext) context.Context {
	tableSnap := e.state.Current()
	querysnapshot.Attach(qctx, tableSnap)
	ctx = WithTableSnapshot(ctx, tableSnap)
	if qctx.Session != nil {
		e.snapshots.Store(qctx.Session.ID(), tableSnap)
	}
	return ctx
}

// ScrubException removes protocol-owned names from message with the scrubber
// of the session's last query snapshot, or of the current snapshot when the
// session has not run a query through BeginQuery yet or was closed.
func (e *queryExtension) ScrubException(sess chsession.Session, message string) string {
	return e.scrubberFor(sess).Scrub(message)
}

func (e *queryExtension) scrubberFor(sess chsession.Session) *StorageIntegrityScrubber {
	if v, ok := e.snapshots.Load(sess.ID()); ok {
		return e.scrubbers.For(v.(sitable.Snapshot))
	}
	return e.scrubbers.For(e.state.Current())
}

// SessionClosed forgets the session's last query snapshot.
func (e *queryExtension) SessionClosed(sess chsession.Session) {
	e.snapshots.Delete(sess.ID())
}
