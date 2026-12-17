package sirewrite

import (
	"context"

	"github.com/housegate/housegate/pkg/sitable"
)

type tableSnapshotCtxKey struct{}

// WithTableSnapshot attaches the query's table-state snapshot to the context
// the rewriter is called with. The query extension (NewQueryExtension) takes
// one snapshot per query and attaches it here and, through querysnapshot, to
// the query, so the args source and the later plugins plan from the same one.
func WithTableSnapshot(ctx context.Context, snap sitable.Snapshot) context.Context {
	return context.WithValue(ctx, tableSnapshotCtxKey{}, snap)
}

// TableSnapshotFromContext returns the snapshot attached by WithTableSnapshot.
func TableSnapshotFromContext(ctx context.Context) (sitable.Snapshot, bool) {
	snap, ok := ctx.Value(tableSnapshotCtxKey{}).(sitable.Snapshot)
	return snap, ok && snap != nil
}

// snapshotFor returns the query's snapshot, falling back to the current one.
func (o ArgsOptions) snapshotFor(ctx context.Context) sitable.Snapshot {
	if snap, ok := TableSnapshotFromContext(ctx); ok {
		return snap
	}
	if o.TableState != nil {
		return o.TableState.Current()
	}
	return sitable.NewSnapshot(0, sitable.Ordinary, nil)
}
