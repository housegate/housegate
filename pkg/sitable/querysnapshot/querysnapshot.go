// Package querysnapshot carries the storage-integrity table-state snapshot a
// query runs under (spec 2026-09-24 H1) from the plugin that takes it to the
// plugins that read it, in the query's plugin.QueryContext.Values. The core
// plugin package knows nothing of it (internal design doc
// 2026-12-16-repo-consolidation).
//
// The rewrite plugin attaches one snapshot at the start of OnQuery when
// storage integrity is enabled. sitablestate and the storage-integrity
// ingress, which run after it in the same OnQuery chain under the same chain
// filters, read it with From and never call TableState.Current() for the
// same decision, so one query does not observe two versions.
//
// The value has the lifetime of its QueryContext: Relay builds a new
// QueryContext with a new Values map for every Query packet, so a snapshot is
// not visible to another query of the same session.
package querysnapshot

import (
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/sitable"
)

// ValuesKey is the plugin.QueryContext.Values key the snapshot is stored
// under. Use Attach and From rather than the key.
const ValuesKey = "storage_integrity.table_snapshot"

// Attach stores snap as the snapshot qctx's query runs under, replacing any
// earlier one. It allocates qctx.Values when it is nil.
func Attach(qctx *plugin.QueryContext, snap sitable.Snapshot) {
	if qctx.Values == nil {
		qctx.Values = make(map[string]any)
	}
	qctx.Values[ValuesKey] = snap
}

// From returns the snapshot Attach stored on qctx. It returns nil when qctx is
// nil, when nothing was attached (storage integrity is disabled, or the
// rewrite plugin did not run for this query), and when the attached snapshot
// was nil.
func From(qctx *plugin.QueryContext) sitable.Snapshot {
	if qctx == nil {
		return nil
	}
	snap, _ := qctx.Values[ValuesKey].(sitable.Snapshot)
	return snap
}
