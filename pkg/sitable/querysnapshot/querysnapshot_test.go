package querysnapshot

import (
	"testing"

	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/sitable"
)

func snapshotV(version uint64) sitable.Snapshot {
	return sitable.NewSnapshot(version, sitable.Ordinary, []sitable.Table{{ID: "db1.t", Status: sitable.Active}})
}

// TestAttachFrom_RoundTrip: From returns the very snapshot Attach stored, a
// second Attach replaces it, and the value lives in the query's Values under
// ValuesKey and nowhere else, so it goes away with the QueryContext.
func TestAttachFrom_RoundTrip(t *testing.T) {
	qctx := &plugin.QueryContext{Values: map[string]any{"other": 1}}
	first := snapshotV(1)
	Attach(qctx, first)
	if got := From(qctx); got != first {
		t.Fatalf("From = %v, want the attached snapshot", got)
	}
	if stored, ok := qctx.Values[ValuesKey].(sitable.Snapshot); !ok || stored != first {
		t.Fatalf("Values[%q] = %v, want the attached snapshot", ValuesKey, qctx.Values[ValuesKey])
	}
	if len(qctx.Values) != 2 || qctx.Values["other"] != 1 {
		t.Fatalf("Values = %v, want the snapshot added next to the existing entry", qctx.Values)
	}
	if ValuesKey != "storage_integrity.table_snapshot" {
		t.Fatalf("ValuesKey = %q, want storage_integrity.table_snapshot", ValuesKey)
	}

	second := snapshotV(2)
	Attach(qctx, second)
	if got := From(qctx); got != second || got.Version() != 2 {
		t.Fatalf("From after a second Attach = %v, want version 2", got)
	}

	// Another query, on the same session or not, has its own QueryContext
	// and sees nothing of this one's.
	if got := From(&plugin.QueryContext{Session: qctx.Session, Values: map[string]any{}}); got != nil {
		t.Fatalf("From on another query = %v, want nil", got)
	}
}

// TestFrom_NilWhenAbsent: a query nothing attached a snapshot to answers nil,
// the value the removed QueryContext field held there. That covers a nil
// QueryContext, nil and empty Values, an attached nil, and a value of another
// type under the key.
func TestFrom_NilWhenAbsent(t *testing.T) {
	attachedNil := &plugin.QueryContext{}
	Attach(attachedNil, nil)
	for name, qctx := range map[string]*plugin.QueryContext{
		"nil query context": nil,
		"nil Values":        {},
		"empty Values":      {Values: map[string]any{}},
		"other keys only":   {Values: map[string]any{"materialize.outcome": "applied"}},
		"attached nil":      attachedNil,
		"foreign type":      {Values: map[string]any{ValuesKey: "not a snapshot"}},
	} {
		if got := From(qctx); got != nil {
			t.Errorf("%s: From = %v, want nil", name, got)
		}
	}
}

// TestAttach_AllocatesValues: Attach works on a QueryContext built without a
// Values map (Relay allocates one per query; tests and other hosts may not).
func TestAttach_AllocatesValues(t *testing.T) {
	qctx := &plugin.QueryContext{}
	snap := snapshotV(7)
	Attach(qctx, snap)
	if qctx.Values == nil {
		t.Fatal("Attach left Values nil")
	}
	if got := From(qctx); got != snap {
		t.Fatalf("From = %v, want the attached snapshot", got)
	}
}
