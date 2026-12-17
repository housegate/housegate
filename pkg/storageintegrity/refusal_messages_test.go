package storageintegrity

import (
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/chproto"
)

// TestTableActivatingMessage pins the exact client-facing text; the relay's
// session-preserving recognition depends on it byte for byte.
func TestTableActivatingMessage(t *testing.T) {
	if got := TableActivatingMessage("net1.events"); got != "storage_integrity: table net1.events is being activated; retry shortly (retryable)" {
		t.Fatalf("TableActivatingMessage = %q", got)
	}
	if !IsTableActivatingMessage(TableActivatingMessage("net1.events")) {
		t.Fatal("IsTableActivatingMessage rejected its own message")
	}
	if !IsTableActivatingMessage(TableActivatingMessage("db1.t") + chproto.SeqUnspentSuffix) {
		t.Fatal("IsTableActivatingMessage must accept the marker suffix")
	}
	for _, msg := range []string{
		TableActivatingMessage(""),
		"storage_integrity: table net1.events is pending activation (retryable)",
		"storage_integrity: back-pressure: retry later",
		"Table net1.events is being activated; retry shortly (retryable)",
		TableActivatingMessage("net1 events"),
		TableActivatingMessage(" net1.events"),
		TableActivatingMessage("net1.events\t"),
		TableActivatingMessage("a is being activated; retry shortly (retryable) b"),
	} {
		if IsTableActivatingMessage(msg) {
			t.Fatalf("IsTableActivatingMessage(%q) = true, want false", msg)
		}
	}
}

// TestTableNoLongerAcceptsWritesMessage pins the exact spec §9.6 text; the
// relay's session-preserving recognition depends on it byte for byte.
func TestTableNoLongerAcceptsWritesMessage(t *testing.T) {
	if got := TableNoLongerAcceptsWritesMessage("net1.events"); got != "storage_integrity: table net1.events no longer accepts writes" {
		t.Fatalf("TableNoLongerAcceptsWritesMessage = %q", got)
	}
	if !IsTableNoLongerAcceptsWritesMessage(TableNoLongerAcceptsWritesMessage("net1.events")) {
		t.Fatal("IsTableNoLongerAcceptsWritesMessage rejected its own message")
	}
	if !IsTableNoLongerAcceptsWritesMessage(TableNoLongerAcceptsWritesMessage("db1.t") + chproto.SeqUnspentSuffix) {
		t.Fatal("IsTableNoLongerAcceptsWritesMessage must accept the marker suffix")
	}
	for _, msg := range []string{
		TableNoLongerAcceptsWritesMessage(""),
		TableNoLongerAcceptsWritesMessage("net1 events"),
		TableNoLongerAcceptsWritesMessage("net1.events\n"),
		"storage_integrity: table net1.events was refused: CODE: reason",
		"storage_integrity: table state is unavailable for this query",
		TableActivatingMessage("net1.events"),
		"storage_integrity: table net1.events no longer accepts writes: extra",
	} {
		if IsTableNoLongerAcceptsWritesMessage(msg) {
			t.Fatalf("IsTableNoLongerAcceptsWritesMessage(%q) = true, want false", msg)
		}
	}
}

// TestSourceUnavailableMessage pins the exact spec 2026-10-10 §6.4 / §9 text;
// the relay's deferred-lane classifier depends on it.
func TestSourceUnavailableMessage(t *testing.T) {
	if got := SourceUnavailableMessage("net1.events"); got != "storage_integrity: the source of table net1.events is not active yet; retry shortly (retryable)" {
		t.Fatalf("SourceUnavailableMessage = %q", got)
	}
	if !IsSourceUnavailableMessage(SourceUnavailableMessage("net1.events")) {
		t.Fatal("IsSourceUnavailableMessage rejected its own message")
	}
	if !IsSourceUnavailableMessage(SourceUnavailableMessage("net1.events") + chproto.SeqUnspentSuffix) {
		t.Fatal("IsSourceUnavailableMessage must accept the marker suffix")
	}
	for _, msg := range []string{
		SourceUnavailableMessage(""),
		SourceUnavailableMessage("net1 events"),
		SourceUnavailableMessage("net1.events\t"),
		TableActivatingMessage("net1.events"),
		TableNoLongerAcceptsWritesMessage("net1.events"),
		"storage_integrity: the source of table net1.events is not active yet",
	} {
		if IsSourceUnavailableMessage(msg) {
			t.Fatalf("IsSourceUnavailableMessage(%q) = true, want false", msg)
		}
	}
	if IsTableActivatingMessage(SourceUnavailableMessage("net1.events")) || IsTableNoLongerAcceptsWritesMessage(SourceUnavailableMessage("net1.events")) {
		t.Fatal("the source-unavailable refusal must not match the table refusals")
	}
}

// TestIndexerQuarantinedMessage pins the exact spec 2026-10-10 §7.4 / §9 text.
// The relay's deferred-lane classifier depends on it, and 392 also carries
// other refusals (sipeerguard, sitablestate), so only this exact message may
// keep a session.
func TestIndexerQuarantinedMessage(t *testing.T) {
	if got := IndexerQuarantinedMessage("net1.events"); got != "storage_integrity: the indexer that owns table net1.events is quarantined; writes to it are refused until the indexer is released (not retryable)" {
		t.Fatalf("IndexerQuarantinedMessage = %q", got)
	}
	if !IsIndexerQuarantinedMessage(IndexerQuarantinedMessage("net1.events")) {
		t.Fatal("IsIndexerQuarantinedMessage rejected its own message")
	}
	if !IsIndexerQuarantinedMessage(IndexerQuarantinedMessage("net1.events") + chproto.SeqUnspentSuffix) {
		t.Fatal("IsIndexerQuarantinedMessage must accept the marker suffix")
	}
	for _, msg := range []string{
		IndexerQuarantinedMessage(""),
		IndexerQuarantinedMessage("net1 events"),
		IndexerQuarantinedMessage("net1.events\t"),
		TableNoLongerAcceptsWritesMessage("net1.events"),
		SourceUnavailableMessage("net1.events"),
		"storage_integrity: the indexer that owns table net1.events is quarantined",
		"storage_integrity: table net1.events was refused: indexer_quarantined: storage-integrity indexer 1 is quarantined",
	} {
		if IsIndexerQuarantinedMessage(msg) {
			t.Fatalf("IsIndexerQuarantinedMessage(%q) = true, want false", msg)
		}
	}
	quarantined := IndexerQuarantinedMessage("net1.events")
	if IsTableNoLongerAcceptsWritesMessage(quarantined) || IsSourceUnavailableMessage(quarantined) || IsTableActivatingMessage(quarantined) {
		t.Fatal("the indexer-quarantined refusal must not match the other refusals")
	}
}

// TestTableRefusedMessageIsTheSitablestateText pins the text sitablestate
// answers for a Refused table (its plugin_test pins the same bytes from the
// gate's side), so the agent's read-side matcher and the gate cannot drift.
func TestTableRefusedMessageIsTheSitablestateText(t *testing.T) {
	for _, tc := range []struct{ id, code, reason, want string }{
		{"net1.events", "SCHEMA_INVALID", "bad column", "storage_integrity: table net1.events was refused: SCHEMA_INVALID: bad column"},
		{"net1.events", "indexer_quarantined", "storage-integrity indexer 1 is quarantined", "storage_integrity: table net1.events was refused: indexer_quarantined: storage-integrity indexer 1 is quarantined"},
		{"db1.t", "column_type", "column b", "storage_integrity: table db1.t was refused: column_type: column b"},
	} {
		if got := TableRefusedMessage(tc.id, tc.code, tc.reason); got != tc.want {
			t.Fatalf("TableRefusedMessage(%q, %q, %q) = %q, want %q", tc.id, tc.code, tc.reason, got, tc.want)
		}
	}
}

// TestIsIndexerQuarantinedReadMessage: the agent fails a read over only on
// the exact refusal a quarantined owner's host answers for its tables (spec
// 2026-10-14 §11, Plan S3-C4 K46), never on another 392, on another refused
// code or on the arbiter's write-side quarantine refusal.
func TestIsIndexerQuarantinedReadMessage(t *testing.T) {
	read := TableRefusedMessage("net1.events", "indexer_quarantined", "storage-integrity indexer 1 is quarantined")
	for _, msg := range []string{
		read,
		read + chproto.SeqUnspentSuffix,
		"  " + read + "  ",
		TableRefusedMessage("db.t", "indexer_quarantined", "x"),
	} {
		if !IsIndexerQuarantinedReadMessage(msg) {
			t.Fatalf("IsIndexerQuarantinedReadMessage(%q) = false, want true", msg)
		}
	}
	for _, msg := range []string{
		"",
		TableRefusedMessage("", "indexer_quarantined", "storage-integrity indexer 1 is quarantined"),
		TableRefusedMessage("net1 events", "indexer_quarantined", "storage-integrity indexer 1 is quarantined"),
		TableRefusedMessage("net1.events\t", "indexer_quarantined", "storage-integrity indexer 1 is quarantined"),
		TableRefusedMessage("net1.events", "indexer_quarantined", ""),
		TableRefusedMessage("net1.events", "SCHEMA_INVALID", "bad column"),
		TableRefusedMessage("net1.events", "INDEXER_QUARANTINED", "storage-integrity indexer 1 is quarantined"),
		IndexerQuarantinedMessage("net1.events"),
		"storage_integrity: table net1.events was refused: indexer_quarantined",
		"storage_integrity: table net1.events is pending activation (retryable)",
		"DB::Exception: storage_integrity: table net1.events was refused: indexer_quarantined: storage-integrity indexer 1 is quarantined",
	} {
		if IsIndexerQuarantinedReadMessage(msg) {
			t.Fatalf("IsIndexerQuarantinedReadMessage(%q) = true, want false", msg)
		}
	}
	if IsIndexerQuarantinedMessage(read) || IsTableActivatingMessage(read) || IsTableNoLongerAcceptsWritesMessage(read) || IsSourceUnavailableMessage(read) {
		t.Fatal("the read-side quarantine refusal must not match a session-preserving ingress refusal")
	}
}

// TestVerifiersUnavailableMessage pins the exact spec 2026-10-14 §7.3 text
// (plan S3-E1 contract §40); the relay's deferred-lane classifier depends on
// it, and 733 also carries other refusals, so only this exact message may keep
// a session.
func TestVerifiersUnavailableMessage(t *testing.T) {
	if got := VerifiersUnavailableMessage("net1.events"); got != "storage_integrity: the verifiers of table net1.events are not available yet; retry shortly (retryable)" {
		t.Fatalf("VerifiersUnavailableMessage = %q", got)
	}
	if !IsVerifiersUnavailableMessage(VerifiersUnavailableMessage("net1.events")) {
		t.Fatal("IsVerifiersUnavailableMessage rejected its own message")
	}
	if !IsVerifiersUnavailableMessage(VerifiersUnavailableMessage("net1.events") + chproto.SeqUnspentSuffix) {
		t.Fatal("IsVerifiersUnavailableMessage must accept the marker suffix")
	}
	for _, msg := range []string{
		"",
		VerifiersUnavailableMessage(""),
		VerifiersUnavailableMessage("net1 events"),
		VerifiersUnavailableMessage("net1.events\t"),
		SourceUnavailableMessage("net1.events"),
		TableActivatingMessage("net1.events"),
		CopiesBackpressureMessage("net1.events"),
		"storage_integrity: the verifiers of table net1.events are not available yet",
		"DB::Exception: " + VerifiersUnavailableMessage("net1.events"),
	} {
		if IsVerifiersUnavailableMessage(msg) {
			t.Fatalf("IsVerifiersUnavailableMessage(%q) = true, want false", msg)
		}
	}
	unavailable := VerifiersUnavailableMessage("net1.events")
	if IsSourceUnavailableMessage(unavailable) || IsTableActivatingMessage(unavailable) || IsTableNoLongerAcceptsWritesMessage(unavailable) ||
		IsIndexerQuarantinedMessage(unavailable) || IsCopiesBackpressureMessage(unavailable) {
		t.Fatal("the verifiers-unavailable refusal must not match the other refusals")
	}
}

// TestCopiesBackpressureMessage pins the exact spec 2026-10-14 §9.3 text (plan
// S3-E1 K59, contract §40). It starts with the back-pressure prefix, so the
// relay's 252 rule keeps the session without a matcher of its own; the
// matcher still tells it apart from local part back-pressure.
func TestCopiesBackpressureMessage(t *testing.T) {
	const want = "storage_integrity: back-pressure: table net1.events waits for its replica copies to catch up; retry later (retryable)"
	if got := CopiesBackpressureMessage("net1.events"); got != want {
		t.Fatalf("CopiesBackpressureMessage = %q, want %q", got, want)
	}
	if !IsCopiesBackpressureMessage(CopiesBackpressureMessage("net1.events")) {
		t.Fatal("IsCopiesBackpressureMessage rejected its own message")
	}
	if !IsCopiesBackpressureMessage(CopiesBackpressureMessage("net1.events") + chproto.SeqUnspentSuffix) {
		t.Fatal("IsCopiesBackpressureMessage must accept the marker suffix")
	}
	for _, msg := range []string{
		"",
		CopiesBackpressureMessage(""),
		CopiesBackpressureMessage("net1 events"),
		CopiesBackpressureMessage("net1.events\t"),
		"storage_integrity: back-pressure: retry later",
		"storage_integrity: back-pressure: hg_unsafe.net1__events partition p_us has 2400 active parts (soft limit 2400); retry later",
		"storage_integrity: back-pressure: table net1.events waits for its replica copies to catch up",
		VerifiersUnavailableMessage("net1.events"),
		SourceUnavailableMessage("net1.events"),
	} {
		if IsCopiesBackpressureMessage(msg) {
			t.Fatalf("IsCopiesBackpressureMessage(%q) = true, want false", msg)
		}
	}
	backpressure := CopiesBackpressureMessage("net1.events")
	if IsVerifiersUnavailableMessage(backpressure) || IsSourceUnavailableMessage(backpressure) || IsTableActivatingMessage(backpressure) ||
		IsTableNoLongerAcceptsWritesMessage(backpressure) || IsIndexerQuarantinedMessage(backpressure) {
		t.Fatal("the copies back-pressure refusal must not match the other refusals")
	}
}

// TestWriteBudgetExceededMessage: the two
// shapes of the arbiter's write-budget refusal, the retry hint rounded up to
// whole seconds, and an exact recognizer that the ingress's own account
// quota message does not match.
func TestWriteBudgetExceededMessage(t *testing.T) {
	account := WriteBudgetExceededMessage("0xabc", "bytes", 1500*time.Millisecond)
	if account != "storage_integrity: account 0xabc exceeded its network write budget (bytes); retry in 2s (retryable)" {
		t.Fatalf("account message = %q", account)
	}
	total := WriteBudgetExceededMessage("", "statements", 0)
	if total != "storage_integrity: the network write budget is exhausted (statements); retry in 1s (retryable)" {
		t.Fatalf("total message = %q", total)
	}
	for msg, want := range map[string]bool{
		account: true, total: true, account + chproto.SeqUnspentSuffix: true,
		WriteBudgetExceededMessage("0x a", "bytes", time.Minute):        false,
		WriteBudgetExceededMessage("0xabc", "rows", time.Minute):        false,
		AccountQuotaExceededMessage("0xabc", "statements", time.Minute): false,
		"prefix " + account:                       false,
		strings.TrimSuffix(total, " (retryable)"): false,
	} {
		if got := IsWriteBudgetExceededMessage(msg); got != want {
			t.Errorf("IsWriteBudgetExceededMessage(%q) = %v, want %v", msg, got, want)
		}
	}
}
