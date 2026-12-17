package storageintegrity

import (
	"errors"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
)

// TestKeepsSessionOnIngressRefusal pins the narrow wire contract: only the
// refusals of Housegate's own storage-integrity ingress that
// KeepsSessionOnIngressRefusal lists preserve the session; every other late
// payload exception, including the other 733 lifecycle refusals and a native
// TOO_MANY_PARTS, stays fatal.
func TestKeepsSessionOnIngressRefusal(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int32
		msg  string
		want bool
	}{
		{"back-pressure", chproto.CodeTooManyParts, "storage_integrity: back-pressure: retry later", true},
		{"table activating", chproto.CodeTableIsBeingRestarted, TableActivatingMessage("net1.events"), true},
		{"native too many parts", chproto.CodeTooManyParts, "Too many parts (300)", false},
		{"activation text under 252", chproto.CodeTooManyParts, TableActivatingMessage("net1.events"), false},
		{"pending activation", chproto.CodeTableIsBeingRestarted, "storage_integrity: table net1.events is pending activation (retryable)", false},
		{"native table restarting", chproto.CodeTableIsBeingRestarted, "Table db.t is being restarted", false},
		{"no table id", chproto.CodeTableIsBeingRestarted, TableActivatingMessage(""), false},
		{"activation id with whitespace", chproto.CodeTableIsBeingRestarted, TableActivatingMessage("net1 events"), false},
		{"no longer accepts writes", chproto.CodeQueryIsProhibited, TableNoLongerAcceptsWritesMessage("net1.events"), true},
		{"no longer accepts writes under 733", chproto.CodeTableIsBeingRestarted, TableNoLongerAcceptsWritesMessage("net1.events"), false},
		{"activation under 392", chproto.CodeQueryIsProhibited, TableActivatingMessage("net1.events"), false},
		{"source unavailable", chproto.CodeTableIsBeingRestarted, SourceUnavailableMessage("net1.events"), true},
		{"source unavailable under 392", chproto.CodeQueryIsProhibited, SourceUnavailableMessage("net1.events"), false},
		{"source unavailable under 252", chproto.CodeTooManyParts, SourceUnavailableMessage("net1.events"), false},
		{"source unavailable without a table id", chproto.CodeTableIsBeingRestarted, SourceUnavailableMessage(""), false},
		{"indexer quarantined", chproto.CodeQueryIsProhibited, IndexerQuarantinedMessage("net1.events"), true},
		{"indexer quarantined under 733", chproto.CodeTableIsBeingRestarted, IndexerQuarantinedMessage("net1.events"), false},
		{"indexer quarantined under 252", chproto.CodeTooManyParts, IndexerQuarantinedMessage("net1.events"), false},
		{"indexer quarantined without a table id", chproto.CodeQueryIsProhibited, IndexerQuarantinedMessage(""), false},
		{"indexer quarantined id with whitespace", chproto.CodeQueryIsProhibited, IndexerQuarantinedMessage("net1 events"), false},
		{"verifiers unavailable", chproto.CodeTableIsBeingRestarted, VerifiersUnavailableMessage("net1.events"), true},
		{"verifiers unavailable under 392", chproto.CodeQueryIsProhibited, VerifiersUnavailableMessage("net1.events"), false},
		{"verifiers unavailable under 252", chproto.CodeTooManyParts, VerifiersUnavailableMessage("net1.events"), false},
		{"verifiers unavailable without a table id", chproto.CodeTableIsBeingRestarted, VerifiersUnavailableMessage(""), false},
		{"verifiers unavailable id with whitespace", chproto.CodeTableIsBeingRestarted, VerifiersUnavailableMessage("net1 events"), false},
		{"copies back-pressure", chproto.CodeTooManyParts, CopiesBackpressureMessage("net1.events"), true},
		{"copies back-pressure under 733", chproto.CodeTableIsBeingRestarted, CopiesBackpressureMessage("net1.events"), false},
		{"copies back-pressure under 392", chproto.CodeQueryIsProhibited, CopiesBackpressureMessage("net1.events"), false},
		{"peer guard refusal", chproto.CodeQueryIsProhibited, "storage_integrity: table net1.events is governed by storage integrity and must be read through its host indexer; connect with --database net1 or USE net1", false},
		{"quarantined host refused table", chproto.CodeQueryIsProhibited, "storage_integrity: table net1.events was refused: indexer_quarantined: storage-integrity indexer 1 is quarantined", false},
		{"refused", chproto.CodeQueryIsProhibited, "storage_integrity: table net1.events was refused: SCHEMA_INVALID: bad column", false},
		{"table state unavailable", chproto.CodeQueryIsProhibited, "storage_integrity: table state is unavailable for this query", false},
		{"governed create", chproto.CodeQueryIsProhibited, "storage_integrity: table net1.events is governed by storage integrity and cannot be created with data; create the table first, then INSERT", false},
		{"no longer accepts writes id with whitespace", chproto.CodeQueryIsProhibited, TableNoLongerAcceptsWritesMessage("net1 events"), false},
		{"account write budget", chproto.CodeQuotaExceeded, WriteBudgetExceededMessage("0xabc", "statements", time.Minute), true},
		{"network write budget", chproto.CodeQuotaExceeded, WriteBudgetExceededMessage("", "bytes", time.Minute), true},
		{"marked write budget", chproto.CodeQuotaExceeded, WriteBudgetExceededMessage("0xabc", "bytes", time.Second) + chproto.SeqUnspentSuffix, true},
		{"write budget under 252", chproto.CodeTooManyParts, WriteBudgetExceededMessage("0xabc", "statements", time.Minute), false},
		{"ingress account quota", chproto.CodeQuotaExceeded, AccountQuotaExceededMessage("0xabc", "statements", time.Second), false},
		{"native quota exceeded", chproto.CodeQuotaExceeded, "Quota for user `default` for 3600s has been exceeded", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exc := &chproto.Exception{Code: proto.Error(tc.code), Name: "DB::Exception", Message: tc.msg}
			if got := KeepsSessionOnIngressRefusal(exc); got != tc.want {
				t.Fatalf("KeepsSessionOnIngressRefusal(%d, %q) = %v, want %v", tc.code, tc.msg, got, tc.want)
			}
		})
	}
	if KeepsSessionOnIngressRefusal(nil) {
		t.Fatal("a missing Exception must not preserve the session")
	}
}

func TestSessionPreservingIngressException_AcceptsMarker(t *testing.T) {
	for _, exc := range []*chproto.Exception{
		{Code: proto.Error(chproto.CodeTooManyParts), Message: "storage_integrity: back-pressure: retry later" + chproto.SeqUnspentSuffix},
		{Code: proto.Error(chproto.CodeTableIsBeingRestarted), Message: TableActivatingMessage("db1.t") + chproto.SeqUnspentSuffix},
		{Code: proto.Error(chproto.CodeQueryIsProhibited), Message: TableNoLongerAcceptsWritesMessage("db1.t") + chproto.SeqUnspentSuffix},
		{Code: proto.Error(chproto.CodeTableIsBeingRestarted), Message: SourceUnavailableMessage("db1.t") + chproto.SeqUnspentSuffix},
		{Code: proto.Error(chproto.CodeQueryIsProhibited), Message: IndexerQuarantinedMessage("db1.t") + chproto.SeqUnspentSuffix},
		{Code: proto.Error(chproto.CodeTableIsBeingRestarted), Message: VerifiersUnavailableMessage("db1.t") + chproto.SeqUnspentSuffix},
		{Code: proto.Error(chproto.CodeTooManyParts), Message: CopiesBackpressureMessage("db1.t") + chproto.SeqUnspentSuffix},
	} {
		if !KeepsSessionOnIngressRefusal(exc) {
			t.Errorf("marked %d %q must stay session-preserving", exc.Code, exc.Message)
		}
	}
}

// MarkUnspentIfSigned recognises a signed statement by the setting that
// carries its token; the name is part of the wire contract with the agent.
func TestStatementTokenSettingMatchesAuth(t *testing.T) {
	const onTheWire = "SQL_x_statement_token"
	if auth.StatementTokenSettingKey != onTheWire {
		t.Fatalf("auth statement-token key %q drifted from %q", auth.StatementTokenSettingKey, onTheWire)
	}
	refusal := errors.New("refused")
	signed := &chproto.Query{Settings: []proto.Setting{{Key: onTheWire, Value: "'tok'", Custom: true}}}
	if !chproto.IsSeqUnspent(MarkUnspentIfSigned(signed, refusal)) {
		t.Fatal("a refusal of a signed statement must be marked unspent")
	}
	if got := MarkUnspentIfSigned(&chproto.Query{}, refusal); got != refusal {
		t.Fatalf("an unsigned statement's refusal = %v, want it unchanged", got)
	}
}
