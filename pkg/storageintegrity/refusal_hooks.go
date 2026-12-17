package storageintegrity

import (
	"strings"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
)

// MarkUnspentIfSigned flags a pre-submission refusal of a signed SI statement
// as provably unspent (spec 2026-10-09 §6.6 (1)): submission to the arbiter
// happens only inside OnQueryInputCompleteStrict, so no refusal raised before
// it can have spent the coordinate. The caller guarantees that nothing of q has
// reached that hook. A query without a statement token is not a signed
// statement, and its refusal is returned unchanged.
//
// It is the proxy.Server.MarkPreInputRefusal of a storage-integrity build.
func MarkUnspentIfSigned(q *chproto.Query, err error) error {
	if err == nil || q == nil {
		return err
	}
	for _, setting := range q.Settings {
		if setting.Key == auth.StatementTokenSettingKey {
			return chproto.MarkSeqUnspent(err)
		}
	}
	return err
}

// KeepsSessionOnIngressRefusal recognises the on-wire projection
// of a KeepSession ClientError. The ClickHouse Exception frame has no metadata
// bit for this property, so the contract is deliberately narrower than the
// codes alone: only Housegate's storage-integrity ingress refusals qualify —
// code 252 with the back-pressure prefix (local part pressure, and the
// arbiter's strict-mode COPIES_BACKPRESSURE: the copy floor holds the table's
// cleanup, spec 2026-10-14 §9.3), code 733 with the exact table-activation
// message (a newly Active table whose merge latch is not asserted yet), the
// exact source-unavailable message (the arbiter's SOURCE_UNAVAILABLE: the
// table's owning indexer has no registered, Active SNode yet, spec 2026-10-10
// §6.4) or the exact verifiers-unavailable message (the arbiter's
// VERIFIERS_UNAVAILABLE: the eligible ring of the table's group holds fewer
// than three verifiers, spec 2026-10-14 §7.3), and code 392 with the exact
// spec §9.6 "no longer accepts writes" message (the table retired before the
// arbiter sequenced the statement) or the exact indexer-quarantined message
// (the arbiter's INDEXER_QUARANTINED: the table's owning SI indexer is
// quarantined, spec 2026-10-10 §7.4), and code 201 with the exact write-budget
// message (the arbiter's ACCOUNT_BUDGET_EXCEEDED; the ingress's own per-account
// quota refusal, raised before the payload is read, keeps its other message and
// is not matched here). All are raised only after the server consumed the
// complete staged input. A native ClickHouse TOO_MANY_PARTS, the other 733/392
// lifecycle refusals (392 is also sipeerguard's and sitablestate's code), or
// any other late payload exception stays fail-closed because it does not
// prove the INSERT stream was fully consumed.
//
// It is the proxy.Server.KeepsSessionOnException of a storage-integrity build.
func KeepsSessionOnIngressRefusal(exc *chproto.Exception) bool {
	if exc == nil {
		return false
	}
	message := chproto.TrimSeqUnspentSuffix(exc.Message)
	switch int32(exc.Code) {
	case chproto.CodeTooManyParts:
		return strings.HasPrefix(message, "storage_integrity: back-pressure:")
	case chproto.CodeTableIsBeingRestarted:
		return IsTableActivatingMessage(message) || IsSourceUnavailableMessage(message) ||
			IsVerifiersUnavailableMessage(message)
	case chproto.CodeQueryIsProhibited:
		return IsTableNoLongerAcceptsWritesMessage(message) || IsIndexerQuarantinedMessage(message)
	case chproto.CodeQuotaExceeded:
		return IsWriteBudgetExceededMessage(message)
	default:
		return false
	}
}
