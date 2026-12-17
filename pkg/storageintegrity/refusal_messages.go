package storageintegrity

import (
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/housegate/housegate/pkg/chproto"
)

// The client-facing messages of the storage-integrity refusals, and their
// matchers. A refusal's ClickHouse code says how to take it (spec 2026-09-24
// §7.4, spec 2026-10-09 R6):
//
//   - chproto.CodeUnknownTable: a Gone table reads as any missing table.
//   - chproto.CodeQueryIsProhibited: not retryable.
//   - chproto.CodeTableIsBeingRestarted: retryable.
//   - chproto.CodeTooManyParts: back-pressure, retryable.
//   - chproto.CodeAccessDenied: a write by a denylisted signer or owner, an
//     invalid operator relation, or a principal that is not a writer of the
//     database.
//   - chproto.CodeQuotaExceeded: a signed statement over its account's write
//     quota, refused before the payload is read (AccountQuotaExceededMessage),
//     or over the network write budget (WriteBudgetExceededMessage); retryable.

// AccountQuotaExceededMessage is the client-facing message of the retryable
// per-account write-quota refusal: account exhausted dimension ("statements"
// or "bytes") and may retry after retryAfter, rounded up to whole seconds.
func AccountQuotaExceededMessage(account, dimension string, retryAfter time.Duration) string {
	seconds := int64((retryAfter + time.Second - 1) / time.Second)
	if seconds < 1 {
		seconds = 1
	}
	return fmt.Sprintf("storage_integrity: account %s exceeded its write quota (%s); retry in %ds (retryable)", account, dimension, seconds)
}

// WriteBudgetExceededMessage is the client-facing message of the arbiter's
// retryable ACCOUNT_BUDGET_EXCEEDED: the signer account's share of the network
// write budget, or with an empty account the network-wide total, is exhausted
// in dimension ("statements" or "bytes"); the client may retry after
// retryAfter, rounded up to whole seconds. It is raised after the complete
// staged input was consumed, so unlike AccountQuotaExceededMessage it is
// session-preserving on the wire (IsWriteBudgetExceededMessage).
func WriteBudgetExceededMessage(account, dimension string, retryAfter time.Duration) string {
	seconds := int64((retryAfter + time.Second - 1) / time.Second)
	if seconds < 1 {
		seconds = 1
	}
	if account == "" {
		return fmt.Sprintf("%sthe network write budget is exhausted (%s); retry in %ds (retryable)", writeBudgetPrefix, dimension, seconds)
	}
	return fmt.Sprintf("%saccount %s exceeded its network write budget (%s); retry in %ds (retryable)", writeBudgetPrefix, account, dimension, seconds)
}

const writeBudgetPrefix = "storage_integrity: "

var writeBudgetMessagePattern = regexp.MustCompile(`^storage_integrity: (account [^\s]+ exceeded its network write budget|the network write budget is exhausted) \((statements|bytes)\); retry in [1-9][0-9]*s \(retryable\)$`)

// IsWriteBudgetExceededMessage reports whether message is exactly a
// WriteBudgetExceededMessage, ignoring a trailing SeqUnspentSuffix.
func IsWriteBudgetExceededMessage(message string) bool {
	return writeBudgetMessagePattern.MatchString(chproto.TrimSeqUnspentSuffix(message))
}

// Session-preserving storage-integrity table refusals. The ClickHouse
// Exception frame has no KeepSession bit, so KeepsSessionOnIngressRefusal
// recognises exactly these message shapes on the wire; the ingress builds them
// with the constructors here, so the two cannot drift.
//
//   - Table activation (controller ruling on plan B Task 7 minor 1): an
//     admission whose target has just become Active is refused, retryably with
//     chproto.CodeTableIsBeingRestarted, until the merge guard has asserted it.
//   - No longer accepts writes (spec 2026-09-24 §9.6): the table retired before
//     the arbiter sequenced the statement; refused non-retryably with
//     chproto.CodeQueryIsProhibited.
//   - Source unavailable (spec 2026-10-10 §6.4, §9): the arbiter refused the
//     statement because its table's owning indexer has no registered, Active
//     SNode yet; refused retryably with chproto.CodeTableIsBeingRestarted.
//   - Indexer quarantined (spec 2026-10-10 §7.4, §9): the arbiter refused the
//     statement because its table's owning SI indexer is quarantined; refused
//     non-retryably with chproto.CodeQueryIsProhibited until an authority releases
//     the indexer. Other refusals share 392, so only this exact message keeps
//     a session on the deferred lane.
//   - Verifiers unavailable (spec 2026-10-14 §7.3): the arbiter refused the
//     statement because the eligible ring of its table's group holds fewer
//     than three verifiers; refused retryably with chproto.CodeTableIsBeingRestarted.
//   - Copies back-pressure (spec 2026-10-14 §9.3, plan S3-E1 K59): in strict
//     mode the arbiter refused the statement because the copy floor holds its
//     table's cleanup above the uncleaned-parts bound; refused with
//     chproto.CodeTooManyParts, and the message starts with the back-pressure prefix
//     KeepsSessionOnIngressRefusal accepts under 252.
const (
	tableRefusalPrefix         = "storage_integrity: table "
	tableActivatingSuffix      = " is being activated; retry shortly (retryable)"
	tableNoLongerAcceptsSuffix = " no longer accepts writes"
	sourceUnavailablePrefix    = "storage_integrity: the source of table "
	sourceUnavailableSuffix    = " is not active yet; retry shortly (retryable)"
	indexerQuarantinedPrefix   = "storage_integrity: the indexer that owns table "
	indexerQuarantinedSuffix   = " is quarantined; writes to it are refused until the indexer is released (not retryable)"
	verifiersUnavailablePrefix = "storage_integrity: the verifiers of table "
	verifiersUnavailableSuffix = " are not available yet; retry shortly (retryable)"
	copiesBackpressurePrefix   = "storage_integrity: back-pressure: table "
	copiesBackpressureSuffix   = " waits for its replica copies to catch up; retry later (retryable)"
)

// TableActivatingMessage is the client-facing message of the retryable
// table-activation refusal for tableID.
func TableActivatingMessage(tableID string) string {
	return tableRefusalPrefix + tableID + tableActivatingSuffix
}

// IsTableActivatingMessage reports whether message is exactly a
// table-activation refusal for a non-empty, whitespace-free table id.
func IsTableActivatingMessage(message string) bool {
	return isTableRefusalMessage(message, tableActivatingSuffix)
}

// TableNoLongerAcceptsWritesMessage is the client-facing message of the
// non-retryable spec §9.6 refusal for tableID.
func TableNoLongerAcceptsWritesMessage(tableID string) string {
	return tableRefusalPrefix + tableID + tableNoLongerAcceptsSuffix
}

// IsTableNoLongerAcceptsWritesMessage reports whether message is exactly a
// §9.6 refusal for a non-empty, whitespace-free table id.
func IsTableNoLongerAcceptsWritesMessage(message string) bool {
	return isTableRefusalMessage(message, tableNoLongerAcceptsSuffix)
}

// SourceUnavailableMessage is the client-facing message of the retryable
// refusal of a statement whose table's source SNode is not Active yet (the
// arbiter's SOURCE_UNAVAILABLE, spec 2026-10-10 §6.4, §9).
func SourceUnavailableMessage(tableID string) string {
	return sourceUnavailablePrefix + tableID + sourceUnavailableSuffix
}

// IsSourceUnavailableMessage reports whether message is exactly a
// source-unavailable refusal for a non-empty, whitespace-free table id.
func IsSourceUnavailableMessage(message string) bool {
	return isRefusalMessage(message, sourceUnavailablePrefix, sourceUnavailableSuffix)
}

// IndexerQuarantinedMessage is the client-facing message of the non-retryable
// refusal of a statement whose table's owning SI indexer is quarantined (the
// arbiter's INDEXER_QUARANTINED, spec 2026-10-10 §7.4, §9).
func IndexerQuarantinedMessage(tableID string) string {
	return indexerQuarantinedPrefix + tableID + indexerQuarantinedSuffix
}

// IsIndexerQuarantinedMessage reports whether msg is exactly an
// indexer-quarantined refusal for a non-empty, whitespace-free table id.
func IsIndexerQuarantinedMessage(msg string) bool {
	return isRefusalMessage(msg, indexerQuarantinedPrefix, indexerQuarantinedSuffix)
}

// The read side of an indexer quarantine (spec 2026-10-10 §10): the owner's
// host reports each of its SI tables Refused with the host-synthesized code
// "indexer_quarantined", and sitablestate refuses every read and write of it
// with TableRefusedMessage. The agent fails such a read over to a replica
// host (spec 2026-10-14 §11, Plan S3-C4 K46). The text is never
// session-preserving: only the arbiter's write-side IndexerQuarantinedMessage
// keeps a deferred-lane session.
const (
	tableRefusedInfix           = " was refused: "
	indexerQuarantinedReadInfix = tableRefusedInfix + "indexer_quarantined: "
)

// TableRefusedMessage is the client-facing message of sitablestate's
// refusal of a Refused table: the arbiter's refused_code and refused_reason,
// or the host's code "indexer_quarantined" and its reason.
func TableRefusedMessage(tableID, code, reason string) string {
	return tableRefusalPrefix + tableID + tableRefusedInfix + code + ": " + reason
}

// IsIndexerQuarantinedReadMessage reports whether msg, without one trailing
// SeqUnspentSuffix, is exactly TableRefusedMessage(id, "indexer_quarantined",
// reason) for a non-empty, whitespace-free table id and a non-empty reason.
func IsIndexerQuarantinedReadMessage(msg string) bool {
	msg = chproto.TrimSeqUnspentSuffix(msg)
	if !strings.HasPrefix(msg, tableRefusalPrefix) {
		return false
	}
	rest := msg[len(tableRefusalPrefix):]
	end := strings.Index(rest, indexerQuarantinedReadInfix)
	if end <= 0 {
		return false
	}
	id, reason := rest[:end], rest[end+len(indexerQuarantinedReadInfix):]
	return strings.IndexFunc(id, unicode.IsSpace) < 0 && reason != ""
}

// VerifiersUnavailableMessage is the client-facing message of the retryable
// refusal of a statement whose table's group has fewer than three eligible
// verifiers (the arbiter's VERIFIERS_UNAVAILABLE, spec 2026-10-14 §7.3).
func VerifiersUnavailableMessage(tableID string) string {
	return verifiersUnavailablePrefix + tableID + verifiersUnavailableSuffix
}

// IsVerifiersUnavailableMessage reports whether message is exactly a
// verifiers-unavailable refusal for a non-empty, whitespace-free table id.
func IsVerifiersUnavailableMessage(message string) bool {
	return isRefusalMessage(message, verifiersUnavailablePrefix, verifiersUnavailableSuffix)
}

// CopiesBackpressureMessage is the client-facing message of the strict-mode
// back-pressure refusal of a statement whose table's cleanup waits for its
// replica copies (the arbiter's COPIES_BACKPRESSURE, spec 2026-10-14 §9.3,
// plan S3-E1 K59).
func CopiesBackpressureMessage(tableID string) string {
	return copiesBackpressurePrefix + tableID + copiesBackpressureSuffix
}

// IsCopiesBackpressureMessage reports whether message is exactly a
// copies back-pressure refusal for a non-empty, whitespace-free table id.
func IsCopiesBackpressureMessage(message string) bool {
	return isRefusalMessage(message, copiesBackpressurePrefix, copiesBackpressureSuffix)
}

func isTableRefusalMessage(message, suffix string) bool {
	return isRefusalMessage(message, tableRefusalPrefix, suffix)
}

func isRefusalMessage(message, prefix, suffix string) bool {
	message = chproto.TrimSeqUnspentSuffix(message)
	if !strings.HasPrefix(message, prefix) || !strings.HasSuffix(message, suffix) ||
		len(message) <= len(prefix)+len(suffix) {
		return false
	}
	id := message[len(prefix) : len(message)-len(suffix)]
	return strings.IndexFunc(id, unicode.IsSpace) < 0
}
