package chproto

import (
	"errors"
	"strings"
)

// CodeTooManyParts is ClickHouse error code 252 (TOO_MANY_PARTS). Existing
// clients already treat it as retryable.
const CodeTooManyParts int32 = 252

// How the messages of two refusals start that a server makes before a statement
// reaches ClickHouse: the rewriter's (rewriter.RejectedError) and the commit
// gate's. Their code, 403, is also one of ClickHouse's own errors, whose messages
// start with DB::Exception. An agent takes a message with such a start for the
// proof that the statement never ran, whatever the version of the server, so
// neither may change.
const (
	RewriterRefusalPrefix   = "rewriter rejected SQL (code="
	CommitGateRefusalPrefix = "commitgate ("
)

// ClickHouse error codes a plugin may give a ClientError. None of them is the
// 252 back-pressure or the 403 generic plugin rejection, and neither ClickHouse
// client treats them specially.
const (
	// CodeUnknownTable is UNKNOWN_TABLE.
	CodeUnknownTable int32 = 60
	// CodeQueryIsProhibited is QUERY_IS_PROHIBITED: a non-retryable refusal.
	CodeQueryIsProhibited int32 = 392
	// CodeTableIsBeingRestarted is TABLE_IS_BEING_RESTARTED: the table exists
	// but is temporarily unavailable, so the refusal is retryable.
	CodeTableIsBeingRestarted int32 = 733
	// CodeAccessDenied is ACCESS_DENIED: the user lacks the right to do this.
	CodeAccessDenied int32 = 497
	// CodeQuotaExceeded is QUOTA_EXCEEDED: the user is over a quota and may
	// retry later.
	CodeQuotaExceeded int32 = 201
	// CodeNetworkError is NETWORK_ERROR: a server the query needs could not be
	// found or reached.
	CodeNetworkError int32 = 210
)

// ClientError lets a plugin choose the ClickHouse exception code and exact
// client-facing message. Err remains the server-side cause and is not sent.
type ClientError struct {
	Code    int32
	Message string
	Err     error
	// KeepSession marks a rejection that ends the current query at a clean
	// packet boundary without tearing down the client connection.
	KeepSession bool
	// SeqUnspent marks a refusal that provably leaves the statement's
	// client_seq coordinate unspent (spec 2026-10-09 §6.6). Relay renders it
	// as SeqUnspentSuffix; the agent returns the seq to its free list.
	SeqUnspent bool
}

func (e *ClientError) Error() string {
	if e.Err != nil {
		return e.Message + ": " + e.Err.Error()
	}
	return e.Message
}

func (e *ClientError) Unwrap() error { return e.Err }

// KeepsSession reports whether err wraps a session-preserving ClientError.
func KeepsSession(err error) bool {
	var clientErr *ClientError
	return errors.As(err, &clientErr) && clientErr.KeepSession
}

// SeqUnspentSuffix is appended, once, to the client message of every refusal
// that provably left the client_seq coordinate unspent (spec 2026-10-09 D16).
// The agent matches it to recycle the seq; nothing else may emit it.
const SeqUnspentSuffix = " [client_seq unspent]"

type seqUnspentError struct{ err error }

func (e *seqUnspentError) Error() string { return e.err.Error() }
func (e *seqUnspentError) Unwrap() error { return e.err }

// MarkSeqUnspent flags err as a provably-unspent refusal. It wraps without
// changing the text, so the flag survives further %w wrapping and every
// errors.As on the wrapped chain still works.
func MarkSeqUnspent(err error) error {
	if err == nil || IsSeqUnspent(err) {
		return err
	}
	return &seqUnspentError{err: err}
}

// IsSeqUnspent reports whether err carries the unspent flag, either through
// MarkSeqUnspent or a ClientError with SeqUnspent set.
func IsSeqUnspent(err error) bool {
	var marked *seqUnspentError
	if errors.As(err, &marked) {
		return true
	}
	var clientErr *ClientError
	return errors.As(err, &clientErr) && clientErr.SeqUnspent
}

// HasSeqUnspentSuffix reports whether a rendered Exception message carries
// the marker.
func HasSeqUnspentSuffix(message string) bool {
	return strings.HasSuffix(strings.TrimSpace(message), SeqUnspentSuffix)
}

// TrimSeqUnspentSuffix removes one trailing marker; message matchers compare
// the text before it.
func TrimSeqUnspentSuffix(message string) string {
	return strings.TrimSuffix(strings.TrimSpace(message), SeqUnspentSuffix)
}
