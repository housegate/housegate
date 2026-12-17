package chproto

import (
	"errors"
	"fmt"
	"testing"
)

func TestClientError_UnwrapsAndFormats(t *testing.T) {
	cause := errors.New("partition p_2026 has 2400 active parts")
	clientErr := &ClientError{Code: CodeTooManyParts, Message: "storage_integrity: back-pressure: retry later", Err: cause}
	wrapped := fmt.Errorf("storage_integrity admission rejected for s1: %w", clientErr)
	var got *ClientError
	if !errors.As(wrapped, &got) || got.Code != 252 {
		t.Fatalf("errors.As failed or code=%d", got.Code)
	}
	if !errors.Is(wrapped, cause) {
		t.Fatal("ClientError must unwrap to its cause")
	}
	if clientErr.Error() != "storage_integrity: back-pressure: retry later: partition p_2026 has 2400 active parts" {
		t.Fatalf("Error() = %q", clientErr.Error())
	}
	if (&ClientError{Code: 1, Message: "m"}).Error() != "m" {
		t.Fatal("Error() without cause must be the message alone")
	}
}

func TestKeepsSession(t *testing.T) {
	throttle := &ClientError{Code: CodeTooManyParts, Message: "storage_integrity: back-pressure: retry later", KeepSession: true}
	if !KeepsSession(fmt.Errorf("wrapped: %w", throttle)) {
		t.Fatal("a wrapped KeepSession ClientError must be recognised")
	}
	if KeepsSession(&ClientError{Code: 403, Message: "denied"}) {
		t.Fatal("an ordinary ClientError must not keep the session")
	}
	if KeepsSession(errors.New("boom")) {
		t.Fatal("a plain error must not keep the session")
	}
	if KeepsSession(nil) {
		t.Fatal("nil must not keep the session")
	}
}

func TestMarkSeqUnspent(t *testing.T) {
	plain := errors.New("refused")
	if IsSeqUnspent(plain) {
		t.Fatal("unmarked error reported unspent")
	}
	marked := MarkSeqUnspent(plain)
	if !IsSeqUnspent(marked) || marked.Error() != "refused" || !errors.Is(marked, plain) {
		t.Fatalf("marked = %v (unspent=%v)", marked, IsSeqUnspent(marked))
	}
	if MarkSeqUnspent(marked) != marked {
		t.Fatal("MarkSeqUnspent must be idempotent")
	}
	if MarkSeqUnspent(nil) != nil {
		t.Fatal("MarkSeqUnspent(nil) must stay nil")
	}
	keep := &ClientError{Code: CodeTooManyParts, Message: "storage_integrity: back-pressure: retry later", KeepSession: true}
	wrapped := fmt.Errorf("strict: %w", MarkSeqUnspent(keep))
	if !IsSeqUnspent(wrapped) || !KeepsSession(wrapped) {
		t.Fatal("marking must not hide the wrapped ClientError")
	}
	if !IsSeqUnspent(&ClientError{Code: 497, Message: "x", SeqUnspent: true}) {
		t.Fatal("ClientError.SeqUnspent must count as marked")
	}
}

func TestSeqUnspentSuffixHelpers(t *testing.T) {
	const refusal = "table db1.t is busy; retry shortly"
	msg := refusal + SeqUnspentSuffix
	if !HasSeqUnspentSuffix(msg) || TrimSeqUnspentSuffix(msg) != refusal {
		t.Fatalf("suffix helpers on %q", msg)
	}
	if HasSeqUnspentSuffix("storage_integrity: refused") {
		t.Fatal("unsuffixed message reported the marker")
	}
}
