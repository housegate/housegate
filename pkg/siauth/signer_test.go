package siauth

import (
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/auth"
)

// nativeStatementSigner signs its own statement tokens. It embeds a relay
// signer, so it is an auth.CompactSigner as well: StatementSignerFor has to
// choose between the two.
type nativeStatementSigner struct {
	*auth.RelaySigner
	calls int
}

func (s *nativeStatementSigner) SignStatementV2(JWSStatementPayloadV2) (string, error) {
	s.calls++
	return "native", nil
}

// compactOnlySigner is a host's own signer: it is an auth.Signer and an
// auth.CompactSigner, not an *auth.RelaySigner, and it has no statement
// method of its own.
type compactOnlySigner struct{ relay *auth.RelaySigner }

func (s compactOnlySigner) Address() string                      { return s.relay.Address() }
func (s compactOnlySigner) SignToken(sql string) (string, error) { return s.relay.SignToken(sql) }
func (s compactOnlySigner) SignCompactJWS(payload any) (string, error) {
	return s.relay.SignCompactJWS(payload)
}

// plainSigner is an auth.Signer and nothing more.
type plainSigner struct{}

func (plainSigner) Address() string                  { return "0x0000000000000000000000000000000000000001" }
func (plainSigner) SignToken(string) (string, error) { return "", nil }

func TestStatementSignerFor_PrefersNativeImplementation(t *testing.T) {
	relay, err := auth.NewRelaySigner(statementV2TestKey)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	native := &nativeStatementSigner{RelaySigner: relay}
	if _, ok := auth.Signer(native).(auth.CompactSigner); !ok {
		t.Fatal("the native signer must also be a compact signer for this test to mean anything")
	}

	got, err := StatementSignerFor(native)
	if err != nil {
		t.Fatalf("StatementSignerFor: %v", err)
	}
	if got != StatementSignerV2(native) {
		t.Fatalf("StatementSignerFor returned %T, want the signer it was given", got)
	}
	token, err := got.SignStatementV2(statementV2Fixture(relay.Address()))
	if err != nil || token != "native" || native.calls != 1 {
		t.Fatalf("SignStatementV2 = %q, %v with %d native calls; want the native implementation to sign", token, err, native.calls)
	}
}

func TestStatementSignerFor_WrapsCompactSigner(t *testing.T) {
	relay, err := auth.NewRelaySigner(statementV2TestKey)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}

	got, err := StatementSignerFor(relay)
	if err != nil {
		t.Fatalf("StatementSignerFor: %v", err)
	}
	if _, ok := got.(*Signer); !ok {
		t.Fatalf("StatementSignerFor returned %T, want *Signer", got)
	}
	if got.Address() != relay.Address() {
		t.Fatalf("Address = %q, want the relay signer's %q", got.Address(), relay.Address())
	}

	// The wrapper signs what NewSigner signs: signing is deterministic, so a
	// fixed payload gives one token.
	payload := statementV2Fixture(relay.Address())
	token, err := got.SignStatementV2(payload)
	if err != nil {
		t.Fatalf("SignStatementV2: %v", err)
	}
	direct, err := NewSigner(relay).SignStatementV2(payload)
	if err != nil {
		t.Fatalf("NewSigner(relay).SignStatementV2: %v", err)
	}
	if token != direct {
		t.Fatal("StatementSignerFor(relay) and NewSigner(relay) signed different tokens for one payload")
	}
	validator := NewValidator(auth.NewEthValidator([]string{relay.Address()}, 100*365*24*time.Hour, true, false, "", nil))
	if recovered, err := validator.ValidateStatementV2(token, payload); err != nil || recovered != relay.Address() {
		t.Fatalf("ValidateStatementV2 = %q, %v; want %q", recovered, err, relay.Address())
	}
}

// A signer that is only an auth.CompactSigner gets the same wrapper as the
// relay signer. Before the statement lanes had a package of their own such a
// signer was refused, because only *auth.RelaySigner had the statement method.
func TestStatementSignerFor_WrapsHostCompactSigner(t *testing.T) {
	relay, err := auth.NewRelaySigner(statementV2TestKey)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	host := compactOnlySigner{relay: relay}
	if _, ok := auth.Signer(host).(StatementSignerV2); ok {
		t.Fatal("the host signer must not sign statements itself for this test to mean anything")
	}

	got, err := StatementSignerFor(host)
	if err != nil {
		t.Fatalf("StatementSignerFor: %v", err)
	}
	if _, ok := got.(*Signer); !ok {
		t.Fatalf("StatementSignerFor returned %T, want *Signer", got)
	}
	payload := statementV2Fixture(relay.Address())
	token, err := got.SignStatementV2(payload)
	if err != nil {
		t.Fatalf("SignStatementV2: %v", err)
	}
	direct, err := NewSigner(relay).SignStatementV2(payload)
	if err != nil {
		t.Fatalf("NewSigner(relay).SignStatementV2: %v", err)
	}
	if token != direct {
		t.Fatal("the wrapped host signer and the relay signer signed different tokens for one payload and key")
	}
}

func TestStatementSignerFor_RefusesPlainSigner(t *testing.T) {
	got, err := StatementSignerFor(plainSigner{})
	if err == nil {
		t.Fatalf("StatementSignerFor accepted a signer that is neither a statement signer nor a compact signer: %T", got)
	}
	if got != nil {
		t.Fatalf("StatementSignerFor returned %T with an error, want nil", got)
	}
	for _, want := range []string{"siauth.plainSigner", "siauth.StatementSignerV2", "auth.CompactSigner"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not name %s", err, want)
		}
	}
}
