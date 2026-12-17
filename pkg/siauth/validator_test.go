package siauth

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/auth"
)

// TestValidator_ReadsLiveAllowlist pins that a Validator keeps no copy of the
// auth.EthValidator: an allowlist set on it after NewValidator is honoured by
// every lane on its next call. The allowlist is replaced, not edited in place,
// so that a Validator holding a shallow copy of the EthValidator (which would
// share the old map) fails here.
func TestValidator_ReadsLiveAllowlist(t *testing.T) {
	relay, err := auth.NewRelaySigner(statementV2TestKey)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	signer := NewSigner(relay)
	account := relay.Address()

	eth := auth.NewEthValidator([]string{"0x0000000000000000000000000000000000000001"}, time.Minute, true, false, "", nil)
	validator := NewValidator(eth)

	statementV2 := statementV2Fixture(account)
	statementV2.Iat = 0
	statementV2Token, err := signer.SignStatementV2(statementV2)
	if err != nil {
		t.Fatalf("SignStatementV2: %v", err)
	}
	statementV3 := statementV3Payload(t)
	statementV3.Iat = 0
	statementV3Token, err := signer.SignStatementV3(statementV3)
	if err != nil {
		t.Fatalf("SignStatementV3: %v", err)
	}
	control := snapshotQueryControlFixture(account)
	controlToken, err := signer.SignSnapshotQueryControl(control)
	if err != nil {
		t.Fatalf("SignSnapshotQueryControl: %v", err)
	}
	controlV2 := snapshotQueryControlV2Fixture(account)
	controlV2Token, err := signer.SignSnapshotQueryControlV2(controlV2)
	if err != nil {
		t.Fatalf("SignSnapshotQueryControlV2: %v", err)
	}

	lanes := []struct {
		name     string
		validate func() (string, error)
	}{
		{"statement v2", func() (string, error) { return validator.ValidateStatementV2(statementV2Token, statementV2) }},
		{"statement v3", func() (string, error) { return validator.ValidateStatementV3(statementV3Token, statementV3) }},
		{"control v1", func() (string, error) { return validator.ValidateSnapshotQueryControl(controlToken, control) }},
		{"control v2", func() (string, error) { return validator.ValidateSnapshotQueryControlV2(controlV2Token, controlV2) }},
	}

	for _, lane := range lanes {
		if _, err := lane.validate(); err == nil || !strings.Contains(err.Error(), "not in allowlist") {
			t.Fatalf("%s before the address is allowed: err = %v, want an allowlist refusal", lane.name, err)
		}
	}

	eth.AllowedAddresses = map[string]bool{account: true}

	for _, lane := range lanes {
		if got, err := lane.validate(); err != nil || got != account {
			t.Fatalf("%s after the address is allowed: got %q, %v; want %q", lane.name, got, err, account)
		}
	}
}

// TestValidator_ReadsLiveMaxTokenAge pins the other value a lane reads: a
// MaxTokenAge changed on the auth.EthValidator after NewValidator decides the
// next call.
func TestValidator_ReadsLiveMaxTokenAge(t *testing.T) {
	relay, err := auth.NewRelaySigner(statementV2TestKey)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	account := relay.Address()
	eth := auth.NewEthValidator([]string{account}, time.Minute, true, false, "", nil)
	validator := NewValidator(eth)

	payload := statementV2Fixture(account)
	payload.Iat = time.Now().Add(-10 * time.Minute).Unix()
	token, err := NewSigner(relay).SignStatementV2(payload)
	if err != nil {
		t.Fatalf("SignStatementV2: %v", err)
	}

	if _, err := validator.ValidateStatementV2(token, payload); err == nil || !strings.Contains(err.Error(), "statement token expired") {
		t.Fatalf("a ten-minute-old token under a one-minute limit: err = %v, want an expiry refusal", err)
	}
	eth.MaxTokenAge = time.Hour
	if got, err := validator.ValidateStatementV2(token, payload); err != nil || got != account {
		t.Fatalf("the same token under a one-hour limit: got %q, %v; want %q", got, err, account)
	}
}

// TestValidator_ForwardsQueryValidation pins that the two query methods add
// nothing: for an accepted token, a wrong purpose and a missing token they
// return what the auth.EthValidator returns.
func TestValidator_ForwardsQueryValidation(t *testing.T) {
	relay, err := auth.NewRelaySigner(statementV2TestKey)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	eth := auth.NewEthValidator([]string{relay.Address()}, time.Minute, true, false, "", nil)
	validator := NewValidator(eth)

	const sql = "SELECT 1"
	token, err := relay.SignTokenWithPurpose(sql, "lane-a")
	if err != nil {
		t.Fatalf("SignTokenWithPurpose: %v", err)
	}
	signed := auth.QueryMeta{SQL: sql, Settings: map[string]string{auth.AuthTokenSettingKey: token}}
	unsigned := auth.QueryMeta{SQL: sql, Settings: map[string]string{}}
	ctx := context.Background()

	same := func(name string, got auth.ValidationResult, gotErr error, want auth.ValidationResult, wantErr error) {
		t.Helper()
		if got != want {
			t.Fatalf("%s: result %+v, the EthValidator returns %+v", name, got, want)
		}
		if (gotErr == nil) != (wantErr == nil) || (gotErr != nil && gotErr.Error() != wantErr.Error()) {
			t.Fatalf("%s: error %v, the EthValidator returns %v", name, gotErr, wantErr)
		}
	}

	got, gotErr := validator.ValidateQuery(ctx, signed)
	want, wantErr := eth.ValidateQuery(ctx, signed)
	same("ValidateQuery", got, gotErr, want, wantErr)
	if gotErr != nil || got.Address == "" {
		t.Fatalf("ValidateQuery of a valid token: %+v, %v; want it accepted", got, gotErr)
	}

	got, gotErr = validator.ValidateQuery(ctx, unsigned)
	want, wantErr = eth.ValidateQuery(ctx, unsigned)
	same("ValidateQuery without a token", got, gotErr, want, wantErr)
	if gotErr == nil {
		t.Fatal("ValidateQuery without a token was accepted")
	}

	got, gotErr = validator.ValidateQueryPurpose(ctx, signed, "lane-a")
	want, wantErr = eth.ValidateQueryPurpose(ctx, signed, "lane-a")
	same("ValidateQueryPurpose", got, gotErr, want, wantErr)
	if gotErr != nil {
		t.Fatalf("ValidateQueryPurpose with the token's purpose: %v", gotErr)
	}

	got, gotErr = validator.ValidateQueryPurpose(ctx, signed, "lane-b")
	want, wantErr = eth.ValidateQueryPurpose(ctx, signed, "lane-b")
	same("ValidateQueryPurpose with another purpose", got, gotErr, want, wantErr)
	if gotErr == nil {
		t.Fatal("ValidateQueryPurpose accepted a token of another purpose")
	}
}
