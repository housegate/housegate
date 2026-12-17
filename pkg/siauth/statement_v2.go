package siauth

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/log"
)

// StatementPurposeV2 is the JWSStatementPayloadV2.Purpose value.
const StatementPurposeV2 = "housegate-statement-v2"

// JWSStatementPayloadV2 is the signed payload of a storage-integrity
// statement token. Every field except Iat is bound: verifiers derive the
// expected value from the envelope and require exact equality.
type JWSStatementPayloadV2 struct {
	Purpose        string `json:"purpose"`
	Iat            int64  `json:"iat"`
	NetworkID      string `json:"network_id"`
	KeeperShardID  uint32 `json:"keeper_shard_id"`
	StatementID    string `json:"statement_id"`
	SQLHash        string `json:"sql_hash"`
	SettingsHash   string `json:"settings_hash"`
	SchemaHash     string `json:"schema_hash"`
	PayloadHash    string `json:"payload_hash"`
	PayloadLength  uint64 `json:"payload_length"`
	PayloadFormat  string `json:"payload_format"`
	ClientRevision uint32 `json:"client_revision"`
	TargetTableID  string `json:"target_table_id"`
	RowIDProfileID string `json:"row_id_profile_id"`
	// StatementKind is pb.StatementKind's numeric value (1 = INSERT). Bound
	// from envelope v2.1 so an operator cannot re-label a signed statement as
	// another kind once the mutation lane ships. Appended last: the field set
	// grows, the existing field order does not move.
	StatementKind uint32 `json:"statement_kind"`
}

// StatementPayloadV2Mismatch returns the JSON name of the first bound field
// that differs between got and want, or "" when every bound field is equal.
// Iat is not a bound field (freshness is checked separately at the ingress
// edge); Purpose is compared. Deterministic and side-effect free so the
// Arbiter FSM can reuse it inside Apply.
func StatementPayloadV2Mismatch(got, want JWSStatementPayloadV2) string {
	switch {
	case got.Purpose != want.Purpose:
		return "purpose"
	case got.NetworkID != want.NetworkID:
		return "network_id"
	case got.KeeperShardID != want.KeeperShardID:
		return "keeper_shard_id"
	case got.StatementID != want.StatementID:
		return "statement_id"
	case got.SQLHash != want.SQLHash:
		return "sql_hash"
	case got.SettingsHash != want.SettingsHash:
		return "settings_hash"
	case got.SchemaHash != want.SchemaHash:
		return "schema_hash"
	case got.PayloadHash != want.PayloadHash:
		return "payload_hash"
	case got.PayloadLength != want.PayloadLength:
		return "payload_length"
	case got.PayloadFormat != want.PayloadFormat:
		return "payload_format"
	case got.ClientRevision != want.ClientRevision:
		return "client_revision"
	case got.TargetTableID != want.TargetTableID:
		return "target_table_id"
	case got.RowIDProfileID != want.RowIDProfileID:
		return "row_id_profile_id"
	case got.StatementKind != want.StatementKind:
		return "statement_kind"
	}
	return ""
}

// StatementSignerV2 signs storage-integrity statement tokens (agent side).
type StatementSignerV2 interface {
	Address() string
	SignStatementV2(payload JWSStatementPayloadV2) (string, error)
}

// StatementValidatorV2 verifies storage-integrity statement tokens against
// an envelope-derived expectation (ingress side).
type StatementValidatorV2 interface {
	ValidateStatementV2(token string, want JWSStatementPayloadV2) (string, error)
}

// Compile-time guards.
var (
	_ StatementSignerV2    = (*Signer)(nil)
	_ StatementValidatorV2 = (*Validator)(nil)
)

// SignStatementV2 produces the storage-integrity statement token. Purpose is
// forced to StatementPurposeV2 and Iat is filled with the current time when
// zero (tests and vector generation pass an explicit Iat for determinism;
// secp256k1 signing is RFC 6979 deterministic so a fixed payload yields a
// fixed token).
func (s *Signer) SignStatementV2(payload JWSStatementPayloadV2) (string, error) {
	payload.Purpose = StatementPurposeV2
	if payload.Iat == 0 {
		payload.Iat = time.Now().Unix()
	}
	return s.compact.SignCompactJWS(payload)
}

// DecodeStatementV2Payload parses the payload of a compact statement token
// without verifying it. Callers that need trust must use ValidateStatementV2.
func DecodeStatementV2Payload(token string) (JWSStatementPayloadV2, error) {
	parts := strings.Split(strings.Trim(strings.TrimSpace(token), "\"'"), ".")
	if len(parts) != 3 {
		return JWSStatementPayloadV2{}, errors.New("invalid statement JWS format: expected 3 parts")
	}
	payloadBytes, err := auth.DecodeCanonicalRawURL("statement payload", parts[1])
	if err != nil {
		return JWSStatementPayloadV2{}, fmt.Errorf("invalid statement payload encoding: %w", err)
	}
	var payload JWSStatementPayloadV2
	if err := json.Unmarshal(payloadBytes, &payload); err != nil {
		return JWSStatementPayloadV2{}, fmt.Errorf("invalid statement payload JSON: %w", err)
	}
	return payload, nil
}

// ValidateStatementV2 verifies a storage-integrity statement token: compact
// serialization only, canonical alg=ES256K + typ=JWT, purpose ==
// StatementPurposeV2, iat
// within MaxTokenAge (5s skew), exact equality of every bound field against
// want (StatementPayloadV2Mismatch), then signer recovery and allowlist.
// Returns the recovered lowercase 0x address. Callers compare it against
// statement_id.client_account themselves.
func (v *Validator) ValidateStatementV2(token string, want JWSStatementPayloadV2) (string, error) {
	token = strings.Trim(strings.TrimSpace(token), "\"'")
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return "", errors.New("invalid statement JWS format: expected 3 parts")
	}
	headerBytes, err := auth.DecodeCanonicalRawURL("statement header", parts[0])
	if err != nil {
		return "", fmt.Errorf("invalid statement header encoding: %w", err)
	}
	if string(headerBytes) != auth.CanonicalJWSProtectedHeader {
		return "", fmt.Errorf("invalid statement protected header: must be exact canonical %s", auth.CanonicalJWSProtectedHeader)
	}
	payload, err := DecodeStatementV2Payload(token)
	if err != nil {
		return "", err
	}
	if payload.Purpose != StatementPurposeV2 {
		return "", fmt.Errorf("statement token purpose mismatch: expected %q, got %q", StatementPurposeV2, payload.Purpose)
	}
	const clockSkewTolerance int64 = 5
	now := time.Now().Unix()
	tokenAge := now - payload.Iat
	if tokenAge < -clockSkewTolerance {
		return "", errors.New("statement token issued in the future")
	}
	if tokenAge < 0 {
		tokenAge = 0
	}
	if time.Duration(tokenAge)*time.Second > v.eth.MaxTokenAge {
		return "", fmt.Errorf("statement token expired: age %ds exceeds max %s", tokenAge, v.eth.MaxTokenAge)
	}
	want.Purpose = StatementPurposeV2
	if field := StatementPayloadV2Mismatch(payload, want); field != "" {
		return "", fmt.Errorf("statement token binding mismatch on %s", field)
	}
	signature, err := auth.DecodeCanonicalRawURL("statement signature", parts[2])
	if err != nil {
		return "", fmt.Errorf("invalid statement signature encoding: %w", err)
	}
	recoveredAddr, err := auth.RecoverAddress(auth.Keccak256([]byte(parts[0]+"."+parts[1])), signature)
	if err != nil {
		return "", fmt.Errorf("statement signature verification failed: %w", err)
	}
	if len(v.eth.AllowedAddresses) > 0 && !v.eth.AllowedAddresses[strings.ToLower(recoveredAddr)] {
		return "", fmt.Errorf("statement signer %s not in allowlist", recoveredAddr)
	}
	log.Debugw("statement token validated", "source", "eth_validator", "address", recoveredAddr, "statement_id", payload.StatementID)
	return strings.ToLower(recoveredAddr), nil
}
