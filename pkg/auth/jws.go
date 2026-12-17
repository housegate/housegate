package auth

// jws.go — shared JWS/Keccak helpers used by both EthValidator (for
// verification) and RelaySigner (for signing). These are the low-level
// crypto primitives; algorithmic policy (allowlist, token age) lives in
// eth_validator.go. DecodeCanonicalRawURL, Keccak256 and RecoverAddress are
// exported for packages that verify a token lane of their own.

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ethereum/go-ethereum/crypto"
	"golang.org/x/crypto/sha3"
)

// DecodeCanonicalRawURL decodes one unpadded base64url segment of a compact
// JWS and refuses every spelling of it but the canonical one: padding, a
// character outside the URL-safe alphabet and non-zero trailing bits fail the
// strict decode, and a CR or LF, which the decoder skips, fails the comparison
// with the re-encoded bytes. A segment it accepts is therefore the only
// accepted encoding of the bytes it returns. The empty string decodes to no
// bytes without an error.
//
// segmentName only names the segment in the error, which reads
// "invalid <segmentName> canonical base64url encoding: <cause>".
func DecodeCanonicalRawURL(segmentName, encoded string) ([]byte, error) {
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("invalid %s canonical base64url encoding: %w", segmentName, err)
	}
	if canonical := base64.RawURLEncoding.EncodeToString(decoded); encoded != canonical {
		return nil, fmt.Errorf("invalid %s canonical base64url encoding: non-canonical representation", segmentName)
	}
	return decoded, nil
}

// parseJWSCompact parses a JWS compact serialisation token into its
// three components. Each component is returned decoded (header and
// payload as typed structs, signature as raw bytes).
func parseJWSCompact(token string) (JWSHeader, JWSPayload, []byte, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return JWSHeader{}, JWSPayload{}, nil, errors.New("invalid JWS format: expected 3 parts")
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return JWSHeader{}, JWSPayload{}, nil, fmt.Errorf("invalid header encoding: %w", err)
	}
	var header JWSHeader
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		return JWSHeader{}, JWSPayload{}, nil, fmt.Errorf("invalid header JSON: %w", err)
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return JWSHeader{}, JWSPayload{}, nil, fmt.Errorf("invalid payload encoding: %w", err)
	}
	var payload JWSPayload
	if err := json.Unmarshal(payloadBytes, &payload); err != nil {
		return JWSHeader{}, JWSPayload{}, nil, fmt.Errorf("invalid payload JSON: %w", err)
	}

	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return JWSHeader{}, JWSPayload{}, nil, fmt.Errorf("invalid signature encoding: %w", err)
	}

	return header, payload, signature, nil
}

// Keccak256 returns the 32-byte Keccak-256 hash of data: the original Keccak
// padding that Ethereum uses, not NIST SHA3-256. Every compact JWS of this
// package is signed over this hash of its signing input.
func Keccak256(data []byte) []byte {
	h := sha3.NewLegacyKeccak256()
	h.Write(data)
	return h.Sum(nil)
}

// keccak256Hex returns Keccak-256 hex-encoded with a 0x prefix, the
// form stored in JWSPayload.QueryHash.
func keccak256Hex(data []byte) string {
	return "0x" + hex.EncodeToString(Keccak256(data))
}

// RecoverAddress recovers the Ethereum address from a 32-byte message
// hash and a 65-byte signature. Accepts both the 0/1 and 27/28 forms of
// the recovery byte (V). The address is lowercase and 0x-prefixed, and
// signature is not modified.
//
// This is recovery only. A returned address says which key signed
// messageHash, not that the key is trusted, and nothing here requires a
// low-S signature, so more than one signature encoding recovers the same
// address for one hash. A caller that needs a single encoding, an
// allowlist or a binding to the token's claims checks it itself.
func RecoverAddress(messageHash, signature []byte) (string, error) {
	if len(signature) != 65 {
		return "", fmt.Errorf("invalid signature length: %d (expected 65)", len(signature))
	}
	sig := make([]byte, 65)
	copy(sig, signature)
	if sig[64] >= 27 {
		sig[64] -= 27
	}
	pubKey, err := crypto.Ecrecover(messageHash, sig)
	if err != nil {
		return "", err
	}
	addr := Keccak256(pubKey[1:])
	return "0x" + hex.EncodeToString(addr[12:]), nil
}
