package auth

// relay_signer.go — RelaySigner produces JWS tokens for proxy-to-proxy
// and agent-to-server authentication.
//
// All proxies in a deployment share the same relay private key; the
// corresponding address must be in EthValidator.AllowedAddresses on the
// verifying side.

import (
	"crypto/ecdsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
)

// CanonicalJWSProtectedHeader is the protected header, byte for byte, of every
// compact JWS that SignCompactJWS produces. A verifier that admits only the
// canonical profile compares the decoded header segment with this string; the
// query and peer-login validators of this package parse the header as JSON
// instead and also accept other spellings of it.
const CanonicalJWSProtectedHeader = `{"alg":"ES256K","typ":"JWT"}`

// RelaySigner wraps an Ethereum-style private key and produces JWS
// tokens whose payload binds a query's SQL text.
type RelaySigner struct {
	privateKey *ecdsa.PrivateKey
	address    string // lowercase, 0x-prefixed
}

// NewRelaySigner parses a hex-encoded secp256k1 private key (with or
// without a leading 0x) and returns a ready-to-use signer.
func NewRelaySigner(privateKeyHex string) (*RelaySigner, error) {
	privateKeyHex = strings.TrimPrefix(privateKeyHex, "0x")
	privKey, err := crypto.HexToECDSA(privateKeyHex)
	if err != nil {
		return nil, fmt.Errorf("invalid relay private key: %w", err)
	}
	addr := strings.ToLower(crypto.PubkeyToAddress(privKey.PublicKey).Hex())
	return &RelaySigner{privateKey: privKey, address: addr}, nil
}

// Address returns the Ethereum address (lowercase, 0x-prefixed) of this
// signer. The address must be in the verifier's allowlist.
func (s *RelaySigner) Address() string { return s.address }

// SignToken produces a JWS compact serialisation token whose payload
// binds the given SQL body (via QueryHash = Keccak256(sql)) and carries
// the current time as iat.
func (s *RelaySigner) SignToken(sql string) (string, error) {
	return s.signToken(sql, QueryPurpose)
}

// SignTokenWithPurpose is SignToken plus an explicit domain-separation purpose
// claim. Verifiers that require a purpose reject legacy purpose-less tokens.
func (s *RelaySigner) SignTokenWithPurpose(sql, purpose string) (string, error) {
	return s.signToken(sql, purpose)
}

// SignCompactJWS is the single compact-JWS construction primitive for every
// lane signed with a RelaySigner key: query and peer login in this package,
// and the storage-integrity lanes that the storage-integrity module builds on CompactSigner.
// Keeping the protected header, signing input, Ethereum recovery-byte
// convention, and encoding in one place prevents a new lane from drifting from
// the canonical profile.
//
// The token is three unpadded base64url segments joined by ".":
// CanonicalJWSProtectedHeader, json.Marshal(payload), and the 65-byte
// secp256k1 signature R || S || V over Keccak256 of the first two segments
// with their ".", V stored as 27 or 28. go-ethereum derives the nonce from the
// key and the hash (RFC 6979), so one key and one payload encoding give one
// token; the vector tests rely on that.
//
// The payload is signed as given. SignCompactJWS adds and checks no purpose,
// timestamp or audience: a caller that defines a lane owns its payload type,
// including its purpose claim. That claim separates lanes only where the
// verifier checks it: a verifier that reads no purpose, as the plain query
// verifier does, accepts a token whatever purpose it carries. It is exported
// so that a package outside auth can define such a lane (internal design doc
// 2026-12-16-repo-consolidation); see CompactSigner.
func (s *RelaySigner) SignCompactJWS(payload any) (string, error) {
	headerJSON := []byte(CanonicalJWSProtectedHeader)
	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal JWS payload: %w", err)
	}
	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." + base64.RawURLEncoding.EncodeToString(payloadJSON)
	sig, err := crypto.Sign(Keccak256([]byte(signingInput)), s.privateKey)
	if err != nil {
		return "", fmt.Errorf("sign compact JWS: %w", err)
	}
	// Adjust V (0/1 → 27/28) for Ethereum convention.
	sig[64] += 27
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func (s *RelaySigner) signToken(sql, purpose string) (string, error) {
	payload := JWSPayload{
		Iat:       time.Now().Unix(),
		QueryHash: keccak256Hex([]byte(sql)),
		Purpose:   purpose,
	}
	return s.SignCompactJWS(payload)
}

// SignInterserverRequest returns a token that authorises the interserver
// request of one HTTP method and target (JWSInterserverPayload.Target) to
// the proxy identified by audience, for ttl. Any CompactSigner can mint one,
// so a host that injects its own signer needs no method for it.
func SignInterserverRequest(signer CompactSigner, audience, method, target string, ttl time.Duration) (string, error) {
	now := time.Now().Unix()
	return signer.SignCompactJWS(JWSInterserverPayload{
		JWSPeerPayload: JWSPeerPayload{
			Iat:     now,
			Exp:     now + int64(ttl.Seconds()),
			Aud:     audience,
			Purpose: InterserverPurpose,
		},
		Method: method,
		Target: target,
	})
}

// SignPeerLogin produces a JWS compact-serialisation token whose
// payload authenticates this proxy as an upstream housegate peer to
// the proxy identified by audience (typically the receiving proxy's
// indexer-id stringified). The token is bound by audience + exp, NOT
// by SQL hash — the receiving proxy's rewriter will further transform
// the inner statement before it reaches ClickHouse, so a qhash binding
// would always mismatch.
//
// ttl caps the token's validity window relative to now. Callers should
// pick a value short enough to limit replay impact (a few minutes is
// typical) but long enough to absorb clock skew between peers.
//
// The token opens a remote() loopback session, whose SQL the receiver does
// not authenticate or rewrite again. A forward pivot signs its own token with
// SignPeerForwardLogin.
func (s *RelaySigner) SignPeerLogin(audience string, ttl time.Duration) (string, error) {
	now := time.Now().Unix()
	payload := JWSPeerPayload{
		Iat:     now,
		Exp:     now + int64(ttl.Seconds()),
		Aud:     audience,
		Purpose: PeerLoginPurpose,
	}
	return s.SignCompactJWS(payload)
}

// SignPeerForwardLogin returns the peer login of a forward pivot: the claims
// of SignPeerLogin plus JWSPeerPayload.Forwarded, which keeps the token from
// opening a remote() loopback session. Any CompactSigner can mint one, so a
// host that injects its own signer needs no method for it.
func SignPeerForwardLogin(signer CompactSigner, audience string, ttl time.Duration) (string, error) {
	now := time.Now().Unix()
	return signer.SignCompactJWS(JWSPeerPayload{
		Iat:       now,
		Exp:       now + int64(ttl.Seconds()),
		Aud:       audience,
		Purpose:   PeerLoginPurpose,
		Forwarded: true,
	})
}
