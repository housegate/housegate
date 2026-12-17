package auth

import (
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/crypto"
)

// The literals below were captured from the unexported signCompactJWS,
// decodeCanonicalRawURL, keccak256 and recoverAddress before they were
// exported under their present names (internal design doc
// 2026-12-16-repo-consolidation). They are not regenerated from the exported
// functions: a test that fails here means an exported primitive no longer
// computes what the unexported one did, and every token signed or verified
// through it changed with it.
const (
	compactTestKey     = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	compactTestAddress = "0x8fd379246834eac74b8419ffda202cf8051f7a03"

	// A frozen token is kept as its segments, like the other frozen vectors
	// of this package, and joined by compactToken. The header segment is
	// CanonicalJWSProtectedHeader in unpadded base64url.
	compactHeaderSegment = "eyJhbGciOiJFUzI1NksiLCJ0eXAiOiJKV1QifQ"

	// The query token is byte for byte the legacy_query_token vector of the
	// shared statement-JWS corpus: the query payload below signed with
	// compactTestKey.
	compactQueryPayloadSegment         = "eyJpYXQiOjE3ODcyMTU1NTAsInFoYXNoIjoiMHgxZDBhYjI2NDE4OWE4NDdiNzVmOGU5ZmE5MzRiZGFmNTQzOThiZTc3MDMxYmJhMWNjNGY3M2QyNTc2MjY1NWI3IiwicHVycG9zZSI6ImhvdXNlZ2F0ZS1xdWVyeSJ9"
	compactQuerySignatureSegment       = "6IBsojPmcVoJlyNNBgqPU7uzSvYlzOFxblWKFRw7_Qpf9cYAjy9LwFO1zz-akkLIo0e3MdxvT4GmTLQbBfyyABs"
	compactQueryPayloadJSON            = `{"iat":1787215550,"qhash":"0x1d0ab264189a847b75f8e9fa934bdaf54398be77031bba1cc4f73d25762655b7","purpose":"housegate-query"}`
	compactQueryInputKeccak            = "8cfe2b625ed0cc63c520899bb3653c00921521b632e936509c3326e93f185e81"
	compactQuerySignatureHex           = "e8806ca233e6715a0997234d060a8f53bbb34af625cce1716e558a151c3bfd0a5ff5c6008f2f4bc053b5cf3f9a9242c8a347b731dc6f4f81a64cb41b05fcb2001b"
	compactQuerySQL                    = "INSERT INTO db.table FORMAT Native"
	compactQueryIat              int64 = 1787215550

	compactPeerPayloadSegment   = "eyJpYXQiOjE3ODcyMTU1NTAsImV4cCI6MTc4NzIxNTg1MCwiYXVkIjoiNyIsInB1cnBvc2UiOiJwZWVyLXJlbGF5In0"
	compactPeerSignatureSegment = "fxhpWSdRoiwp4oMjfkoygufLJfnNDEMW_u53P6HIdZdI34AHvXtUBEAYyKZRVME6XWf9cDstyFStiAdRbgn8EBs"
	compactMapPayloadSegment    = "eyJhIjoieCIsImIiOjF9"
	compactMapSignatureSegment  = "5lknEwpE6rz7p2yV7LGInWKD7Tn56b-tqoaSjbUkk586kxvCwQajTp2nn3ips_7b-dSrk3KgwLVm2XgZJ1si6xs"

	// keccak256EmptyHex is the published Keccak-256 digest of the empty
	// string, the value that tells Keccak-256 from SHA3-256.
	keccak256EmptyHex = "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470"
)

func compactToken(payloadSegment, signatureSegment string) string {
	return compactHeaderSegment + "." + payloadSegment + "." + signatureSegment
}

var (
	compactQueryToken = compactToken(compactQueryPayloadSegment, compactQuerySignatureSegment)
	compactPeerToken  = compactToken(compactPeerPayloadSegment, compactPeerSignatureSegment)
	compactMapToken   = compactToken(compactMapPayloadSegment, compactMapSignatureSegment)
)

func compactTestSigner(t *testing.T) *RelaySigner {
	t.Helper()
	signer, err := NewRelaySigner(compactTestKey)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	if signer.Address() != compactTestAddress {
		t.Fatalf("signer address = %s, want %s", signer.Address(), compactTestAddress)
	}
	return signer
}

func compactQueryPayload() JWSPayload {
	return JWSPayload{
		Iat:       compactQueryIat,
		QueryHash: "0x" + hex.EncodeToString(Keccak256([]byte(compactQuerySQL))),
		Purpose:   QueryPurpose,
	}
}

// TestSignCompactJWS_MatchesSignToken pins the exported signing primitive to
// tokens the unexported one produced, and shows that SignToken is that
// primitive applied to its query payload.
func TestSignCompactJWS_MatchesSignToken(t *testing.T) {
	signer := compactTestSigner(t)

	if CanonicalJWSProtectedHeader != `{"alg":"ES256K","typ":"JWT"}` {
		t.Fatalf("CanonicalJWSProtectedHeader = %q", CanonicalJWSProtectedHeader)
	}

	t.Run("captured tokens", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			payload any
			want    string
		}{
			{"query payload", compactQueryPayload(), compactQueryToken},
			{"peer payload", JWSPeerPayload{Iat: compactQueryIat, Exp: compactQueryIat + 300, Aud: "7", Purpose: PeerLoginPurpose}, compactPeerToken},
			{"map payload", map[string]any{"b": 1, "a": "x"}, compactMapToken},
		} {
			t.Run(tc.name, func(t *testing.T) {
				// Twice: the token must not depend on the call.
				for range 2 {
					got, err := signer.SignCompactJWS(tc.payload)
					if err != nil {
						t.Fatalf("SignCompactJWS: %v", err)
					}
					if got != tc.want {
						t.Fatalf("SignCompactJWS =\n%s\nwant\n%s", got, tc.want)
					}
				}
			})
		}
	})

	t.Run("segments", func(t *testing.T) {
		parts := strings.Split(compactQueryToken, ".")
		if len(parts) != 3 {
			t.Fatalf("token has %d segments", len(parts))
		}
		header, err := DecodeCanonicalRawURL("header", parts[0])
		if err != nil {
			t.Fatalf("header: %v", err)
		}
		if string(header) != CanonicalJWSProtectedHeader {
			t.Fatalf("header = %q, want %q", header, CanonicalJWSProtectedHeader)
		}
		payload, err := DecodeCanonicalRawURL("payload", parts[1])
		if err != nil {
			t.Fatalf("payload: %v", err)
		}
		if string(payload) != compactQueryPayloadJSON {
			t.Fatalf("payload = %s, want %s", payload, compactQueryPayloadJSON)
		}
		signature, err := DecodeCanonicalRawURL("signature", parts[2])
		if err != nil {
			t.Fatalf("signature: %v", err)
		}
		if got := hex.EncodeToString(signature); got != compactQuerySignatureHex {
			t.Fatalf("signature = %s, want %s", got, compactQuerySignatureHex)
		}
	})

	t.Run("SignToken", func(t *testing.T) {
		token, err := signer.SignToken(compactQuerySQL)
		if err != nil {
			t.Fatalf("SignToken: %v", err)
		}
		parts := strings.Split(token, ".")
		if len(parts) != 3 {
			t.Fatalf("token has %d segments", len(parts))
		}
		raw, err := DecodeCanonicalRawURL("payload", parts[1])
		if err != nil {
			t.Fatalf("payload: %v", err)
		}
		var payload JWSPayload
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatalf("payload JSON: %v", err)
		}
		// SignToken stamps the wall clock; everything else is the captured
		// payload.
		want := compactQueryPayload()
		want.Iat = payload.Iat
		if payload != want {
			t.Fatalf("SignToken payload = %+v, want %+v", payload, want)
		}
		again, err := signer.SignCompactJWS(payload)
		if err != nil {
			t.Fatalf("SignCompactJWS: %v", err)
		}
		if again != token {
			t.Fatalf("SignCompactJWS over SignToken's payload =\n%s\nSignToken =\n%s", again, token)
		}
	})

	t.Run("unmarshalable payload", func(t *testing.T) {
		_, err := signer.SignCompactJWS(make(chan int))
		const want = "marshal JWS payload: json: unsupported type: chan int"
		if err == nil || err.Error() != want {
			t.Fatalf("error = %v, want %q", err, want)
		}
	})

	t.Run("non-canonical segments", func(t *testing.T) {
		for _, tc := range []struct {
			name, encoded, want string
		}{
			{"padding", "e30=", "invalid header canonical base64url encoding: illegal base64 data at input byte 3"},
			{"non-zero trailing bits", "e31", "invalid header canonical base64url encoding: illegal base64 data at input byte 2"},
			{"standard alphabet", "e3+0", "invalid header canonical base64url encoding: illegal base64 data at input byte 2"},
			{"embedded newline", "e3\n0", "invalid header canonical base64url encoding: non-canonical representation"},
			{"trailing newline", "e30\n", "invalid header canonical base64url encoding: non-canonical representation"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				decoded, err := DecodeCanonicalRawURL("header", tc.encoded)
				if err == nil || err.Error() != tc.want {
					t.Fatalf("error = %v, want %q", err, tc.want)
				}
				if decoded != nil {
					t.Fatalf("decoded = %q, want nil", decoded)
				}
			})
		}
		if decoded, err := DecodeCanonicalRawURL("header", "e30"); err != nil || string(decoded) != "{}" {
			t.Fatalf("canonical segment: %q, %v", decoded, err)
		}
	})
}

// TestRelaySignerIsCompactSigner is the compile-time assertion that the
// production signer offers the compact-JWS port.
func TestRelaySignerIsCompactSigner(t *testing.T) {
	var _ CompactSigner = (*RelaySigner)(nil)

	var compact CompactSigner = compactTestSigner(t)
	if compact.Address() != compactTestAddress {
		t.Fatalf("Address = %s, want %s", compact.Address(), compactTestAddress)
	}
	token, err := compact.SignCompactJWS(compactQueryPayload())
	if err != nil {
		t.Fatalf("SignCompactJWS: %v", err)
	}
	if token != compactQueryToken {
		t.Fatalf("SignCompactJWS =\n%s\nwant\n%s", token, compactQueryToken)
	}
}

// TestRecoverAddress_RoundTrip pins Keccak256 and RecoverAddress to captured
// values and signs a fresh message with go-ethereum directly to recover its
// address.
func TestRecoverAddress_RoundTrip(t *testing.T) {
	if got := hex.EncodeToString(Keccak256(nil)); got != keccak256EmptyHex {
		t.Fatalf("Keccak256(empty) = %s, want %s", got, keccak256EmptyHex)
	}
	parts := strings.Split(compactQueryToken, ".")
	hash := Keccak256([]byte(parts[0] + "." + parts[1]))
	if got := hex.EncodeToString(hash); got != compactQueryInputKeccak {
		t.Fatalf("Keccak256(signing input) = %s, want %s", got, compactQueryInputKeccak)
	}
	signature, err := hex.DecodeString(compactQuerySignatureHex)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("captured token", func(t *testing.T) {
		address, err := RecoverAddress(hash, signature)
		if err != nil {
			t.Fatalf("RecoverAddress: %v", err)
		}
		if address != compactTestAddress {
			t.Fatalf("recovered %s, want %s", address, compactTestAddress)
		}
		if got := hex.EncodeToString(signature); got != compactQuerySignatureHex {
			t.Fatalf("RecoverAddress changed its signature argument to %s", got)
		}
	})

	t.Run("recovery byte 0 or 1", func(t *testing.T) {
		low := append([]byte(nil), signature...)
		low[64] -= 27
		address, err := RecoverAddress(hash, low)
		if err != nil {
			t.Fatalf("RecoverAddress: %v", err)
		}
		if address != compactTestAddress {
			t.Fatalf("recovered %s, want %s", address, compactTestAddress)
		}
	})

	t.Run("fresh signature", func(t *testing.T) {
		key, err := crypto.HexToECDSA(strings.Repeat("bb", 32))
		if err != nil {
			t.Fatal(err)
		}
		want := strings.ToLower(crypto.PubkeyToAddress(key.PublicKey).Hex())
		message := Keccak256([]byte("compact JWS round trip"))
		fresh, err := crypto.Sign(message, key)
		if err != nil {
			t.Fatal(err)
		}
		for _, offset := range []byte{0, 27} {
			sig := append([]byte(nil), fresh...)
			sig[64] += offset
			address, err := RecoverAddress(message, sig)
			if err != nil {
				t.Fatalf("RecoverAddress(V+%d): %v", offset, err)
			}
			if address != want {
				t.Fatalf("RecoverAddress(V+%d) = %s, want %s", offset, address, want)
			}
		}
		if address, err := RecoverAddress(Keccak256([]byte("another message")), fresh); err == nil && address == want {
			t.Fatalf("a signature over another message recovered the signer %s", address)
		}
	})

	t.Run("wrong length", func(t *testing.T) {
		_, err := RecoverAddress(hash, signature[:64])
		const want = "invalid signature length: 64 (expected 65)"
		if err == nil || err.Error() != want {
			t.Fatalf("error = %v, want %q", err, want)
		}
	})
}
