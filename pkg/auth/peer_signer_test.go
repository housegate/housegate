package auth

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

const peerTestKey = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func TestPeerLogin_RoundTrip(t *testing.T) {
	signer, err := NewRelaySigner(peerTestKey)
	if err != nil {
		t.Fatalf("signer: %v", err)
	}
	v := NewEthValidator([]string{signer.Address()}, time.Minute, true, false, "", nil)
	v.PeerSigners = indexerSigners{strings.ToLower(signer.Address()): true}

	const aud = "42"
	token, err := signer.SignPeerLogin(aud, time.Minute)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	got, err := v.ValidatePeerLogin(token, aud)
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	if !strings.EqualFold(got, signer.Address()) {
		t.Errorf("recovered=%q want %q", got, signer.Address())
	}
}

func TestPeerLogin_AudienceMismatch(t *testing.T) {
	signer, _ := NewRelaySigner(peerTestKey)
	v := NewEthValidator([]string{signer.Address()}, time.Minute, true, false, "", nil)
	v.PeerSigners = indexerSigners{strings.ToLower(signer.Address()): true}

	token, _ := signer.SignPeerLogin("42", time.Minute)
	if _, err := v.ValidatePeerLogin(token, "99"); err == nil {
		t.Fatal("expected audience mismatch error, got nil")
	}
}

func TestPeerLogin_Expired(t *testing.T) {
	signer, _ := NewRelaySigner(peerTestKey)
	v := NewEthValidator([]string{signer.Address()}, time.Minute, true, false, "", nil)
	v.PeerSigners = indexerSigners{strings.ToLower(signer.Address()): true}

	// Negative TTL produces a token whose exp is in the past.
	token, _ := signer.SignPeerLogin("42", -time.Minute)
	if _, err := v.ValidatePeerLogin(token, "42"); err == nil {
		t.Fatal("expected expired error, got nil")
	}
}

func TestPeerLogin_AddressNotAllowlisted(t *testing.T) {
	signer, _ := NewRelaySigner(peerTestKey)
	// Allowlist a different address — recovered signer is rejected.
	v := NewEthValidator([]string{"0x000000000000000000000000000000000000dead"}, time.Minute, true, false, "", nil)

	token, _ := signer.SignPeerLogin("42", time.Minute)
	if _, err := v.ValidatePeerLogin(token, "42"); err == nil {
		t.Fatal("expected allowlist rejection, got nil")
	}
}

// A peer login skips local auth and rewrite on the receiving proxy, so it
// needs a positive trust decision. An empty allowlist opens the SQL-binding
// path to every account; it must not open the peer path with it.
func TestPeerLogin_EmptyAllowlistRejectsUnknownSigner(t *testing.T) {
	signer, _ := NewRelaySigner(peerTestKey)
	v := NewEthValidator(nil, time.Minute, true, false, "", nil)

	token, _ := signer.SignPeerLogin("42", time.Minute)
	if got, err := v.ValidatePeerLogin(token, "42"); err == nil {
		t.Fatalf("empty allowlist accepted a peer login from unknown signer %s", got)
	}
}

// indexerSigners is a fixed IndexerSignerSet for tests.
type indexerSigners map[string]bool

func (s indexerSigners) IsIndexerSigner(address string) bool {
	return s[strings.ToLower(address)]
}

// With no allowlist, the registry of indexer signers is what separates a peer
// from a stranger.
func TestPeerLogin_EmptyAllowlistFollowsIndexerSigners(t *testing.T) {
	signer, _ := NewRelaySigner(peerTestKey)
	token, _ := signer.SignPeerLogin("42", time.Minute)

	registered := NewEthValidator(nil, time.Minute, true, false, "", nil)
	registered.PeerSigners = indexerSigners{strings.ToLower(signer.Address()): true}
	got, err := registered.ValidatePeerLogin(token, "42")
	if err != nil {
		t.Fatalf("registered indexer signer refused: %v", err)
	}
	if !strings.EqualFold(got, signer.Address()) {
		t.Errorf("recovered=%q want %q", got, signer.Address())
	}

	other := NewEthValidator(nil, time.Minute, true, false, "", nil)
	other.PeerSigners = indexerSigners{"0x000000000000000000000000000000000000dead": true}
	if got, err := other.ValidatePeerLogin(token, "42"); err == nil {
		t.Fatalf("signer %s is not a registered indexer signer but was accepted", got)
	}
}

// A configured allowlist narrows the indexer signers: a registered indexer
// signer that the operator did not list is still refused.
func TestPeerLogin_AllowlistOutranksIndexerSigners(t *testing.T) {
	signer, _ := NewRelaySigner(peerTestKey)
	v := NewEthValidator([]string{"0x000000000000000000000000000000000000dead"}, time.Minute, true, false, "", nil)
	v.PeerSigners = indexerSigners{strings.ToLower(signer.Address()): true}

	token, _ := signer.SignPeerLogin("42", time.Minute)
	if got, err := v.ValidatePeerLogin(token, "42"); err == nil {
		t.Fatalf("signer %s is outside the allowlist but was accepted", got)
	}
}

// The client query allowlist never admits a peer by itself (housegate audit
// F-1395399b22): a wallet on auth.allowed_addresses that is not a registered
// indexer signer cannot log in as a peer, with or without a registry.
func TestPeerLogin_AllowlistAloneDoesNotAdmitPeer(t *testing.T) {
	signer, _ := NewRelaySigner(peerTestKey)
	token, _ := signer.SignPeerLogin("42", time.Minute)

	noRegistry := NewEthValidator([]string{signer.Address()}, time.Minute, true, false, "", nil)
	if got, err := noRegistry.ValidatePeerLogin(token, "42"); err == nil {
		t.Fatalf("allowlisted wallet %s was accepted as a peer without an indexer registry", got)
	}

	notIndexer := NewEthValidator([]string{signer.Address()}, time.Minute, true, false, "", nil)
	notIndexer.PeerSigners = indexerSigners{"0x000000000000000000000000000000000000dead": true}
	if got, err := notIndexer.ValidatePeerLogin(token, "42"); err == nil {
		t.Fatalf("allowlisted wallet %s is not a registered indexer signer but was accepted as a peer", got)
	}
}

func TestPeerLogin_QueryTokenRejectedAsPeer(t *testing.T) {
	// A SQL-binding token must not validate as a peer login (purpose
	// claim differs).
	signer, _ := NewRelaySigner(peerTestKey)
	v := NewEthValidator([]string{signer.Address()}, time.Minute, true, false, "", nil)
	v.PeerSigners = indexerSigners{strings.ToLower(signer.Address()): true}

	queryToken, _ := signer.SignToken("SELECT 1")
	if _, err := v.ValidatePeerLogin(queryToken, "42"); err == nil {
		t.Fatal("expected purpose mismatch, got nil")
	}
}

// An interserver request token and a peer login are two lanes over one key:
// each verifier takes its own purpose and refuses the other's, so a token
// read off the plain-HTTP interserver hop does not log in as a peer, and a
// peer login does not authorise an interserver request.
func TestInterserverRequestTokenAndPeerLoginDoNotCross(t *testing.T) {
	signer, err := NewRelaySigner(peerTestKey)
	if err != nil {
		t.Fatalf("signer: %v", err)
	}
	v := NewEthValidator([]string{signer.Address()}, time.Minute, true, false, "", nil)
	v.PeerSigners = indexerSigners{strings.ToLower(signer.Address()): true}

	interserver, err := SignInterserverRequest(signer, "42", "GET", "/", time.Minute)
	if err != nil {
		t.Fatalf("SignInterserverRequest: %v", err)
	}
	login, err := signer.SignPeerLogin("42", time.Minute)
	if err != nil {
		t.Fatalf("SignPeerLogin: %v", err)
	}

	if got, err := v.ValidateInterserverRequest(interserver, "42", "GET", "/"); err != nil || !strings.EqualFold(got, signer.Address()) {
		t.Fatalf("interserver token on its own lane = %q, %v", got, err)
	}
	if _, err := v.ValidatePeerLogin(login, "42"); err != nil {
		t.Fatalf("peer login on its own lane: %v", err)
	}

	if _, err := v.ValidatePeerLogin(interserver, "42"); err == nil || !strings.Contains(err.Error(), "unexpected purpose") {
		t.Fatalf("interserver token as a peer login: err = %v, want the purpose refusal", err)
	}
	if err := VerifyOwnPeerLogin(interserver, signer.Address(), func(string) bool { return true }); err == nil {
		t.Fatal("interserver token accepted as this proxy's own peer login")
	}
	if _, err := v.ValidateInterserverRequest(login, "42", "", ""); err == nil || !strings.Contains(err.Error(), "unexpected purpose") {
		t.Fatalf("peer login as an interserver token: err = %v, want the purpose refusal", err)
	}
	queryToken, _ := signer.SignToken("SELECT 1")
	if _, err := v.ValidateInterserverRequest(queryToken, "42", "", ""); err == nil {
		t.Fatal("query token accepted as an interserver token")
	}
}

// An interserver token authorises the method and path it was signed for, at
// the audience it names, from a trusted peer, until it expires.
func TestInterserverRequestTokenIsBoundToItsRequest(t *testing.T) {
	signer, _ := NewRelaySigner(peerTestKey)
	v := NewEthValidator(nil, time.Minute, true, false, "", nil)
	v.PeerSigners = indexerSigners{strings.ToLower(signer.Address()): true}
	token, _ := SignInterserverRequest(signer, "42", "POST", "/a%2Fb?part=1", time.Minute)

	if _, err := v.ValidateInterserverRequest(token, "42", "POST", "/a%2Fb?part=1"); err != nil {
		t.Fatalf("the request it was signed for: %v", err)
	}
	for name, tc := range map[string][3]string{
		"another method":   {"42", "GET", "/a%2Fb?part=1"},
		"another path":     {"42", "POST", "/a/b?part=1"},
		"a path prefix":    {"42", "POST", "/?part=1"},
		"another query":    {"42", "POST", "/a%2Fb?part=2"},
		"no query":         {"42", "POST", "/a%2Fb"},
		"an empty query":   {"42", "POST", "/a%2Fb?"},
		"another audience": {"43", "POST", "/a%2Fb?part=1"},
		"method case":      {"42", "post", "/a%2Fb?part=1"},
	} {
		if _, err := v.ValidateInterserverRequest(token, tc[0], tc[1], tc[2]); err == nil {
			t.Errorf("%s: token accepted", name)
		}
	}

	expired, _ := SignInterserverRequest(signer, "42", "POST", "/a%2Fb", -time.Minute)
	if _, err := v.ValidateInterserverRequest(expired, "42", "POST", "/a%2Fb"); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Errorf("expired token: err = %v, want the expiry refusal", err)
	}
	stranger, _ := NewRelaySigner(strings.Repeat("ab", 32))
	foreign, _ := SignInterserverRequest(stranger, "42", "POST", "/a%2Fb", time.Minute)
	if _, err := v.ValidateInterserverRequest(foreign, "42", "POST", "/a%2Fb"); err == nil {
		t.Error("token of a signer that is no registered indexer signer accepted")
	}
}

// The forwarded marker in a peer's user envelope is not signed, so the token
// itself has to say that it was issued for a forward pivot: it opens the
// forwarded session, which runs auth and rewrite, and never the loopback
// session, which skips both. A loopback login is still taken for a forwarded
// session, as peers that predate the claim sign their pivots that way.
func TestPeerForwardLoginOpensOnlyAForwardedSession(t *testing.T) {
	signer, err := NewRelaySigner(peerTestKey)
	if err != nil {
		t.Fatalf("signer: %v", err)
	}
	v := NewEthValidator([]string{signer.Address()}, time.Minute, true, false, "", nil)
	v.PeerSigners = indexerSigners{strings.ToLower(signer.Address()): true}
	anyAudience := func(string) bool { return true }

	forward, err := SignPeerForwardLogin(signer, "42", time.Minute)
	if err != nil {
		t.Fatalf("SignPeerForwardLogin: %v", err)
	}
	login, err := signer.SignPeerLogin("42", time.Minute)
	if err != nil {
		t.Fatalf("SignPeerLogin: %v", err)
	}

	if _, err := v.ValidatePeerLogin(forward, "42"); !errors.Is(err, errForwardLogin) {
		t.Fatalf("forward login as a loopback login: err = %v, want %v", err, errForwardLogin)
	}
	if err := VerifyOwnPeerLogin(forward, signer.Address(), anyAudience); !errors.Is(err, errForwardLogin) {
		t.Fatalf("forward login as a routed login: err = %v, want %v", err, errForwardLogin)
	}
	if err := VerifyOwnPeerLogin(login, signer.Address(), anyAudience); err != nil {
		t.Fatalf("loopback login as a routed login: %v", err)
	}
	for name, token := range map[string]string{"forward": forward, "unmarked": login} {
		if got, err := v.ValidatePeerForwardLogin(token, "42"); err != nil || !strings.EqualFold(got, signer.Address()) {
			t.Fatalf("%s login for a forwarded session = %q, %v", name, got, err)
		}
	}
}

// ValidatePeerForwardLogin keeps every other rule of a peer login.
func TestPeerForwardLogin_Refusals(t *testing.T) {
	signer, _ := NewRelaySigner(peerTestKey)
	trusted := NewEthValidator([]string{signer.Address()}, time.Minute, true, false, "", nil)
	trusted.PeerSigners = indexerSigners{strings.ToLower(signer.Address()): true}
	unregistered := NewEthValidator([]string{signer.Address()}, time.Minute, true, false, "", nil)

	good, _ := SignPeerForwardLogin(signer, "42", time.Minute)
	expired, _ := SignPeerForwardLogin(signer, "42", -time.Minute)
	interserver, _ := SignInterserverRequest(signer, "42", "GET", "/", time.Minute)
	query, _ := signer.SignToken("SELECT 1")
	for _, tc := range []struct {
		name, token, audience string
		v                     *EthValidator
	}{
		{"another audience", good, "99", trusted},
		{"unregistered signer", good, "42", unregistered},
		{"expired", expired, "42", trusted},
		{"interserver token", interserver, "42", trusted},
		{"query token", query, "42", trusted},
	} {
		if _, err := tc.v.ValidatePeerForwardLogin(tc.token, tc.audience); err == nil {
			t.Errorf("%s: accepted", tc.name)
		}
	}
}

// A peer login without the claim keeps the encoding it had before the claim
// existed, and the payload a receiver of that time decodes from a forward
// login is an ordinary peer login, so the two versions interoperate both ways.
func TestPeerForwardedClaim_IsCompatibleWithEarlierPeers(t *testing.T) {
	type earlierPayload struct {
		Iat     int64  `json:"iat"`
		Exp     int64  `json:"exp"`
		Aud     string `json:"aud"`
		Purpose string `json:"purpose"`
	}
	want := earlierPayload{Iat: 1, Exp: 2, Aud: "42", Purpose: PeerLoginPurpose}
	unmarked, err := json.Marshal(JWSPeerPayload{Iat: 1, Exp: 2, Aud: "42", Purpose: PeerLoginPurpose})
	if err != nil {
		t.Fatal(err)
	}
	earlier, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if string(unmarked) != string(earlier) {
		t.Fatalf("peer login payload = %s, want %s", unmarked, earlier)
	}
	marked, err := json.Marshal(JWSPeerPayload{Iat: 1, Exp: 2, Aud: "42", Purpose: PeerLoginPurpose, Forwarded: true})
	if err != nil {
		t.Fatal(err)
	}
	var got earlierPayload
	if err := json.Unmarshal(marked, &got); err != nil || got != want {
		t.Fatalf("earlier receiver decodes %s to %+v, %v", marked, got, err)
	}
}
