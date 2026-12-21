package replicationproxy

import (
	"encoding/base64"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/auth"
)

const interserverPeerAuthTestKey = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

func TestInterserverPeerAuth_AttachAndValidate_acceptsValidToken(t *testing.T) {
	// Given
	carrier, signer := newInterserverPeerAuthCarrier(t, time.Minute)
	req := httptest.NewRequest("GET", "http://peer.example/replicas/path?part=1", nil)

	// When
	if err := carrier.Attach(req, 42); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	gotAddress, err := carrier.Validate(req, 42)

	// Then
	if err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if !strings.EqualFold(gotAddress, signer.Address()) {
		t.Fatalf("validated address=%q, want %q", gotAddress, signer.Address())
	}
	if got := req.Header.Get(DefaultInterserverPeerUserHeader); got != signer.Address() {
		t.Fatalf("peer user header=%q, want signer address %q", got, signer.Address())
	}
	if req.Header.Get(DefaultInterserverPeerTokenHeader) == "" {
		t.Fatal("peer token header is empty")
	}
}

func TestInterserverPeerAuth_Validate_rejectsMissingToken(t *testing.T) {
	// Given
	carrier, signer := newInterserverPeerAuthCarrier(t, time.Minute)
	req := httptest.NewRequest("GET", "http://peer.example/replicas/path", nil)
	req.Header.Set(DefaultInterserverPeerUserHeader, signer.Address())

	// When
	_, err := carrier.Validate(req, 42)

	// Then
	if err == nil {
		t.Fatal("expected missing token error, got nil")
	}
}

func TestInterserverPeerAuth_Validate_rejectsMissingUser(t *testing.T) {
	// Given
	carrier, signer := newInterserverPeerAuthCarrier(t, time.Minute)
	req := httptest.NewRequest("GET", "http://peer.example/replicas/path", nil)
	token, err := auth.SignInterserverRequest(signer, "42", "GET", "/replicas/path", time.Minute)
	if err != nil {
		t.Fatalf("SignInterserverRequest: %v", err)
	}
	req.Header.Set(DefaultInterserverPeerTokenHeader, token)

	// When
	_, err = carrier.Validate(req, 42)

	// Then
	if err == nil {
		t.Fatal("expected missing user error, got nil")
	}
}

func TestInterserverPeerAuth_Validate_rejectsBadAudience(t *testing.T) {
	// Given
	carrier, _ := newInterserverPeerAuthCarrier(t, time.Minute)
	req := httptest.NewRequest("GET", "http://peer.example/replicas/path", nil)
	if err := carrier.Attach(req, 42); err != nil {
		t.Fatalf("Attach: %v", err)
	}

	// When
	_, err := carrier.Validate(req, 99)

	// Then
	if err == nil {
		t.Fatal("expected bad audience error, got nil")
	}
}

func TestInterserverPeerAuth_Validate_rejectsExpiredToken(t *testing.T) {
	// Given
	carrier, signer := newInterserverPeerAuthCarrier(t, time.Minute)
	req := httptest.NewRequest("GET", "http://peer.example/replicas/path", nil)
	token, err := auth.SignInterserverRequest(signer, "42", "GET", "/replicas/path", -time.Minute)
	if err != nil {
		t.Fatalf("SignInterserverRequest: %v", err)
	}
	req.Header.Set(DefaultInterserverPeerUserHeader, signer.Address())
	req.Header.Set(DefaultInterserverPeerTokenHeader, token)

	// When
	_, err = carrier.Validate(req, 42)

	// Then
	if err == nil {
		t.Fatal("expected expired token error, got nil")
	}
}

func TestInterserverPeerAuth_Validate_rejectsUserHeaderMismatch(t *testing.T) {
	// Given
	carrier, _ := newInterserverPeerAuthCarrier(t, time.Minute)
	req := httptest.NewRequest("GET", "http://peer.example/replicas/path", nil)
	if err := carrier.Attach(req, 42); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	req.Header.Set(DefaultInterserverPeerUserHeader, "0x000000000000000000000000000000000000dead")

	// When
	_, err := carrier.Validate(req, 42)

	// Then
	if err == nil {
		t.Fatal("expected user header mismatch error, got nil")
	}
}

// A peer login, valid on the native port for the same audience, is no token
// of an interserver request.
func TestInterserverPeerAuth_Validate_rejectsPeerLoginToken(t *testing.T) {
	carrier, signer := newInterserverPeerAuthCarrier(t, time.Minute)
	req := httptest.NewRequest("GET", "http://peer.example/replicas/path", nil)
	token, err := signer.SignPeerLogin("42", time.Minute)
	if err != nil {
		t.Fatalf("SignPeerLogin: %v", err)
	}
	req.Header.Set(DefaultInterserverPeerUserHeader, signer.Address())
	req.Header.Set(DefaultInterserverPeerTokenHeader, token)

	if _, err := carrier.Validate(req, 42); err == nil || !strings.Contains(err.Error(), "unexpected purpose") {
		t.Fatalf("err = %v, want the purpose refusal", err)
	}
}

// The token of one request does not authorise another: not one of another
// method or path, and not one with another query, which is where ClickHouse
// names what an interserver request fetches.
func TestInterserverPeerAuth_Validate_rejectsReplayOnAnotherRequest(t *testing.T) {
	carrier, _ := newInterserverPeerAuthCarrier(t, time.Minute)
	const target = "http://peer.example/replicas/a%2Fb?endpoint=DataPartsExchange%3Ax&part=all_1_1_0"
	signed := httptest.NewRequest("GET", target, nil)
	if err := carrier.Attach(signed, 42); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	replay := func(method, target string) error {
		req := httptest.NewRequest(method, target, nil)
		req.Header = signed.Header.Clone()
		_, err := carrier.Validate(req, 42)
		return err
	}
	if err := replay("GET", "http://other.example/replicas/a%2Fb?endpoint=DataPartsExchange%3Ax&part=all_1_1_0"); err != nil {
		t.Fatalf("the request it was signed for, at another host name: %v", err)
	}
	for name, tc := range map[string][2]string{
		"another method":        {"POST", target},
		"another path":          {"GET", "http://peer.example/replicas/other?endpoint=DataPartsExchange%3Ax&part=all_1_1_0"},
		"a parent path":         {"GET", "http://peer.example/replicas?endpoint=DataPartsExchange%3Ax&part=all_1_1_0"},
		"the path decoded":      {"GET", "http://peer.example/replicas/a/b?endpoint=DataPartsExchange%3Ax&part=all_1_1_0"},
		"another part":          {"GET", "http://peer.example/replicas/a%2Fb?endpoint=DataPartsExchange%3Ax&part=all_2_2_0"},
		"another endpoint":      {"GET", "http://peer.example/replicas/a%2Fb?endpoint=DataPartsExchange%3Ay&part=all_1_1_0"},
		"parameters reordered":  {"GET", "http://peer.example/replicas/a%2Fb?part=all_1_1_0&endpoint=DataPartsExchange%3Ax"},
		"a parameter added":     {"GET", target + "&compress=false"},
		"a parameter dropped":   {"GET", "http://peer.example/replicas/a%2Fb?endpoint=DataPartsExchange%3Ax"},
		"another escaping":      {"GET", "http://peer.example/replicas/a%2Fb?endpoint=DataPartsExchange:x&part=all_1_1_0"},
		"no query":              {"GET", "http://peer.example/replicas/a%2Fb"},
		"an empty query":        {"GET", "http://peer.example/replicas/a%2Fb?"},
		"the query in the path": {"GET", "http://peer.example/replicas/a%2Fb%3Fendpoint=DataPartsExchange%3Ax&part=all_1_1_0"},
	} {
		if err := replay(tc[0], tc[1]); err == nil {
			t.Errorf("%s: token accepted", name)
		}
	}

	// A request without a query and one with an empty query are two requests.
	for _, pair := range [][2]string{{"http://peer.example/p", "http://peer.example/p?"}, {"http://peer.example/p?", "http://peer.example/p"}} {
		signed = httptest.NewRequest("GET", pair[0], nil)
		if err := carrier.Attach(signed, 42); err != nil {
			t.Fatalf("Attach: %v", err)
		}
		if err := replay("GET", pair[0]); err != nil {
			t.Errorf("%q, as signed: %v", pair[0], err)
		}
		if err := replay("GET", pair[1]); err == nil {
			t.Errorf("token for %q accepted for %q", pair[0], pair[1])
		}
	}
}

// A token is minted for each request and lives a minute, whatever the
// lifetime of a peer login is.
func TestInterserverPeerAuth_TokenLivesAMinuteByDefault(t *testing.T) {
	carrier, _ := newInterserverPeerAuthCarrier(t, 0)
	req := httptest.NewRequest("GET", "http://peer.example/", nil)
	if err := carrier.Attach(req, 42); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	parts := strings.Split(req.Header.Get(DefaultInterserverPeerTokenHeader), ".")
	if len(parts) != 3 {
		t.Fatalf("token has %d parts", len(parts))
	}
	payloadJSON, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var payload auth.JWSInterserverPayload
	if err := json.Unmarshal(payloadJSON, &payload); err != nil {
		t.Fatal(err)
	}
	if got := payload.Exp - payload.Iat; got != 60 {
		t.Fatalf("token is valid for %d seconds, want 60", got)
	}
	if payload.Target != "/" || payload.Method != "GET" || payload.Purpose != auth.InterserverPurpose {
		t.Fatalf("payload = %+v", payload)
	}
	if _, err := NewInterserverPeerAuth(InterserverPeerAuthOptions{Signer: carrier.signer, Validator: carrier.validator, TokenTTL: -time.Second}); err == nil {
		t.Fatal("a negative lifetime was accepted")
	}
}

func newInterserverPeerAuthCarrier(t *testing.T, ttl time.Duration) (*InterserverPeerAuth, *auth.RelaySigner) {
	t.Helper()
	signer, err := auth.NewRelaySigner(interserverPeerAuthTestKey)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	validator := auth.NewEthValidator([]string{signer.Address()}, time.Minute, true, false, "", nil)
	validator.PeerSigners = testIndexerSigners{strings.ToLower(signer.Address()): true}
	carrier, err := NewInterserverPeerAuth(InterserverPeerAuthOptions{
		Signer:    signer,
		Validator: validator,
		TokenTTL:  ttl,
	})
	if err != nil {
		t.Fatalf("NewInterserverPeerAuth: %v", err)
	}
	return carrier, signer
}
