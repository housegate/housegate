package credential

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/peer"
)

// signerKeyHex is a fixed secp256k1 private key for tests.
const signerKeyHex = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"

// TestOnHello_PeerEnvelope_IndexerIDZero verifies that an inbound peer-relay
// JWS whose audience is the literal "0" (because the receiving proxy's
// IndexerId == 0) is accepted. Pre-fix, the validator short-circuited id==0
// to expectedAud="" and produced "audience mismatch: got \"0\", expected \"\"".
func TestOnHello_PeerEnvelope_IndexerIDZero(t *testing.T) {
	signer, err := auth.NewRelaySigner(signerKeyHex)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	validator := auth.NewEthValidator([]string{signer.Address()}, time.Hour, true, false, "", nil)
	validator.PeerSigners = testIndexerSigners{strings.ToLower(signer.Address()): true}

	user, password, err := peer.SignPeerHello(signer, time.Minute, 0, nil)
	if err != nil {
		t.Fatalf("SignPeerHello: %v", err)
	}

	p := &Plugin{
		PeerValidator:    validator,
		GetSelfIndexerID: func() uint64 { return 0 },
	}

	hello := &chproto.ClientHello{User: user, Password: password}
	sess := newTestSession(t)
	if err := p.OnHello(context.Background(), sess, hello); err != nil {
		t.Fatalf("OnHello rejected peer envelope with IndexerId=0: %v", err)
	}
	if !sess.State().IsPeerTrusted {
		t.Errorf("expected IsPeerTrusted=true after successful peer validation")
	}
	if hello.User != "" {
		t.Errorf("expected hello.User cleared after peer envelope handling, got %q", hello.User)
	}
}

// TestOnHello_PeerEnvelope_RefusesInterserverToken: the token of an
// interserver request, which crosses the network over plain HTTP, is signed
// by the same key for the same audience as a peer login, and is still no
// login on the native port.
func TestOnHello_PeerEnvelope_RefusesInterserverToken(t *testing.T) {
	signer, err := auth.NewRelaySigner(signerKeyHex)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	validator := auth.NewEthValidator([]string{signer.Address()}, time.Hour, true, false, "", nil)
	validator.PeerSigners = testIndexerSigners{strings.ToLower(signer.Address()): true}

	user, _, err := peer.SignPeerHello(signer, time.Minute, 7, nil)
	if err != nil {
		t.Fatalf("SignPeerHello: %v", err)
	}
	token, err := auth.SignInterserverRequest(signer, "7", "GET", "/", time.Minute)
	if err != nil {
		t.Fatalf("SignInterserverRequest: %v", err)
	}

	p := &Plugin{PeerValidator: validator, GetSelfIndexerID: func() uint64 { return 7 }}
	sess := newTestSession(t)
	err = p.OnHello(context.Background(), sess, &chproto.ClientHello{User: user, Password: token})
	if err == nil {
		t.Fatal("OnHello accepted an interserver request token as a peer login")
	}
	if sess.State().IsPeerTrusted {
		t.Fatal("session is peer-trusted after a refused login")
	}
}

// TestOnHello_PeerEnvelope_ForwardedMarker: the marker that makes a session
// run auth and rewrite is not signed, so a forward pivot's login presented
// without it is refused rather than opened as a loopback session. A login
// without the claim is taken with the marker, as earlier peers send it.
func TestOnHello_PeerEnvelope_ForwardedMarker(t *testing.T) {
	signer, err := auth.NewRelaySigner(signerKeyHex)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	validator := auth.NewEthValidator(nil, time.Hour, true, false, "", nil)
	validator.PeerSigners = testIndexerSigners{strings.ToLower(signer.Address()): true}
	loopbackUser, loopbackToken, err := peer.SignPeerHello(signer, time.Minute, 7, nil)
	if err != nil {
		t.Fatalf("SignPeerHello: %v", err)
	}
	forwardUser, forwardToken, err := peer.SignPeerHelloForwarded(signer, time.Minute, 7, nil)
	if err != nil {
		t.Fatalf("SignPeerHelloForwarded: %v", err)
	}

	for _, tc := range []struct {
		name, user, token   string
		admitted, forwarded bool
	}{
		{"loopback login", loopbackUser, loopbackToken, true, false},
		{"forward login", forwardUser, forwardToken, true, true},
		{"forward login of an earlier peer", forwardUser, loopbackToken, true, true},
		{"forward login with the marker removed", loopbackUser, forwardToken, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &Plugin{PeerValidator: validator, GetSelfIndexerID: func() uint64 { return 7 }}
			sess := newTestSession(t)
			err := p.OnHello(context.Background(), sess, &chproto.ClientHello{User: tc.user, Password: tc.token})
			if (err == nil) != tc.admitted {
				t.Fatalf("OnHello: err = %v, want admitted = %v", err, tc.admitted)
			}
			state := sess.State()
			if state.IsPeerTrusted != tc.admitted || state.IsForwardedFromPeer != tc.forwarded {
				t.Errorf("IsPeerTrusted=%v IsForwardedFromPeer=%v, want %v %v",
					state.IsPeerTrusted, state.IsForwardedFromPeer, tc.admitted, tc.forwarded)
			}
		})
	}
}

// claimBlindValidator is a host's PeerValidator from before the forwarded
// claim: it accepts every login and implements nothing else.
type claimBlindValidator struct{ address string }

func (v claimBlindValidator) ValidatePeerLogin(string, string) (string, error) { return v.address, nil }

// TestOnHello_PeerEnvelope_ForwardedMarker_InjectedValidator: the plugin reads
// the claim itself, so a validator that ignores it does not open a loopback
// session for a forward pivot's login.
func TestOnHello_PeerEnvelope_ForwardedMarker_InjectedValidator(t *testing.T) {
	signer, err := auth.NewRelaySigner(signerKeyHex)
	if err != nil {
		t.Fatalf("NewRelaySigner: %v", err)
	}
	forwardUser, token, err := peer.SignPeerHelloForwarded(signer, time.Minute, 7, nil)
	if err != nil {
		t.Fatalf("SignPeerHelloForwarded: %v", err)
	}
	p := &Plugin{PeerValidator: claimBlindValidator{signer.Address()}, GetSelfIndexerID: func() uint64 { return 7 }}
	for _, tc := range []struct {
		user, token string
		admitted    bool
	}{
		{forwardUser, token, true},
		{peer.FormatUser(signer.Address()), token, false},
		{peer.FormatUser(signer.Address()), "'" + token + "'", false},
		{peer.FormatUser(signer.Address()), "a host's own token", true},
	} {
		sess := newTestSession(t)
		err := p.OnHello(context.Background(), sess, &chproto.ClientHello{User: tc.user, Password: tc.token})
		if (err == nil) != tc.admitted || sess.State().IsPeerTrusted != tc.admitted {
			t.Errorf("user %q: err = %v, IsPeerTrusted = %v, want admitted = %v", tc.user, err, sess.State().IsPeerTrusted, tc.admitted)
		}
	}
}

// TestOnHello_PeerEnvelope_AudienceMismatch ensures non-matching ids still fail
// — i.e. removing the id==0 short-circuit didn't widen audience verification.
func TestOnHello_PeerEnvelope_AudienceMismatch(t *testing.T) {
	signer, _ := auth.NewRelaySigner(signerKeyHex)
	validator := auth.NewEthValidator([]string{signer.Address()}, time.Hour, true, false, "", nil)
	validator.PeerSigners = testIndexerSigners{strings.ToLower(signer.Address()): true}

	user, password, _ := peer.SignPeerHello(signer, time.Minute, 7, nil)

	p := &Plugin{
		PeerValidator:    validator,
		GetSelfIndexerID: func() uint64 { return 9 }, // signer aimed at 7, we are 9
	}

	hello := &chproto.ClientHello{User: user, Password: password}
	err := p.OnHello(context.Background(), newTestSession(t), hello)
	if err == nil {
		t.Fatal("expected audience mismatch, got nil")
	}
	if !strings.Contains(err.Error(), "audience mismatch") {
		t.Errorf("expected audience-mismatch error, got %v", err)
	}
}

// TestOnHello_PeerEnvelope_EmptyAllowlistRejectsUnknownSigner: a server whose
// auth allowlist is empty (SQL path open to every account) must refuse a
// peer-relay envelope self-signed by an arbitrary key, and must not mark the
// session peer-trusted.
func TestOnHello_PeerEnvelope_EmptyAllowlistRejectsUnknownSigner(t *testing.T) {
	stranger, _ := auth.NewRelaySigner(signerKeyHex)
	validator := auth.NewEthValidator(nil, time.Hour, true, false, "", nil)

	user, password, _ := peer.SignPeerHello(stranger, time.Minute, 7, nil)

	p := &Plugin{
		PeerValidator:    validator,
		GetSelfIndexerID: func() uint64 { return 7 },
	}

	hello := &chproto.ClientHello{User: user, Password: password}
	sess := newTestSession(t)
	if err := p.OnHello(context.Background(), sess, hello); err == nil {
		t.Fatal("peer envelope from an unknown signer was accepted")
	}
	if sess.State().IsPeerTrusted {
		t.Error("session marked peer-trusted after a refused peer envelope")
	}
}

func newTestSession(t *testing.T) chsession.Session {
	t.Helper()
	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	return chsession.New(1, c1)
}
