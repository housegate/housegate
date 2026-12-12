package routeplugin

import (
	"context"
	"testing"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/plugin"
)

// stubSigner records every SignToken call for assertion. Returns the
// fixed token "stub-jws" so tests can verify whether Signer injected
// it into query.Settings.
type stubSigner struct {
	signCalls int
}

func (s *stubSigner) SignToken(_ string) (string, error) {
	s.signCalls++
	return "stub-jws", nil
}
func (s *stubSigner) Address() string { return "0xstub" }

var _ auth.Signer = (*stubSigner)(nil)

// TestSigner_OnQuery_DoesNotFireOnForwardPivot is the regression for
// the wrong-identity-on-peer bug 2026-04-29: forward.Plugin.pivotToPeer
// calls SetRouteTarget to memoize the current peer, but Signer's
// internal guard `if !state.IsRouted() return nil` would fire because
// IsRouted() naively returned RouteTarget != "". The downstream
// effect: Signer appended ProxyA's relay JWS to query.Settings, and
// ProxyB's auth plugin's settings-map last-wins parsing recovered the
// relay address as the user identity instead of the agent's.
//
// IsRouted() now excludes forward-pivoted sessions; this test asserts
// the chain semantics: a session with both RouteTarget set AND
// IsForwarding=true must NOT be signed.
func TestSigner_OnQuery_DoesNotFireOnForwardPivot(t *testing.T) {
	signer := &stubSigner{}
	p := &Signer{Signer: signer}

	sess := newTestSession(t)
	sess.State().SetRouteTarget("peer.internal:9001")
	sess.State().SetForwarding(true)

	q := &chproto.Query{Body: "SELECT 1"}
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: q.Body, Query: q}
	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}

	if signer.signCalls != 0 {
		t.Errorf("Signer.OnQuery on forward-pivoted session must not call SignToken; got %d calls", signer.signCalls)
	}
	for _, s := range qctx.Query.Settings {
		if s.Key == auth.AuthTokenSettingKey {
			t.Errorf("Signer must NOT inject %q on forward-pivoted session; got %q", s.Key, s.Value)
		}
	}
}

// TestSigner_OnQuery_FiresOnRoutedSession is a positive control: a
// genuine __route__ session (RouteTarget set, IsForwarding=false) must
// still be signed.
func TestSigner_OnQuery_FiresOnRoutedSession(t *testing.T) {
	signer := &stubSigner{}
	p := &Signer{Signer: signer}

	sess := newTestSession(t)
	sess.State().SetRouteTarget("peer.internal:9001")
	// IsForwarding remains false — this is a real __route__ session.

	q := &chproto.Query{Body: "SELECT 1"}
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: q.Body, Query: q}
	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}

	if signer.signCalls != 1 {
		t.Errorf("Signer must sign genuine routed session once; got %d", signer.signCalls)
	}
	var found bool
	for _, s := range qctx.Query.Settings {
		if s.Key == auth.AuthTokenSettingKey {
			found = true
		}
	}
	if !found {
		t.Errorf("Signer must inject %q on routed session", auth.AuthTokenSettingKey)
	}
}

// TestSigner_OnQuery_StripsClientPrivilegeSettings pins housegate audit
// F-8a027a4db0: the relay signature must not carry a client-supplied auth
// token or privilege marker to the target.
func TestSigner_OnQuery_StripsClientPrivilegeSettings(t *testing.T) {
	signer := &stubSigner{}
	p := &Signer{Signer: signer}

	sess := newTestSession(t)
	sess.State().SetRouteTarget("peer.internal:9001")

	q := &chproto.Query{Body: "SELECT 1", Settings: []chproto.Setting{
		{Key: auth.AuthTokenSettingKey, Value: "'client-jws'", Custom: true},
		{Key: auth.MaintenanceSettingKey, Value: "1", Custom: true},
		{Key: "sql_sentio_driver", Value: "1", Custom: true},
		{Key: auth.PlatformOperatorSettingKey, Value: "true", Custom: true},
		{Key: "max_threads", Value: "4"},
	}}
	original := q.Settings
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: q.Body, Query: q}
	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}

	var tokens []string
	var others []string
	for _, s := range qctx.Query.Settings {
		switch s.Key {
		case auth.AuthTokenSettingKey:
			tokens = append(tokens, s.Value)
		default:
			others = append(others, s.Key)
		}
	}
	if len(tokens) != 1 || tokens[0] != "'stub-jws'" {
		t.Fatalf("auth tokens = %v, want only the relay token", tokens)
	}
	if len(others) != 1 || others[0] != "max_threads" {
		t.Fatalf("remaining settings = %v, want only max_threads", others)
	}
	if original[0].Key != auth.AuthTokenSettingKey {
		t.Fatal("stripping must not rewrite the caller's settings slice in place")
	}
}

// TestSigner_OnQuery_DoesNotSignPeerInnerRoute pins housegate audit
// F-6bbe40d449: a route whose inner user is a __peer__ login carries no relay
// token, since the target trusts the login and would skip auth anyway. A
// token there would be a signature on caller-chosen SQL under the relay key.
func TestSigner_OnQuery_DoesNotSignPeerInnerRoute(t *testing.T) {
	signer := &stubSigner{}
	p := &Signer{Signer: signer}

	sess := newTestSession(t)
	sess.State().SetRouteTarget("peer.internal:9001")
	sess.State().SetRouteInnerPeer(true)

	q := &chproto.Query{Body: "SELECT 1", Settings: []chproto.Setting{
		{Key: auth.AuthTokenSettingKey, Value: "'client-jws'", Custom: true},
		{Key: auth.MaintenanceSettingKey, Value: "1", Custom: true},
	}}
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: q.Body, Query: q}
	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}
	if signer.signCalls != 0 {
		t.Fatalf("SignToken called %d times on a peer-inner route", signer.signCalls)
	}
	if len(qctx.Query.Settings) != 0 {
		t.Fatalf("settings = %+v, want client token and marker stripped", qctx.Query.Settings)
	}
}
