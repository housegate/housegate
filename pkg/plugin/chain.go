package plugin

import (
	"context"
	"fmt"
	"time"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/log"
)

// PluginChain composes lists of typed plugins into a single Hooks value.
//
// Per-stage execution rules:
//
//   - OnConnect / OnHello / OnQuery short-circuit on the first non-nil
//     error.
//   - OnException runs every plugin and returns the first non-nil error
//     (best-effort enrichment).
//   - OnQueryAbort, OnQueryComplete, OnClose, and OnDisconnect run every plugin and
//     ignore errors.
//
// Routed sessions: once routeplugin.Stripper sets SessionState.RouteTarget
// during OnHello, the chain skips any subsequent OnHello plugins and any
// query-stage plugin (OnQuery / OnException / OnQueryComplete /
// OnHandshakeComplete) that does NOT satisfy RouteAware. The lifecycle
// hooks (OnConnect, OnDisconnect, OnClose) intentionally ignore route
// status — see the RouteAware doc for why.
//
// Peer-trusted sessions: once the credential plugin sets
// SessionState.IsPeerTrusted during OnHello (after validating an
// inbound peer-relay JWS), the chain skips any query-stage plugin
// that opts out via PeerTrustAware.RunOnPeerTrust() == false. Default
// is run; only auth / rewrite explicitly opt out. OnHello itself is
// NOT filtered because the credential plugin lives there and is what
// flips the flag in the first place.
//
// Forwarding sessions: once the forward-decision plugin sets
// SessionState.IsForwarding during OnHello, the chain skips any
// query-stage plugin that opts out via ForwardAware.RunOnForward() ==
// false. Default is run; plugins like rewrite / commitgate
// opt out because their work belongs on the receiving (host) proxy.
type PluginChain struct {
	ConnLifecyclePlugins            []ConnLifecyclePlugin
	HelloPlugins                    []HelloPlugin
	HandshakeCompletePlugins        []HandshakeCompletePlugin
	QueryPlugins                    []QueryPlugin
	StrictDataPlugins               []StrictDataPlugin
	DataPlugins                     []DataPlugin
	ExceptionPlugins                []ExceptionPlugin
	QueryInputCompleteStrictPlugins []QueryInputCompleteStrictPlugin
	QueryInputCompletePlugins       []QueryInputCompletePlugin
	QueryAbortPlugins               []QueryAbortPlugin
	QuerySuccessPlugins             []QuerySuccessPlugin
	QueryCompletePlugins            []QueryCompletePlugin
	ClosePlugins                    []ClosePlugin
}

// runsOnRouted reports whether p should fire on a routed session.
// Plugins that do not implement RouteAware are filtered out.
func runsOnRouted(p any) bool {
	ra, ok := p.(RouteAware)
	return ok && ra.RunOnRouted()
}

// runsOnPeerTrust reports whether p should fire on a peer-trusted
// session. The default for plugins that do not implement
// PeerTrustAware is to RUN — peer-trusted sessions are otherwise
// indistinguishable from regular client sessions; only auth/rewrite
// (and any future plugin that consumes the original-SQL semantics
// the upstream already executed against) explicitly opts out.
func runsOnPeerTrust(p any) bool {
	pa, ok := p.(PeerTrustAware)
	if !ok {
		return true
	}
	return pa.RunOnPeerTrust()
}

// runsOnForward returns whether p should run when SessionState.IsForwarding
// is true. Default (no marker) = true. Implementing ForwardAware lets a
// plugin opt out by returning false.
func runsOnForward(p any) bool {
	fa, ok := p.(ForwardAware)
	if !ok {
		return true
	}
	return fa.RunOnForward()
}

func (c *PluginChain) OnConnect(ctx context.Context, sess chsession.Session) error {
	for _, p := range c.ConnLifecyclePlugins {
		if err := p.OnConnect(ctx, sess); err != nil {
			return err
		}
	}
	return nil
}

func (c *PluginChain) OnDisconnect(sess chsession.Session) {
	for _, p := range c.ConnLifecyclePlugins {
		p.OnDisconnect(sess)
	}
}

func (c *PluginChain) OnHello(ctx context.Context, sess chsession.Session, h *chproto.ClientHello) error {
	ctx, logger := log.FromContext(ctx)
	state := sess.State()
	for _, p := range c.HelloPlugins {
		// State is read on every iteration because earlier hello plugins
		// can mutate it. Specifically: routeplugin.Stripper sets
		// IsRouted, and forward.Plugin sets IsForwarding when it pivots
		// to a peer. Plugins downstream of those mutators must see the
		// new value, otherwise they run against a session that has
		// already been routed/pivoted — corrupting the handshake.
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		if state.IsForwarding && !runsOnForward(p) {
			continue
		}
		if err := p.OnHello(ctx, sess, h); err != nil {
			return err
		}
	}
	logger.Debugw("hello plugins complete", "routed", state.IsRouted(), "forwarding", state.IsForwarding)
	return nil
}

func (c *PluginChain) OnHandshakeComplete(ctx context.Context, sess chsession.Session, d time.Duration) {
	// State is re-read on every iteration so plugins that flip filter
	// flags (forward.Plugin -> IsForwarding, credential.Plugin ->
	// IsPeerTrusted) take effect immediately on subsequent plugins.
	// See chain_test.go::TestPluginChain_*_PivotMidChainSkipsLaterOptOutPlugins.
	state := sess.State()
	for _, p := range c.HandshakeCompletePlugins {
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		// IsForwardedFromPeer overrides the peer-trust filter: a
		// forward-pivot session arrives with the client's raw SQL,
		// so rewrite/auth must run on this proxy. The legacy
		// remote() loopback path leaves IsForwardedFromPeer=false
		// and the original opt-out behaviour applies.
		if state.PeerTrusted() && !state.IsForwardedFromPeer && !runsOnPeerTrust(p) {
			continue
		}
		if state.IsForwarding && !runsOnForward(p) {
			continue
		}
		p.OnHandshakeComplete(ctx, sess, d)
	}
}

func (c *PluginChain) OnQuery(ctx context.Context, qctx *QueryContext) error {
	return c.runQueryFrom(ctx, qctx, 0, true)
}

func (*PluginChain) SupportsQueryContinuation() bool { return true }

// ResumeQuery continues a suspended AgentPrepare chain from exactly the first
// hook that did not run.  It is deliberately not OnQuery again: restarting the
// chain would repeat authentication, accounting, and other side effects.
func (c *PluginChain) ResumeQuery(ctx context.Context, qctx *QueryContext) error {
	if qctx == nil || qctx.continuation == nil || qctx.continuation.chain != c {
		return fmt.Errorf("no query continuation for this chain")
	}
	continuation := qctx.continuation
	if continuation.used.Swap(true) {
		return fmt.Errorf("query continuation already consumed")
	}
	// The plan is consumed by Relay before it asks us to continue.  Clearing it
	// makes a stale ownership marker unable to suspend the remaining hooks.
	qctx.AgentPrepare = nil
	continuation.once.Do(func() {
		continuation.err = c.runQueryFrom(ctx, qctx, continuation.next, false)
	})
	return continuation.err
}

func (c *PluginChain) runQueryFrom(ctx context.Context, qctx *QueryContext, start int, allowSuspend bool) error {
	// State is re-read on every iteration. forward.Plugin's OnQuery
	// detects USE statements and may flip IsForwarding mid-loop;
	// downstream plugins (rewrite, commitgate, dbrewriter) implement
	// RunOnForward()=false and MUST be skipped on the same query that
	// triggered the pivot, otherwise the rewriter sees a USE targeting
	// a remote upstream and tries to rewrite SQL the entry proxy is
	// no longer responsible for.
	state := qctx.Session.State()
	for i := start; i < len(c.QueryPlugins); i++ {
		p := c.QueryPlugins[i]
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		// See OnHandshakeComplete for the IsForwardedFromPeer override.
		if state.PeerTrusted() && !state.IsForwardedFromPeer && !runsOnPeerTrust(p) {
			continue
		}
		if (state.IsForwarding || qctx.ForwardingAuthorization) && !runsOnForward(p) {
			continue
		}
		if err := p.OnQuery(ctx, qctx); err != nil {
			return err
		}
		if qctx.AgentPrepare != nil {
			if !allowSuspend {
				return fmt.Errorf("agent prepare installed during query continuation")
			}
			if qctx.QueryOnly != nil || qctx.DeferredInsert != nil || qctx.SuppressUpstreamExecution || qctx.AbortWithSuccess {
				return fmt.Errorf("agent prepare conflicts with another query ownership plan")
			}
			if qctx.AgentPrepare.Prepare == nil || qctx.AgentPrepare.PersistForwardIntent == nil || qctx.AgentPrepare.AuthorizeForward == nil || qctx.AgentPrepare.PersistForwardUnknown == nil || qctx.AgentPrepare.MaxControlBytes == 0 {
				return fmt.Errorf("agent prepare requires worker, forward intent, and forward authorization")
			}
			return qctx.installContinuation(c, i+1)
		}
		if qctx.QueryOnly != nil && (qctx.DeferredInsert != nil || qctx.SuppressUpstreamExecution || qctx.AbortWithSuccess) {
			return fmt.Errorf("query-only conflicts with another query ownership plan")
		}
		if qctx.MoveUpstream != nil && !allowSuspend {
			// Relay runs the plan before a preparation, never after one.
			return fmt.Errorf("upstream move installed during query continuation")
		}
	}
	if qctx.ForwardingAuthorization && (qctx.Authorization != nil || qctx.Query == nil || qctx.Query.Body != qctx.OriginalSQL || !qctx.Authenticated || qctx.AbortWithSuccess || qctx.SuppressUpstreamExecution || qctx.QueryOnly != nil || qctx.DeferredInsert != nil || qctx.SynthesizedInsert != nil) {
		return fmt.Errorf("database authorization must reach the execution host unchanged")
	}
	// A skipped or missing observer must never turn a signed action into
	// an ordinary statement. Check the exact packet after the last plugin.
	if a := qctx.Authorization; a != nil {
		if a.AcceptedSQL == "" || qctx.Query == nil || qctx.Query.Body != a.AcceptedSQL || qctx.StatementType != a.Type || qctx.RewrittenSQL != a.AcceptedSQL {
			return fmt.Errorf("database authorization was not consumed for this statement")
		}
	}
	return nil
}

func (c *PluginChain) RejectUndecodableQuery(sess chsession.Session) bool {
	if sess == nil {
		return false
	}
	state := sess.State()
	for _, p := range c.QueryPlugins {
		policy, ok := p.(StrictQueryDecodePlugin)
		if !ok {
			continue
		}
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		if state.PeerTrusted() && !state.IsForwardedFromPeer && !runsOnPeerTrust(p) {
			continue
		}
		if state.IsForwarding && !runsOnForward(p) {
			continue
		}
		if policy.RejectUndecodableQuery() {
			return true
		}
	}
	return false
}

func (c *PluginChain) OnClientDataStrict(ctx context.Context, qctx *QueryContext, raw []byte) error {
	if len(c.StrictDataPlugins) == 0 || qctx == nil || qctx.Session == nil {
		return nil
	}
	// Same per-iteration filter discipline as OnQuery — see that comment.
	state := qctx.Session.State()
	for _, p := range c.StrictDataPlugins {
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		// See OnHandshakeComplete for the IsForwardedFromPeer override.
		if state.PeerTrusted() && !state.IsForwardedFromPeer && !runsOnPeerTrust(p) {
			continue
		}
		if state.IsForwarding && !runsOnForward(p) {
			continue
		}
		if err := p.OnClientDataStrict(ctx, qctx, raw); err != nil {
			return err
		}
	}
	return nil
}

func (c *PluginChain) ClientDataReadLimit(qctx *QueryContext) (uint64, bool) {
	if qctx == nil || qctx.Session == nil {
		return 0, false
	}
	state := qctx.Session.State()
	var (
		limit   uint64
		enforce bool
	)
	for _, p := range c.StrictDataPlugins {
		provider, ok := p.(StrictDataLimitPlugin)
		if !ok {
			continue
		}
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		if state.PeerTrusted() && !state.IsForwardedFromPeer && !runsOnPeerTrust(p) {
			continue
		}
		if state.IsForwarding && !runsOnForward(p) {
			continue
		}
		candidate, candidateEnforced := provider.ClientDataReadLimit(qctx)
		if candidateEnforced && (!enforce || candidate < limit) {
			limit = candidate
			enforce = true
		}
	}
	return limit, enforce
}

func (c *PluginChain) OnClientData(ctx context.Context, qctx *QueryContext, raw []byte) error {
	if len(c.DataPlugins) == 0 || qctx == nil || qctx.Session == nil {
		return nil
	}
	// Same per-iteration filter discipline as OnQuery — see that comment.
	state := qctx.Session.State()
	for _, p := range c.DataPlugins {
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		// See OnHandshakeComplete for the IsForwardedFromPeer override.
		if state.PeerTrusted() && !state.IsForwardedFromPeer && !runsOnPeerTrust(p) {
			continue
		}
		if state.IsForwarding && !runsOnForward(p) {
			continue
		}
		if err := p.OnClientData(ctx, qctx, raw); err != nil {
			return err
		}
	}
	return nil
}

func (c *PluginChain) OnException(ctx context.Context, sess chsession.Session, exc *chproto.Exception) error {
	// State is re-read on every iteration; see OnQuery for the reason.
	state := sess.State()
	var first error
	for _, p := range c.ExceptionPlugins {
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		// See OnHandshakeComplete for the IsForwardedFromPeer override.
		if state.PeerTrusted() && !state.IsForwardedFromPeer && !runsOnPeerTrust(p) {
			continue
		}
		if state.IsForwarding && !runsOnForward(p) {
			continue
		}
		if err := p.OnException(ctx, sess, exc); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// OnQueryInputCompleteStrict runs the error-bearing end-of-input chain before
// Relay reaches the terminating-block splice. The first plugin error is
// returned so Relay can reject the query lifecycle before the upstream sees the
// normal commit boundary; SuppressUpstreamExecution queries have already had
// their non-empty payload Data withheld.
func (c *PluginChain) OnQueryInputCompleteStrict(ctx context.Context, qctx *QueryContext) error {
	if len(c.QueryInputCompleteStrictPlugins) == 0 || qctx == nil || qctx.Session == nil {
		return nil
	}
	state := qctx.Session.State()
	for _, p := range c.QueryInputCompleteStrictPlugins {
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		if state.PeerTrusted() && !state.IsForwardedFromPeer && !runsOnPeerTrust(p) {
			continue
		}
		if state.IsForwarding && !runsOnForward(p) {
			continue
		}
		if err := p.OnQueryInputCompleteStrict(ctx, qctx); err != nil {
			return err
		}
	}
	return nil
}

func (c *PluginChain) OnQueryInputComplete(ctx context.Context, qctx *QueryContext) {
	if qctx == nil || qctx.Session == nil {
		return
	}
	state := qctx.Session.State()
	for _, p := range c.QueryInputCompletePlugins {
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		if state.PeerTrusted() && !state.IsForwardedFromPeer && !runsOnPeerTrust(p) {
			continue
		}
		if state.IsForwarding && !runsOnForward(p) {
			continue
		}
		p.OnQueryInputComplete(ctx, qctx)
	}
}

func (c *PluginChain) OnQueryAbort(ctx context.Context, qctx *QueryContext) {
	if qctx == nil || qctx.Session == nil {
		return
	}
	state := qctx.Session.State()
	for _, p := range c.QueryAbortPlugins {
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		if state.PeerTrusted() && !state.IsForwardedFromPeer && !runsOnPeerTrust(p) {
			continue
		}
		if state.IsForwarding && !runsOnForward(p) {
			continue
		}
		p.OnQueryAbort(ctx, qctx)
	}
}

func (c *PluginChain) OnQueryComplete(ctx context.Context, sess chsession.Session) {
	// State is re-read on every iteration; see OnQuery for the reason.
	state := sess.State()
	for _, p := range c.QueryCompletePlugins {
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		// See OnHandshakeComplete for the IsForwardedFromPeer override.
		if state.PeerTrusted() && !state.IsForwardedFromPeer && !runsOnPeerTrust(p) {
			continue
		}
		if state.IsForwarding && !runsOnForward(p) {
			continue
		}
		p.OnQueryComplete(ctx, sess)
	}
}

func (c *PluginChain) OnQuerySuccess(ctx context.Context, sess chsession.Session, queryID string) {
	// Use the same query-stage filters as OnQueryComplete. A forwarded or
	// peer-trusted session must not wake an observer that was skipped when the
	// query entered the chain.
	state := sess.State()
	for _, p := range c.QuerySuccessPlugins {
		if state.IsRouted() && !runsOnRouted(p) {
			continue
		}
		if state.PeerTrusted() && !state.IsForwardedFromPeer && !runsOnPeerTrust(p) {
			continue
		}
		if state.IsForwarding && !runsOnForward(p) {
			continue
		}
		p.OnQuerySuccess(ctx, sess, queryID)
	}
}

func (c *PluginChain) OnClose(sess chsession.Session) {
	for _, p := range c.ClosePlugins {
		p.OnClose(sess)
	}
}

var _ Hooks = (*PluginChain)(nil)
