package routeplugin

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"strconv"

	"github.com/housegate/housegate/pkg/log"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/credentials"
	"github.com/housegate/housegate/pkg/peer"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/route"
)

// ErrRouteRefused is wrapped by every error Stripper returns for a
// __route__ envelope it will not honour.
var ErrRouteRefused = errors.New("route envelope refused")

// Stripper detects the __route__|<target>|<realUser> prefix in
// ClientHello.User, strips it in place, and stashes the target proxy
// address in SessionState.RouteTarget so the upstream dialer and the
// PluginChain can both observe the routed status.
//
// Stripper itself is RouteAware — it must run during OnHello on routed
// sessions because it is the plugin that sets the routed flag in the
// first place. Plugins ordered after Stripper that aren't RouteAware
// are skipped automatically by PluginChain.
//
// A routed session bypasses every non-RouteAware plugin, credential
// replacement and auth included, and the upstream dialer connects to
// the target verbatim. Stripper is therefore the gate between a
// client-chosen address and an outbound dial, and it fails closed:
//
//   - the target must be advertised by an indexer in Topology as its
//     housegate endpoint (registry.HousegateIndexersForEndpoint) — a
//     route is only ever proxy-to-proxy, never to a ClickHouse or any
//     other host;
//   - the target must not be this proxy's own indexer: a route only ever
//     leaves this proxy, so a self-route can only be an attempt to re-enter
//     it through the relay signer;
//   - the inner user must be one this proxy itself emits for a route:
//     a non-forwarded peer-relay envelope (__peer__|...) whose JWS this
//     proxy's own peer signer (SelfPeerAddress) signed for the target
//     indexer, or — only on a proxy without a peer signer — exactly the
//     static credential Credentials hands out for the target indexer.
//     Any other user — a peer envelope another key signed, a
//     forward-pivot (|forwarded) envelope, and any client-supplied
//     ClickHouse credential — is refused.
//
// A zero Stripper (no Topology) refuses every route envelope.
type Stripper struct {
	// Topology resolves route targets to advertising indexers. Nil
	// refuses every route.
	Topology registry.Topology

	// Credentials is the provider the rewriter takes static remote()
	// credentials from when no peer signer is wired. Nil accepts only
	// peer-relay envelopes as the inner user.
	Credentials credentials.CredentialProvider

	// SelfPeerAddress is the address of this proxy's peer signer, the
	// key its rewriter signs remote() peer-relay logins with. A peer
	// envelope inside a route is admitted only when its JWS recovers to
	// this address. Empty refuses every peer envelope.
	SelfPeerAddress string

	// SelfIndexerID returns this proxy's indexer id; a route whose target
	// is advertised by that indexer is refused. Nil disables only this
	// check: the self signer pin above still applies.
	SelfIndexerID func() uint64
}

func (s Stripper) OnHello(ctx context.Context, sess chsession.Session, hello *chproto.ClientHello) error {
	targetAddr, realUser, isRoute := route.ParseRouteFromUser(hello.User)
	if isRoute && sess.State().IsInternalPort {
		return fmt.Errorf("%w: route envelope on internal-port (target=%q user=%q): "+
			"internal-port must never receive __route__; check peer config or firewall",
			ErrRouteRefused, targetAddr, realUser)
	}
	if !isRoute {
		return nil
	}
	_, logger := log.FromContext(ctx)
	if err := s.admit(targetAddr, realUser, hello.Password); err != nil {
		logger.Warnw("route stripper: refused route envelope",
			"target_addr", targetAddr,
			"real_user", realUser,
			"err", err,
		)
		return err
	}
	logger.Debugw("route stripper: extracted route target",
		"target_addr", targetAddr,
		"real_user", realUser,
	)
	_, _, innerPeer := peer.ParseUser(realUser)
	hello.User = realUser
	sess.State().SetRouteTarget(targetAddr)
	sess.State().SetRouteInnerPeer(innerPeer)
	return nil
}

// admit decides whether a route envelope is one this proxy emitted.
func (s Stripper) admit(targetAddr, realUser, password string) error {
	ids, err := registry.HousegateIndexersForEndpoint(s.Topology, targetAddr)
	if err != nil {
		return fmt.Errorf("%w: target: %v", ErrRouteRefused, err)
	}
	if s.SelfIndexerID != nil {
		self := s.SelfIndexerID()
		for _, id := range ids {
			if id == self {
				return fmt.Errorf("%w: target %q is this proxy's own indexer %d", ErrRouteRefused, targetAddr, self)
			}
		}
	}
	if _, forwarded, isPeer := peer.ParseUser(realUser); isPeer {
		if forwarded {
			// Forward pivots dial the peer directly with a signed
			// hello; this proxy never wraps one in a route.
			return fmt.Errorf("%w: a forward-pivot peer envelope cannot be routed", ErrRouteRefused)
		}
		// The target verifies the JWS too, but only that some peer signed
		// it. Pinning it to this proxy's own signer keeps a remote caller
		// from using the route (and the relay signer behind it) with a
		// login of its own.
		audienceOK := func(aud string) bool {
			for _, id := range ids {
				if aud == strconv.FormatUint(id, 10) {
					return true
				}
			}
			return false
		}
		if err := auth.VerifyOwnPeerLogin(password, s.SelfPeerAddress, audienceOK); err != nil {
			return fmt.Errorf("%w: peer envelope: %v", ErrRouteRefused, err)
		}
		return nil
	}
	// With a peer signer wired the rewriter authenticates every remote()
	// route with a peer login, so a static credential is not one this
	// proxy emits. Refusing it keeps the relay signer (which signs the
	// queries of statically authenticated routes) out of reach of anyone
	// who learns that credential.
	if s.SelfPeerAddress != "" {
		return fmt.Errorf("%w: user %q is not a peer-relay envelope and this proxy authenticates routes with its peer signer",
			ErrRouteRefused, realUser)
	}
	if s.Credentials != nil {
		for _, id := range ids {
			u, p, err := s.Credentials.GetCredentialForIndexer(id)
			if err != nil || u == "" {
				continue
			}
			userOK := subtle.ConstantTimeCompare([]byte(u), []byte(realUser)) == 1
			passOK := subtle.ConstantTimeCompare([]byte(p), []byte(password)) == 1
			if userOK && passOK {
				return nil
			}
		}
	}
	return fmt.Errorf("%w: user %q is neither a peer-relay envelope nor this proxy's credential for the target",
		ErrRouteRefused, realUser)
}

// RunOnRouted reports that Stripper stays in the OnHello chain on routed
// sessions — it has to, because it's the plugin that marks them routed.
// Idempotent: a connection that arrives already-marked just doesn't
// match the prefix and falls through to a no-op.
func (Stripper) RunOnRouted() bool { return true }

var (
	_ plugin.HelloPlugin = Stripper{}
	_ plugin.RouteAware  = Stripper{}
)
