// Package tablepolicy applies a host's execution policy to server sessions.
// A host can use it without installing a storage-integrity module.
package tablepolicy

import (
	"context"

	"github.com/housegate/housegate/pkg/plugin"
)

// Policy checks logical requests after rewrite and physical requests on
// paths that bypass it. Terminal hooks release the same permits in either
// case. They must tolerate notification for a query rejected by an earlier
// plugin. The host owns the policy and its state.
type Policy interface {
	plugin.QueryPlugin
	OnPhysicalQuery(context.Context, *plugin.QueryContext) error
	plugin.QuerySuccessPlugin
	plugin.QueryAbortPlugin
	plugin.ExceptionPlugin
	plugin.QueryCompletePlugin
	plugin.ClosePlugin
}

func physical(q *plugin.QueryContext) bool {
	s := q.Session.State().Snapshot()
	return s.Maintenance || s.PlatformOperator || s.IsPeerTrusted && !s.IsForwardedFromPeer
}

// BeforeRewrite covers local execution without a logical classification.
// A routed hop never executes SQL locally. The receiving peer applies this
// check unless it was forwarded the original client request.
type BeforeRewrite struct{ Host Policy }

func (BeforeRewrite) RunOnForward() bool           { return false }
func (BeforeRewrite) RejectUndecodableQuery() bool { return true }
func (p BeforeRewrite) OnQuery(ctx context.Context, q *plugin.QueryContext) error {
	if physical(q) {
		return p.Host.OnPhysicalQuery(ctx, q)
	}
	return nil
}

// AfterRewrite is the sole owner of terminal notification, including when
// BeforeRewrite refused the request or a later plugin changed its route.
type AfterRewrite struct{ Policy }

// These dispatch decisions belong to the wrapper, even if the host also
// implements optional session filters for another registration.
func (AfterRewrite) RunOnForward() bool   { return true }
func (AfterRewrite) RunOnPeerTrust() bool { return true }
func (AfterRewrite) RunOnRouted() bool    { return true }
func (p AfterRewrite) OnQuery(ctx context.Context, q *plugin.QueryContext) error {
	s := q.Session.State()
	if s.IsRouted() || s.Snapshot().IsForwarding || physical(q) {
		return nil
	}
	return p.Policy.OnQuery(ctx, q)
}
