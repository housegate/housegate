package commitgate

import (
	"context"
	"errors"

	"github.com/housegate/housegate/pkg/databaseauth"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/sqlmeta"
)

// DatabaseAuthorizer marks the observer that verifies the envelope against
// the actual contract action in BeforeStatement. Permission and argument
// checks alone never satisfy an authorization. Register the authorizer
// after all validation observers so no later refusal follows a commitment.
type DatabaseAuthorizer interface {
	Observer
	HandlesDatabaseAuthorization()
}

var errAuthorizationUnavailable = errors.New("database authorization requires an authenticated execution host and a matching registry observer")

// AuthorizationGuard runs after a possible forward pivot and before rewrite,
// even on listeners and sessions which have no local commit gate.
type AuthorizationGuard struct {
	Gate           *Plugin
	RewriteEnabled bool
	// PeerOnly is true only when the dialer cannot select ClickHouse.
	// The initial peer selected without a hello database is not a USE pivot.
	PeerOnly bool
}

func (*AuthorizationGuard) RunOnRouted() bool            { return true }
func (*AuthorizationGuard) RunOnForward() bool           { return true }
func (*AuthorizationGuard) RunOnPeerTrust() bool         { return true }
func (*AuthorizationGuard) RejectUndecodableQuery() bool { return true }

func (p *Plugin) hasAuthorizer(kind sqlmeta.StatementType) bool {
	if p == nil {
		return false
	}
	count := 0
	for _, o := range p.byType[kind] {
		if _, ok := o.(DatabaseAuthorizer); ok {
			count++
		}
	}
	return count == 1
}

func (g *AuthorizationGuard) OnQuery(_ context.Context, q *plugin.QueryContext) error {
	body, auth, err := databaseauth.ParseSQL(q.OriginalSQL)
	if err != nil || auth == nil {
		return err
	}
	if q.Session == nil || q.Query == nil || q.Query.Body != q.OriginalSQL || !q.Authenticated {
		return errAuthorizationUnavailable
	}
	st := q.Session.State()
	snap := st.Snapshot()
	if snap.Maintenance || snap.PlatformOperator || snap.IsDriver || (snap.IsPeerTrusted && !snap.IsForwardedFromPeer) || st.IsRouted() {
		return errAuthorizationUnavailable
	}
	if snap.IsForwarding || (g.PeerOnly && !g.RewriteEnabled) {
		// The receiving host must verify the original query JWS.
		q.ForwardingAuthorization = true
		return nil
	}
	kind := map[databaseauth.Action]sqlmeta.StatementType{
		databaseauth.CreateDatabase: sqlmeta.StatementTypeCreateDatabase,
		databaseauth.DeleteDatabase: sqlmeta.StatementTypeDropDatabase,
		databaseauth.CreateTable:    sqlmeta.StatementTypeCreateTable,
		databaseauth.Grant:          sqlmeta.StatementTypeGrant,
		databaseauth.Revoke:         sqlmeta.StatementTypeRevoke,
	}[auth.Action]
	if !g.RewriteEnabled || !g.Gate.hasAuthorizer(kind) {
		return errAuthorizationUnavailable
	}
	for _, setting := range q.Query.Settings {
		if databaseauth.IsStorageIntegritySetting(setting.Key) {
			return databaseauth.ErrInvalidAuthorization
		}
	}
	q.Authorization = &plugin.DatabaseAuthorization{Type: kind, StatementSQL: body}
	return nil
}
