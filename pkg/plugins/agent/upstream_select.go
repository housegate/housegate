package agent

import (
	"context"
	"errors"
	"fmt"
	"math/rand"

	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/registry"
)

// ErrNoNetworkState is returned by Selector.Pick when the selector has
// no registry backing it. Distinct from "state has zero indexers"
// because nil deps are a wiring bug, not an empty network.
var ErrNoNetworkState = errors.New("agent selector: no network state")

// Selector picks an upstream proxy address for an agent session by
// consulting the registry.
//
// A session that opened with a database selected goes to the indexer that
// hosts it (PickFor). A server whose registry trusts no indexer signer
// refuses a session that another indexer relays to it, so on such a network
// a session that lands elsewhere is not moved to the host: the agent has to
// choose it. A later USE of another database is the Rehomer's.
//
// For a session without a database, or one the registry does not know, the
// selection is two-tier:
//
//  1. Permissioned tier — indexers that host at least one logical
//     database the Account holds permissions on. Preferred because
//     the user has something to query there.
//  2. Bootstrap tier — any bound indexer at all. Used only when tier 1
//     is empty (a brand-new account with no DB perms yet, per
//     §8.1 of internal design doc 2026-04-28-two-port-server-mode).
//     The caller is expected to log + meter these picks so operators
//     can spot accounts that should not be in the bootstrap path.
//
// Selector is read-only; callers create one per agent process and
// re-use it across sessions, providing fresh randomness on each Pick.
type Selector struct {
	// Topology, Databases, Access are the read-only registry consumers
	// (yaml-backed in dev/tests, redis-backed in production via the
	// pkg/network adapter).
	Topology  registry.Topology
	Databases registry.Databases
	Access    registry.Access

	// Account is the lowercase Ethereum address used as the lookup key for
	// Access.PermissionsFor. The agent owner takes precedence when configured;
	// otherwise callers use the address derived from PrivateKeyHex. This choice
	// affects routing only; the private-key address still signs every query.
	Account string
}

// Choice records which indexer was selected and how. Callers use
// IsBootstrap to decide whether to emit a fallback log line + metric.
// IsHost marks a choice made for a database (HostOf, PickFor): the indexer
// hosts it, whatever the account's permissions are.
type Choice struct {
	IndexerId   uint64
	Address     registry.ProxyAddress
	IsBootstrap bool
	IsHost      bool
}

// Addr returns "host:port" suitable for net.Dial.
func (c Choice) Addr() string {
	return c.Address.Addr()
}

// PickFor chooses the indexer for a session that opened with database
// selected: the indexer hosting it (HostOf). Without a database, or with one
// the registry does not host, it falls back to Pick.
//
// A lookup that fails is an error, not a fallback and not a reason to fail over
// to a replica: the session named a database, and on a network whose servers
// take no relayed session another indexer cannot serve it, so a random pick
// would only turn a failed lookup into a misleading refusal.
func (s *Selector) PickFor(ctx context.Context, database string, r *rand.Rand) (Choice, error) {
	host, err := s.HostOf(ctx, database)
	if err != nil || host.IsHost {
		return host, err
	}
	return s.Pick(r)
}

// HostOf returns the indexer hosting database, marked IsHost. The account's
// permissions are not consulted, so a database the account may read through a
// grant to everyone is reached too, and a session the host will refuse is
// refused by the host, with its own error.
//
// A database the registry does not host (none, a name that is not a logical
// database, one created a moment ago, one that is being deleted) is the zero
// Choice without an error. A failed lookup is an error wrapping
// plugin.ErrUpstreamNotResolved, and so is a database whose host is unknown or
// advertises no housegate address. A registry that cannot tell a failed lookup
// from a miss (no registry.DatabaseHosting) is asked with Get, and what it
// cannot place counts as not hosted.
func (s *Selector) HostOf(ctx context.Context, database string) (Choice, error) {
	if database == "" || s.Topology == nil || s.Databases == nil {
		return Choice{}, nil
	}
	if hosting, ok := s.Databases.(registry.DatabaseHosting); ok {
		addr, indexerID, hosted, err := hosting.DatabaseHosting(ctx, database)
		if err != nil {
			// Marked, so that the relay does not take it for an unreachable
			// owner and move the session to a replica.
			return Choice{}, fmt.Errorf("resolve the indexer hosting database %s: %w: %w", database, plugin.ErrUpstreamNotResolved, err)
		}
		if !hosted {
			return Choice{}, nil
		}
		return Choice{IndexerId: indexerID, Address: addr, IsHost: true}, nil
	}
	// A database that is being deleted is not routed to, like one that does
	// not exist (registry.Database.PendingDelete).
	if info, ok := s.Databases.Get(database); ok && !info.PendingDelete {
		if addr, ok := s.Topology.ProxyByIndexerId(info.IndexerId); ok && dialable(addr) {
			return Choice{IndexerId: info.IndexerId, Address: addr, IsHost: true}, nil
		}
	}
	return Choice{}, nil
}

// dialable reports whether addr names a housegate endpoint: a host and a
// port. An indexer that advertises a port without a host would be dialed on
// this machine.
func dialable(addr registry.ProxyAddress) bool {
	return addr.Url != "" && addr.HousegatePort != 0
}

// Pick chooses an indexer per the two-tier algorithm. The supplied
// *rand.Rand decides ties so the caller controls determinism (tests
// pass a fixed-seed Rand; production passes time-seeded).
//
// Returns an error when:
//   - Topology / Databases / Access is nil (ErrNoNetworkState)
//   - topology contains zero bound indexers (no candidates at all)
func (s *Selector) Pick(r *rand.Rand) (Choice, error) {
	if s.Topology == nil || s.Databases == nil || s.Access == nil {
		return Choice{}, ErrNoNetworkState
	}

	// Build the set of indexers the account has at least one
	// permissioned database on. Empty perms (or unknown account) yields
	// an empty set — both fall through to the bootstrap tier.
	perms, _ := s.Access.PermissionsFor(s.Account)
	permissionedIndexers := make(map[uint64]struct{}, len(perms))
	for db := range perms {
		if info, ok := s.Databases.Get(db); ok {
			permissionedIndexers[info.IndexerId] = struct{}{}
		}
	}

	// Walk every known indexer once, partitioning into bound vs
	// bound-and-permissioned.
	type entry struct {
		id   uint64
		addr registry.ProxyAddress
	}
	var bound, permissioned []entry
	for id, addr := range s.Topology.AllIndexers() {
		if !dialable(addr) {
			continue
		}
		e := entry{id: id, addr: addr}
		bound = append(bound, e)
		if _, ok := permissionedIndexers[id]; ok {
			permissioned = append(permissioned, e)
		}
	}

	switch {
	case len(permissioned) > 0:
		e := permissioned[r.Intn(len(permissioned))]
		return Choice{IndexerId: e.id, Address: e.addr}, nil
	case len(bound) > 0:
		e := bound[r.Intn(len(bound))]
		return Choice{IndexerId: e.id, Address: e.addr, IsBootstrap: true}, nil
	default:
		return Choice{}, errors.New("agent selector: no bound indexers in network state")
	}
}
