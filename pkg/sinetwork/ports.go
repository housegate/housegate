// Package sinetwork is the storage-integrity view of the network state: the
// declared table schemas, the per-table status, the discovery calls to the
// indexer hosting a database, and the agent's replica failover policy. Core
// owns the network state itself (pkg/registry, pkg/network) and knows none of
// this; PortsOf finds it for a given registry.
package sinetwork

import (
	"reflect"

	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/registry"
)

// Ports are the optional storage-integrity ports a registry offers. A port it
// does not offer is nil.
type Ports struct {
	Schemas      TableSchemas
	Statuses     TableStatuses
	Discovery    StorageIntegrityDiscovery
	ReplicaHosts StorageIntegrityReplicaDiscovery
}

// PortsOf returns the ports of reg. A port that reg implements itself, with all
// of its methods, is reg. A port it does not implement comes from the network
// state of pkg/network that reg is or embeds: an *network.RpcNetworkState
// offers Statuses, Discovery and ReplicaHosts, all three one *RPCDiscovery, and
// an *network.InMemoryNetworkState offers Schemas. A host that embeds a state
// and must not offer its ports hides RpcState or InMemoryState behind a method
// of another signature. A nil reg, also one that holds a nil pointer, map or
// the like, offers nothing.
//
// The embedded state is the one reg holds at the time of the call; it may be
// nil, but a struct pointer on the way to it may not. Each *RPCDiscovery built
// here has a new, empty replica-hosts cache: a caller that wants the cache
// keeps the value.
func PortsOf(reg registry.Registry) Ports {
	if isNil(reg) {
		return Ports{}
	}
	var p Ports
	p.Schemas, _ = reg.(TableSchemas)
	p.Statuses, _ = reg.(TableStatuses)
	p.Discovery, _ = reg.(StorageIntegrityDiscovery)
	p.ReplicaHosts, _ = reg.(StorageIntegrityReplicaDiscovery)

	complete := p.Statuses != nil && p.Discovery != nil && p.ReplicaHosts != nil
	if host, ok := reg.(rpcStateHost); ok && !complete {
		if state := host.RpcState(); state != nil {
			d := NewRPCDiscovery(state)
			if p.Statuses == nil {
				p.Statuses = d
			}
			if p.Discovery == nil {
				p.Discovery = d
			}
			if p.ReplicaHosts == nil {
				p.ReplicaHosts = d
			}
		}
	}
	if host, ok := reg.(inMemoryStateHost); ok && p.Schemas == nil {
		if state := host.InMemoryState(); state != nil {
			p.Schemas = &InMemorySchemas{state}
		}
	}
	return p
}

// isNil reports whether reg is nil or holds a nil value.
func isNil(reg registry.Registry) bool {
	v := reflect.ValueOf(reg)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

// rpcStateHost is an *network.RpcNetworkState or a registry that embeds one.
type rpcStateHost interface {
	RpcState() *network.RpcNetworkState
}

// inMemoryStateHost is an *network.InMemoryNetworkState or a registry that
// embeds one.
type inMemoryStateHost interface {
	InMemoryState() *network.InMemoryNetworkState
}
