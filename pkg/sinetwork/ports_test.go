package sinetwork

import (
	"context"
	"testing"

	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/registry"
)

// The host registries below are what an embedder can inject: a struct that
// embeds one of the two network states of pkg/network, as it is or with
// storage-integrity methods of its own.

type rpcHost struct{ *network.RpcNetworkState }

type nestedRPCHost struct{ rpcHost }

type rpcHostWithSchemas struct{ *network.RpcNetworkState }

func (rpcHostWithSchemas) TableSchema(string, string, uint32) (TableSchema, bool) {
	return TableSchema{}, false
}
func (rpcHostWithSchemas) LatestTableSchema(string, string) (TableSchema, bool) {
	return TableSchema{}, false
}

// rpcHostWithEverything implements every port itself.
type rpcHostWithEverything struct{ rpcHostWithSchemas }

func (rpcHostWithEverything) StorageIntegrityTableStatus(context.Context, string, string) (TableStatus, error) {
	return TableStatus{}, nil
}
func (rpcHostWithEverything) StorageIntegrityInfo(context.Context, string) (StorageIntegrityInfo, error) {
	return StorageIntegrityInfo{}, nil
}
func (rpcHostWithEverything) StorageIntegrityWriterCheck(context.Context, string, string) (bool, error) {
	return false, nil
}
func (rpcHostWithEverything) StorageIntegrityReplicaHosts(context.Context, string, uint64) ([]uint64, error) {
	return nil, nil
}

type memoryHost struct{ *network.InMemoryNetworkState }

type memoryHostWithStatuses struct{ *network.InMemoryNetworkState }

func (memoryHostWithStatuses) StorageIntegrityTableStatus(context.Context, string, string) (TableStatus, error) {
	return TableStatus{}, nil
}

type memoryHostWithSchemas struct{ *network.InMemoryNetworkState }

func (memoryHostWithSchemas) TableSchema(string, string, uint32) (TableSchema, bool) {
	return TableSchema{}, false
}
func (memoryHostWithSchemas) LatestTableSchema(string, string) (TableSchema, bool) {
	return TableSchema{}, false
}

type rpcHostHidingState struct{ *network.RpcNetworkState }

func (rpcHostHidingState) RpcState() {}

type memoryHostHidingState struct{ *network.InMemoryNetworkState }

func (memoryHostHidingState) InMemoryState() {}

// plainHost embeds only the registry interface, so it offers no more.
type plainHost struct{ registry.Registry }

// mapHost is a registry with a port whose nil value is not a nil pointer.
type mapHost map[string]registry.Database

func (h mapHost) Get(id string) (registry.Database, bool) { d, ok := h[id]; return d, ok }
func (h mapHost) All() map[string]registry.Database       { return h }
func (mapHost) ProxyByIndexerId(uint64) (registry.ProxyAddress, bool) {
	return registry.ProxyAddress{}, false
}
func (mapHost) AllIndexers() map[uint64]registry.ProxyAddress            { return nil }
func (mapHost) PermissionsFor(string) (map[string]registry.DbAuth, bool) { return nil, false }
func (mapHost) HasPermission(string, string, registry.Action) (bool, error) {
	return false, nil
}
func (mapHost) IsOperator(string, string) bool { return false }
func (mapHost) StorageIntegrityTableStatus(context.Context, string, string) (TableStatus, error) {
	return TableStatus{}, nil
}

func testRPCState(t *testing.T) *network.RpcNetworkState {
	t.Helper()
	rpc, err := network.NewRpcNetworkState("http://source.example:10003", network.RpcOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return rpc
}

func testMemoryState() *network.InMemoryNetworkState {
	ns := network.NewInMemoryNetworkState()
	ns.TableSchemas["shop/orders@1"] = network.TableSchemaInfo{DatabaseId: "shop", TableId: "orders", Version: 1, SchemaHash: "0x1", SchemaJson: "{}"}
	ns.TableSchemas["shop/orders@2"] = network.TableSchemaInfo{DatabaseId: "shop", TableId: "orders", Version: 2, SchemaHash: "0x2", SchemaJson: "{}"}
	return ns
}

// TestPortsOf: who answers each port of a registry, the registry itself
// ("self"), the RPC or in-memory state it is or embeds, or nobody. A missing
// port is not an error anywhere, so a wrong answer here turns a feature off
// without a word.
func TestPortsOf(t *testing.T) {
	rpc, mem := testRPCState(t), testMemoryState()
	type want struct{ schemas, statuses, discovery, replicaHosts string }
	fromRPC := want{statuses: "rpc", discovery: "rpc", replicaHosts: "rpc"}
	for _, tc := range []struct {
		name string
		reg  registry.Registry
		want want
	}{
		{"rpc state", rpc, fromRPC},
		{"rpc host", rpcHost{rpc}, fromRPC},
		{"pointer to an rpc host", &rpcHost{rpc}, fromRPC},
		{"rpc host two levels deep", nestedRPCHost{rpcHost{rpc}}, fromRPC},
		{"rpc host with schemas", rpcHostWithSchemas{rpc}, want{"self", "rpc", "rpc", "rpc"}},
		{"rpc host with everything", rpcHostWithEverything{rpcHostWithSchemas{rpc}}, want{"self", "self", "self", "self"}},
		{"rpc discovery", NewRPCDiscovery(rpc), want{"", "self", "self", "self"}},
		{"in-memory state", mem, want{schemas: "memory"}},
		{"in-memory host", memoryHost{mem}, want{schemas: "memory"}},
		{"pointer to an in-memory host", &memoryHost{mem}, want{schemas: "memory"}},
		{"in-memory host with statuses", memoryHostWithStatuses{mem}, want{schemas: "memory", statuses: "self"}},
		{"in-memory host with schemas", memoryHostWithSchemas{mem}, want{schemas: "self"}},
		{"in-memory schemas", &InMemorySchemas{mem}, want{schemas: "self"}},
		{"rpc host hiding its state", rpcHostHidingState{rpc}, want{}},
		{"in-memory host hiding its state", memoryHostHidingState{mem}, want{}},
		{"plain host over the rpc state", plainHost{rpc}, want{}},
		{"plain host over the in-memory state", plainHost{mem}, want{}},
		{"nil interface", nil, want{}},
		{"nil rpc state", (*network.RpcNetworkState)(nil), want{}},
		{"nil in-memory state", (*network.InMemoryNetworkState)(nil), want{}},
		{"nil pointer to an rpc host", (*rpcHost)(nil), want{}},
		{"nil pointer to an in-memory host", (*memoryHost)(nil), want{}},
		{"map host", mapHost{}, want{statuses: "self"}},
		{"nil map host", mapHost(nil), want{}},
		{"rpc host over a nil state", rpcHost{}, want{}},
		{"in-memory host over a nil state", memoryHost{}, want{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			answers := func(port any) string {
				if port == nil {
					return ""
				}
				if _, ok := port.(mapHost); ok {
					return "self" // a map cannot be compared
				}
				if port == any(tc.reg) {
					return "self"
				}
				switch p := port.(type) {
				case *RPCDiscovery:
					if p.RpcNetworkState == rpc {
						return "rpc"
					}
				case *InMemorySchemas:
					if p.InMemoryNetworkState == mem {
						return "memory"
					}
				}
				t.Fatalf("unexpected port %T", port)
				return ""
			}
			p := PortsOf(tc.reg)
			got := want{answers(p.Schemas), answers(p.Statuses), answers(p.Discovery), answers(p.ReplicaHosts)}
			if got != tc.want {
				t.Errorf("ports = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestInMemorySchemas: schemas are read from the state on each call, by
// version and by the highest version, and an undeclared one is not found.
func TestInMemorySchemas(t *testing.T) {
	ns := testMemoryState()
	schemas := PortsOf(ns).Schemas
	v2 := TableSchema{DatabaseId: "shop", TableId: "orders", Version: 2, SchemaHash: "0x2", SchemaJson: "{}"}
	if got, ok := schemas.LatestTableSchema("shop", "orders"); !ok || got != v2 {
		t.Errorf("LatestTableSchema = %+v, %v; want %+v", got, ok, v2)
	}
	if got, ok := schemas.TableSchema("shop", "orders", 1); !ok || got.SchemaHash != "0x1" {
		t.Errorf("TableSchema = %+v, %v; want version 1", got, ok)
	}
	if got, ok := schemas.LatestTableSchema("shop", "other"); ok || got != (TableSchema{}) {
		t.Errorf("an undeclared table = %+v, %v; want none", got, ok)
	}
	if got, ok := schemas.TableSchema("shop", "orders", 3); ok || got != (TableSchema{}) {
		t.Errorf("an undeclared version = %+v, %v; want none", got, ok)
	}
	ns.TableSchemas["shop/orders@3"] = network.TableSchemaInfo{DatabaseId: "shop", TableId: "orders", Version: 3, SchemaHash: "0x3", SchemaJson: "{}"}
	if got, ok := schemas.LatestTableSchema("shop", "orders"); !ok || got.SchemaHash != "0x3" {
		t.Errorf("LatestTableSchema = %+v, %v; want the version declared later", got, ok)
	}
}
