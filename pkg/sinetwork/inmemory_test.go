package sinetwork

import (
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/replay/payloadexec"
)

// TestInMemorySchemas_DeclaredHashMatchesPayloadexec: every table schema the
// example network state declares carries the hash payloadexec computes for its
// content under the example's network id, read through the port a consumer uses.
func TestInMemorySchemas_DeclaredHashMatchesPayloadexec(t *testing.T) {
	path, err := filepath.Abs("../../configs/local.network_state.yaml")
	if err != nil {
		t.Fatalf("filepath.Abs: %v", err)
	}
	s, err := network.LoadNetworkStateFromYAML(path)
	if err != nil {
		t.Fatalf("LoadNetworkStateFromYAML(%s): %v", path, err)
	}
	if len(s.TableSchemas) == 0 {
		t.Fatal("table_schemas: expected at least one entry")
	}
	schemas := PortsOf(s).Schemas
	for key, record := range s.TableSchemas {
		declared, ok := schemas.TableSchema(record.DatabaseId, record.TableId, record.Version)
		if !ok {
			t.Fatalf("table_schemas[%q] is not served under its own coordinates", key)
		}
		var schema payloadexec.TableSchema
		if err := json.Unmarshal([]byte(declared.SchemaJson), &schema); err != nil {
			t.Fatalf("table_schemas[%q] schema_json: %v", key, err)
		}
		if got := payloadexec.TableSchemaHash("local-devnet", schema); got != declared.SchemaHash {
			t.Fatalf("table_schemas[%q] schema_hash=%q, want %q for local-devnet", key, declared.SchemaHash, got)
		}
	}
}
