package sinetwork

import "github.com/housegate/housegate/pkg/network"

// InMemorySchemas is the storage-integrity side of an in-memory network state:
// the state itself, plus its declared table schemas as a TableSchemas. It
// holds nothing of its own, so a schema declared on the state later is seen.
type InMemorySchemas struct {
	*network.InMemoryNetworkState
}

var _ TableSchemas = (*InMemorySchemas)(nil)

// TableSchema implements TableSchemas.
func (s *InMemorySchemas) TableSchema(databaseId, tableId string, version uint32) (TableSchema, bool) {
	info, ok := s.TableSchemaInfo(databaseId, tableId, version)
	if !ok {
		return TableSchema{}, false
	}
	return convertTableSchema(info), true
}

// LatestTableSchema implements TableSchemas.
func (s *InMemorySchemas) LatestTableSchema(databaseId, tableId string) (TableSchema, bool) {
	info, ok := s.LatestTableSchemaInfo(databaseId, tableId)
	if !ok {
		return TableSchema{}, false
	}
	return convertTableSchema(info), true
}

func convertTableSchema(info network.TableSchemaInfo) TableSchema {
	return TableSchema{
		DatabaseId: info.DatabaseId,
		TableId:    info.TableId,
		Version:    info.Version,
		SchemaHash: info.SchemaHash,
		SchemaJson: info.SchemaJson,
	}
}
