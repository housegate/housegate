package sirewrite

import (
	"strings"
	"sync"

	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/sitable"
)

// storageIntegrityRedaction replaces a protocol-owned name that has no logical
// equivalent, such as a reserved physical database or the row-id column.
const storageIntegrityRedaction = "<storage-integrity>"

// StorageIntegrityScrubber removes protocol-owned SI names from text that is
// about to reach a client. Qualified physical names map back to their logical
// table id; reserved databases and the row-id column are redacted.
//
// This is deliberately a narrow SI mapping, not a general exception reverse
// mapper. The selected rewriter backend still owns general reverse mapping.
type StorageIntegrityScrubber struct {
	replacer *strings.Replacer
}

// NewStorageIntegrityScrubber builds the scrubber for one snapshot: every
// Active table's qualified physical names and every Replica table's
// hg_replica.<CopyTable> map back to its logical id, and every reserved
// database (sitable.ReservedDatabases) and the row-id column are always
// redacted, even when no table is Active.
func NewStorageIntegrityScrubber(snap sitable.Snapshot) *StorageIntegrityScrubber {
	active := snap.Active()
	served := snap.Served()
	reserved := sitable.ReservedDatabases()
	// Qualified names must precede their bare database prefixes.
	pairs := make([]string, 0, len(active)*4+len(served)*2+2*len(reserved)+2)
	for _, table := range active {
		phys := sitable.PhysicalTable(table.ID)
		pairs = append(pairs,
			sitable.SafeDatabase+"."+phys, table.ID,
			sitable.UnsafeDatabase+"."+phys, table.ID,
		)
	}
	for _, table := range served {
		if table.CopyTable == "" {
			continue
		}
		pairs = append(pairs, sitable.ReplicaDatabase+"."+table.CopyTable, table.ID)
	}
	for _, db := range reserved {
		pairs = append(pairs, db, storageIntegrityRedaction)
	}
	pairs = append(pairs, rewriter.DefaultReservedRowIDColumn, storageIntegrityRedaction)
	return &StorageIntegrityScrubber{replacer: strings.NewReplacer(pairs...)}
}

// StorageIntegrityScrubberCache keeps the scrubber of the newest snapshot
// version it was asked for, so a scrubber is built once per version rather
// than once per exception.
type StorageIntegrityScrubberCache struct {
	mu      sync.Mutex
	version uint64
	built   bool
	current *StorageIntegrityScrubber
	builds  int
}

// For returns the scrubber for snap's version, building it on a version change.
func (c *StorageIntegrityScrubberCache) For(snap sitable.Snapshot) *StorageIntegrityScrubber {
	if c == nil || snap == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.built && c.version == snap.Version() {
		return c.current
	}
	c.current = NewStorageIntegrityScrubber(snap)
	c.version = snap.Version()
	c.built = true
	c.builds++
	return c.current
}

// Builds reports how many scrubbers the cache has built (test observability).
func (c *StorageIntegrityScrubberCache) Builds() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.builds
}

// Scrub is safe on a nil receiver and an empty message.
func (s *StorageIntegrityScrubber) Scrub(message string) string {
	if s == nil || s.replacer == nil || message == "" {
		return message
	}
	return s.replacer.Replace(message)
}
