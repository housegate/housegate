package replicationproxy

import "strings"

// testIndexerSigners is a fixed auth.IndexerSignerSet for tests.
type testIndexerSigners map[string]bool

func (s testIndexerSigners) IsIndexerSigner(address string) bool {
	return s[strings.ToLower(address)]
}
