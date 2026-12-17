package sitable

import "slices"

// Serving answers, from a TableState, whether this host serves a database
// read-only from its member's copy (spec 2026-10-14 §11). It implements the
// forward plugin's LocalServing port, so that plugin keeps a hello or USE of
// such a database on this host without importing this package.
type Serving struct {
	State TableState
}

// ServesLocally reports whether database is one of
// ServedDatabases(s.State.Current()). It reads the current snapshot on every
// call. Without a State it reports false.
func (s Serving) ServesLocally(database string) bool {
	if s.State == nil {
		return false
	}
	return slices.Contains(ServedDatabases(s.State.Current()), database)
}
