package sqlmeta

// SafeInsertSelect describes a direct read from one safe table into a local
// ordinary table. Both sides and both SQL texts were checked against the
// successful rewrite. The host must recheck its pinned table state at use.
type SafeInsertSelect struct {
	Database         string
	Target           string
	Source           string
	PhysicalDatabase string
	PhysicalTarget   string
	SafeTable        string
	OriginalSQL      string
	ExecutedSQL      string
}
