package network

import (
	"context"
	"fmt"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/plugins/commitgate"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/sqlmeta"
)

// PermissionCommitGateObserver enforces per-StatementType database
// permission policy by consulting NetworkState (production: Redis-
// backed RedisNetworkState; tests: InMemoryNetworkState).
//
// Topology — the observer relies on commitgate.Plugin's framework
// filters and adds no extra topology of its own:
//
//   - Forward-to-peer: commitgate.Plugin implements ForwardAware with
//     RunOnForward()=false, so this observer never fires on the
//     originating proxy when forward.Plugin pivots upstream to a peer.
//     The host proxy that owns the database is the one running the
//     check.
//   - Routed (__route__) sessions: commitgate.Plugin is not
//     RouteAware, so the entire chain skips on routed traffic. The
//     destination proxy fires its own commitgate, so we never
//     double-charge.
//
// Policy:
//
//   - StatementTypeUnspecified → always rejected. The rewriter failed
//     to classify the statement; refusing to forward is fail-safe.
//   - Read-bit-required: SELECT, DESCRIBE, SHOW TABLES, SHOW CREATE
//     TABLE, EXISTS TABLE, USE.
//   - Write-bit-required: INSERT, UPDATE, DELETE, TRUNCATE TABLE,
//     CREATE TABLE, DROP TABLE, CREATE VIEW, CREATE MATERIALIZED VIEW,
//     DROP VIEW. A view or materialized view may only reference its
//     own database (viewStaysInItsDatabase, housegate#330).
//   - Admin-bit-required: ALTER TABLE, RENAME TABLE, GRANT, REVOKE.
//     RENAME TABLE and EXCHANGE TABLES (classified RENAME TABLE) may not
//     move an object between databases (renameStaysInOneDatabase).
//   - Owner-bit-required: DROP DATABASE.
//
// Multi-target: every entry in ev.AccessedTables is checked
// independently with AND semantics — fail-fast on the first denied
// access. SELECT * FROM d1.t UNION SELECT * FROM d2.t requires Read
// on both d1 AND d2. CH parser limits DDL / GRANT / REVOKE to a
// single target, so iteration there always stops at one.
//
// Empty-AccessedTables semantics:
//
//   - SELECT and SHOW DATABASES legitimately surface no tables
//     (`SELECT 1`, the rewriter's metadata-shaped SHOW DATABASES
//     rewrite). The observer allows these — there is nothing to
//     check against. If any concrete DB shows up as a target the
//     normal per-table loop handles it.
//   - Other types with no AccessedTables = rewriter contract drift,
//     fail-closed.
//
// Bit semantics: Owner ⇒ Admin | Write | Read; Write ⇒ Read. Admin
// alone does NOT imply Write or Read — it only confers the ability to
// administer permissions (GRANT / REVOKE). The Owner bit is stored
// explicitly in DatabasePermissions (sentio-node's database event
// handlers set it on DatabaseCreated / DatabasePermissionChanged with
// the Owner bit). See promotePermissionBits below for the canonical
// implementation.
//
// SHOW DATABASES and CREATE DATABASE are intentionally NOT subscribed:
//
//   - SHOW DATABASES has no target database to scope a check against;
//     visibility filtering already happens at the rewriter layer via
//     database_map.
//   - CREATE DATABASE establishes ownership — there is nothing to
//     permission-check against the to-be-created DB. Conflict
//     detection (e.g. "DB already owned by another account") belongs
//     to a registrar observer such as InMemoryCommitGateObserver,
//     not here.
//
// The observer is purely read-only against NetworkState — no rollback
// state. Retries are trivially idempotent and OnStatementException is
// a no-op.
type PermissionCommitGateObserver struct {
	reg registry.Registry
	// writers, when set, answers every Write-bit policy entry with the
	// contract's isDatabaseWriter (spec 2026-10-09 R3, auth.writer_predicate:
	// contract): no address(0) union, and the indexer signer counts. Nil keeps
	// the stored-bitmap check with the wildcard union (writer_predicate: bitmap).
	writers registry.WriterAccess
}

// NewPermissionCommitGateObserverWithWriters builds the observer with the
// contract writer predicate. writers == nil is the bitmap behaviour.
func NewPermissionCommitGateObserverWithWriters(reg registry.Registry, writers registry.WriterAccess) *PermissionCommitGateObserver {
	return &PermissionCommitGateObserver{reg: reg, writers: writers}
}

// NewPermissionCommitGateObserver wires the observer against any
// registry.Registry implementation. Production deployments should pass
// the same registry the rewriter uses so that permission and
// database_map decisions stay consistent (both consult the same
// statemirror snapshot).
//
// Operator-on-behalf-of-owner DDL/DCL (agent with `--agent-owner`)
// is satisfied via registry.Access.IsOperator, which production wires
// off the statemirror's MappingOperators hash; sentio-node's
// permissions event handler keeps that hash in sync with the on-chain
// Permissions contract.
func NewPermissionCommitGateObserver(reg registry.Registry) *PermissionCommitGateObserver {
	return &PermissionCommitGateObserver{reg: reg}
}

// permissionPolicy maps a StatementType to the registry.DbAuth bit
// required AFTER the standard promotion (Owner ⇒ Admin | Write | Read,
// Write ⇒ Read; Admin does NOT promote). Types absent from this table
// are NOT subscribed and pass through this observer unchecked.
// StatementTypeUnspecified is handled separately in BeforeStatement
// (always reject) and is not in this table.
var permissionPolicy = map[sqlmeta.StatementType]registry.DbAuth{
	sqlmeta.StatementTypeSelect:          registry.DbAuthRead,
	sqlmeta.StatementTypeDescribe:        registry.DbAuthRead,
	sqlmeta.StatementTypeShowTables:      registry.DbAuthRead,
	sqlmeta.StatementTypeShowCreateTable: registry.DbAuthRead,
	sqlmeta.StatementTypeExistsTable:     registry.DbAuthRead,
	sqlmeta.StatementTypeUse:             registry.DbAuthRead,

	sqlmeta.StatementTypeInsert:        registry.DbAuthWrite,
	sqlmeta.StatementTypeUpdate:        registry.DbAuthWrite,
	sqlmeta.StatementTypeDelete:        registry.DbAuthWrite,
	sqlmeta.StatementTypeTruncateTable: registry.DbAuthWrite,
	sqlmeta.StatementTypeCreateTable:   registry.DbAuthWrite,
	sqlmeta.StatementTypeDropTable:     registry.DbAuthWrite,
	// CREATE / DROP VIEW and CREATE MATERIALIZED VIEW are schema
	// mutations symmetric with CREATE / DROP TABLE — same Write bit.
	// Both engines report the view's own (db, name) first and then
	// every table its body reads (and a materialized view's TO
	// target). viewStaysInItsDatabase requires every entry to name the
	// view's own database (housegate#330), and this bit is then checked
	// on that one database, so Write on it also covers the body's
	// reads (Write ⇒ Read).
	sqlmeta.StatementTypeCreateView:             registry.DbAuthWrite,
	sqlmeta.StatementTypeCreateMaterializedView: registry.DbAuthWrite,
	sqlmeta.StatementTypeDropView:               registry.DbAuthWrite,

	sqlmeta.StatementTypeAlterTable:  registry.DbAuthAdmin,
	sqlmeta.StatementTypeRenameTable: registry.DbAuthAdmin,
	sqlmeta.StatementTypeGrant:       registry.DbAuthAdmin,
	sqlmeta.StatementTypeRevoke:      registry.DbAuthAdmin,

	sqlmeta.StatementTypeDropDatabase: registry.DbAuthOwner,
}

// SubscribedTypes returns the union of permissionPolicy plus
// StatementTypeUnspecified. Listed explicitly (rather than derived
// from the map at runtime) to keep the slice ordering stable across
// invocations — useful for tests and for the startup log line that
// commitgate emits for active subscriptions.
func (o *PermissionCommitGateObserver) SubscribedTypes() []sqlmeta.StatementType {
	return []sqlmeta.StatementType{
		sqlmeta.StatementTypeUnspecified,
		sqlmeta.StatementTypeSelect,
		sqlmeta.StatementTypeDescribe,
		sqlmeta.StatementTypeShowTables,
		sqlmeta.StatementTypeShowCreateTable,
		sqlmeta.StatementTypeExistsTable,
		sqlmeta.StatementTypeUse,
		sqlmeta.StatementTypeInsert,
		sqlmeta.StatementTypeUpdate,
		sqlmeta.StatementTypeDelete,
		sqlmeta.StatementTypeTruncateTable,
		sqlmeta.StatementTypeCreateTable,
		sqlmeta.StatementTypeDropTable,
		sqlmeta.StatementTypeCreateView,
		sqlmeta.StatementTypeCreateMaterializedView,
		sqlmeta.StatementTypeDropView,
		sqlmeta.StatementTypeAlterTable,
		sqlmeta.StatementTypeRenameTable,
		sqlmeta.StatementTypeGrant,
		sqlmeta.StatementTypeRevoke,
		sqlmeta.StatementTypeDropDatabase,
	}
}

// BeforeStatement is the gate. nil = allow; non-nil error aborts the
// query (relay synthesises an Exception to the client; ClickHouse is
// not contacted).
func (o *PermissionCommitGateObserver) BeforeStatement(ctx context.Context, ev *commitgate.Event) error {
	if ev.Type == sqlmeta.StatementTypeUnspecified {
		return fmt.Errorf("permission: rewriter did not classify statement (Unspecified); refusing to forward")
	}

	required, ok := permissionPolicy[ev.Type]
	if !ok {
		// Subscribed but no policy entry — programmer error
		// (SubscribedTypes drifted from permissionPolicy). Fail
		// closed so the divergence surfaces in CI / staging instead
		// of silently letting traffic through.
		return fmt.Errorf("permission: no policy for statement type %s", ev.Type)
	}

	if ev.User == "" {
		return fmt.Errorf("permission: %s requires an authenticated account", ev.Type)
	}

	// Effective principal resolution. When the agent acted as an
	// operator on behalf of an owner (SQL_x_payer setting), the JWS
	// signer (ev.User) is NOT the principal whose perms gate this
	// statement — the owner (ev.Owner) is. Validate the operator-of
	// relation against State.IsOperator (mirrored from the on-chain
	// Permissions contract via sentio-node's event handler) before
	// swapping in the owner; otherwise a malicious agent could
	// claim any arbitrary owner.
	account := AccountAddress(ev.User)
	if ev.Owner != "" {
		if !o.reg.IsOperator(ev.Owner, ev.User) {
			return fmt.Errorf("permission: %s is not an authorized operator of %s", ev.User, ev.Owner)
		}
		account = AccountAddress(ev.Owner)
	}

	if len(ev.AccessedTables) == 0 {
		// Empty AccessedTables is legitimate for FROM-less SELECT
		// (`SELECT 1`, `SELECT version()`) and SHOW DATABASES — no
		// per-DB scope to gate. For every other subscribed type the
		// rewriter is expected to surface at least one entry; missing
		// entries indicate a contract drift, fail-closed.
		if allowsEmptyAccess(ev.Type) {
			return nil
		}
		return fmt.Errorf("permission: %s requires a target database (rewriter surfaced no AccessedTables)", ev.Type)
	}

	if err := viewStaysInItsDatabase(ev); err != nil {
		return err
	}
	if err := renameStaysInOneDatabase(ev); err != nil {
		return err
	}

	for _, a := range ev.AccessedTables {
		if a.LogicalDatabase == "" {
			return fmt.Errorf("permission: %s has unresolved logical database for table %q", ev.Type, a.OriginalTable)
		}
		if err := o.checkAccess(account, Database(a.LogicalDatabase), a.OriginalTable, required, ev.Type); err != nil {
			return err
		}
	}
	// A GRANT/REVOKE applies every delta, so every delta's database is
	// gated here too, independent of how AccessedTables was filled.
	if ev.Type == sqlmeta.StatementTypeGrant || ev.Type == sqlmeta.StatementTypeRevoke {
		for _, d := range ev.PrivilegesDeltas {
			if d.LogicalDatabase == "" {
				return fmt.Errorf("permission: %s has a privilege change with an unresolved logical database (original %q)", ev.Type, d.OriginalDatabase)
			}
			if err := o.checkAccess(account, Database(d.LogicalDatabase), d.OriginalTable, required, ev.Type); err != nil {
				return err
			}
		}
	}
	return nil
}

// viewStaysInItsDatabase enforces the same-database rule for CREATE VIEW and
// CREATE MATERIALIZED VIEW (housegate#330): every entry of AccessedTables —
// the view itself, a materialized view's TO target and every table the body
// reads — must name one logical database, the first entry's (both engines
// report the view's own name first). A stored view runs as the one ClickHouse
// user every tenant shares, so a view in a that read b would serve b to every
// reader of a (the public address(0) grant included), keep doing so after the
// creator lost access to b, and, for a materialized view, copy b into a on
// every insert into b by anyone. `system` is outside the rule's one database,
// so a view body cannot read it either (it never could: creating a view
// needs Write on every database it reads, and system is not registered). A
// remote entry is refused too: a body read of a database hosted by another
// indexer is rewritten into a remote() call that carries a peer-relay JWS,
// which ClickHouse would store in the view's DDL.
//
// ALTER TABLE is held to the same rule. ALTER TABLE ... MODIFY QUERY replaces
// the body of a materialized view, so without the rule a view created within
// its database could be pointed at another one afterwards; a mutation whose
// subquery reads a database hosted by another indexer would store the
// remote() call, with its peer-relay JWS, in the mutation's text; and a
// partition moved or attached from another database is a cross-database move
// like the RENAME that renameStaysInOneDatabase refuses. HouseGate sees an
// ALTER only as its statement type and the tables it names, so every ALTER
// TABLE that names a second database or a remote table is refused.
//
// The check runs before the per-database permission checks, so the refusal
// names the rule rather than a missing grant on the other database.
func viewStaysInItsDatabase(ev *commitgate.Event) error {
	subject := "a view or materialized view"
	switch ev.Type {
	case sqlmeta.StatementTypeCreateView, sqlmeta.StatementTypeCreateMaterializedView:
	case sqlmeta.StatementTypeAlterTable:
		subject = "an ALTER TABLE"
	default:
		return nil
	}
	if len(ev.AccessedTables) == 0 {
		return nil
	}
	home := ev.AccessedTables[0].LogicalDatabase
	for _, a := range ev.AccessedTables {
		if a.LogicalDatabase != home {
			return fmt.Errorf("permission: %s references table %q of database %q; %s may only reference its own database %q",
				ev.Type, a.OriginalTable, a.LogicalDatabase, subject, home)
		}
		if a.IsRemote {
			return fmt.Errorf("permission: %s references table %q of database %q, which is hosted on another indexer; %s may only reference its own database %q",
				ev.Type, a.OriginalTable, a.LogicalDatabase, subject, home)
		}
	}
	return nil
}

// renameStaysInOneDatabase refuses a RENAME TABLE or EXCHANGE TABLES (both
// engines classify EXCHANGE as RENAME TABLE) whose names span more than one
// logical database (housegate#330). Every tenant table lives in the one
// physical database, so ClickHouse would move the object as asked and keep
// its links: a view created over its own database and renamed into another
// keeps reading the first, a materialized view keeps firing on a source moved
// out of its database and keeps writing into a TO table moved into another,
// which is exactly what viewStaysInItsDatabase refuses at creation. HouseGate
// cannot tell a view from a table here, so every cross-database move is
// refused; within one database RENAME and EXCHANGE are unchanged.
func renameStaysInOneDatabase(ev *commitgate.Event) error {
	if ev.Type != sqlmeta.StatementTypeRenameTable || len(ev.AccessedTables) == 0 {
		return nil
	}
	first := ev.AccessedTables[0].LogicalDatabase
	for _, a := range ev.AccessedTables {
		if a.LogicalDatabase != first {
			return fmt.Errorf("permission: %s names databases %q and %q; RENAME TABLE and EXCHANGE TABLES cannot move a table or view to another database",
				ev.Type, first, a.LogicalDatabase)
		}
	}
	return nil
}

// allowsEmptyAccess reports whether a subscribed StatementType may
// legitimately reach the observer with zero AccessedTables.
//
//   - SELECT: FROM-less compute (`SELECT 1`, `SELECT now()`).
//   - SHOW DATABASES: not subscribed today, but defensive — the
//     rewriter rewrites it into a SELECT over a database catalog,
//     not against any concrete DB.
//
// Adding a type here makes "no target" silently succeed; only do so
// when the SQL genuinely cannot have a database to gate against.
func allowsEmptyAccess(t sqlmeta.StatementType) bool {
	switch t {
	case sqlmeta.StatementTypeSelect, sqlmeta.StatementTypeShowDatabases:
		return true
	}
	return false
}

// systemDatabase is ClickHouse's built-in metadata schema. It is never
// registered as a tenant database in NetworkState, and every tenant reaches
// ClickHouse as the one shared user, so ClickHouse's own per-user filtering
// of system tables separates nothing between tenants. A read of it is
// therefore allowed only for the tables on systemReadAllowlist (see
// systemReadAllowed); every write to it fails closed in checkAccess because
// the database is not registered.
const systemDatabase Database = "system"

// systemReadAllowlist is the closed set of system tables a read may name: the
// table-reference allowlist both rewriter engines enforce (rewriter-go
// nameresolve.systemTableAllowlist, rewriter-grpc systemTableAllowlist; spec
// 2026-09-26 §5, "The system database"), kept here as defence in depth so a
// rewriter that stopped refusing a table would still not reach it. Keep the
// two in step: a table added to the engines' list is refused here until it is
// added below, which fails closed.
//
//   - Class (b): static or server-global information that shows nothing of
//     another tenant, and clusters (global topology the Sentio driver reads
//     on connect).
//   - Class (c), per-database metadata the Sentio driver reads by physical
//     name: in dynamic mode both engines serve each read from a derived table
//     filtered to the caller's own databases (housegate/housegate#218), so a
//     caller sees only its own rows. ClickHouse does no per-row filtering of
//     its own here.
var systemReadAllowlist = map[string]bool{
	// class (b)
	"aggregate_function_combinators": true,
	"azure_queue_settings":           true,
	"build_options":                  true,
	"codecs":                         true,
	"collations":                     true,
	"contributors":                   true,
	"dashboards":                     true,
	"data_type_families":             true,
	"database_engines":               true,
	"formats":                        true,
	"functions":                      true,
	"jemalloc_bins":                  true,
	"jemalloc_stats":                 true,
	"keywords":                       true,
	"licenses":                       true,
	"merge_tree_settings":            true,
	"numbers":                        true,
	"numbers_mt":                     true,
	"one":                            true,
	"primes":                         true,
	"privileges":                     true,
	"replicated_merge_tree_settings": true,
	"s3_queue_settings":              true,
	"settings":                       true,
	"settings_changes":               true,
	"table_engines":                  true,
	"table_functions":                true,
	"time_zones":                     true,
	"tokenizers":                     true,
	"unicode":                        true,
	"warnings":                       true,
	"zeros":                          true,
	"zeros_mt":                       true,
	// class (b*), read by the Sentio driver
	"clusters": true,
	// class (c), served tenant-filtered by the rewriter
	"tables":                true,
	"columns":               true,
	"data_skipping_indices": true,
	"projections":           true,
	"parts":                 true,
	"databases":             true,
	"mutations":             true,
}

// systemReadAllowed reports whether a read of system.<table> may pass the
// gate. ClickHouse table names are case-sensitive, so the match is exact. An
// empty table is a database-scoped statement (USE system, SHOW TABLES FROM
// system), which names no rows of any table.
func systemReadAllowed(table string) bool {
	return table == "" || systemReadAllowlist[table]
}

// PublicAccountAddress is the all-zeros Ethereum address acting as a
// public-read pseudo-account. The Read implied by its grant is OR'd into
// every authenticated account's effective permissions during checkAccess —
// granting Read on db `foo` to the public address makes `foo` readable by
// every user. Its Write, Admin and Owner bits are not shared
// (PublicReadBits, housegate/housegate#346).
//
// The address is intentionally the canonical zero address so it
// matches the args-validator's NormalizeEthereumAddress output for
// `0x000…000` and downstream registrar / permission lookups all key
// on the same canonical form.
const PublicAccountAddress AccountAddress = "0x0000000000000000000000000000000000000000"

// checkAccess runs a single (account, db) auth check for the
// `required` bit. Promotion (Owner ⇒ Admin | Write | Read; Write ⇒
// Read; Admin alone does not promote) is handled here via
// promotePermissionBits; callers pass the raw `required` bit from
// permissionPolicy. The Owner bit is stored explicitly in
// DatabasePermissions by sentio-node's database event handlers.
func (o *PermissionCommitGateObserver) checkAccess(account AccountAddress, db Database, table string, required registry.DbAuth, stmtType sqlmeta.StatementType) error {
	if db == systemDatabase && required == registry.DbAuthRead {
		if systemReadAllowed(table) {
			return nil
		}
		return fmt.Errorf("permission: %s of system table %q is not allowed: every tenant shares one ClickHouse user, so only the system tables on the allowlist are readable",
			stmtType, table)
	}
	info, infoOk := o.reg.Get(string(db))
	if !infoOk {
		return fmt.Errorf("permission: database %q is not registered with this proxy", db)
	}
	// PendingDelete is set by sentio-node when an on-chain pending-delete
	// event fires; the database is on its way out and the cleanup flow
	// runs outside the normal user-traffic path. Reject every subscribed
	// statement (read or write) so in-flight clients see a clear error
	// instead of racing with the deletion.
	if info.PendingDelete {
		return fmt.Errorf("permission: database %q is pending deletion", db)
	}
	if required == registry.DbAuthWrite && o.writers != nil {
		ok, err := o.writers.IsDatabaseWriter(string(db), string(account))
		if err != nil {
			return fmt.Errorf("permission: database %q: %w", db, err)
		}
		if !ok {
			return fmt.Errorf("permission: account %s lacks %s on database %q for %s",
				account, prettyAuthBit(required), db, stmtType)
		}
		return nil
	}
	auth := registry.DbAuth(0)
	dbKey := string(db)
	// Lookup miss is treated as "no perms on file" — the final
	// &-test fails and the query is rejected with a clear
	// per-account message.
	if perms, permsOk := o.reg.PermissionsFor(string(account)); permsOk {
		auth |= perms[dbKey]
	}
	// PublicAccountAddress grants public reads: only the Read its grant
	// implies is unioned into the caller's bitmap (PublicReadBits), never
	// its Write, Admin or Owner — the contract unions nothing from
	// address(0) (housegate/housegate#346). Skip the lookup when the caller
	// IS the public address.
	if account != PublicAccountAddress {
		if pubPerms, pubOk := o.reg.PermissionsFor(string(PublicAccountAddress)); pubOk {
			auth |= PublicReadBits(pubPerms[dbKey])
		}
	}
	auth = promotePermissionBits(auth)
	if auth&required == 0 {
		return fmt.Errorf("permission: account %s lacks %s on database %q for %s",
			account, prettyAuthBit(required), db, stmtType)
	}
	return nil
}

// OnStatementException is a no-op — the observer never mutates state.
func (o *PermissionCommitGateObserver) OnStatementException(_ context.Context, _ *commitgate.Event, _ *chproto.Exception) {
}

// promotePermissionBits expands hierarchical permissions: Owner ⇒ Admin|Write|Read,
// Write ⇒ Read. Admin alone does NOT imply Write or Read — it only grants
// the ability to manage permissions (GRANT/REVOKE).
func promotePermissionBits(auth registry.DbAuth) registry.DbAuth {
	if auth&registry.DbAuthOwner != 0 {
		auth |= registry.DbAuthAdmin | registry.DbAuthWrite | registry.DbAuthRead
	}
	if auth&registry.DbAuthWrite != 0 {
		auth |= registry.DbAuthRead
	}
	return auth
}

// prettyAuthBit produces a human-readable noun for a single DbAuth
// bit. Falls back to a hex form for unknown / composite bits so the
// error message stays parseable.
func prettyAuthBit(b registry.DbAuth) string {
	switch b {
	case registry.DbAuthRead:
		return "read"
	case registry.DbAuthWrite:
		return "write"
	case registry.DbAuthAdmin:
		return "admin"
	case registry.DbAuthOwner:
		return "owner"
	default:
		return fmt.Sprintf("auth=%x", int64(b))
	}
}

// Compile-time check the observer satisfies the commitgate contract.
var _ commitgate.Observer = (*PermissionCommitGateObserver)(nil)
