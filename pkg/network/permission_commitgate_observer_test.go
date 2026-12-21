package network

import (
	"context"
	"strings"
	"testing"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/plugins/commitgate"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/sqlmeta"
)

// fixturePerm builds an InMemoryNetworkState with a single database
// `db` plus an optional permission bitmap for an account. The Owner
// bit is stored in DatabasePermissions, not in DatabaseInfo.Owner.
func fixturePerm(db Database, owner AccountAddress, account AccountAddress, perm registry.DbAuth) *InMemoryNetworkState {
	st := NewInMemoryNetworkState()
	st.DatabaseInfos[db] = DatabaseInfo{
		DatabaseId: string(db),
		Tables:     []TableInfo{},
	}
	// Give the owner the Owner bit so promotion tests work.
	if owner != "" {
		st.DatabasePermissions[owner] = DatabasePermissions{db: registry.DbAuthOwner}
	}
	if account != "" && perm != 0 {
		if st.DatabasePermissions[account] == nil {
			st.DatabasePermissions[account] = DatabasePermissions{}
		}
		st.DatabasePermissions[account][db] |= perm
	}
	return st
}

func newPermObserver(st *InMemoryNetworkState) *PermissionCommitGateObserver {
	return NewPermissionCommitGateObserver(st)
}

// TestPermission_RejectsUnspecified: principle #1 — an unclassified
// statement must never be forwarded. Subscribing to Unspecified is
// what gives the observer the opportunity to reject; this test guards
// the explicit reject path inside BeforeStatement.
func TestPermission_RejectsUnspecified(t *testing.T) {
	st := fixturePerm("foo", "alice", "", 0)
	o := newPermObserver(st)

	ev := newEvent(sqlmeta.StatementTypeUnspecified, "alice", "foo", "")
	err := o.BeforeStatement(context.Background(), ev)
	if err == nil {
		t.Fatal("expected reject for Unspecified, got nil")
	}
	if !strings.Contains(err.Error(), "Unspecified") {
		t.Errorf("error should mention Unspecified, got %v", err)
	}
}

func TestPermission_SubscribedTypesMatchesPolicy(t *testing.T) {
	o := newPermObserver(NewInMemoryNetworkState())
	subs := o.SubscribedTypes()

	// Every subscribed type other than Unspecified must have a
	// policy entry; otherwise BeforeStatement returns the "no
	// policy" error and the observer hard-rejects all traffic.
	for _, t0 := range subs {
		if t0 == sqlmeta.StatementTypeUnspecified {
			continue
		}
		if _, ok := permissionPolicy[t0]; !ok {
			t.Errorf("subscribed type %s has no policy entry", t0)
		}
	}

	// And every policy entry must be in the subscribed list,
	// otherwise the policy can't fire.
	have := make(map[sqlmeta.StatementType]bool, len(subs))
	for _, t0 := range subs {
		have[t0] = true
	}
	for t0 := range permissionPolicy {
		if !have[t0] {
			t.Errorf("policy type %s is not in SubscribedTypes()", t0)
		}
	}
}

func TestPermission_RejectsAnonymous(t *testing.T) {
	st := fixturePerm("foo", "alice", "", 0)
	o := newPermObserver(st)

	ev := newEvent(sqlmeta.StatementTypeSelect, "" /* anonymous */, "foo", "t")
	err := o.BeforeStatement(context.Background(), ev)
	if err == nil || !strings.Contains(err.Error(), "authenticated") {
		t.Fatalf("expected authentication-required error, got %v", err)
	}
}

func TestPermission_RejectsUnknownDatabase(t *testing.T) {
	st := NewInMemoryNetworkState() // no DB registered
	o := newPermObserver(st)

	ev := newEvent(sqlmeta.StatementTypeSelect, "alice", "foo", "t")
	err := o.BeforeStatement(context.Background(), ev)
	if err == nil || !strings.Contains(err.Error(), "not registered") {
		t.Fatalf("expected unknown-database error, got %v", err)
	}
}

// TestPermission_AllowsSystemReads: ClickHouse's built-in `system`
// schema is never registered in NetworkState, but tools like
// clickhouse-client UNION-read system.functions / system.tables / ...
// for command-line suggestions on connect, and the Sentio driver reads the
// class (c) metadata tables, which the rewriter serves tenant-filtered.
// Reads of allowlisted tables must succeed without a NetworkState entry.
func TestPermission_AllowsSystemReads(t *testing.T) {
	st := NewInMemoryNetworkState() // system not registered
	o := newPermObserver(st)

	for _, typ := range []sqlmeta.StatementType{
		sqlmeta.StatementTypeSelect,
		sqlmeta.StatementTypeDescribe,
		sqlmeta.StatementTypeShowTables,
		sqlmeta.StatementTypeShowCreateTable,
		sqlmeta.StatementTypeExistsTable,
		sqlmeta.StatementTypeUse,
	} {
		for _, table := range []string{"functions", "clusters", "tables", "columns", "parts", "mutations", "databases"} {
			t.Run(typ.String()+"/"+table, func(t *testing.T) {
				ev := newEvent(typ, "alice", "system", table)
				if err := o.BeforeStatement(context.Background(), ev); err != nil {
					t.Fatalf("expected system read to be allowed, got %v", err)
				}
			})
		}
	}
}

// TestPermission_AllowsDatabaseScopedSystemStatements: USE system and SHOW
// TABLES FROM system name the database but no table, so no rows of any
// system table.
func TestPermission_AllowsDatabaseScopedSystemStatements(t *testing.T) {
	o := newPermObserver(NewInMemoryNetworkState())
	for _, typ := range []sqlmeta.StatementType{sqlmeta.StatementTypeUse, sqlmeta.StatementTypeShowTables} {
		t.Run(typ.String(), func(t *testing.T) {
			ev := newEvent(typ, "alice", "system", "")
			if err := o.BeforeStatement(context.Background(), ev); err != nil {
				t.Fatalf("expected %s of system to be allowed, got %v", typ, err)
			}
		})
	}
}

// TestPermission_RejectsSystemReadsOffAllowlist (housegate/housegate#218):
// every tenant reaches ClickHouse as one shared user, so a system table off
// the engines' allowlist shows other tenants' queries, objects or settings.
// The gate refuses it even if a rewriter let it through. Names match
// exactly (ClickHouse table names are case-sensitive).
func TestPermission_RejectsSystemReadsOffAllowlist(t *testing.T) {
	o := newPermObserver(NewInMemoryNetworkState())
	for _, table := range []string{
		"processes", "query_log", "users", "grants", "parts_columns",
		"completions", "projection_parts", "dictionaries", "Tables", "TABLES",
	} {
		t.Run(table, func(t *testing.T) {
			ev := newEvent(sqlmeta.StatementTypeSelect, "alice", "system", table)
			err := o.BeforeStatement(context.Background(), ev)
			if err == nil || !strings.Contains(err.Error(), "system table") {
				t.Fatalf("expected system.%s read to be refused, got %v", table, err)
			}
		})
	}
}

// TestPermission_RejectsMixedReadOfSystemTableOffAllowlist: a tenant read
// joined with a refused system table is refused as a whole, even when the
// caller may read the tenant database.
func TestPermission_RejectsMixedReadOfSystemTableOffAllowlist(t *testing.T) {
	st := fixturePerm("foo", "alice", "", 0)
	o := newPermObserver(st)
	ev := &commitgate.Event{
		Type:   sqlmeta.StatementTypeSelect,
		User:   "alice",
		Values: make(map[string]any),
		AccessedTables: []sqlmeta.AccessedTable{
			{OriginalDatabase: "foo", OriginalTable: "t", LogicalDatabase: "foo"},
			{OriginalDatabase: "system", OriginalTable: "processes", LogicalDatabase: "system"},
		},
	}
	if err := o.BeforeStatement(context.Background(), ev); err == nil || !strings.Contains(err.Error(), "processes") {
		t.Fatalf("expected the system.processes entry to be refused, got %v", err)
	}
}

// TestPermission_AllowsMixedSystemAndTenantReads: the suggestion
// query mixes system.* with no tenant tables, but a SELECT that
// joins / unions a tenant DB with system.* must still gate on the
// tenant DB. The system entry should pass through; the tenant entry
// should be checked normally.
func TestPermission_AllowsMixedSystemAndTenantReads(t *testing.T) {
	st := fixturePerm("foo", "alice", "", 0)
	o := newPermObserver(st)

	ev := &commitgate.Event{
		Type:   sqlmeta.StatementTypeSelect,
		User:   "alice",
		Values: make(map[string]any),
		AccessedTables: []sqlmeta.AccessedTable{
			{OriginalDatabase: "system", OriginalTable: "tables", LogicalDatabase: "system"},
			{OriginalDatabase: "foo", OriginalTable: "t", LogicalDatabase: "foo"},
		},
	}
	if err := o.BeforeStatement(context.Background(), ev); err != nil {
		t.Fatalf("expected mixed read to be allowed, got %v", err)
	}
}

// TestPermission_RejectsSystemWrites: the system whitelist is
// read-only. INSERT / DDL targeting `system` must still fail-closed
// — `system` is not registered, so RetrieveDatabaseInfo misses and
// the standard "not registered" error fires. CH itself rejects
// writes to the system schema, but defence-in-depth.
func TestPermission_RejectsSystemWrites(t *testing.T) {
	st := NewInMemoryNetworkState()
	o := newPermObserver(st)

	for _, typ := range []sqlmeta.StatementType{
		sqlmeta.StatementTypeInsert,
		sqlmeta.StatementTypeAlterTable,
		sqlmeta.StatementTypeDropTable,
	} {
		t.Run(typ.String(), func(t *testing.T) {
			ev := newEvent(typ, "alice", "system", "settings")
			err := o.BeforeStatement(context.Background(), ev)
			if err == nil || !strings.Contains(err.Error(), "not registered") {
				t.Fatalf("expected system write to be rejected, got %v", err)
			}
		})
	}
}

func TestPermission_OwnerBypassesBitmap(t *testing.T) {
	// Alice holds the explicit Owner bit in DatabasePermissions.
	// Promotion (Owner→Admin→Write→Read) must grant her every
	// operation we subscribe to.
	st := fixturePerm("foo", "alice", "alice", registry.DbAuthOwner)
	o := newPermObserver(st)

	for _, tc := range []struct {
		name string
		typ  sqlmeta.StatementType
	}{
		{"select", sqlmeta.StatementTypeSelect},
		{"insert", sqlmeta.StatementTypeInsert},
		{"alter", sqlmeta.StatementTypeAlterTable},
		{"drop_db", sqlmeta.StatementTypeDropDatabase},
		{"grant", sqlmeta.StatementTypeGrant},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := "t"
			if tc.typ == sqlmeta.StatementTypeDropDatabase {
				table = ""
			}
			ev := newEvent(tc.typ, "alice", "foo", table)
			if err := o.BeforeStatement(context.Background(), ev); err != nil {
				t.Errorf("owner should be allowed for %s, got %v", tc.typ, err)
			}
		})
	}
}

func TestPermission_ReadBitGatesSelect(t *testing.T) {
	// Bob holds Read on "foo" owned by Alice.
	st := fixturePerm("foo", "alice", "bob", registry.DbAuthRead)
	o := newPermObserver(st)

	for _, tc := range []struct {
		name      string
		typ       sqlmeta.StatementType
		permitted bool
	}{
		// Read-bit-required → Bob (Read) passes.
		{"select_ok", sqlmeta.StatementTypeSelect, true},
		{"describe_ok", sqlmeta.StatementTypeDescribe, true},
		{"use_ok", sqlmeta.StatementTypeUse, true},
		{"show_tables_ok", sqlmeta.StatementTypeShowTables, true},

		// Write-bit-required → Bob (Read only) fails.
		{"insert_denied", sqlmeta.StatementTypeInsert, false},
		{"create_table_denied", sqlmeta.StatementTypeCreateTable, false},
		{"truncate_denied", sqlmeta.StatementTypeTruncateTable, false},
		{"create_view_denied", sqlmeta.StatementTypeCreateView, false},
		{"create_mat_view_denied", sqlmeta.StatementTypeCreateMaterializedView, false},
		{"drop_view_denied", sqlmeta.StatementTypeDropView, false},

		// Admin-bit-required → Bob (Read only) fails.
		{"alter_denied", sqlmeta.StatementTypeAlterTable, false},
		{"grant_denied", sqlmeta.StatementTypeGrant, false},

		// Owner-bit-required → Bob (Read only, not owner) fails.
		{"drop_db_denied", sqlmeta.StatementTypeDropDatabase, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := "t"
			if tc.typ == sqlmeta.StatementTypeDropDatabase || tc.typ == sqlmeta.StatementTypeUse {
				table = ""
			}
			ev := newEvent(tc.typ, "bob", "foo", table)
			err := o.BeforeStatement(context.Background(), ev)
			if tc.permitted && err != nil {
				t.Errorf("expected allow, got %v", err)
			}
			if !tc.permitted && err == nil {
				t.Errorf("expected deny, got nil")
			}
		})
	}
}

// TestPermission_ViewsRequireWrite verifies CREATE/DROP VIEW and
// CREATE MATERIALIZED VIEW are gated on the Write bit — symmetric with
// CREATE/DROP TABLE. An account holding exactly DbAuthWrite passes;
// the same statement from a Read-only account is rejected.
func TestPermission_ViewsRequireWrite(t *testing.T) {
	for _, typ := range []sqlmeta.StatementType{
		sqlmeta.StatementTypeCreateView,
		sqlmeta.StatementTypeCreateMaterializedView,
		sqlmeta.StatementTypeDropView,
	} {
		t.Run(typ.String()+"_write_allowed", func(t *testing.T) {
			st := fixturePerm("foo", "alice", "bob", registry.DbAuthWrite)
			o := newPermObserver(st)
			ev := newEvent(typ, "bob", "foo", "v")
			if err := o.BeforeStatement(context.Background(), ev); err != nil {
				t.Errorf("Write bit should satisfy %s, got %v", typ, err)
			}
		})
		t.Run(typ.String()+"_read_denied", func(t *testing.T) {
			st := fixturePerm("foo", "alice", "bob", registry.DbAuthRead)
			o := newPermObserver(st)
			ev := newEvent(typ, "bob", "foo", "v")
			if err := o.BeforeStatement(context.Background(), ev); err == nil {
				t.Errorf("Read-only account must NOT satisfy %s", typ)
			}
		})
	}
}

// viewEvent is a CREATE [MATERIALIZED] VIEW event whose AccessedTables are
// the given "db.table" entries, in order.
func viewEvent(typ sqlmeta.StatementType, user string, entries ...string) *commitgate.Event {
	ev := &commitgate.Event{Type: typ, User: user, Values: make(map[string]any)}
	for _, e := range entries {
		db, table, _ := strings.Cut(e, ".")
		ev.AccessedTables = append(ev.AccessedTables, sqlmeta.AccessedTable{
			OriginalDatabase: db, OriginalTable: table, LogicalDatabase: db,
		})
	}
	return ev
}

// TestPermission_ViewMustStayInItsDatabase: a view or materialized view may
// reference only its own logical database (housegate#330). A stored view is
// executed by the one ClickHouse user every tenant shares, so a body that
// read another database would hand that database to every reader of the
// view's database, keep doing so after the creator's access is revoked, and,
// for a materialized view, copy it on every insert. Owner on both databases
// does not help; the error names the foreign database and the rule.
func TestPermission_ViewMustStayInItsDatabase(t *testing.T) {
	newState := func() *InMemoryNetworkState {
		st := fixturePerm("foo", "alice", "bob", registry.DbAuthOwner)
		st.DatabaseInfos["bar"] = DatabaseInfo{DatabaseId: "bar", Tables: []TableInfo{}}
		st.DatabasePermissions["bob"]["bar"] = registry.DbAuthOwner
		return st
	}
	view, mv := sqlmeta.StatementTypeCreateView, sqlmeta.StatementTypeCreateMaterializedView
	for _, tc := range []struct {
		name    string
		ev      *commitgate.Event
		foreign string // "" = allowed
	}{
		{"view over its own database", viewEvent(view, "bob", "foo.v", "foo.t", "foo.u"), ""},
		{"view with no source", viewEvent(view, "bob", "foo.v"), ""},
		{"materialized view within its database", viewEvent(mv, "bob", "foo.mv", "foo.dst", "foo.src"), ""},
		{"view over another database", viewEvent(view, "bob", "foo.v", "bar.secret"), "bar"},
		{"view over both databases", viewEvent(view, "bob", "foo.v", "foo.t", "bar.secret"), "bar"},
		{"materialized view reading another database", viewEvent(mv, "bob", "foo.mv", "foo.dst", "bar.src"), "bar"},
		{"materialized view writing another database", viewEvent(mv, "bob", "foo.mv", "bar.dst", "foo.src"), "bar"},
		{"view over a system table", viewEvent(view, "bob", "foo.v", "system.numbers"), "system"},
		{"view not reported first", viewEvent(view, "bob", "bar.secret", "foo.v"), "foo"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := newPermObserver(newState()).BeforeStatement(context.Background(), tc.ev)
			if tc.foreign == "" {
				if err != nil {
					t.Fatalf("expected allow, got %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected the same-database refusal, got nil")
			}
			if !strings.Contains(err.Error(), `database "`+tc.foreign+`"`) ||
				!strings.Contains(err.Error(), "may only reference its own database") {
				t.Errorf("error should name %q and the same-database rule, got %v", tc.foreign, err)
			}
		})
	}

	t.Run("remote source", func(t *testing.T) {
		ev := viewEvent(view, "bob", "foo.v", "bar.t")
		ev.AccessedTables[1].IsRemote = true
		if err := newPermObserver(newState()).BeforeStatement(context.Background(), ev); err == nil {
			t.Fatal("a view over a database hosted on another indexer must be refused")
		}
	})

	// The rule is about view bodies only: DROP VIEW and a cross-database
	// SELECT keep the per-database checks.
	t.Run("drop view and select unaffected", func(t *testing.T) {
		o := newPermObserver(newState())
		if err := o.BeforeStatement(context.Background(), viewEvent(sqlmeta.StatementTypeDropView, "bob", "foo.v")); err != nil {
			t.Errorf("DROP VIEW: %v", err)
		}
		if err := o.BeforeStatement(context.Background(), viewEvent(sqlmeta.StatementTypeSelect, "bob", "foo.t", "bar.t")); err != nil {
			t.Errorf("cross-database SELECT: %v", err)
		}
	})

	// The view's own database still needs Write.
	t.Run("read only on the view database", func(t *testing.T) {
		st := fixturePerm("foo", "alice", "bob", registry.DbAuthRead)
		if err := newPermObserver(st).BeforeStatement(context.Background(), viewEvent(view, "bob", "foo.v", "foo.t")); err == nil {
			t.Fatal("Read on the view's database must not satisfy CREATE VIEW")
		}
	})
}

// TestPermission_AlterTableMustStayInItsDatabase: ALTER TABLE is held to the
// rule of CREATE VIEW. ALTER TABLE ... MODIFY QUERY replaces the body of a
// materialized view, so an ALTER that names a second database, or a table
// hosted on another indexer, is refused whatever the account holds on both.
func TestPermission_AlterTableMustStayInItsDatabase(t *testing.T) {
	newState := func() *InMemoryNetworkState {
		st := fixturePerm("foo", "alice", "bob", registry.DbAuthOwner)
		st.DatabaseInfos["bar"] = DatabaseInfo{DatabaseId: "bar", Tables: []TableInfo{}}
		st.DatabasePermissions["bob"]["bar"] = registry.DbAuthOwner
		return st
	}
	alter := sqlmeta.StatementTypeAlterTable
	for _, tc := range []struct {
		name    string
		ev      *commitgate.Event
		foreign string // "" = allowed
	}{
		{"alter of one table", viewEvent(alter, "bob", "foo.t"), ""},
		{"modify query within its database", viewEvent(alter, "bob", "foo.mv", "foo.src"), ""},
		{"modify query reading another database", viewEvent(alter, "bob", "foo.mv", "bar.secret"), "bar"},
		{"modify query reading both databases", viewEvent(alter, "bob", "foo.mv", "foo.src", "bar.secret"), "bar"},
		{"modify query reading a system table", viewEvent(alter, "bob", "foo.mv", "system.numbers"), "system"},
		{"altered table not reported first", viewEvent(alter, "bob", "bar.secret", "foo.mv"), "foo"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := newPermObserver(newState()).BeforeStatement(context.Background(), tc.ev)
			if tc.foreign == "" {
				if err != nil {
					t.Fatalf("expected allow, got %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected the same-database refusal, got nil")
			}
			if !strings.Contains(err.Error(), `database "`+tc.foreign+`"`) ||
				!strings.Contains(err.Error(), "an ALTER TABLE may only reference its own database") {
				t.Errorf("error should name %q and the same-database rule, got %v", tc.foreign, err)
			}
		})
	}

	t.Run("remote source", func(t *testing.T) {
		ev := viewEvent(alter, "bob", "foo.mv", "foo.src")
		ev.AccessedTables[1].IsRemote = true
		err := newPermObserver(newState()).BeforeStatement(context.Background(), ev)
		if err == nil || !strings.Contains(err.Error(), "hosted on another indexer") {
			t.Fatalf("an ALTER TABLE over a table hosted on another indexer must be refused, got %v", err)
		}
	})

	// The altered table's own database still needs Admin.
	t.Run("write only on the database", func(t *testing.T) {
		st := fixturePerm("foo", "alice", "bob", registry.DbAuthWrite)
		if err := newPermObserver(st).BeforeStatement(context.Background(), viewEvent(alter, "bob", "foo.t")); err == nil {
			t.Fatal("Write on the table's database must not satisfy ALTER TABLE")
		}
	})
}

// TestPermission_RenameStaysInOneDatabase: RENAME TABLE and EXCHANGE TABLES
// (classified RENAME TABLE) may not move a name to another database
// (housegate#330), or a view created over its own database could be renamed
// into another and keep reading the first. Admin on both databases does not
// help; renames within one database pass.
func TestPermission_RenameStaysInOneDatabase(t *testing.T) {
	st := fixturePerm("foo", "alice", "bob", registry.DbAuthOwner)
	st.DatabaseInfos["bar"] = DatabaseInfo{DatabaseId: "bar", Tables: []TableInfo{}}
	st.DatabasePermissions["bob"]["bar"] = registry.DbAuthOwner
	o := newPermObserver(st)
	rename := sqlmeta.StatementTypeRenameTable
	for _, tc := range []struct {
		name    string
		ev      *commitgate.Event
		refused bool
	}{
		{"within one database", viewEvent(rename, "bob", "foo.v", "foo.w"), false},
		{"several pairs within one database", viewEvent(rename, "bob", "foo.a", "foo.b", "foo.c", "foo.d"), false},
		{"to another database", viewEvent(rename, "bob", "foo.v", "bar.v"), true},
		{"one pair of several crosses", viewEvent(rename, "bob", "foo.a", "foo.b", "bar.c", "foo.d"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := o.BeforeStatement(context.Background(), tc.ev)
			if !tc.refused {
				if err != nil {
					t.Fatalf("expected allow, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "cannot move a table or view to another database") {
				t.Fatalf("expected the cross-database rename refusal, got %v", err)
			}
		})
	}
}

func TestPermission_WriteBitPromotesToRead(t *testing.T) {
	// Holding only DbAuthWrite must satisfy a Read check thanks to
	// the promotion chain (Write → Read).
	st := fixturePerm("foo", "alice", "bob", registry.DbAuthWrite)
	o := newPermObserver(st)

	ev := newEvent(sqlmeta.StatementTypeSelect, "bob", "foo", "t")
	if err := o.BeforeStatement(context.Background(), ev); err != nil {
		t.Errorf("Write should promote to Read for SELECT, got %v", err)
	}
}

func TestPermission_AdminBitDoesNotPromoteToWrite(t *testing.T) {
	// Admin alone does NOT satisfy Write checks (CREATE TABLE etc.)
	// — it only grants the ability to manage permissions (GRANT/REVOKE).
	st := fixturePerm("foo", "alice", "bob", registry.DbAuthAdmin)
	o := newPermObserver(st)

	if err := o.BeforeStatement(context.Background(),
		newEvent(sqlmeta.StatementTypeCreateTable, "bob", "foo", "t")); err == nil {
		t.Errorf("Admin alone must NOT satisfy Write for CREATE TABLE")
	}
	if err := o.BeforeStatement(context.Background(),
		newEvent(sqlmeta.StatementTypeDropDatabase, "bob", "foo", "")); err == nil {
		t.Errorf("Admin must NOT satisfy Owner-only DROP DATABASE")
	}
	// But Admin CAN do GRANT/REVOKE (Admin-level operations).
	if err := o.BeforeStatement(context.Background(),
		newEvent(sqlmeta.StatementTypeGrant, "bob", "foo", "")); err != nil {
		t.Errorf("Admin should satisfy Admin-level GRANT, got %v", err)
	}
}

func TestPermission_OwnerOnlyDropDatabase(t *testing.T) {
	// The Owner bit held in DatabasePermissions suffices for DROP
	// DATABASE. Both alice and bob hold the Owner bit explicitly.
	st := NewInMemoryNetworkState()
	st.DatabaseInfos["foo"] = DatabaseInfo{DatabaseId: "foo"}
	st.DatabasePermissions["alice"] = DatabasePermissions{"foo": registry.DbAuthOwner}
	st.DatabasePermissions["bob"] = DatabasePermissions{"foo": registry.DbAuthOwner}

	o := newPermObserver(st)

	if err := o.BeforeStatement(context.Background(),
		newEvent(sqlmeta.StatementTypeDropDatabase, "alice", "foo", "")); err != nil {
		t.Errorf("Owner-bit holder must be allowed to DROP DATABASE, got %v", err)
	}
	if err := o.BeforeStatement(context.Background(),
		newEvent(sqlmeta.StatementTypeDropDatabase, "bob", "foo", "")); err != nil {
		t.Errorf("explicit Owner-bit holder must be allowed to DROP DATABASE, got %v", err)
	}

	// Carol has nothing → denied.
	if err := o.BeforeStatement(context.Background(),
		newEvent(sqlmeta.StatementTypeDropDatabase, "carol", "foo", "")); err == nil {
		t.Errorf("non-owner without Owner bit must be denied")
	}
}

// TestPermission_MultiTarget_Union: principle behind the multi-target
// refactor. SELECT * FROM d1.t UNION SELECT * FROM d2.t lands two
// AccessedTables on the Event. The observer must check Read on EVERY
// entry; a deny on any one short-circuits with an account-aware
// message naming the offending DB.
func TestPermission_MultiTarget_Union(t *testing.T) {
	st := NewInMemoryNetworkState()
	st.DatabaseInfos["d1"] = DatabaseInfo{DatabaseId: "d1"}
	st.DatabaseInfos["d2"] = DatabaseInfo{DatabaseId: "d2"}
	st.DatabasePermissions["alice"] = DatabasePermissions{"d1": registry.DbAuthOwner, "d2": registry.DbAuthOwner}
	// Bob has Read on d1 only.
	st.DatabasePermissions["bob"] = DatabasePermissions{"d1": registry.DbAuthRead}
	o := newPermObserver(st)

	// Both targets — second one denies.
	ev := &commitgate.Event{
		Type: sqlmeta.StatementTypeSelect,
		User: "bob",
		AccessedTables: []sqlmeta.AccessedTable{
			{LogicalDatabase: "d1", OriginalTable: "t"},
			{LogicalDatabase: "d2", OriginalTable: "t"},
		},
	}
	err := o.BeforeStatement(context.Background(), ev)
	if err == nil {
		t.Fatal("expected deny on d2; got nil")
	}
	if !strings.Contains(err.Error(), `"d2"`) {
		t.Errorf("error should name the failing DB; got %v", err)
	}

	// Both within bob's perms now → passes.
	st.DatabasePermissions["bob"]["d2"] = registry.DbAuthRead
	if err := o.BeforeStatement(context.Background(), ev); err != nil {
		t.Errorf("expected allow when bob holds Read on both; got %v", err)
	}
}

// TestPermission_RejectsPendingDelete: a database with PendingDelete=true
// is being torn down by the network's cleanup flow. Reject every
// subscribed statement (read or write, including DROP DATABASE itself)
// so in-flight clients see a clear error instead of racing the deletion.
func TestPermission_RejectsPendingDelete(t *testing.T) {
	st := NewInMemoryNetworkState()
	st.DatabaseInfos["foo"] = DatabaseInfo{DatabaseId: "foo", PendingDelete: true}
	st.DatabasePermissions["alice"] = DatabasePermissions{"foo": registry.DbAuthOwner}
	o := newPermObserver(st)

	for _, tc := range []struct {
		name string
		typ  sqlmeta.StatementType
	}{
		{"select", sqlmeta.StatementTypeSelect},
		{"insert", sqlmeta.StatementTypeInsert},
		{"alter", sqlmeta.StatementTypeAlterTable},
		{"drop_db", sqlmeta.StatementTypeDropDatabase},
		{"grant", sqlmeta.StatementTypeGrant},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := "t"
			if tc.typ == sqlmeta.StatementTypeDropDatabase ||
				tc.typ == sqlmeta.StatementTypeGrant {
				table = ""
			}
			ev := newEvent(tc.typ, "alice", "foo", table)
			err := o.BeforeStatement(context.Background(), ev)
			if err == nil {
				t.Fatalf("expected reject for %s on pending-delete DB; got nil", tc.typ)
			}
			if !strings.Contains(err.Error(), "pending deletion") {
				t.Errorf("error should mention pending deletion; got %v", err)
			}
		})
	}
}

// TestPermission_FromlessSelect_Allowed: `SELECT 1` and friends
// surface zero AccessedTables. The observer allows them — there is
// nothing to gate. Guards the regression that previously rejected
// these queries with the misleading "rewriter did not surface
// accessed tables" message.
func TestPermission_FromlessSelect_Allowed(t *testing.T) {
	o := newPermObserver(NewInMemoryNetworkState())
	ev := &commitgate.Event{
		Type: sqlmeta.StatementTypeSelect,
		User: "bob",
		// Empty AccessedTables — FROM-less compute.
	}
	if err := o.BeforeStatement(context.Background(), ev); err != nil {
		t.Errorf("FROM-less SELECT must be allowed; got %v", err)
	}
}

// TestPermission_USE_UsesSynthesisedAccess: USE chen_test arrives at
// the observer with a single AccessedTables entry synthesised by
// commitgate.buildEvent from qctx.DatabaseRewrites. The observer
// treats it like any other Read check.
func TestPermission_USE_UsesSynthesisedAccess(t *testing.T) {
	st := fixturePerm("chen_test", "alice", "bob", registry.DbAuthRead)
	o := newPermObserver(st)
	ev := &commitgate.Event{
		Type: sqlmeta.StatementTypeUse,
		User: "bob",
		AccessedTables: []sqlmeta.AccessedTable{
			{LogicalDatabase: "chen_test", PhysicalDatabase: "testnet"},
		},
	}
	if err := o.BeforeStatement(context.Background(), ev); err != nil {
		t.Errorf("USE on a Read-permitted DB must succeed; got %v", err)
	}
}

// TestPermission_EmptyAccessedTables_FailsClosed: for any subscribed
// type other than the explicit allow-list (SELECT / SHOW DATABASES),
// missing AccessedTables means the rewriter contract drifted —
// reject with a clear message.
func TestPermission_EmptyAccessedTables_FailsClosed(t *testing.T) {
	o := newPermObserver(NewInMemoryNetworkState())
	ev := &commitgate.Event{
		Type: sqlmeta.StatementTypeCreateTable,
		User: "alice",
	}
	err := o.BeforeStatement(context.Background(), ev)
	if err == nil {
		t.Fatal("CREATE_TABLE without AccessedTables must be rejected")
	}
	if !strings.Contains(err.Error(), "no AccessedTables") {
		t.Errorf("error should call out missing AccessedTables; got %v", err)
	}
}

// TestPermission_PublicAddress_OrsIntoEffectivePerms: a permission
// granted to PublicAccountAddress (the all-zeros Ethereum address)
// must be reachable by every other authenticated account, in addition
// to whatever that account's own bitmap holds.
func TestPermission_PublicAddress_OrsIntoEffectivePerms(t *testing.T) {
	st := NewInMemoryNetworkState()
	st.DatabaseInfos["foo"] = DatabaseInfo{DatabaseId: "foo"}
	// Bob has nothing of his own; the public address holds Read.
	st.DatabasePermissions[PublicAccountAddress] = DatabasePermissions{"foo": registry.DbAuthRead}
	o := newPermObserver(st)

	// Bob can SELECT thanks to the public Read grant.
	if err := o.BeforeStatement(context.Background(),
		newEvent(sqlmeta.StatementTypeSelect, "bob", "foo", "t")); err != nil {
		t.Errorf("public Read should let bob SELECT, got %v", err)
	}

	// Bob still cannot INSERT — the public grant only covers Read.
	if err := o.BeforeStatement(context.Background(),
		newEvent(sqlmeta.StatementTypeInsert, "bob", "foo", "t")); err == nil {
		t.Errorf("public Read must NOT promote to Write for INSERT")
	}

	// Bob's own Write bit unions with the public Read — INSERT now passes.
	st.DatabasePermissions["bob"] = DatabasePermissions{"foo": registry.DbAuthWrite}
	if err := o.BeforeStatement(context.Background(),
		newEvent(sqlmeta.StatementTypeInsert, "bob", "foo", "t")); err != nil {
		t.Errorf("bob's own Write should allow INSERT, got %v", err)
	}
}

// TestPermission_PublicAddress_NoFalseAllowWithoutPublicGrant: control
// case for the public-address feature — when the public address has
// nothing on a database, accounts without their own grant remain
// denied.
func TestPermission_PublicAddress_NoFalseAllowWithoutPublicGrant(t *testing.T) {
	st := fixturePerm("foo", "alice", "", 0) // no public grants
	o := newPermObserver(st)

	if err := o.BeforeStatement(context.Background(),
		newEvent(sqlmeta.StatementTypeSelect, "bob", "foo", "t")); err == nil {
		t.Errorf("bob with no perms and no public grant must be denied")
	}
}

// TestPermission_PublicAddress_SelfLookupSkipped: when the executor IS
// the public address, the observer should not double-count public
// permissions. The single bitmap lookup must still satisfy the gate.
func TestPermission_PublicAddress_SelfLookupSkipped(t *testing.T) {
	st := NewInMemoryNetworkState()
	st.DatabaseInfos["foo"] = DatabaseInfo{DatabaseId: "foo"}
	st.DatabasePermissions[PublicAccountAddress] = DatabasePermissions{"foo": registry.DbAuthRead}
	o := newPermObserver(st)

	ev := newEvent(sqlmeta.StatementTypeSelect, string(PublicAccountAddress), "foo", "t")
	if err := o.BeforeStatement(context.Background(), ev); err != nil {
		t.Errorf("public address acting as caller should still pass its own Read, got %v", err)
	}
}

// TestPermission_Operator_Allowed: when the JWS signer is a registered
// operator of the owner (per InMemoryNetworkState.Operators, which
// production wires off the on-chain Permissions contract via the
// statemirror), the observer evaluates DDL/DCL perms against the
// OWNER's bitmap (not the signer's). Owner has Owner bit on `foo`,
// signer (operator) has nothing → DROP DATABASE succeeds.
func TestPermission_Operator_Allowed(t *testing.T) {
	owner := AccountAddress("0xa1e4252cfc8f1a14350d4b25ee2f97809a177117")
	signer := AccountAddress("0xcb4d7ec41a9098420f97ae393a38b0299f6efb64")
	st := fixturePerm("foo", owner, "", 0)
	st.SetOperator(owner, signer, true)
	o := newPermObserver(st)

	ev := newEvent(sqlmeta.StatementTypeDropDatabase, string(signer), "foo", "")
	ev.Owner = string(owner)
	if err := o.BeforeStatement(context.Background(), ev); err != nil {
		t.Errorf("operator with valid isOperator(owner, signer) should pass DROP DATABASE on owner's db; got %v", err)
	}
}

// TestPermission_Operator_NotAuthorized: signer claims owner via
// SQL_x_payer / Event.Owner but State.IsOperator returns false →
// reject with a clear error; the signer's own perms (or lack thereof)
// are irrelevant.
func TestPermission_Operator_NotAuthorized(t *testing.T) {
	owner := AccountAddress("0xa1e4252cfc8f1a14350d4b25ee2f97809a177117")
	signer := AccountAddress("0xcb4d7ec41a9098420f97ae393a38b0299f6efb64")
	st := fixturePerm("foo", owner, "", 0)
	o := newPermObserver(st) // no operator relation registered

	ev := newEvent(sqlmeta.StatementTypeDropDatabase, string(signer), "foo", "")
	ev.Owner = string(owner)
	err := o.BeforeStatement(context.Background(), ev)
	if err == nil {
		t.Fatalf("unauthorized operator must be rejected")
	}
	if !strings.Contains(err.Error(), "not an authorized operator") {
		t.Errorf("error should mention operator-of failure, got %v", err)
	}
}

// TestPermission_NoOwner_LegacyPath: when Event.Owner is empty (legacy
// single-key agent), the observer behaves exactly as before — gates
// on the signer's bitmap. Confirms the operator block is fully no-op
// for backwards compatibility.
func TestPermission_NoOwner_LegacyPath(t *testing.T) {
	owner := AccountAddress("0xa1e4252cfc8f1a14350d4b25ee2f97809a177117")
	st := fixturePerm("foo", owner, "", 0)
	o := newPermObserver(st)

	ev := newEvent(sqlmeta.StatementTypeDropDatabase, string(owner), "foo", "")
	// Owner intentionally empty.
	if err := o.BeforeStatement(context.Background(), ev); err != nil {
		t.Errorf("legacy single-key path (Owner==\"\") should pass for owner; got %v", err)
	}
}

func TestPermission_OnStatementExceptionNoOp(t *testing.T) {
	// The observer is read-only; OnStatementException is a no-op.
	// This test guards against accidental introduction of mutating
	// rollback logic (which would break the idempotency contract).
	st := fixturePerm("foo", "alice", "", 0)
	before, beforePerms := snapshotState(st)

	o := newPermObserver(st)
	ev := newEvent(sqlmeta.StatementTypeSelect, "alice", "foo", "t")
	o.OnStatementException(context.Background(), ev, &chproto.Exception{Code: 60, Message: "boom"})

	after, afterPerms := snapshotState(st)
	if len(before) != len(after) || len(beforePerms) != len(afterPerms) {
		t.Fatalf("OnStatementException must not mutate state")
	}
}

// TestPermission_PublicAddress_GrantsReadOnly pins housegate/housegate#346:
// the public address (0x000…000) is the encoding for public reads, and the
// Databases contract never unions address(0) into another account
// (isDatabaseWriter, GRANT/REVOKE's caller check). So a public Admin, Owner or
// Write grant must not let another account ALTER, RENAME, GRANT, REVOKE,
// write or DROP DATABASE; the Read such a grant implies stays public.
func TestPermission_PublicAddress_GrantsReadOnly(t *testing.T) {
	denied := []sqlmeta.StatementType{
		sqlmeta.StatementTypeAlterTable,
		sqlmeta.StatementTypeRenameTable,
		sqlmeta.StatementTypeGrant,
		sqlmeta.StatementTypeRevoke,
		sqlmeta.StatementTypeInsert,
		sqlmeta.StatementTypeCreateTable,
		sqlmeta.StatementTypeDropTable,
		sqlmeta.StatementTypeDropDatabase,
	}
	for _, bits := range []registry.DbAuth{
		registry.DbAuthAdmin,
		registry.DbAuthOwner,
		registry.DbAuthWrite,
		registry.DbAuthRead | registry.DbAuthWrite | registry.DbAuthAdmin | registry.DbAuthOwner,
	} {
		st := NewInMemoryNetworkState()
		st.DatabaseInfos["foo"] = DatabaseInfo{DatabaseId: "foo"}
		st.DatabasePermissions[PublicAccountAddress] = DatabasePermissions{"foo": bits}
		for _, o := range []*PermissionCommitGateObserver{newPermObserver(st), NewPermissionCommitGateObserverWithWriters(st, st)} {
			for _, typ := range denied {
				ev := newEvent(typ, "bob", "foo", "t")
				if typ == sqlmeta.StatementTypeDropDatabase {
					ev = newEvent(typ, "bob", "foo", "")
				}
				if err := o.BeforeStatement(context.Background(), ev); err == nil {
					t.Errorf("public bits %d: bob's %s must be refused", bits, typ)
				}
			}
			// Admin alone implies no Read, as for any account; Owner and
			// Write imply it.
			err := o.BeforeStatement(context.Background(), newEvent(sqlmeta.StatementTypeSelect, "bob", "foo", "t"))
			if wantRead := bits != registry.DbAuthAdmin; (err == nil) != wantRead {
				t.Errorf("public bits %d: bob's SELECT err = %v, want allowed %v", bits, err, wantRead)
			}
		}
	}
}

// TestInMemoryNetworkState_PublicGrantsAreReadOnly: the registry merges
// only the Read the public address's grant implies into other accounts
// (housegate/housegate#346), so buildDatabaseMap still maps a public
// database and nothing beyond Read reaches another account.
func TestInMemoryNetworkState_PublicGrantsAreReadOnly(t *testing.T) {
	st := NewInMemoryNetworkState()
	for _, db := range []string{"r", "w", "a", "o", "own"} {
		st.DatabaseInfos[Database(db)] = DatabaseInfo{DatabaseId: db}
	}
	st.DatabasePermissions[WildcardAddress] = DatabasePermissions{
		"r": registry.DbAuthRead, "w": registry.DbAuthWrite, "a": registry.DbAuthAdmin, "o": registry.DbAuthOwner,
		"own": registry.DbAuthAdmin,
	}
	st.DatabasePermissions["bob"] = DatabasePermissions{"own": registry.DbAuthWrite}
	perms, ok := st.PermissionsFor("bob")
	if !ok {
		t.Fatal("PermissionsFor(bob) not ok")
	}
	want := map[string]registry.DbAuth{"r": registry.DbAuthRead, "w": registry.DbAuthRead, "o": registry.DbAuthRead, "own": registry.DbAuthWrite}
	for db, w := range want {
		if perms[db] != w {
			t.Errorf("perms[%s] = %d, want %d", db, perms[db], w)
		}
	}
	if _, has := perms["a"]; has {
		t.Errorf("a public Admin-only grant reached bob: %d", perms["a"])
	}
	// An account with no row of its own still sees the public reads.
	if perms, ok := st.PermissionsFor("carol"); !ok || perms["r"] != registry.DbAuthRead || perms["o"] != registry.DbAuthRead {
		t.Errorf("PermissionsFor(carol) = %v, %v", perms, ok)
	}
	// The public address keeps its own row unchanged.
	if perms, _ := st.PermissionsFor(string(WildcardAddress)); perms["a"] != registry.DbAuthAdmin {
		t.Errorf("public row = %v", perms)
	}
	for _, tc := range []struct {
		db     string
		action registry.Action
		want   bool
	}{
		{"r", registry.Read, true}, {"w", registry.Read, true}, {"o", registry.Read, true},
		{"w", registry.Write, false}, {"o", registry.Write, false}, {"a", registry.Read, false},
		{"o", registry.Action(registry.DbAuthAdmin), false}, {"a", registry.Action(registry.DbAuthAdmin), false},
	} {
		got, err := st.HasPermission("carol", tc.db, tc.action)
		if err != nil || got != tc.want {
			t.Errorf("HasPermission(carol, %s, %d) = %v, %v; want %v", tc.db, tc.action, got, err, tc.want)
		}
	}
}

// TestPermission_MultiTargetGrantChecksEveryDelta pins housegate audit
// X-444fd98967 on the permission observer: an Event whose AccessedTables
// names only the first target still has every PrivilegesDeltas database gated.
func TestPermission_MultiTargetGrantChecksEveryDelta(t *testing.T) {
	st := fixturePerm("owned", "alice", "", 0)
	st.DatabaseInfos["victim"] = DatabaseInfo{DatabaseId: "victim"}
	st.DatabasePermissions["alice"]["victim"] = registry.DbAuthRead
	o := newPermObserver(st)

	ev := newEvent(sqlmeta.StatementTypeGrant, "alice", "owned", "")
	ev.PrivilegesDeltas = []sqlmeta.PrivilegeDelta{
		{Action: sqlmeta.PrivilegeActionGrant, Scope: sqlmeta.PrivilegeScopeDatabase, LogicalDatabase: "owned", Privileges: []string{"SELECT"}},
		{Action: sqlmeta.PrivilegeActionGrant, Scope: sqlmeta.PrivilegeScopeDatabase, LogicalDatabase: "victim", Privileges: []string{"ALL"}},
	}
	if err := o.BeforeStatement(context.Background(), ev); err == nil {
		t.Fatal("multi-target GRANT reaching a database alice only reads was accepted")
	}

	ev.PrivilegesDeltas = append(ev.PrivilegesDeltas, sqlmeta.PrivilegeDelta{Action: sqlmeta.PrivilegeActionGrant, Scope: sqlmeta.PrivilegeScopeDatabase, Privileges: []string{"SELECT"}})
	st.DatabasePermissions["alice"]["victim"] = registry.DbAuthAdmin
	if err := o.BeforeStatement(context.Background(), ev); err == nil {
		t.Fatal("GRANT with an unresolved delta database was accepted")
	}
	ev.PrivilegesDeltas = ev.PrivilegesDeltas[:2]
	if err := o.BeforeStatement(context.Background(), ev); err != nil {
		t.Fatalf("multi-target GRANT by an admin of both databases: %v", err)
	}
}
