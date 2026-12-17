package sitable

import "testing"

// TestServing_FollowsCurrentSnapshot: Serving answers from the state's
// current snapshot on every call, exactly
// slices.Contains(ServedDatabases(state.Current()), database): a database is
// served while a Replica table of it is, a database with no Replica table and
// the empty name never are, and the answer moves with every version.
func TestServing_FollowsCurrentSnapshot(t *testing.T) {
	state := NewFake(Ordinary,
		replicaTable("db2.a", 7, 2),
		Table{ID: "db1.t", Status: Active, Schema: testSchema("db1.t")},
	)
	serving := Serving{State: state}
	for database, want := range map[string]bool{
		"db2":   true,
		"db1":   false, // Active, not served from a copy
		"db3":   false,
		"":      false,
		"db2.a": false, // a table id is not a database
	} {
		if got := serving.ServesLocally(database); got != want {
			t.Errorf("ServesLocally(%q) = %v, want %v", database, got, want)
		}
	}

	state.Set() // serving ended
	if serving.ServesLocally("db2") {
		t.Fatal("ServesLocally(db2) = true after the snapshot stopped serving it")
	}
	state.Set(replicaTable("db3.x", 1, 4), replicaTable("db2.b", 2, 2))
	if !serving.ServesLocally("db2") || !serving.ServesLocally("db3") {
		t.Fatal("ServesLocally must follow a snapshot that serves db2 and db3 again")
	}

	// Static serves nothing from a copy.
	if (Serving{State: NewStatic([]string{"db1.t"}, nil, "net")}).ServesLocally("db1") {
		t.Fatal("a static table set serves no database from a copy")
	}
	// A Serving without a state serves nothing.
	if (Serving{}).ServesLocally("db2") {
		t.Fatal("a Serving without a state must serve nothing")
	}
}
