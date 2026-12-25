package rewriter

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/ffifetch/ffitest"
	"github.com/housegate/housegate/pkg/sqlmeta"
	pb "github.com/housegate/rewriter-proto/gen/pb"
	"google.golang.org/protobuf/proto"
)

type copyArgs struct {
	recordingArgs
	allow bool
}

func (a *copyArgs) Begin(context.Context, string) (StorageIntegrityArgsPass, error) { return a, nil }
func (a *copyArgs) AllowSafeInsertSelect(p sqlmeta.SafeInsertSelect) bool {
	return a.allow && p.Database == "db1" && p.Target == "o" && p.Source == "t" && p.PhysicalDatabase == "phys" && p.PhysicalTarget == "db1.o" && p.SafeTable == a.first.Tables["db1.t"].SafeTable
}

func TestSafeInsertSelectEngines(t *testing.T) {
	for _, engine := range []string{EngineNative, EngineGRPC} {
		t.Run(engine, func(t *testing.T) {
			addr := os.Getenv("HOUSEGATE_TEST_REWRITER_ADDR")
			if engine == EngineNative {
				ffitest.LibOrSkip(t)
			} else if addr == "" {
				t.Skip("set HOUSEGATE_TEST_REWRITER_ADDR to run against the gRPC engine")
			}
			sel, err := newBackend(Options{Engine: engine, ServiceAddr: addr, Timeout: 10 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			defer sel.backend.Close()
			args := &copyArgs{recordingArgs: recordingArgs{first: storageIntegrityProbeArgs(false).StorageIntegrity}, allow: true}
			f := remoteRoutingFactory(sel.backend, StorageIntegrityOptions{Enabled: true, Args: args})
			rw := f.NewRewriter(&fakeSession{logical: "db1", physical: "phys"})
			for _, s := range []string{"INSERT INTO db1.o SELECT id FROM db1.t", "INSERT INTO db1.o (id) SELECT id FROM db1.t", "INSERT INTO db1.o SELECT * FROM db1.t", "INSERT INTO o SELECT id FROM t"} {
				res, err := rw.Rewrite(t.Context(), s, "")
				p := res.SafeInsertSelect
				if err != nil || p == nil || p.OriginalSQL != s || p.ExecutedSQL != res.SQL || res.EffectiveReadMode != ReadModeSafe || !args.AllowSafeInsertSelect(*p) {
					t.Errorf("rewrite %q: %v, proof=%+v", s, err, p)
				}
			}
			for _, s := range []string{"INSERT INTO db1.t SELECT id FROM db1.o", "INSERT INTO db1.o SELECT count() FROM db1.t", "INSERT INTO db1.o SELECT * FROM db1.t WHERE id=1", "INSERT INTO db1.o SELECT * FROM db1.t JOIN db1.u USING id", "INSERT INTO db1.t VALUES (3)"} {
				if res, err := rw.Rewrite(t.Context(), s, ""); err == nil || res.SafeInsertSelect != nil {
					t.Errorf("unproved mixed INSERT accepted: %s", s)
				}
			}
			args.allow = false
			if _, err := rw.Rewrite(t.Context(), "INSERT INTO db1.o SELECT id FROM db1.t", ""); err == nil {
				t.Error("unapproved copy bypassed disabled lane")
			}
		})
	}
}

func TestSafeInsertSelectEvidence(t *testing.T) {
	const input = "INSERT INTO db1.o SELECT id FROM db1.t"
	dyn := storageIntegrityProbeArgs(false)
	safe := dyn.GetStorageIntegrity().GetTables()["db1.t"].GetSafeTable()
	answer := &pb.RewriteSQLResponse{Code: pb.RewriteCode_Success, StatementType: pb.StatementType_STATEMENT_TYPE_INSERT, StorageIntegrityContractVersion: StorageIntegrityContractV2,
		SqlAfterRewrite: "INSERT INTO phys.\"db1.o\" SELECT id FROM (SELECT * EXCEPT (_hg_row_id) FROM " + safe + ") AS \"db1.t\"",
		OriginalAccessedTables: []*pb.AccessedTable{
			{OriginalDatabase: "db1", OriginalTable: "t", LogicalDatabase: "db1", PhysicalDatabase: "phys", IsStorageIntegrity: true},
			{OriginalDatabase: "db1", OriginalTable: "o", LogicalDatabase: "db1", PhysicalDatabase: "phys"},
		}, TableRewrites: map[string]string{"db1.o": "phys.db1.o", "db1.t": safe},
	}
	if p := proveSafeInsertSelect(input, dyn, answer); p == nil {
		t.Fatal("reversed reference order must work")
	}
	for _, mutate := range []func(*pb.RewriteTableDynamicArgs, *pb.RewriteSQLResponse){
		func(d *pb.RewriteTableDynamicArgs, r *pb.RewriteSQLResponse) {
			r.OriginalAccessedTables[0].IsRemote = true
		},
		func(d *pb.RewriteTableDynamicArgs, r *pb.RewriteSQLResponse) {
			r.OriginalAccessedTables[1].IsStorageIntegrity = true
		},
		func(d *pb.RewriteTableDynamicArgs, r *pb.RewriteSQLResponse) { r.TableRewrites["db1.o"] = "phys.db1.t" },
		func(d *pb.RewriteTableDynamicArgs, r *pb.RewriteSQLResponse) {
			r.SqlAfterRewrite += " SETTINGS async_insert=1"
		},
		func(d *pb.RewriteTableDynamicArgs, r *pb.RewriteSQLResponse) {
			r.SqlAfterRewrite = strings.Replace(r.SqlAfterRewrite, safe, "phys.hidden", 1)
		},
		func(d *pb.RewriteTableDynamicArgs, r *pb.RewriteSQLResponse) {
			r.StorageIntegrityContractVersion = StorageIntegrityContractV1
		},
		func(d *pb.RewriteTableDynamicArgs, r *pb.RewriteSQLResponse) {
			d.StorageIntegrity.ReadMode = pb.StorageIntegrityArgs_READ_MODE_UNSAFE_LATEST
		},
		func(d *pb.RewriteTableDynamicArgs, r *pb.RewriteSQLResponse) {
			d.StorageIntegrity.Tables["db1.o"] = d.StorageIntegrity.Tables["db1.t"]
		},
		func(d *pb.RewriteTableDynamicArgs, r *pb.RewriteSQLResponse) { d.DatabaseMap["db1"] = "other" },
		func(d *pb.RewriteTableDynamicArgs, r *pb.RewriteSQLResponse) {
			d.LogicalDatabaseToRemoteUpstreamIndex = map[string]string{"db1": "2"}
		},
	} {
		d, r := proto.CloneOf(dyn), proto.CloneOf(answer)
		mutate(d, r)
		if proveSafeInsertSelect(input, d, r) != nil {
			t.Error("invalid evidence accepted")
		}
	}
	for _, s := range []string{input + "; DROP TABLE db1.t", input + " FORMAT RowBinary", input + " WHERE sleep(1)=0", "INSERT INTO FUNCTION remote('x') SELECT * FROM db1.t", "INSERT INTO db1.o SELECT * FROM (SELECT * FROM db1.t)"} {
		if _, _, ok := DirectInsertSelectTarget(s, ""); ok {
			t.Errorf("agent accepted %s", s)
		}
	}
	for _, s := range []string{
		"INSERT INTO db1.o SELECT id FROM db2.t",
		"INSERT INTO db1.o SELECT id FROM o",
		"INSERT INTO db2.o SELECT id FROM t",
		"INSERT INTO o SELECT id FROM db2.t",
		"INSERT INTO `db1.o` SELECT id FROM t",
		"INSERT INTO o SELECT id FROM `db1.t`",
	} {
		if db, table, ok := DirectInsertSelectTarget(s, "db1"); ok || db != "" || table != "" {
			t.Errorf("unexpected agent read setting candidate %s.%s for %q", db, table, s)
		}
	}
	if db, table, ok := DirectInsertSelectTarget("INSERT INTO o (id) SELECT id FROM t", "db1"); !ok || db != "db1" || table != "o" {
		t.Fatal("unqualified destination not resolved")
	}
	for _, tc := range []struct {
		name string
		src  StorageIntegrityArgsSource
		mode ReadMode
	}{
		{"legacy", &recordingArgs{first: dyn.StorageIntegrity}, ReadModeSafe},
		{"unsafe", &copyArgs{recordingArgs: recordingArgs{first: dyn.StorageIntegrity}, allow: true}, ReadModeUnsafeLatest},
	} {
		be := &passBackend{script: []*pb.RewriteSQLResponse{answer}}
		rw := remoteRoutingFactory(be, StorageIntegrityOptions{Enabled: true, Args: tc.src, DefaultReadMode: tc.mode}).NewRewriter(&fakeSession{})
		if _, err := rw.Rewrite(t.Context(), input, ""); err == nil {
			t.Errorf("copy without effective safe approval: %s", tc.name)
		}
	}
}
