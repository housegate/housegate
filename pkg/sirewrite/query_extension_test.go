package sirewrite

import (
	"context"
	"net"
	"strings"
	"testing"

	pb "github.com/housegate/rewriter-proto/gen/pb"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/plugins/rewrite"
	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/sitable"
	"github.com/housegate/housegate/pkg/sitable/querysnapshot"
)

// pluginRewriter is the rewriter the rewrite plugin calls in these tests: it
// answers a fixed statement and keeps the context of its last Rewrite call.
type pluginRewriter struct {
	out                             string
	lastCtx                         context.Context
	storageIntegrityContractVersion pb.StorageIntegrityContractVersion
}

func (f *pluginRewriter) Rewrite(ctx context.Context, _, _ string) (rewriter.RewriteResult, error) {
	f.lastCtx = ctx
	return rewriter.RewriteResult{SQL: f.out, StorageIntegrityContractVersion: f.storageIntegrityContractVersion}, nil
}

func (f *pluginRewriter) RewriteErrorMessage(_ context.Context, message string) (string, error) {
	return message, nil
}

func (f *pluginRewriter) Close() error { return nil }

// pluginFactory hands the same pluginRewriter to every session.
type pluginFactory struct {
	rw *pluginRewriter
}

func (f *pluginFactory) NewRewriter(_ rewriter.Session) rewriter.Rewriter { return f.rw }
func (f *pluginFactory) Close() error                                     { return nil }

func newPluginSession(t *testing.T, id int64) chsession.Session {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	return chsession.New(id, client)
}

func TestOnException_ScrubsStorageIntegrityNames(t *testing.T) {
	rw := &pluginRewriter{out: "REWRITTEN-SQL"}
	p := &rewrite.Plugin{
		Factory:   &pluginFactory{rw: rw},
		Extension: NewQueryExtension(sitable.NewStatic([]string{"db1.t"}, nil, "net")),
	}
	sess := newPluginSession(t, 48)

	exc := &chproto.Exception{Message: "Unknown identifier _hg_row_id in table hg_safe.db1__t"}
	if err := p.OnException(context.Background(), sess, exc); err != nil {
		t.Fatalf("OnException: %v", err)
	}
	if strings.Contains(exc.Message, "hg_safe") || strings.Contains(exc.Message, "_hg_row_id") {
		t.Fatalf("protocol-owned names leaked to the client: %q", exc.Message)
	}
	if !strings.Contains(exc.Message, "db1.t") {
		t.Fatalf("the logical name must survive scrubbing: %q", exc.Message)
	}
}

func TestOnQuery_TakesOneSnapshotIntoContextAndQueryContext(t *testing.T) {
	fake := sitable.NewFake(sitable.Ordinary, sitable.Table{ID: "db1.t", Status: sitable.Active})
	rw := &pluginRewriter{out: "SELECT 1", storageIntegrityContractVersion: rewriter.StorageIntegrityContractV2}
	p := &rewrite.Plugin{Factory: &pluginFactory{rw: rw}, Extension: NewQueryExtension(fake)}
	sess := newPluginSession(t, 50)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT a FROM db1.t", Query: &chproto.Query{Body: "SELECT a FROM db1.t"}}
	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatal(err)
	}
	querySnap := querysnapshot.From(qctx)
	if querySnap == nil || querySnap.Version() != 1 {
		t.Fatalf("the query's table snapshot = %v, want version 1", querySnap)
	}
	ctxSnap, ok := TableSnapshotFromContext(rw.lastCtx)
	if !ok || ctxSnap != querySnap {
		t.Fatal("the rewriter must receive the same snapshot the query context carries")
	}
}

func TestOnQuery_DisabledTakesNoSnapshot(t *testing.T) {
	rw := &pluginRewriter{out: "SELECT 1"}
	p := &rewrite.Plugin{Factory: &pluginFactory{rw: rw}}
	qctx := &plugin.QueryContext{Session: newPluginSession(t, 51), OriginalSQL: "SELECT 1", Query: &chproto.Query{Body: "SELECT 1"}}
	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatal(err)
	}
	if querysnapshot.From(qctx) != nil {
		t.Fatal("a disabled deployment must not take a snapshot")
	}
	if _, ok := TableSnapshotFromContext(rw.lastCtx); ok {
		t.Fatal("a disabled deployment must not attach a snapshot to the rewriter context")
	}
}

// TestOnException_ScrubsWithTheSessionsQuerySnapshot pins that the scrubber
// follows the snapshot the failing query ran under, not a later version.
func TestOnException_ScrubsWithTheSessionsQuerySnapshot(t *testing.T) {
	fake := sitable.NewFake(sitable.Ordinary, sitable.Table{ID: "db1.t", Status: sitable.Active})
	rw := &pluginRewriter{out: "SELECT 1", storageIntegrityContractVersion: rewriter.StorageIntegrityContractV2}
	p := &rewrite.Plugin{Factory: &pluginFactory{rw: rw}, Extension: NewQueryExtension(fake)}
	sess := newPluginSession(t, 52)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT a FROM db1.t", Query: &chproto.Query{Body: "SELECT a FROM db1.t"}}
	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatal(err)
	}
	fake.Set() // db1.t leaves the Active set while the query runs
	exc := &chproto.Exception{Message: "Table hg_safe.db1__t does not exist"}
	if err := p.OnException(context.Background(), sess, exc); err != nil {
		t.Fatal(err)
	}
	if exc.Message != "Table db1.t does not exist" {
		t.Fatalf("scrubbed = %q, want the query snapshot's logical name", exc.Message)
	}
	p.OnClose(sess)
	exc = &chproto.Exception{Message: "Table hg_safe.db1__t does not exist"}
	if err := p.OnException(context.Background(), sess, exc); err != nil {
		t.Fatal(err)
	}
	if exc.Message != "Table <storage-integrity>.db1__t does not exist" {
		t.Fatalf("after close the current snapshot applies and still redacts the database, got %q", exc.Message)
	}
}
