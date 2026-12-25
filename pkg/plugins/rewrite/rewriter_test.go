package rewrite

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"

	pb "github.com/housegate/rewriter-proto/gen/pb"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/sqlmeta"
)

func TestPlugin_RunOnForward_False(t *testing.T) {
	var p plugin.ForwardAware = (*Plugin)(nil)
	if p.RunOnForward() {
		t.Errorf("rewrite must opt out of forwarded sessions")
	}
}

// TestPeerTrustedSessionBypassesStorageIntegrityRewrite pins the Spec I D6
// peer boundary: the origin already rewrote this SQL, so running the host
// rewriter again could double-prefix its physical names. Network isolation of
// internal_listen is the mitigation.
func TestPeerTrustedSessionBypassesStorageIntegrityRewrite(t *testing.T) {
	rw := &fakeRewriter{out: "REWRITTEN-SQL"}
	p := &Plugin{
		Factory:                                 &fakeFactory{rw: rw},
		RequiredStorageIntegrityContractVersion: rewriter.StorageIntegrityContractV2,
	}
	chain := &plugin.PluginChain{QueryPlugins: []plugin.QueryPlugin{p}}

	sess := newSessionForTest(t, 49)
	sess.State().SetPeerTrust("10.0.0.7:9001")

	qctx := &plugin.QueryContext{
		Session:     sess,
		OriginalSQL: "SELECT a FROM db1.t",
		Query:       &chproto.Query{Body: "SELECT a FROM db1.t"},
	}
	if err := chain.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}
	if rw.rewriteCalls != 0 {
		t.Fatalf("rewriteCalls = %d, want 0", rw.rewriteCalls)
	}
	if qctx.Query.Body != "SELECT a FROM db1.t" {
		t.Fatalf("query body = %q, want the peer SQL forwarded verbatim", qctx.Query.Body)
	}
}

// TestPlugin_RejectUndecodableQueryAlwaysFailsClosed: an undecodable Query
// cannot be rewritten, so Relay's raw-splice fallback would forward it
// unexamined exactly like the retired pass-through (spec 2026-09-26 T8).
func TestPlugin_RejectUndecodableQueryAlwaysFailsClosed(t *testing.T) {
	var strict plugin.StrictQueryDecodePlugin = &Plugin{}
	if !strict.RejectUndecodableQuery() {
		t.Fatal("rewrite plugin must reject undecodable Query packets with or without storage integrity")
	}
	if (*Plugin)(nil).RejectUndecodableQuery() {
		t.Fatal("a nil plugin is not wired and must not claim the policy")
	}
}

// fakeRewriter is a test-only rewriter.Rewriter that records the number
// of Rewrite calls and returns a fixed canned SQL. The canned SQL is
// distinct from any input the tests pass in so a regression that lets
// the rewriter run when it should be skipped will be visible as a
// changed RewrittenSQL.
type fakeRewriter struct {
	out                             string
	lastSQL                         string
	statementType                   sqlmeta.StatementType
	err                             error
	rewriteCalls                    int
	errMsgCalls                     int
	errMsgOut                       *string
	errMsgErr                       error
	lastErrMsg                      string
	lastCtx                         context.Context
	lastEffectiveAccount            string
	storageIntegrityContractVersion pb.StorageIntegrityContractVersion
}

func (f *fakeRewriter) Rewrite(ctx context.Context, sql, effectiveAccount string) (rewriter.RewriteResult, error) {
	f.rewriteCalls++
	f.lastSQL = sql
	f.lastCtx = ctx
	f.lastEffectiveAccount = effectiveAccount
	if f.err != nil {
		return rewriter.RewriteResult{}, f.err
	}
	return rewriter.RewriteResult{SQL: f.out, StatementType: f.statementType, StorageIntegrityContractVersion: f.storageIntegrityContractVersion}, nil
}

func (f *fakeRewriter) RewriteErrorMessage(_ context.Context, message string) (string, error) {
	f.errMsgCalls++
	f.lastErrMsg = message
	if f.errMsgErr != nil {
		return message, f.errMsgErr
	}
	if f.errMsgOut != nil {
		return *f.errMsgOut, nil
	}
	return message, nil
}

func (f *fakeRewriter) Close() error { return nil }

// fakeFactory hands the same fakeRewriter to every NewRewriter call so a
// single test can assert against its call counters regardless of how
// many times the plugin lazily constructs (or re-constructs) the
// Rewriter.
type fakeFactory struct {
	rw *fakeRewriter
}

func (f *fakeFactory) NewRewriter(_ rewriter.Session) rewriter.Rewriter { return f.rw }
func (f *fakeFactory) Close() error                                     { return nil }

func newSessionForTest(t *testing.T, id int64) chsession.Session {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	return chsession.New(id, client)
}

// TestOnQuery_MaintenanceSkipsRewrite verifies that when the session's
// SessionState.Maintenance flag is true, OnQuery forwards the original
// SQL verbatim and never invokes the underlying rewriter. Indexer-
// signed maintenance traffic carries fully-qualified physical CH names
// already (sentio-node DatabaseGC drops, etc.) and must bypass the AST
// rewriter.
func TestOnQuery_MaintenanceSkipsRewrite(t *testing.T) {
	rw := &fakeRewriter{out: "REWRITTEN-SQL"}
	p := &Plugin{Factory: &fakeFactory{rw: rw}}

	sess := newSessionForTest(t, 1)
	sess.State().SetMaintenance(true)

	const original = "DROP TABLE testnet.`db.table`"
	qctx := &plugin.QueryContext{
		Session:     sess,
		OriginalSQL: original,
		Query:       &chproto.Query{Body: original},
	}

	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}

	if qctx.RewrittenSQL != original {
		t.Errorf("RewrittenSQL=%q, want %q (maintenance must forward verbatim)",
			qctx.RewrittenSQL, original)
	}
	if qctx.Query.Body != original {
		t.Errorf("Query.Body=%q, want %q (maintenance must not mutate query body)",
			qctx.Query.Body, original)
	}
	if rw.rewriteCalls != 0 {
		t.Errorf("rewriter.Rewrite calls=%d, want 0 (maintenance must skip rewriter)",
			rw.rewriteCalls)
	}
}

// TestOnQuery_IsDriverStillRunsRewriter verifies that an indexer-driver
// session (SessionState.IsDriver == true) does NOT bypass rewrite. This
// is the defining behavioural difference between the IsDriver bypass
// and the Maintenance bypass: driver traffic still needs the rewriter
// because the driver writes logical names (CREATE DATABASE x2y2_0 /
// INSERT INTO x2y2_0.events) and depends on logical→physical
// translation to land on the right table. A regression that adds
// IsDriver to this plugin's bypass condition would break driver
// writes; this test locks the behaviour down.
func TestOnQuery_IsDriverStillRunsRewriter(t *testing.T) {
	rw := &fakeRewriter{out: "REWRITTEN-SQL"}
	p := &Plugin{Factory: &fakeFactory{rw: rw}}

	sess := newSessionForTest(t, 3)
	sess.State().SetIsDriver(true)

	const original = "INSERT INTO x2y2_0.events FORMAT Native"
	qctx := &plugin.QueryContext{
		Session:     sess,
		OriginalSQL: original,
		Query:       &chproto.Query{Body: original},
	}

	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}

	if rw.rewriteCalls != 1 {
		t.Errorf("rewriter.Rewrite calls=%d, want 1 (IsDriver MUST still invoke rewriter)",
			rw.rewriteCalls)
	}
	if qctx.RewrittenSQL != "REWRITTEN-SQL" {
		t.Errorf("RewrittenSQL=%q, want %q (IsDriver must NOT forward verbatim)",
			qctx.RewrittenSQL, "REWRITTEN-SQL")
	}
}

// TestOnQuery_NonMaintenanceRunsRewriter is the negative control: with
// Maintenance=false the rewriter must still run. Without this, a bug
// that always-skips rewriting would also satisfy the maintenance test.
func TestOnQuery_NonMaintenanceRunsRewriter(t *testing.T) {
	rw := &fakeRewriter{out: "REWRITTEN-SQL"}
	p := &Plugin{Factory: &fakeFactory{rw: rw}}

	sess := newSessionForTest(t, 2)
	// Maintenance left at default false.

	qctx := &plugin.QueryContext{
		Session:     sess,
		OriginalSQL: "SELECT 1",
		Query:       &chproto.Query{Body: "SELECT 1"},
	}

	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}

	if rw.rewriteCalls != 1 {
		t.Errorf("rewriter.Rewrite calls=%d, want 1 (non-maintenance must invoke rewriter)",
			rw.rewriteCalls)
	}
	if qctx.RewrittenSQL != "REWRITTEN-SQL" {
		t.Errorf("RewrittenSQL=%q, want %q", qctx.RewrittenSQL, "REWRITTEN-SQL")
	}
}

func TestOnQuery_ReadModeSettingIsCarriedInContext(t *testing.T) {
	rw := &fakeRewriter{out: "REWRITTEN"}
	p := &Plugin{Factory: &fakeFactory{rw: rw}}
	sess := newSessionForTest(t, 40)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT 1",
		Query: &chproto.Query{Body: "SELECT 1", Settings: []chproto.Setting{{Key: rewriter.ReadModeSettingKey, Value: "'unsafe_latest'", Custom: true}}}}
	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatal(err)
	}
	if m, ok := rewriter.ReadModeFromContext(rw.lastCtx); !ok || m != rewriter.ReadModeUnsafeLatest {
		t.Fatalf("ctx read mode = %q %v", m, ok)
	}
	// Setting is left in place (D-3), like every other SQL_x_* key.
	if len(qctx.Query.Settings) != 1 {
		t.Fatalf("settings must not be stripped: %v", qctx.Query.Settings)
	}
}

func TestOnQuery_InvalidReadModeIsAnException(t *testing.T) {
	rw := &fakeRewriter{out: "REWRITTEN"}
	p := &Plugin{Factory: &fakeFactory{rw: rw}}
	sess := newSessionForTest(t, 41)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT 1",
		Query: &chproto.Query{Body: "SELECT 1", Settings: []chproto.Setting{{Key: rewriter.ReadModeSettingKey, Value: "latest"}}}}
	err := p.OnQuery(context.Background(), qctx)
	if err == nil || !strings.Contains(err.Error(), "SQL_x_read_mode") {
		t.Fatalf("err = %v, want invalid-mode rejection", err)
	}
	if rw.rewriteCalls != 0 {
		t.Fatal("rewriter must not run on an invalid mode")
	}
}

func TestOnQuery_RejectedErrorFailsClosed(t *testing.T) {
	rw := &fakeRewriter{err: &rewriter.RejectedError{Code: pb.RewriteCode_RewriteError, Message: "reserved column _hg_row_id is not addressable"}}
	p := &Plugin{Factory: &fakeFactory{rw: rw}}
	sess := newSessionForTest(t, 42)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT _hg_row_id FROM db1.t", Query: &chproto.Query{Body: "SELECT _hg_row_id FROM db1.t"}}
	err := p.OnQuery(context.Background(), qctx)
	if err == nil || !strings.Contains(err.Error(), "reserved column _hg_row_id") {
		t.Fatalf("err = %v, want the rewriter's rejection surfaced", err)
	}
}

// TestOnQuery_TransportErrorIsForwardedOnlyWhenFailOpen is Plan C Review
// Focus 5 at the plugin: a rewriter outage with fail_open_on_unavailable
// forwards the original SQL and logs a warning; without the switch the client
// gets an Exception.
func TestOnQuery_TransportErrorIsForwardedOnlyWhenFailOpen(t *testing.T) {
	for _, failOpen := range []bool{false, true} {
		rw := &fakeRewriter{err: &rewriter.UnavailableError{Cause: errors.New("dial tcp 10.1.2.3:50051: connection refused")}}
		p := &Plugin{Factory: &fakeFactory{rw: rw}, FailOpenOnUnavailable: failOpen}
		sess := newSessionForTest(t, 43)
		qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT 1", Query: &chproto.Query{Body: "SELECT 1"}}
		logs := &captureHandler{}
		ctx := log.WithContext(context.Background(), log.New(logs))
		err := p.OnQuery(ctx, qctx)
		if failOpen {
			if err != nil {
				t.Fatalf("fail-open: err = %v, want nil", err)
			}
			if qctx.Query.Body != "SELECT 1" || qctx.RewrittenSQL != "" {
				t.Fatalf("fail-open: body = %q rewritten = %q, want the original SQL untouched", qctx.Query.Body, qctx.RewrittenSQL)
			}
			if !logs.has(slog.LevelWarn, "fail_open_on_unavailable") {
				t.Fatalf("fail-open: want a warning naming the switch, got %v", logs.records())
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), "rewriter unavailable") {
			t.Fatalf("fail-closed: err = %v, want the outage to reach the client", err)
		}
		if strings.Contains(err.Error(), "10.1.2.3") {
			t.Fatalf("fail-closed: client message %q leaks the rewriter address", err.Error())
		}
		if !logs.hasAny("10.1.2.3") {
			t.Fatalf("fail-closed: the server log must keep the cause, got %v", logs.records())
		}
	}
}

// TestOnQuery_RejectionIgnoresFailOpenSwitch: the switch covers transport
// failures only; an engine rejection always fails closed.
func TestOnQuery_RejectionIgnoresFailOpenSwitch(t *testing.T) {
	rw := &fakeRewriter{err: &rewriter.RejectedError{Code: pb.RewriteCode_SyntaxError, Message: "syntax error at position 14"}}
	p := &Plugin{Factory: &fakeFactory{rw: rw}, FailOpenOnUnavailable: true}
	sess := newSessionForTest(t, 48)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT * FROM\vdb1.t", Query: &chproto.Query{Body: "SELECT * FROM\vdb1.t"}}
	err := p.OnQuery(context.Background(), qctx)
	var rej *rewriter.RejectedError
	if !errors.As(err, &rej) || rej.Code != pb.RewriteCode_SyntaxError {
		t.Fatalf("err = %v, want the SyntaxError rejection", err)
	}
}

// TestOnQuery_UnclassifiedErrorIsClosedEvenUnderTheSwitch pins review M1 for
// custom factories: only an explicit *rewriter.UnavailableError may fail
// open; any other error may have come from an engine that received the
// statement.
func TestOnQuery_UnclassifiedErrorIsClosedEvenUnderTheSwitch(t *testing.T) {
	rw := &fakeRewriter{err: errors.New("engine: generate failed")}
	p := &Plugin{Factory: &fakeFactory{rw: rw}, FailOpenOnUnavailable: true}
	sess := newSessionForTest(t, 50)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT 1", Query: &chproto.Query{Body: "SELECT 1"}}
	err := p.OnQuery(context.Background(), qctx)
	var rej *rewriter.RejectedError
	if !errors.As(err, &rej) || strings.Contains(err.Error(), "generate failed") {
		t.Fatalf("err = %v, want a generic rejection", err)
	}
}

func TestOnQuery_OrdinaryErrorFailsClosedWhenSISurfaceIsConfigured(t *testing.T) {
	rw := &fakeRewriter{err: errors.New("transport down")}
	p := &Plugin{Factory: &fakeFactory{rw: rw}}
	sess := newSessionForTest(t, 44)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "INSERT INTO db1.t FORMAT Native", Query: &chproto.Query{Body: "INSERT INTO db1.t FORMAT Native"}}
	err := p.OnQuery(context.Background(), qctx)
	var rej *rewriter.RejectedError
	if !errors.As(err, &rej) {
		t.Fatalf("err = %v, want fail-closed rejection", err)
	}
}

// captureHandler records slog records for assertions.
type captureHandler struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.recs = append(h.recs, r.Clone())
	return nil
}
func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }

func (h *captureHandler) records() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, len(h.recs))
	for i, r := range h.recs {
		out[i] = r.Level.String() + " " + r.Message
	}
	return out
}

// hasAny reports whether any record's message or attributes mention substr.
func (h *captureHandler) hasAny(substr string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.recs {
		found := strings.Contains(r.Message, substr)
		r.Attrs(func(a slog.Attr) bool {
			if strings.Contains(a.Value.String(), substr) {
				found = true
			}
			return !found
		})
		if found {
			return true
		}
	}
	return false
}

func (h *captureHandler) has(level slog.Level, substr string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.recs {
		if r.Level == level && strings.Contains(r.Message, substr) {
			return true
		}
	}
	return false
}

func TestOnQuery_MissingContractAcknowledgementFromCustomRewriterFailsClosed(t *testing.T) {
	rw := &fakeRewriter{out: "SELECT 1"} // nil error, zero acknowledgement
	p := &Plugin{Factory: &fakeFactory{rw: rw},
		RequiredStorageIntegrityContractVersion: rewriter.StorageIntegrityContractV2}
	sess := newSessionForTest(t, 45)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT 1", Query: &chproto.Query{Body: "SELECT 1"}}
	err := p.OnQuery(context.Background(), qctx)
	if err == nil || !strings.Contains(err.Error(), "contract acknowledgement") {
		t.Fatalf("err = %v, want missing-ack rejection", err)
	}
}

func TestOnQuery_WrongContractAcknowledgementFromCustomRewriterFailsClosed(t *testing.T) {
	rw := &fakeRewriter{out: "SELECT 1", storageIntegrityContractVersion: pb.StorageIntegrityContractVersion(99)}
	p := &Plugin{Factory: &fakeFactory{rw: rw},
		RequiredStorageIntegrityContractVersion: rewriter.StorageIntegrityContractV2}
	sess := newSessionForTest(t, 46)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT 1", Query: &chproto.Query{Body: "SELECT 1"}}
	err := p.OnQuery(context.Background(), qctx)
	if err == nil || !strings.Contains(err.Error(), "contract acknowledgement") {
		t.Fatalf("err = %v, want wrong-ack rejection", err)
	}
}

func TestOnQuery_AcknowledgedCustomRewriterAllowsNormalQuery(t *testing.T) {
	rw := &fakeRewriter{out: "SELECT 1", storageIntegrityContractVersion: rewriter.StorageIntegrityContractV2}
	p := &Plugin{Factory: &fakeFactory{rw: rw},
		RequiredStorageIntegrityContractVersion: rewriter.StorageIntegrityContractV2}
	sess := newSessionForTest(t, 47)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT 1", Query: &chproto.Query{Body: "SELECT 1"}}
	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("acknowledged normal query: %v", err)
	}
}

// recordingExtension is a QueryExtension that records every call and scrubs
// with a fixed replacement.
type recordingExtension struct {
	beginQueries []*plugin.QueryContext
	// beginRewriteCalls is the rewriter's call count seen by each BeginQuery.
	beginRewriteCalls []int
	rw                *fakeRewriter
	scrubbed          []string
	closed            []int64
}

type extensionCtxKey struct{}

func (e *recordingExtension) BeginQuery(ctx context.Context, qctx *plugin.QueryContext) context.Context {
	e.beginQueries = append(e.beginQueries, qctx)
	if e.rw != nil {
		e.beginRewriteCalls = append(e.beginRewriteCalls, e.rw.rewriteCalls)
	}
	return context.WithValue(ctx, extensionCtxKey{}, len(e.beginQueries))
}

func (e *recordingExtension) ScrubException(_ chsession.Session, message string) string {
	e.scrubbed = append(e.scrubbed, message)
	return strings.ReplaceAll(message, "hg_safe.db1__t", "db1.t")
}

func (e *recordingExtension) SessionClosed(sess chsession.Session) {
	e.closed = append(e.closed, sess.ID())
}

// TestOnQuery_ExtensionRunsBeforeMaintenanceBypass: the extension sees every
// query the plugin sees, before the maintenance and platform-operator bypass
// returns and before the rewriter runs, and the context it returns is the one
// the rewriter is called with.
func TestOnQuery_ExtensionRunsBeforeMaintenanceBypass(t *testing.T) {
	for name, setup := range map[string]func(chsession.Session){
		"maintenance":       func(s chsession.Session) { s.State().SetMaintenance(true) },
		"platform operator": func(s chsession.Session) { s.State().SetPlatformOperator(true) },
	} {
		t.Run(name, func(t *testing.T) {
			rw := &fakeRewriter{out: "REWRITTEN-SQL"}
			ext := &recordingExtension{rw: rw}
			p := &Plugin{Factory: &fakeFactory{rw: rw}, Extension: ext}
			sess := newSessionForTest(t, 60)
			setup(sess)
			qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "DROP TABLE phys.x", Query: &chproto.Query{Body: "DROP TABLE phys.x"}}
			if err := p.OnQuery(context.Background(), qctx); err != nil {
				t.Fatal(err)
			}
			if len(ext.beginQueries) != 1 || ext.beginQueries[0] != qctx {
				t.Fatalf("BeginQuery calls = %v, want one with the query's context", ext.beginQueries)
			}
			if rw.rewriteCalls != 0 || qctx.RewrittenSQL != "DROP TABLE phys.x" {
				t.Fatalf("rewrite calls = %d, RewrittenSQL = %q; want the bypass", rw.rewriteCalls, qctx.RewrittenSQL)
			}
		})
	}

	t.Run("ordinary", func(t *testing.T) {
		rw := &fakeRewriter{out: "REWRITTEN-SQL"}
		ext := &recordingExtension{rw: rw}
		p := &Plugin{Factory: &fakeFactory{rw: rw}, Extension: ext}
		qctx := &plugin.QueryContext{Session: newSessionForTest(t, 61), OriginalSQL: "SELECT 1", Query: &chproto.Query{Body: "SELECT 1"}}
		if err := p.OnQuery(context.Background(), qctx); err != nil {
			t.Fatal(err)
		}
		if len(ext.beginQueries) != 1 || ext.beginQueries[0] != qctx || ext.beginRewriteCalls[0] != 0 {
			t.Fatalf("BeginQuery calls = %v after %v rewrites, want one before the rewriter ran", ext.beginQueries, ext.beginRewriteCalls)
		}
		if rw.rewriteCalls != 1 || rw.lastCtx.Value(extensionCtxKey{}) != 1 {
			t.Fatalf("rewrite calls = %d, context value = %v; want the rewriter called with the extension's context", rw.rewriteCalls, rw.lastCtx.Value(extensionCtxKey{}))
		}
	})

	t.Run("a query without a session", func(t *testing.T) {
		ext := &recordingExtension{}
		p := &Plugin{Extension: ext}
		qctx := &plugin.QueryContext{OriginalSQL: "SELECT 1"}
		if err := p.OnQuery(context.Background(), qctx); err != nil {
			t.Fatal(err)
		}
		if len(ext.beginQueries) != 1 {
			t.Fatalf("BeginQuery calls = %d, want 1", len(ext.beginQueries))
		}
	})
}

// TestOnException_ScrubsBeforeReverseMap: the extension scrubs the upstream
// text first. Without an active rewrite the scrubbed text is what the client
// gets; with one, the scrubbed text is what the rewriter is asked to map back,
// and a failed mapping withholds it.
func TestOnException_ScrubsBeforeReverseMap(t *testing.T) {
	const upstream = "Table hg_safe.db1__t does not exist"
	const scrubbed = "Table db1.t does not exist"

	t.Run("no active rewrite", func(t *testing.T) {
		rw := &fakeRewriter{}
		ext := &recordingExtension{}
		p := &Plugin{Factory: &fakeFactory{rw: rw}, Extension: ext}
		exc := &chproto.Exception{Message: upstream}
		if err := p.OnException(context.Background(), newSessionForTest(t, 62), exc); err != nil {
			t.Fatal(err)
		}
		if exc.Message != scrubbed || rw.errMsgCalls != 0 || len(ext.scrubbed) != 1 || ext.scrubbed[0] != upstream {
			t.Fatalf("message = %q, reverse-map calls = %d, scrub inputs = %v; want the scrubbed text and no reverse-map", exc.Message, rw.errMsgCalls, ext.scrubbed)
		}
	})

	t.Run("active rewrite", func(t *testing.T) {
		mapped := "mapped back"
		rw := &fakeRewriter{errMsgOut: &mapped}
		ext := &recordingExtension{}
		p := &Plugin{Factory: &fakeFactory{rw: rw}, Extension: ext}
		sess := newSessionForTest(t, 63)
		sess.State().MarkActiveRewrite(nil)
		exc := &chproto.Exception{Message: upstream}
		if err := p.OnException(context.Background(), sess, exc); err != nil {
			t.Fatal(err)
		}
		if rw.errMsgCalls != 1 || rw.lastErrMsg != scrubbed {
			t.Fatalf("reverse-map calls = %d with %q, want one with the scrubbed text", rw.errMsgCalls, rw.lastErrMsg)
		}
		if exc.Message != mapped {
			t.Fatalf("message = %q, want the reverse-mapped text", exc.Message)
		}
	})

	t.Run("active rewrite, reverse-map fails", func(t *testing.T) {
		rw := &fakeRewriter{errMsgErr: errors.New("rewriter down")}
		ext := &recordingExtension{}
		p := &Plugin{Factory: &fakeFactory{rw: rw}, Extension: ext}
		sess := newSessionForTest(t, 64)
		sess.State().MarkActiveRewrite(nil)
		exc := &chproto.Exception{Message: upstream}
		if err := p.OnException(context.Background(), sess, exc); err != nil {
			t.Fatal(err)
		}
		if len(ext.scrubbed) != 1 || rw.lastErrMsg != scrubbed || exc.Message != WithheldExceptionMessage {
			t.Fatalf("scrub inputs = %v, reverse-map input = %q, message = %q; want the text scrubbed, then withheld", ext.scrubbed, rw.lastErrMsg, exc.Message)
		}
	})

	t.Run("no extension", func(t *testing.T) {
		p := &Plugin{Factory: &fakeFactory{rw: &fakeRewriter{}}}
		exc := &chproto.Exception{Message: upstream}
		if err := p.OnException(context.Background(), newSessionForTest(t, 65), exc); err != nil {
			t.Fatal(err)
		}
		if exc.Message != upstream {
			t.Fatalf("message = %q, want it unchanged without an extension", exc.Message)
		}
	})
}

// TestOnClose_NotifiesExtension: closing or disconnecting a session tells the
// extension, before the session's rewriter is closed, and a plugin without an
// extension still evicts its rewriter.
func TestOnClose_NotifiesExtension(t *testing.T) {
	rw := &fakeRewriter{out: "SELECT 1"}
	ext := &recordingExtension{}
	p := &Plugin{Factory: &fakeFactory{rw: rw}, Extension: ext}
	sess := newSessionForTest(t, 66)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT 2", Query: &chproto.Query{Body: "SELECT 2"}}
	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatal(err)
	}
	p.OnClose(sess)
	if len(ext.closed) != 1 || ext.closed[0] != 66 {
		t.Fatalf("SessionClosed calls = %v, want one for session 66", ext.closed)
	}
	if _, cached := p.rewriters.Load(sess.ID()); cached {
		t.Fatal("OnClose must evict the session's rewriter")
	}
	p.OnDisconnect(sess)
	if len(ext.closed) != 2 || ext.closed[1] != 66 {
		t.Fatalf("SessionClosed calls = %v, want OnDisconnect to notify too", ext.closed)
	}

	bare := &Plugin{Factory: &fakeFactory{rw: rw}}
	other := newSessionForTest(t, 67)
	if err := bare.OnQuery(context.Background(), &plugin.QueryContext{Session: other, OriginalSQL: "SELECT 2", Query: &chproto.Query{Body: "SELECT 2"}}); err != nil {
		t.Fatal(err)
	}
	bare.OnClose(other)
	if _, cached := bare.rewriters.Load(other.ID()); cached {
		t.Fatal("a plugin without an extension must still evict the rewriter")
	}
}

// TestOnException_WithholdsWhenReverseMapFails pins the fail-closed rule: the
// upstream text names the rewritten statement's physical objects, so a failed
// reverse-map replaces it instead of forwarding it.
func TestOnException_WithholdsWhenReverseMapFails(t *testing.T) {
	rw := &fakeRewriter{out: "SELECT 1", errMsgErr: errors.New("rewriter timeout")}
	p := &Plugin{Factory: &fakeFactory{rw: rw}}
	sess := newSessionForTest(t, 53)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT * FROM tenant1.events", Query: &chproto.Query{Body: "SELECT * FROM tenant1.events"}}
	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatal(err)
	}
	exc := &chproto.Exception{Code: 60, Name: "DB::Exception", Message: "Table physical_db_1.tenant1_events does not exist"}
	if err := p.OnException(context.Background(), sess, exc); err != nil {
		t.Fatalf("OnException: %v", err)
	}
	if rw.errMsgCalls != 1 {
		t.Fatalf("RewriteErrorMessage calls = %d, want 1", rw.errMsgCalls)
	}
	if exc.Message != WithheldExceptionMessage {
		t.Fatalf("message = %q, want the withheld text", exc.Message)
	}
	if exc.Code != 60 || exc.Name != "DB::Exception" {
		t.Fatalf("code/name changed: %d %q", exc.Code, exc.Name)
	}
}

func TestOnException_UsesTheReverseMappedMessage(t *testing.T) {
	mapped := "Table tenant1.events does not exist"
	rw := &fakeRewriter{out: "SELECT 1", errMsgOut: &mapped}
	p := &Plugin{Factory: &fakeFactory{rw: rw}}
	sess := newSessionForTest(t, 54)
	qctx := &plugin.QueryContext{Session: sess, OriginalSQL: "SELECT * FROM tenant1.events", Query: &chproto.Query{Body: "SELECT * FROM tenant1.events"}}
	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatal(err)
	}
	exc := &chproto.Exception{Message: "Table physical_db_1.tenant1_events does not exist"}
	if err := p.OnException(context.Background(), sess, exc); err != nil {
		t.Fatalf("OnException: %v", err)
	}
	if exc.Message != mapped {
		t.Fatalf("message = %q, want %q", exc.Message, mapped)
	}
}

func TestRewriteDebugOmitsSQL(t *testing.T) {
	var buf bytes.Buffer
	ctx := log.WithContext(context.Background(), log.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	rw := &fakeRewriter{out: "SELECT * FROM remote('h','db','t','u','sensitive-fixture')"}
	p := &Plugin{Factory: &fakeFactory{rw: rw}}
	q := &plugin.QueryContext{Session: newSessionForTest(t, 3), OriginalSQL: "SELECT original_fixture", Query: &chproto.Query{Body: "SELECT original_fixture"}}
	if err := p.OnQuery(ctx, q); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "rewritten_bytes=") || strings.Contains(out, "sensitive-fixture") || strings.Contains(out, "original_fixture") {
		t.Fatal("missing rewrite metadata or exposed SQL")
	}
}

func TestAuthorizedRewriteUsesOnlyBodyEvenOnNoop(t *testing.T) {
	const body = "CREATE TABLE db.t (id UInt64) ENGINE=Memory"
	for _, tc := range []struct {
		name, out string
		err       error
		ok        bool
	}{
		{"unchanged", body, nil, true},
		{"empty", "", nil, false},
		{"reintroduced", "/*sentio-dba:bad*/ " + body, nil, false},
		{"transport", "", &rewriter.UnavailableError{Cause: errors.New("offline")}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rw := &fakeRewriter{out: tc.out, err: tc.err, statementType: sqlmeta.StatementTypeCreateTable}
			p := &Plugin{Factory: &fakeFactory{rw: rw}, FailOpenOnUnavailable: true}
			orig := "/*sentio-dba:redacted*/ " + body
			q := &plugin.QueryContext{Session: newSessionForTest(t, 22), OriginalSQL: orig, Query: &chproto.Query{Body: orig}, Authorization: &plugin.DatabaseAuthorization{Type: sqlmeta.StatementTypeCreateTable, StatementSQL: body}}
			err := p.OnQuery(t.Context(), q)
			if (err == nil) != tc.ok || rw.lastSQL != body || q.OriginalSQL != orig || tc.ok && (q.Query.Body != body || q.RewrittenSQL != body) {
				t.Fatalf("unexpected rewrite, err=%v", err)
			}
		})
	}
}

func TestRejectAmbiguousReadModeOnSelect(t *testing.T) {
	safe := chproto.Setting{Key: rewriter.ReadModeSettingKey, Value: "safe", Custom: true}
	other := chproto.Setting{Key: rewriter.ReadModeSettingKey, Value: "unsafe_latest", Custom: true}
	alias := chproto.Setting{Key: "sql_x_read_mode", Value: "unsafe_latest", Custom: true}
	for _, settings := range [][]chproto.Setting{{safe, other}, {other, safe}, {safe, safe}, {safe, alias}, {alias}} {
		rw := &fakeRewriter{out: "REWRITTEN"}
		p := &Plugin{Factory: &fakeFactory{rw: rw}}
		q := &plugin.QueryContext{Session: newSessionForTest(t, 43), OriginalSQL: "SELECT 1", Query: &chproto.Query{Body: "SELECT 1", Settings: settings}}
		if err := p.OnQuery(t.Context(), q); err == nil || rw.rewriteCalls != 0 || q.EffectiveReadMode != "" {
			t.Fatal("accepted ambiguous read mode")
		}
	}
}
