package sirewrite

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/housegate/rewriter-proto/gen/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	"github.com/housegate/housegate/pkg/rewriter"
)

// The snapshot-query reference pins what the analyzer sends to its backend,
// with the deadline and under which lock, and what the caller gets back:
// the response, or the refusal with its operation, code, message, text and
// cause chain. testdata/snapshot_query_reference.json was captured from the
// code as it was before the analyzer moved out of pkg/rewriter (internal
// design doc 2026-12-16-repo-consolidation), with the same cases and the same
// serialization, so a difference here is a change of the analyzer's contract,
// not of this test.
//
// To record a deliberate contract change, write the file again with
//
//	HOUSEGATE_WRITE_SNAPSHOT_QUERY_REFERENCE=<absolute path of the json file>
//
// and review its diff.

const snapshotReferenceFile = "testdata/snapshot_query_reference.json"

// snapshotReferenceMaxInline is the size up to which a message is kept in the
// reference itself; a larger one is kept as its digest and length only.
const snapshotReferenceMaxInline = 4096

type snapshotReference struct {
	Cases []snapshotReferenceEntry `json:"cases"`
	// Messages maps the sha256 of each message named in an event to its
	// deterministic protobuf encoding, as lowercase hex.
	Messages map[string]string `json:"messages"`
}

type snapshotReferenceEntry struct {
	Name string `json:"name"`
	// Events are the backend calls and the caller-visible outcomes, in order.
	Events []string `json:"events"`
}

type (
	snapshotAnalyzeFunc func(call int, req *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error)
	snapshotPrepareFunc func(req *pb.PrepareSnapshotQueryRequest) (*pb.PrepareSnapshotQueryResponse, error)
)

type snapshotReferenceCase struct {
	name     string
	timeout  time.Duration
	analyze  snapshotAnalyzeFunc
	prepare  snapshotPrepareFunc
	closeErr error
	// realTime runs the case outside a synctest bubble: it uses the network.
	realTime bool
	run      func(r *snapshotReferenceRun)
}

// snapshotReferenceRun is one running case: the scripted backend, the analyzer
// over it, and the events so far.
type snapshotReferenceRun struct {
	t        *testing.T
	c        snapshotReferenceCase
	analyzer *snapshotQueryAnalyzer

	mu       sync.Mutex
	events   []string
	messages map[string]string
	calls    int
	callCtx  context.Context
	answer   proto.Message
}

func (r *snapshotReferenceRun) logf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, fmt.Sprintf(format, args...))
}

// message names m by the digest of its deterministic encoding and keeps the
// encoding for the reference's message table.
func (r *snapshotReferenceRun) message(m proto.Message) string {
	r.t.Helper()
	if !m.ProtoReflect().IsValid() {
		return "nil"
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		r.t.Errorf("marshal %T: %v", m, err)
		return "unmarshalable"
	}
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(raw) <= snapshotReferenceMaxInline {
		r.messages[digest] = hex.EncodeToString(raw)
	}
	return fmt.Sprintf("%s/%d", digest, len(raw))
}

// observe records the conditions a backend call runs under: what is left until
// its deadline, whether its context is already done, and the analyzer's lock.
func (r *snapshotReferenceRun) observe(ctx context.Context) string {
	r.callCtx = ctx
	left := "none"
	if deadline, ok := ctx.Deadline(); ok {
		left = time.Until(deadline).String()
	}
	return fmt.Sprintf("deadline=%s ctx_err=%v lock=%s", left, ctx.Err(), r.lock())
}

func (r *snapshotReferenceRun) lock() string {
	if r.analyzer.mu.TryLock() {
		r.analyzer.mu.Unlock()
		return "free"
	}
	if r.analyzer.mu.TryRLock() {
		r.analyzer.mu.RUnlock()
		return "shared"
	}
	return "exclusive"
}

func (r *snapshotReferenceRun) AnalyzeSnapshotQuery(ctx context.Context, req *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
	r.calls++
	r.logf("backend analyze %s request=%s", r.observe(ctx), r.message(req))
	var (
		resp *pb.AnalyzeSnapshotQueryResponse
		err  error
	)
	if r.c.analyze != nil {
		resp, err = r.c.analyze(r.calls, req)
	} else {
		resp = snapshotSuccess(req)
	}
	r.answer = resp
	return resp, err
}

func (r *snapshotReferenceRun) PrepareSnapshotQuery(ctx context.Context, req *pb.PrepareSnapshotQueryRequest) (*pb.PrepareSnapshotQueryResponse, error) {
	r.calls++
	r.logf("backend prepare %s request=%s", r.observe(ctx), r.message(req))
	var (
		resp *pb.PrepareSnapshotQueryResponse
		err  error
	)
	if r.c.prepare != nil {
		resp, err = r.c.prepare(req)
	} else {
		resp = snapshotReferencePrepared(req)
	}
	r.answer = resp
	return resp, err
}

func (r *snapshotReferenceRun) Close() error {
	r.logf("backend close lock=%s", r.lock())
	return r.c.closeErr
}

func (*snapshotReferenceRun) Rewrite(context.Context, *pb.RewriteSQLRequest) (*pb.RewriteSQLResponse, error) {
	return nil, errors.New("not scripted")
}

func (*snapshotReferenceRun) RewriteErrorMessage(context.Context, *pb.RewriteErrorMessageRequest) (*pb.RewriteErrorMessageResponse, error) {
	return nil, errors.New("not scripted")
}

func (*snapshotReferenceRun) MaterializeSQL(context.Context, *pb.MaterializeSQLRequest) (*pb.MaterializeSQLResponse, error) {
	return nil, errors.New("not scripted")
}

// outcome renders what the caller got: the response (and whether it is the
// backend's own), or the refusal.
func (r *snapshotReferenceRun) outcome(call string, resp proto.Message, err error) {
	r.t.Helper()
	after := "not-called"
	if r.callCtx != nil {
		after = fmt.Sprint(r.callCtx.Err())
		r.callCtx = nil
	}
	if err != nil {
		r.logf("caller %s response=%s %s call_ctx=%v", call, r.message(resp), describeSnapshotError(err), after)
		return
	}
	r.logf("caller %s response=%s same=%t call_ctx=%v", call, r.message(resp), resp == r.answer, after)
}

func (r *snapshotReferenceRun) doAnalyze(ctx context.Context, req *pb.AnalyzeSnapshotQueryRequest) {
	r.t.Helper()
	resp, err := r.analyzer.AnalyzeSnapshotQuery(ctx, req)
	r.outcome("analyze", resp, err)
}

func (r *snapshotReferenceRun) doClassify(ctx context.Context, req *pb.AnalyzeSnapshotQueryRequest) {
	r.t.Helper()
	resp, err := r.analyzer.ClassifySnapshotQuery(ctx, req)
	r.outcome("classify", resp, err)
}

func (r *snapshotReferenceRun) doPrepare(ctx context.Context, req *pb.PrepareSnapshotQueryRequest) {
	r.t.Helper()
	resp, err := r.analyzer.PrepareSnapshotQuery(ctx, req)
	r.outcome("prepare", resp, err)
}

func (r *snapshotReferenceRun) doClose() {
	r.logf("caller close %s", describeSnapshotError(r.analyzer.Close()))
}

func (r *snapshotReferenceRun) doProbe(analyzer SnapshotQueryAnalyzer, catalog []*pb.SnapshotQueryCatalogTable) {
	r.t.Helper()
	before := r.message(&pb.AnalyzeSnapshotQueryRequest{Catalog: catalog})
	err := ProbeSnapshotQuery(context.Background(), analyzer, snapshotTestProfile, catalog)
	after := r.message(&pb.AnalyzeSnapshotQueryRequest{Catalog: catalog})
	r.logf("caller probe %s catalog_unchanged=%t", describeSnapshotError(err), before == after)
}

// shortSnapshotText quotes text, or names a long one by digest and length.
func shortSnapshotText(text string) string {
	if len(text) <= 512 {
		return fmt.Sprintf("%q", text)
	}
	return fmt.Sprintf("sha256:%x/%d", sha256.Sum256([]byte(text)), len(text))
}

// describeSnapshotError renders err and every error it wraps: the analyzer's
// own type field by field, any other error by its text. Type names are left
// out, because a Go release or a package move may change them.
func describeSnapshotError(err error) string {
	if err == nil {
		return "err=nil"
	}
	var parts []string
	for e := err; e != nil; e = errors.Unwrap(e) {
		if typed, ok := e.(*SnapshotQueryError); ok {
			parts = append(parts, fmt.Sprintf("SnapshotQueryError{op=%q code=%s acknowledged=%t message=%s text=%s closed=%t}",
				typed.Operation, typed.Code, typed.acknowledged, shortSnapshotText(typed.Message), shortSnapshotText(typed.Error()), errors.Is(e, ErrSnapshotQueryAnalyzerClosed)))
			continue
		}
		parts = append(parts, fmt.Sprintf("error{%s}", shortSnapshotText(e.Error())))
	}
	return "err=" + strings.Join(parts, " <- ")
}

func snapshotReferencePrepared(req *pb.PrepareSnapshotQueryRequest) *pb.PrepareSnapshotQueryResponse {
	target := req.GetAnalysis().GetCatalog()[0]
	resp := &pb.PrepareSnapshotQueryResponse{
		ContractVersion: 1, QueryProfileId: req.GetAnalysis().GetQueryProfileId(), Code: pb.SnapshotQueryCode_SUCCESS,
		SelectSql: "SELECT value FROM scratch.t", TargetTableId: target.GetTableId(),
	}
	for _, column := range target.GetColumns() {
		resp.TargetColumns = append(resp.TargetColumns, column.GetName())
	}
	for _, binding := range req.GetBindings() {
		resp.ReadTableIds = append(resp.ReadTableIds, binding.GetTableId())
	}
	return resp
}

const snapshotReferenceSQL = "INSERT INTO tenant.copy SELECT value FROM tenant.events"

func snapshotReferencePrepareRequest() *pb.PrepareSnapshotQueryRequest {
	analysis := snapshotTestRequest(snapshotReferenceSQL)
	return &pb.PrepareSnapshotQueryRequest{Analysis: analysis, Bindings: []*pb.SnapshotScratchBinding{{
		TableId: analysis.Catalog[1].TableId, ScratchDatabase: "scratch", ScratchTable: "events",
	}}}
}

// padSnapshotDescriptor grows a string field until size reports want.
func padSnapshotDescriptor(t *testing.T, want int, set func(string), size func() int) {
	t.Helper()
	length := want
	for range 8 {
		set(strings.Repeat("x", length))
		if got := size(); got != want {
			length += want - got
			continue
		}
		return
	}
	t.Fatalf("cannot pad a descriptor to %d bytes", want)
}

// probeSnapshotBackend answers the capability probe correctly; override
// replaces the answer of the nth analyze call when it returns true.
func probeSnapshotBackend(override func(call int, req *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error, bool)) snapshotAnalyzeFunc {
	return func(call int, req *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
		if override != nil {
			if resp, err, ok := override(call, req); ok {
				return resp, err
			}
		}
		ack := &pb.AnalyzeSnapshotQueryResponse{ContractVersion: 1, QueryProfileId: req.GetQueryProfileId()}
		switch {
		case strings.HasPrefix(req.GetSql(), "SELECT "):
			ack.Code = pb.SnapshotQueryCode_NOT_SNAPSHOT_QUERY
		case strings.Contains(req.GetSql(), "rand()"):
			ack.Code = pb.SnapshotQueryCode_MATERIALIZATION_FAILED
		case strings.Contains(req.GetSql(), "ordinary.secret"), strings.Contains(req.GetSql(), "LIMIT 1"),
			req.GetCatalog()[0].GetColumns()[0].GetGeneration() != pb.SnapshotQueryColumnGeneration_SNAPSHOT_QUERY_COLUMN_GENERATION_ORDINARY:
			ack.Code = pb.SnapshotQueryCode_UNSUPPORTED
		default:
			return snapshotSuccess(req), nil
		}
		return ack, nil
	}
}

// overriddenSnapshotAnalyzer replaces the result of the nth AnalyzeSnapshotQuery
// call of a real analyzer, for results a SnapshotQueryAnalyzer of another
// package may return and the real one never does.
type overriddenSnapshotAnalyzer struct {
	SnapshotQueryAnalyzer
	at, calls int
	resp      *pb.AnalyzeSnapshotQueryResponse
	err       error
}

func (a *overriddenSnapshotAnalyzer) AnalyzeSnapshotQuery(ctx context.Context, req *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
	a.calls++
	if a.calls == a.at {
		return a.resp, a.err
	}
	return a.SnapshotQueryAnalyzer.AnalyzeSnapshotQuery(ctx, req)
}

// snapshotReferenceServer serves the wire side of the gRPC constructor case.
type snapshotReferenceServer struct {
	pb.UnimplementedRewriterServiceServer
	r *snapshotReferenceRun
}

func (s *snapshotReferenceServer) AnalyzeSnapshotQuery(ctx context.Context, req *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
	_, bounded := ctx.Deadline()
	s.r.logf("server analyze bounded=%t request=%s", bounded, s.r.message(req))
	return snapshotSuccess(req), nil
}

func (s *snapshotReferenceServer) PrepareSnapshotQuery(ctx context.Context, req *pb.PrepareSnapshotQueryRequest) (*pb.PrepareSnapshotQueryResponse, error) {
	_, bounded := ctx.Deadline()
	s.r.logf("server prepare bounded=%t request=%s", bounded, s.r.message(req))
	return nil, status.Error(codes.Unavailable, "scripted outage")
}

func snapshotReferenceCases(t *testing.T) []snapshotReferenceCase {
	ctx := context.Background()
	var cases []snapshotReferenceCase
	add := func(c snapshotReferenceCase) { cases = append(cases, c) }

	// Requests: each is analyzed, classified, and prepared as the analysis of
	// a preparation, so the refusal carries each operation.
	for _, c := range []struct {
		name   string
		mutate func(*pb.AnalyzeSnapshotQueryRequest)
	}{
		{"valid", func(*pb.AnalyzeSnapshotQueryRequest) {}},
		{"materialize", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Materialize = true }},
		{"contract-version-0", func(r *pb.AnalyzeSnapshotQueryRequest) { r.ContractVersion = 0 }},
		{"contract-version-2", func(r *pb.AnalyzeSnapshotQueryRequest) { r.ContractVersion = 2 }},
		{"profile-short", func(r *pb.AnalyzeSnapshotQueryRequest) { r.QueryProfileId = "profile" }},
		{"profile-without-prefix", func(r *pb.AnalyzeSnapshotQueryRequest) { r.QueryProfileId = strings.Repeat("1", 66) }},
		{"profile-uppercase", func(r *pb.AnalyzeSnapshotQueryRequest) { r.QueryProfileId = "0x" + strings.Repeat("A", 64) }},
		{"profile-not-hex", func(r *pb.AnalyzeSnapshotQueryRequest) { r.QueryProfileId = "0x" + strings.Repeat("g", 64) }},
		{"sql-empty", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Sql = "" }},
		{"sql-at-limit", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Sql = strings.Repeat("x", 65536) }},
		{"sql-over-limit", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Sql = strings.Repeat("x", 65537) }},
		{"descriptor-at-limit", func(r *pb.AnalyzeSnapshotQueryRequest) {
			padSnapshotDescriptor(t, 65536, func(s string) { r.Catalog[0].Columns[0].Type = s }, func() int { return proto.Size(r) - len(r.GetSql()) })
		}},
		{"descriptor-over-limit", func(r *pb.AnalyzeSnapshotQueryRequest) {
			padSnapshotDescriptor(t, 65537, func(s string) { r.Catalog[0].Columns[0].Type = s }, func() int { return proto.Size(r) - len(r.GetSql()) })
		}},
		{"catalog-empty", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Catalog = nil }},
		{"table-nil", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Catalog[1] = nil }},
		{"table-blank-database", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Catalog[0].Database = " " }},
		{"table-blank-name", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Catalog[0].Table = " " }},
		{"table-blank-id", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Catalog[0].TableId = " " }},
		{"table-bad-schema-hash", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Catalog[0].SchemaHash = "schema" }},
		{"table-without-columns", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Catalog[0].Columns = nil }},
		{"table-duplicate-id", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Catalog[1].TableId = r.Catalog[0].TableId }},
		{"column-nil", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Catalog[0].Columns[0] = nil }},
		{"column-blank-name", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Catalog[0].Columns[0].Name = " " }},
		{"column-blank-type", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Catalog[0].Columns[0].Type = " " }},
		{"column-duplicate", func(r *pb.AnalyzeSnapshotQueryRequest) {
			r.Catalog[0].Columns = append(r.Catalog[0].Columns, r.Catalog[0].Columns[0])
		}},
		{"column-unknown-generation", func(r *pb.AnalyzeSnapshotQueryRequest) { r.Catalog[1].Columns[0].Generation = 99 }},
		// Which refusal wins when several apply.
		{"precedence-version-before-profile", func(r *pb.AnalyzeSnapshotQueryRequest) { r.ContractVersion, r.QueryProfileId = 2, "" }},
		{"precedence-profile-before-sql", func(r *pb.AnalyzeSnapshotQueryRequest) {
			r.QueryProfileId, r.Sql = "", strings.Repeat("x", 65537)
		}},
		{"precedence-sql-before-catalog", func(r *pb.AnalyzeSnapshotQueryRequest) {
			r.Sql, r.Catalog = strings.Repeat("x", 65537), nil
		}},
		{"precedence-first-table-columns-before-second-table", func(r *pb.AnalyzeSnapshotQueryRequest) {
			r.Catalog[0].Columns[0].Name, r.Catalog[1].TableId = "", r.Catalog[0].TableId
		}},
	} {
		add(snapshotReferenceCase{name: "request/" + c.name, run: func(r *snapshotReferenceRun) {
			req := snapshotTestRequest(snapshotReferenceSQL)
			c.mutate(req)
			r.doAnalyze(ctx, req)
			r.doClassify(ctx, req)
			r.doPrepare(ctx, &pb.PrepareSnapshotQueryRequest{Analysis: req})
		}})
	}
	add(snapshotReferenceCase{name: "request/nil", run: func(r *snapshotReferenceRun) {
		r.doAnalyze(ctx, nil)
		r.doClassify(ctx, nil)
		r.doPrepare(ctx, nil)
		r.doPrepare(ctx, &pb.PrepareSnapshotQueryRequest{})
	}})

	// Scratch bindings of a preparation.
	for _, c := range []struct {
		name   string
		mutate func(*pb.PrepareSnapshotQueryRequest)
	}{
		{"valid", func(*pb.PrepareSnapshotQueryRequest) {}},
		{"nil", func(r *pb.PrepareSnapshotQueryRequest) { r.Bindings[0] = nil }},
		{"blank-table-id", func(r *pb.PrepareSnapshotQueryRequest) { r.Bindings[0].TableId = " " }},
		{"blank-database", func(r *pb.PrepareSnapshotQueryRequest) { r.Bindings[0].ScratchDatabase = " " }},
		{"blank-table", func(r *pb.PrepareSnapshotQueryRequest) { r.Bindings[0].ScratchTable = " " }},
		{"duplicate-table-id", func(r *pb.PrepareSnapshotQueryRequest) {
			r.Bindings = append(r.Bindings, &pb.SnapshotScratchBinding{TableId: r.Bindings[0].TableId, ScratchDatabase: "scratch", ScratchTable: "other"})
		}},
		{"duplicate-location", func(r *pb.PrepareSnapshotQueryRequest) {
			r.Bindings = append(r.Bindings, &pb.SnapshotScratchBinding{TableId: r.Analysis.Catalog[0].TableId, ScratchDatabase: "scratch", ScratchTable: "events"})
		}},
		{"dotted-locations-are-distinct", func(r *pb.PrepareSnapshotQueryRequest) {
			r.Bindings = []*pb.SnapshotScratchBinding{
				{TableId: r.Analysis.Catalog[0].TableId, ScratchDatabase: "a.b", ScratchTable: "c"},
				{TableId: r.Analysis.Catalog[1].TableId, ScratchDatabase: "a", ScratchTable: "b.c"},
			}
		}},
		{"descriptor-at-limit", func(r *pb.PrepareSnapshotQueryRequest) {
			padSnapshotDescriptor(t, 65536, func(s string) { r.Bindings[0].ScratchTable = s }, func() int { return proto.Size(r) - len(r.GetAnalysis().GetSql()) })
		}},
		{"descriptor-over-limit", func(r *pb.PrepareSnapshotQueryRequest) {
			padSnapshotDescriptor(t, 65537, func(s string) { r.Bindings[0].ScratchTable = s }, func() int { return proto.Size(r) - len(r.GetAnalysis().GetSql()) })
		}},
		{"precedence-materialize-before-bindings", func(r *pb.PrepareSnapshotQueryRequest) {
			r.Analysis.Materialize, r.Bindings[0] = true, nil
		}},
	} {
		add(snapshotReferenceCase{name: "bindings/" + c.name, run: func(r *snapshotReferenceRun) {
			req := snapshotReferencePrepareRequest()
			c.mutate(req)
			r.doPrepare(ctx, req)
		}})
	}

	// Analysis responses: each answers one analyze and one classify.
	copyID, eventsID := snapshotTestCatalog()[0].TableId, snapshotTestCatalog()[1].TableId
	ordinary := func(out *pb.AnalyzeSnapshotQueryResponse) {
		out.Code, out.SqlAfterMaterialization, out.TargetTableId, out.TargetColumns = pb.SnapshotQueryCode_NOT_SNAPSHOT_QUERY, "", "", nil
	}
	rejected := func(out *pb.AnalyzeSnapshotQueryResponse) {
		ordinary(out)
		out.Code = pb.SnapshotQueryCode_UNSUPPORTED
	}
	for _, c := range []struct {
		name   string
		mutate func(*pb.AnalyzeSnapshotQueryResponse)
	}{
		{"success", func(*pb.AnalyzeSnapshotQueryResponse) {}},
		{"success-with-reads", func(o *pb.AnalyzeSnapshotQueryResponse) { o.ReadTableIds = []string{copyID, eventsID} }},
		{"wrong-version", func(o *pb.AnalyzeSnapshotQueryResponse) { o.ContractVersion = 2 }},
		{"wrong-profile", func(o *pb.AnalyzeSnapshotQueryResponse) { o.QueryProfileId = strings.Repeat("0", 66) }},
		{"sql-at-limit", func(o *pb.AnalyzeSnapshotQueryResponse) { o.SqlAfterMaterialization = strings.Repeat("x", 65536) }},
		{"sql-over-limit", func(o *pb.AnalyzeSnapshotQueryResponse) { o.SqlAfterMaterialization = strings.Repeat("x", 65537) }},
		{"descriptor-at-limit", func(o *pb.AnalyzeSnapshotQueryResponse) {
			rejected(o)
			padSnapshotDescriptor(t, 65536, func(s string) { o.Message = s }, func() int { return proto.Size(o) })
		}},
		{"descriptor-over-limit", func(o *pb.AnalyzeSnapshotQueryResponse) {
			rejected(o)
			padSnapshotDescriptor(t, 65537, func(s string) { o.Message = s }, func() int { return proto.Size(o) })
		}},
		{"ordinary", ordinary},
		{"ordinary-with-message", func(o *pb.AnalyzeSnapshotQueryResponse) { ordinary(o); o.Message = "ordinary" }},
		{"ordinary-with-sql", func(o *pb.AnalyzeSnapshotQueryResponse) { ordinary(o); o.SqlAfterMaterialization = "SELECT 1" }},
		{"ordinary-with-target", func(o *pb.AnalyzeSnapshotQueryResponse) { ordinary(o); o.TargetTableId = copyID }},
		{"ordinary-with-columns", func(o *pb.AnalyzeSnapshotQueryResponse) { ordinary(o); o.TargetColumns = []string{"value"} }},
		{"ordinary-with-reads", func(o *pb.AnalyzeSnapshotQueryResponse) { ordinary(o); o.ReadTableIds = []string{eventsID} }},
		{"rejected", rejected},
		{"rejected-with-message", func(o *pb.AnalyzeSnapshotQueryResponse) { rejected(o); o.Message = "engine says no" }},
		{"rejected-unspecified", func(o *pb.AnalyzeSnapshotQueryResponse) { rejected(o); o.Code = pb.SnapshotQueryCode_UNSPECIFIED }},
		{"rejected-with-sql", func(o *pb.AnalyzeSnapshotQueryResponse) { rejected(o); o.SqlAfterMaterialization = "SELECT 1" }},
		{"rejected-with-target", func(o *pb.AnalyzeSnapshotQueryResponse) { rejected(o); o.TargetTableId = copyID }},
		{"rejected-with-columns", func(o *pb.AnalyzeSnapshotQueryResponse) { rejected(o); o.TargetColumns = []string{"value"} }},
		{"rejected-with-reads", func(o *pb.AnalyzeSnapshotQueryResponse) { rejected(o); o.ReadTableIds = []string{eventsID} }},
		{"unknown-target", func(o *pb.AnalyzeSnapshotQueryResponse) { o.TargetTableId = "absent" }},
		{"no-target-columns", func(o *pb.AnalyzeSnapshotQueryResponse) { o.TargetColumns = nil }},
		{"unknown-column", func(o *pb.AnalyzeSnapshotQueryResponse) { o.TargetColumns = []string{"secret"} }},
		{"duplicate-column", func(o *pb.AnalyzeSnapshotQueryResponse) { o.TargetColumns = []string{"value", "value"} }},
		{"unknown-read", func(o *pb.AnalyzeSnapshotQueryResponse) { o.ReadTableIds = []string{"absent"} }},
		{"unsorted-reads", func(o *pb.AnalyzeSnapshotQueryResponse) { o.ReadTableIds = []string{eventsID, copyID} }},
		{"duplicate-reads", func(o *pb.AnalyzeSnapshotQueryResponse) { o.ReadTableIds = []string{copyID, copyID} }},
		{"success-with-message", func(o *pb.AnalyzeSnapshotQueryResponse) { o.Message = "note" }},
		{"success-without-sql", func(o *pb.AnalyzeSnapshotQueryResponse) { o.SqlAfterMaterialization = " " }},
	} {
		add(snapshotReferenceCase{name: "analysis/" + c.name,
			analyze: func(_ int, req *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
				out := snapshotSuccess(req)
				c.mutate(out)
				return out, nil
			},
			run: func(r *snapshotReferenceRun) {
				r.doAnalyze(ctx, snapshotTestRequest(snapshotReferenceSQL))
				r.doClassify(ctx, snapshotTestRequest(snapshotReferenceSQL))
			}})
	}

	// Preparation responses, over a target of two columns and one binding.
	for _, c := range []struct {
		name   string
		mutate func(*pb.PrepareSnapshotQueryResponse)
	}{
		{"success", func(*pb.PrepareSnapshotQueryResponse) {}},
		{"wrong-version", func(o *pb.PrepareSnapshotQueryResponse) { o.ContractVersion = 2 }},
		{"wrong-profile", func(o *pb.PrepareSnapshotQueryResponse) { o.QueryProfileId = "wrong" }},
		{"sql-at-limit", func(o *pb.PrepareSnapshotQueryResponse) { o.SelectSql = strings.Repeat("x", 65536) }},
		{"sql-over-limit", func(o *pb.PrepareSnapshotQueryResponse) { o.SelectSql = strings.Repeat("x", 65537) }},
		{"descriptor-at-limit", func(o *pb.PrepareSnapshotQueryResponse) {
			o.Code = pb.SnapshotQueryCode_UNSUPPORTED
			padSnapshotDescriptor(t, 65536, func(s string) { o.Message = s }, func() int { return proto.Size(o) - len(o.GetSelectSql()) })
		}},
		{"descriptor-over-limit", func(o *pb.PrepareSnapshotQueryResponse) {
			o.Code = pb.SnapshotQueryCode_UNSUPPORTED
			padSnapshotDescriptor(t, 65537, func(s string) { o.Message = s }, func() int { return proto.Size(o) - len(o.GetSelectSql()) })
		}},
		{"rejected", func(o *pb.PrepareSnapshotQueryResponse) { o.Code = pb.SnapshotQueryCode_UNSUPPORTED }},
		{"rejected-with-message", func(o *pb.PrepareSnapshotQueryResponse) {
			o.Code, o.Message = pb.SnapshotQueryCode_INVALID_INPUT, "engine says no"
		}},
		{"ordinary", func(o *pb.PrepareSnapshotQueryResponse) { o.Code = pb.SnapshotQueryCode_NOT_SNAPSHOT_QUERY }},
		{"unknown-target", func(o *pb.PrepareSnapshotQueryResponse) { o.TargetTableId = "absent" }},
		{"missing-column", func(o *pb.PrepareSnapshotQueryResponse) { o.TargetColumns = []string{"value"} }},
		{"reordered-columns", func(o *pb.PrepareSnapshotQueryResponse) { slices.Reverse(o.TargetColumns) }},
		{"success-with-message", func(o *pb.PrepareSnapshotQueryResponse) { o.Message = "note" }},
		{"success-without-sql", func(o *pb.PrepareSnapshotQueryResponse) { o.SelectSql = " " }},
		{"reads-fewer-than-bindings", func(o *pb.PrepareSnapshotQueryResponse) { o.ReadTableIds = nil }},
		{"reads-other-than-bindings", func(o *pb.PrepareSnapshotQueryResponse) { o.ReadTableIds = []string{copyID} }},
	} {
		add(snapshotReferenceCase{name: "preparation/" + c.name,
			prepare: func(req *pb.PrepareSnapshotQueryRequest) (*pb.PrepareSnapshotQueryResponse, error) {
				out := snapshotReferencePrepared(req)
				c.mutate(out)
				return out, nil
			},
			run: func(r *snapshotReferenceRun) {
				req := snapshotReferencePrepareRequest()
				req.Analysis.Catalog[0].Columns = append(req.Analysis.Catalog[0].Columns,
					&pb.SnapshotQueryColumn{Name: "note", Type: "String", Generation: pb.SnapshotQueryColumnGeneration_SNAPSHOT_QUERY_COLUMN_GENERATION_ORDINARY})
				r.doPrepare(ctx, req)
			}})
	}

	// Backend failures, deadlines and the lifecycle.
	all := func(r *snapshotReferenceRun, ctx context.Context) {
		r.doAnalyze(ctx, snapshotTestRequest(snapshotReferenceSQL))
		r.doClassify(ctx, snapshotTestRequest(snapshotReferenceSQL))
		r.doPrepare(ctx, snapshotReferencePrepareRequest())
	}
	analyzeResult := func(resp *pb.AnalyzeSnapshotQueryResponse, err error) snapshotAnalyzeFunc {
		return func(int, *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) { return resp, err }
	}
	prepareResult := func(resp *pb.PrepareSnapshotQueryResponse, err error) snapshotPrepareFunc {
		return func(*pb.PrepareSnapshotQueryRequest) (*pb.PrepareSnapshotQueryResponse, error) { return resp, err }
	}
	add(snapshotReferenceCase{name: "backend/nil-response", analyze: analyzeResult(nil, nil), prepare: prepareResult(nil, nil),
		run: func(r *snapshotReferenceRun) { all(r, ctx) }})
	add(snapshotReferenceCase{name: "backend/transport-error",
		analyze: analyzeResult(nil, errors.New("transport down")), prepare: prepareResult(nil, errors.New("transport down")),
		run: func(r *snapshotReferenceRun) { all(r, ctx) }})
	add(snapshotReferenceCase{name: "backend/error-with-response",
		analyze: func(_ int, req *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
			return snapshotSuccess(req), fmt.Errorf("late failure: %w", context.DeadlineExceeded)
		},
		prepare: func(req *pb.PrepareSnapshotQueryRequest) (*pb.PrepareSnapshotQueryResponse, error) {
			return snapshotReferencePrepared(req), fmt.Errorf("late failure: %w", context.DeadlineExceeded)
		},
		run: func(r *snapshotReferenceRun) { all(r, ctx) }})
	for _, timeout := range []time.Duration{0, 80 * time.Millisecond, time.Minute, -time.Second} {
		add(snapshotReferenceCase{name: "timeout/" + timeout.String(), timeout: timeout,
			run: func(r *snapshotReferenceRun) { all(r, ctx) }})
	}
	add(snapshotReferenceCase{name: "timeout/shorter-caller-deadline", run: func(r *snapshotReferenceRun) {
		short, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		all(r, short)
	}})
	add(snapshotReferenceCase{name: "timeout/longer-caller-deadline", run: func(r *snapshotReferenceRun) {
		long, cancel := context.WithTimeout(ctx, time.Hour)
		defer cancel()
		all(r, long)
	}})
	add(snapshotReferenceCase{name: "timeout/canceled-caller", run: func(r *snapshotReferenceRun) {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		all(r, canceled)
	}})
	closed := func(r *snapshotReferenceRun) {
		all(r, ctx)
		r.doClose()
		r.doClose()
		all(r, ctx)
		// The request is checked before the closed state.
		r.doAnalyze(ctx, nil)
		r.doClassify(ctx, nil)
		r.doPrepare(ctx, nil)
	}
	add(snapshotReferenceCase{name: "close/ok", run: closed})
	add(snapshotReferenceCase{name: "close/error", closeErr: errors.New("close failed"), run: closed})
	add(snapshotReferenceCase{name: "error/text", run: func(r *snapshotReferenceRun) {
		for _, e := range []*SnapshotQueryError{
			{},
			{Message: "m"},
			{Operation: "op"},
			{Operation: "op", Message: "m", Code: pb.SnapshotQueryCode_PROFILE_UNAVAILABLE, Cause: errors.New("cause")},
		} {
			r.logf("%s", describeSnapshotError(e))
		}
	}})

	// The capability probe.
	probe := func(name string, override func(call int, req *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error, bool)) {
		add(snapshotReferenceCase{name: "probe/" + name, analyze: probeSnapshotBackend(override),
			run: func(r *snapshotReferenceRun) { r.doProbe(r.analyzer, snapshotTestCatalog()) }})
	}
	probe("ok", nil)
	// The probe makes eight backend calls: one positive, five refusals, the
	// ordinary classification and the final ordinary analysis.
	for call := 1; call <= 8; call++ {
		at := func(answer func(*pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error)) func(int, *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error, bool) {
			return func(n int, req *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error, bool) {
				if n != call {
					return nil, nil, false
				}
				resp, err := answer(req)
				return resp, err, true
			}
		}
		probe(fmt.Sprintf("call-%d-transport-error", call), at(func(*pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
			return nil, errors.New("transport down")
		}))
		probe(fmt.Sprintf("call-%d-success", call), at(func(req *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
			return snapshotSuccess(req), nil
		}))
		probe(fmt.Sprintf("call-%d-other-code", call), at(func(req *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
			return &pb.AnalyzeSnapshotQueryResponse{ContractVersion: 1, QueryProfileId: req.GetQueryProfileId(), Code: pb.SnapshotQueryCode_INVALID_INPUT, Message: "other"}, nil
		}))
		probe(fmt.Sprintf("call-%d-unacknowledged", call), at(func(*pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
			return &pb.AnalyzeSnapshotQueryResponse{ContractVersion: 1, QueryProfileId: "other", Code: pb.SnapshotQueryCode_UNSUPPORTED}, nil
		}))
	}
	add(snapshotReferenceCase{name: "probe/nil-analyzer", run: func(r *snapshotReferenceRun) { r.doProbe(nil, snapshotTestCatalog()) }})
	add(snapshotReferenceCase{name: "probe/empty-catalog", run: func(r *snapshotReferenceRun) { r.doProbe(r.analyzer, nil) }})
	add(snapshotReferenceCase{name: "probe/closed-analyzer", run: func(r *snapshotReferenceRun) {
		r.doClose()
		r.doProbe(r.analyzer, snapshotTestCatalog())
	}})
	// The final ordinary analysis is the analyzer's seventh AnalyzeSnapshotQuery
	// call; the classification between is a ClassifySnapshotQuery call.
	for _, c := range []struct {
		name string
		at   int
		resp *pb.AnalyzeSnapshotQueryResponse
		err  error
	}{
		{"local-typed-refusal", 2, nil, &SnapshotQueryError{Code: pb.SnapshotQueryCode_UNSUPPORTED}},
		{"untyped-refusal", 2, nil, errors.New("plain")},
		{"final-payload-with-refusal", 7, &pb.AnalyzeSnapshotQueryResponse{}, errors.New("plain")},
		{"final-untyped-refusal", 7, nil, errors.New("plain")},
		{"final-local-typed-refusal", 7, nil, &SnapshotQueryError{Code: pb.SnapshotQueryCode_NOT_SNAPSHOT_QUERY}},
		{"final-nothing", 7, nil, nil},
	} {
		add(snapshotReferenceCase{name: "probe/foreign-analyzer-" + c.name, analyze: probeSnapshotBackend(nil), run: func(r *snapshotReferenceRun) {
			r.doProbe(&overriddenSnapshotAnalyzer{SnapshotQueryAnalyzer: r.analyzer, at: c.at, resp: c.resp, err: c.err}, snapshotTestCatalog())
		}})
	}

	// The constructor: backend selection, its refusals and the call timeout.
	// A missing profile file is the last native step that gives the same text
	// on every platform.
	for _, c := range []struct {
		name string
		opts rewriter.Options
	}{
		{"default-engine-without-address", rewriter.Options{}},
		{"grpc-without-address", rewriter.Options{Engine: rewriter.EngineGRPC}},
		{"grpc-unreachable", rewriter.Options{Engine: rewriter.EngineGRPC, ServiceAddr: "127.0.0.1:1", Timeout: 50 * time.Millisecond}},
		{"native-without-paths", rewriter.Options{Engine: rewriter.EngineNative}},
		{"native-without-library", rewriter.Options{Engine: rewriter.EngineNative, NativeLibraryPath: " ", SnapshotQueryProfilePath: "/nonexistent/profile.json"}},
		{"native-without-profile", rewriter.Options{Engine: rewriter.EngineNative, NativeLibraryPath: "/nonexistent/lib", SnapshotQueryProfilePath: " "}},
		{"native-missing-profile-file", rewriter.Options{Engine: rewriter.EngineNative, NativeLibraryPath: "/nonexistent/lib", SnapshotQueryProfilePath: "/nonexistent/profile.json"}},
		{"auto", rewriter.Options{Engine: rewriter.EngineAuto, ServiceAddr: "127.0.0.1:1"}},
		{"unknown-engine", rewriter.Options{Engine: "carrier-pigeon"}},
	} {
		add(snapshotReferenceCase{name: "constructor/" + c.name, realTime: true, run: func(r *snapshotReferenceRun) {
			analyzer, err := NewSnapshotQueryAnalyzer(c.opts)
			r.logf("constructor nil=%t %s", analyzer == nil, describeSnapshotError(err))
		}})
	}
	for _, engine := range []string{"", rewriter.EngineGRPC} {
		for _, timeout := range []time.Duration{0, 30 * time.Second} {
			add(snapshotReferenceCase{name: fmt.Sprintf("constructor/grpc-engine-%q-timeout-%s", engine, timeout), realTime: true, run: func(r *snapshotReferenceRun) {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					r.t.Fatal(err)
				}
				server := grpc.NewServer()
				pb.RegisterRewriterServiceServer(server, &snapshotReferenceServer{r: r})
				go func() { _ = server.Serve(listener) }()
				defer server.Stop()
				built, err := NewSnapshotQueryAnalyzer(rewriter.Options{Engine: engine, ServiceAddr: listener.Addr().String(), Timeout: timeout})
				if err != nil {
					r.t.Fatal(err)
				}
				r.analyzer = built.(*snapshotQueryAnalyzer)
				r.logf("constructor backend=%T timeout=%s", r.analyzer.backend, r.analyzer.timeout)
				// The response is the decoded wire message, never the server's.
				r.doAnalyze(ctx, snapshotTestRequest(snapshotReferenceSQL))
				r.doPrepare(ctx, snapshotReferencePrepareRequest())
				r.doClose()
				r.doClose()
			}})
		}
	}
	return cases
}

func runSnapshotReferenceCase(t *testing.T, c snapshotReferenceCase, messages map[string]string) snapshotReferenceEntry {
	t.Helper()
	r := &snapshotReferenceRun{c: c, events: []string{}, messages: messages}
	body := func(t *testing.T) {
		r.t = t
		r.analyzer = newSnapshotQueryAnalyzerWithTimeout(r, c.timeout)
		c.run(r)
	}
	if c.realTime {
		body(t)
	} else {
		synctest.Test(t, body)
	}
	return snapshotReferenceEntry{Name: c.name, Events: r.events}
}

// describeSnapshotMessage decodes the messages an event names, for a readable
// failure.
func describeSnapshotMessage(event string, messages map[string]string) string {
	out := event
	for digest, encoded := range messages {
		if !strings.Contains(event, digest) {
			continue
		}
		raw, err := hex.DecodeString(encoded)
		if err != nil {
			continue
		}
		var m proto.Message = &pb.AnalyzeSnapshotQueryRequest{}
		switch {
		case strings.HasPrefix(event, "backend prepare"), strings.HasPrefix(event, "server prepare"):
			m = &pb.PrepareSnapshotQueryRequest{}
		case strings.HasPrefix(event, "caller prepare"):
			m = &pb.PrepareSnapshotQueryResponse{}
		case strings.HasPrefix(event, "caller"):
			m = &pb.AnalyzeSnapshotQueryResponse{}
		}
		if proto.Unmarshal(raw, m) == nil {
			out += "\n\t" + prototext.Format(m)
		}
	}
	return out
}

// TestSnapshotQueryCallsMatchReference: every backend call the analyzer and
// its capability probe make, and everything their callers see, equals the
// reference captured before the analyzer moved out of pkg/rewriter.
func TestSnapshotQueryCallsMatchReference(t *testing.T) {
	cases := snapshotReferenceCases(t)
	if path := os.Getenv("HOUSEGATE_WRITE_SNAPSHOT_QUERY_REFERENCE"); path != "" {
		ref := snapshotReference{Messages: map[string]string{}}
		for _, c := range cases {
			ref.Cases = append(ref.Cases, runSnapshotReferenceCase(t, c, ref.Messages))
		}
		raw, err := json.MarshalIndent(ref, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("wrote %d reference cases to %s", len(ref.Cases), path)
		return
	}

	raw, err := os.ReadFile(snapshotReferenceFile)
	if err != nil {
		t.Fatal(err)
	}
	var ref snapshotReference
	if err := json.Unmarshal(raw, &ref); err != nil {
		t.Fatal(err)
	}
	want := make(map[string][]string, len(ref.Cases))
	for _, e := range ref.Cases {
		want[e.Name] = e.Events
	}
	if len(want) != len(cases) {
		t.Fatalf("reference has %d cases, the test has %d", len(want), len(cases))
	}
	produced := map[string]string{}
	for _, c := range cases {
		events, ok := want[c.name]
		if !ok {
			t.Fatalf("no reference entry for case %q", c.name)
		}
		t.Run(c.name, func(t *testing.T) {
			got := runSnapshotReferenceCase(t, c, produced)
			for i := range max(len(got.Events), len(events)) {
				switch {
				case i >= len(got.Events):
					t.Errorf("event %d is missing, want %s", i, describeSnapshotMessage(events[i], ref.Messages))
				case i >= len(events):
					t.Errorf("event %d is extra: %s", i, describeSnapshotMessage(got.Events[i], produced))
				case got.Events[i] != events[i]:
					t.Errorf("event %d differs from the reference:\n got: %s\nwant: %s", i,
						describeSnapshotMessage(got.Events[i], produced), describeSnapshotMessage(events[i], ref.Messages))
				}
			}
		})
	}
	for digest, encoded := range ref.Messages {
		if produced[digest] != encoded {
			t.Errorf("message %s of the reference was not produced byte for byte", digest)
		}
	}
	if len(produced) != len(ref.Messages) {
		t.Errorf("produced %d distinct messages, the reference has %d", len(produced), len(ref.Messages))
	}
}
