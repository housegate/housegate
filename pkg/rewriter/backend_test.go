package rewriter

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	pb "github.com/housegate/rewriter-proto/gen/pb"
	"google.golang.org/protobuf/proto"

	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/reservedns"
	"github.com/housegate/housegate/pkg/sqlmeta"
)

// fakeBackend lets tests script the transport without a gRPC server or
// FFI library — the first time sentioRewriter's request/response handling
// is unit-testable.
type fakeBackend struct {
	resp       *pb.RewriteSQLResponse
	err        error
	lastReq    *pb.RewriteSQLRequest
	lastErrReq *pb.RewriteErrorMessageRequest
	errMsgResp *pb.RewriteErrorMessageResponse

	matResp    *pb.MaterializeSQLResponse
	matErr     error
	lastMatReq *pb.MaterializeSQLRequest

	// lastMatCtxHadDeadline records whether the ctx passed to the most
	// recent MaterializeSQL call carried a deadline — used to assert
	// that sentioMaterializer applies its per-call timeout.
	lastMatCtxHadDeadline bool
}

func (f *fakeBackend) Rewrite(_ context.Context, req *pb.RewriteSQLRequest) (*pb.RewriteSQLResponse, error) {
	f.lastReq = req
	return f.resp, f.err
}

func (f *fakeBackend) RewriteErrorMessage(_ context.Context, req *pb.RewriteErrorMessageRequest) (*pb.RewriteErrorMessageResponse, error) {
	f.lastErrReq = req
	if f.errMsgResp != nil {
		return f.errMsgResp, nil
	}
	return &pb.RewriteErrorMessageResponse{Code: pb.RewriteCode_Success, ErrorAfterRewrite: "inverted", ExecutionContextApplied: true}, nil
}

func (f *fakeBackend) MaterializeSQL(ctx context.Context, req *pb.MaterializeSQLRequest) (*pb.MaterializeSQLResponse, error) {
	f.lastMatReq = req
	_, ok := ctx.Deadline()
	f.lastMatCtxHadDeadline = ok
	return f.matResp, f.matErr
}

// The factory never makes a snapshot-query call; the analyzer that does is
// tested in the package that owns it.
func (*fakeBackend) AnalyzeSnapshotQuery(context.Context, *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
	return nil, errors.New("not scripted")
}

func (*fakeBackend) PrepareSnapshotQuery(context.Context, *pb.PrepareSnapshotQueryRequest) (*pb.PrepareSnapshotQueryResponse, error) {
	return nil, errors.New("not scripted")
}

func (*fakeBackend) Close() error { return nil }

type fakeSession struct {
	account, logical, physical string
	setLogical                 []string
}

func (s *fakeSession) Account() string              { return s.account }
func (s *fakeSession) LogicalDatabaseName() string  { return s.logical }
func (s *fakeSession) PhysicalDatabaseName() string { return s.physical }
func (s *fakeSession) SetLogicalDatabase(n string)  { s.setLogical = append(s.setLogical, n) }

func newFakeFactory(be Backend) *SentioNetworkFactory {
	st := network.NewInMemoryNetworkState()
	st.DatabaseInfos["db1"] = network.DatabaseInfo{DatabaseId: "db1"}
	return &SentioNetworkFactory{
		options:  Options{PhysicalDatabase: "phys", AuthEnabled: false},
		registry: st,
		backend:  be,
	}
}

func TestSentioRewriter_SuccessPopulatesResult(t *testing.T) {
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{
		Code:            pb.RewriteCode_Success,
		SqlAfterRewrite: "SELECT a FROM phys.db1_t",
		StatementType:   pb.StatementType_STATEMENT_TYPE_SELECT,
		TableRewrites:   map[string]string{"db1.t": "phys.db1_t"},
	}}
	rw := newFakeFactory(be).NewRewriter(&fakeSession{})
	res, err := rw.Rewrite(context.Background(), "SELECT a FROM db1.t", "")
	if err != nil {
		t.Fatalf("Rewrite: %v", err)
	}
	if res.SQL != "SELECT a FROM phys.db1_t" {
		t.Errorf("SQL = %q", res.SQL)
	}
	if res.TableRewrites["db1.t"] != "phys.db1_t" {
		t.Errorf("TableRewrites = %v", res.TableRewrites)
	}
	if be.lastReq.GetSql() != "SELECT a FROM db1.t" {
		t.Errorf("backend saw %q", be.lastReq.GetSql())
	}
}

func TestSentioRewriter_AccessedTablesCarryStorageIntegrityFlag(t *testing.T) {
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{
		Code:            pb.RewriteCode_Success,
		SqlAfterRewrite: "SELECT 1",
		StatementType:   pb.StatementType_STATEMENT_TYPE_SELECT,
		OriginalAccessedTables: []*pb.AccessedTable{{
			OriginalDatabase:   "db1",
			OriginalTable:      "t",
			IsStorageIntegrity: true,
		}},
	}}
	res, err := newFakeFactory(be).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT a FROM db1.t", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(res.AccessedTables) != 1 || !res.AccessedTables[0].IsStorageIntegrity {
		t.Fatalf("AccessedTables = %+v, want IsStorageIntegrity=true", res.AccessedTables)
	}
}

// TestSentioRewriter_UnsupportedIsRejected pins spec 2026-09-26 T8: with
// storage integrity disabled an UnsupportedStatement answer is a rejection,
// not a pass-through. There is no way to tell a harmless unmodelled statement
// from DETACH TABLE of another tenant's physical table.
func TestSentioRewriter_UnsupportedIsRejected(t *testing.T) {
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{Code: pb.RewriteCode_UnsupportedStatement, Message: "statement is not supported"}}
	res, err := newFakeFactory(be).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "DETACH TABLE phys.`db2.x`", "")
	var rej *RejectedError
	if !errors.As(err, &rej) || rej.Code != pb.RewriteCode_UnsupportedStatement || rej.Message != "statement is not supported" {
		t.Fatalf("err = %v, want RejectedError(UnsupportedStatement)", err)
	}
	if res.SQL != "" {
		t.Fatalf("SQL = %q, want the zero result on rejection", res.SQL)
	}
}

// TestSentioRewriter_EveryNonSuccessCodeIsRejectedWithoutSI covers each
// non-Success code with storage integrity disabled: the answer is a
// RejectedError carrying the engine's code and message verbatim.
func TestSentioRewriter_EveryNonSuccessCodeIsRejectedWithoutSI(t *testing.T) {
	for _, code := range []pb.RewriteCode{
		pb.RewriteCode_UnsupportedStatement,
		pb.RewriteCode_SyntaxError,
		pb.RewriteCode_InvalidRewriteRequest,
		pb.RewriteCode_RewriteError,
		pb.RewriteCode(99), // a future code
	} {
		be := &fakeBackend{resp: &pb.RewriteSQLResponse{Code: code, Message: "engine says no"}}
		_, err := newFakeFactory(be).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT 1", "")
		var rej *RejectedError
		if !errors.As(err, &rej) || rej.Code != code || rej.Message != "engine says no" {
			t.Fatalf("code %s: err = %v, want RejectedError carrying the engine answer", code, err)
		}
	}
}

func TestSentioRewriter_InvalidRequestIsRejectedWithoutSI(t *testing.T) {
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{Code: pb.RewriteCode_InvalidRewriteRequest, Message: "protected database phys is not addressable"}}
	_, err := newFakeFactory(be).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "USE phys", "")
	var rej *RejectedError
	if !errors.As(err, &rej) || rej.Message != "protected database phys is not addressable" {
		t.Fatalf("err = %v", err)
	}
}

// TestSentioRewriter_TransportFailureFollowsTheSwitch pins the only remaining
// fail-open (spec 2026-09-26 T8, review M1): a failure before the request
// reached the engine (a backend *UnavailableError, or a closed rewriter)
// returns that *UnavailableError, which the plugin forwards past, only when
// fail_open_on_unavailable is set and storage integrity is disabled.
func TestSentioRewriter_TransportFailureFollowsTheSwitch(t *testing.T) {
	outages := map[string]func() (*SentioNetworkFactory, Rewriter){
		"connect failure": func() (*SentioNetworkFactory, Rewriter) {
			f := newFakeFactory(&fakeBackend{err: &UnavailableError{Cause: errors.New("dial tcp 127.0.0.1:50051: connection refused")}})
			return f, nil
		},
		"closed rewriter": func() (*SentioNetworkFactory, Rewriter) {
			f := newFakeFactory(&fakeBackend{})
			rw := f.NewRewriter(&fakeSession{})
			_ = rw.Close()
			return f, rw
		},
	}
	for name, mk := range outages {
		for _, tc := range []struct {
			name     string
			failOpen bool
			si       bool
			wantRej  bool
		}{
			{"default fails closed", false, false, true},
			{"switch on fails open", true, false, false},
			{"switch on with SI still fails closed", true, true, true},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				f, rw := mk()
				f.options.FailOpenOnUnavailable = tc.failOpen
				if tc.si {
					f.options.StorageIntegrity = siOpts()
				}
				if rw == nil {
					rw = f.NewRewriter(&fakeSession{})
				}
				_, err := rw.Rewrite(context.Background(), "SELECT 1", "")
				if err == nil {
					t.Fatal("an outage must always return an error")
				}
				var rej *RejectedError
				if got := errors.As(err, &rej); got != tc.wantRej {
					t.Fatalf("RejectedError = %v, want %v (err=%v)", got, tc.wantRej, err)
				}
				if tc.wantRej && rej.Code != pb.RewriteCode_RewriteError {
					t.Fatalf("code = %s, want RewriteError", rej.Code)
				}
				var unavailable *UnavailableError
				if !tc.wantRej && !errors.As(err, &unavailable) {
					t.Fatalf("fail-open error = %v, want an *UnavailableError", err)
				}
			})
		}
	}
}

// TestSentioRewriter_FailureAfterReceiptIsRejectedEvenUnderTheSwitch pins
// review M1: an error the backend returns after the request reached the
// engine (a native handler error, an engine crash or internal error, a nil
// response) is statement-dependent, so it is a rejection whatever
// fail_open_on_unavailable says.
func TestSentioRewriter_FailureAfterReceiptIsRejectedEvenUnderTheSwitch(t *testing.T) {
	for name, be := range map[string]*fakeBackend{
		"plain backend error": {err: errors.New("engine: generate: unexpected node")},
		"nil response":        {},
	} {
		for _, failOpen := range []bool{false, true} {
			f := newFakeFactory(be)
			f.options.FailOpenOnUnavailable = failOpen
			_, err := f.NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT 1", "")
			var rej *RejectedError
			if !errors.As(err, &rej) || rej.Code != pb.RewriteCode_RewriteError {
				t.Fatalf("%s switch=%v: err = %v, want RejectedError(RewriteError)", name, failOpen, err)
			}
		}
	}
}

// TestSentioRewriter_FailureMessagesAreGeneric pins review L4: the message
// that reaches the client names no address or transport detail; the cause
// stays on the error for the server log.
func TestSentioRewriter_FailureMessagesAreGeneric(t *testing.T) {
	const detail = "dial tcp 10.1.2.3:50051: connection refused"
	for name, be := range map[string]*fakeBackend{
		"before receipt": {err: &UnavailableError{Cause: errors.New(detail)}},
		"after receipt":  {err: errors.New(detail)},
	} {
		for _, si := range []bool{false, true} {
			f := newFakeFactory(be)
			if si {
				f.options.StorageIntegrity = siOpts()
			}
			_, err := f.NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT 1", "")
			var rej *RejectedError
			if !errors.As(err, &rej) {
				t.Fatalf("%s si=%v: err = %v, want RejectedError", name, si, err)
			}
			if strings.Contains(rej.Error(), "10.1.2.3") || strings.Contains(rej.Error(), "dial") {
				t.Fatalf("%s si=%v: client message %q leaks transport detail", name, si, rej.Error())
			}
			if rej.Cause == nil || !strings.Contains(rej.Cause.Error(), "10.1.2.3") {
				t.Fatalf("%s si=%v: cause %v, want the detail kept for the log", name, si, rej.Cause)
			}
		}
	}
}

// TestSentioRewriter_TransportFailurePreservesCauseWithoutSI keeps the
// backend error reachable through errors.Is on the fail-closed path.
func TestSentioRewriter_TransportFailurePreservesCauseWithoutSI(t *testing.T) {
	backendErr := errors.New("backend unavailable")
	_, err := newFakeFactory(&fakeBackend{err: &UnavailableError{Cause: backendErr}}).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT 1", "")
	var rej *RejectedError
	if !errors.As(err, &rej) || !errors.Is(err, backendErr) || rej.Message != "rewriter unavailable" {
		t.Fatalf("err = %v, want RejectedError(rewriter unavailable) wrapping the cause", err)
	}
}

// TestSentioRewriter_InvalidUTF8IsRefusedBeforeTheBackend pins re-review R1
// for every engine: the check sits above the backend seam, so neither the
// gRPC nor the native backend sees the statement.
func TestSentioRewriter_InvalidUTF8IsRefusedBeforeTheBackend(t *testing.T) {
	for _, si := range []bool{false, true} {
		for _, failOpen := range []bool{false, true} {
			if si && failOpen {
				continue
			}
			be := &fakeBackend{resp: &pb.RewriteSQLResponse{Code: pb.RewriteCode_Success, SqlAfterRewrite: "SELECT 1"}}
			f := newFakeFactory(be)
			f.options.FailOpenOnUnavailable = failOpen
			if si {
				f.options.StorageIntegrity = siOpts()
			}
			_, err := f.NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT '\xff' FROM db1.t", "")
			var rej *RejectedError
			if !errors.As(err, &rej) || rej.Message != "statement is not valid UTF-8" {
				t.Fatalf("si=%v switch=%v: err = %v, want RejectedError(statement is not valid UTF-8)", si, failOpen, err)
			}
			if be.lastReq != nil {
				t.Fatalf("si=%v switch=%v: the backend saw the statement", si, failOpen)
			}
		}
	}
}

// TestSentioRewriter_SuccessWithEmptySQLIsRejected pins review L3: a
// Success answer without SQL would forward an empty statement while the
// classification drives downstream policy; it is a rejection.
func TestSentioRewriter_SuccessWithEmptySQLIsRejected(t *testing.T) {
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{Code: pb.RewriteCode_Success, StatementType: pb.StatementType_STATEMENT_TYPE_SELECT}}
	_, err := newFakeFactory(be).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT 1", "")
	var rej *RejectedError
	if !errors.As(err, &rej) || rej.Code != pb.RewriteCode_RewriteError {
		t.Fatalf("err = %v, want RejectedError(RewriteError)", err)
	}
}

// TestSentioRewriter_NoPhysicalDatabaseStillConsultsTheEngine pins review
// L2: with a rewriter configured, a session with no database and no
// physical_database is still rewritten, so an engine refusal is enforced
// instead of the original SQL being forwarded unexamined.
func TestSentioRewriter_NoPhysicalDatabaseStillConsultsTheEngine(t *testing.T) {
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{Code: pb.RewriteCode_UnsupportedStatement, Message: "statement is not supported"}}
	f := newFakeFactory(be)
	f.options.PhysicalDatabase = ""
	_, err := f.NewRewriter(&fakeSession{}).Rewrite(context.Background(), "DETACH TABLE otherdb.t", "")
	var rej *RejectedError
	if !errors.As(err, &rej) || rej.Code != pb.RewriteCode_UnsupportedStatement {
		t.Fatalf("err = %v, want the engine refusal", err)
	}
	if be.lastReq.GetSql() != "DETACH TABLE otherdb.t" {
		t.Fatalf("engine saw %q, want the statement", be.lastReq.GetSql())
	}
}

// TestSentioRewriter_UnsupportedDoesNotLeakBestEffortFields: an
// UnsupportedStatement answer used to forward the original SQL with the
// engine's best-effort classification. It is now a rejection, so the result
// is the zero value and nothing downstream reads a partial classification.
func TestSentioRewriter_UnsupportedDoesNotLeakBestEffortFields(t *testing.T) {
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{
		Code:    pb.RewriteCode_UnsupportedStatement,
		Message: "nope",
		OriginalAccessedTables: []*pb.AccessedTable{{
			OriginalDatabase: "db1", OriginalTable: "t",
		}},
		ExistenceClause: pb.ExistenceClause_EXISTENCE_CLAUSE_IF_EXISTS,
	}}
	rw := newFakeFactory(be).NewRewriter(&fakeSession{})
	res, err := rw.Rewrite(context.Background(), "DROP TABLE IF EXISTS db1.t SYNC", "")
	var rej *RejectedError
	if !errors.As(err, &rej) {
		t.Fatalf("err = %v, want RejectedError", err)
	}
	if res.AccessedTables != nil || res.ExistenceClause != sqlmeta.ExistenceClause(pb.ExistenceClause_EXISTENCE_CLAUSE_UNSPECIFIED) {
		t.Fatalf("result = %+v, want the zero value", res)
	}
}

// TestSentioRewriter_UseRegexFallbackMirrorsKnownPhysical: a USE of a
// known-physical database comes back with empty database_rewrites (SQL
// forwarded unchanged); the session must still move — via the regex
// fallback on the input SQL.
func TestSentioRewriter_UseRegexFallbackMirrorsKnownPhysical(t *testing.T) {
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{
		Code:            pb.RewriteCode_Success,
		SqlAfterRewrite: "USE phys",
		StatementType:   pb.StatementType_STATEMENT_TYPE_USE,
	}}
	sess := &fakeSession{}
	rw := newFakeFactory(be).NewRewriter(sess)
	if _, err := rw.Rewrite(context.Background(), "USE phys", ""); err != nil {
		t.Fatalf("Rewrite: %v", err)
	}
	if len(sess.setLogical) != 1 || sess.setLogical[0] != "phys" {
		t.Errorf("SetLogicalDatabase calls = %v, want [phys] via regex fallback", sess.setLogical)
	}
}

// TestSentioRewriter_RewriteErrorMessage: refuse before any Rewrite (no
// backend call), then after a Rewrite the stashed SQL travels in the
// request and the backend's inversion is returned.
func TestSentioRewriter_RewriteErrorMessage(t *testing.T) {
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{
		Code:            pb.RewriteCode_Success,
		SqlAfterRewrite: "SELECT 1",
		StatementType:   pb.StatementType_STATEMENT_TYPE_SELECT,
	}}
	rw := newFakeFactory(be).NewRewriter(&fakeSession{})

	out, err := rw.RewriteErrorMessage(context.Background(), "boom")
	if err == nil || out != "" {
		t.Fatalf("missing context: out=%q err=%v, want empty/error", out, err)
	}
	if be.lastErrReq != nil {
		t.Fatal("backend must not be called before any Rewrite stashed SQL")
	}

	if _, err := rw.Rewrite(context.Background(), "SELECT 1", "acct"); err != nil {
		t.Fatalf("Rewrite: %v", err)
	}
	out, err = rw.RewriteErrorMessage(context.Background(), "Table phys.x does not exist")
	if err != nil {
		t.Fatalf("RewriteErrorMessage: %v", err)
	}
	if out != "inverted" {
		t.Errorf("out = %q, want the backend inversion", out)
	}
	if be.lastErrReq.GetSql() != "SELECT 1" {
		t.Errorf("request sql = %q, want the stashed last SQL", be.lastErrReq.GetSql())
	}
}

// TestSentioRewriter_RewriteErrorMessageNonSuccessIsAnError: a non-success
// answer carries no inversion, so it surfaces as an error (OnException then
// withholds the text) instead of handing back the physical message.
func TestSentioRewriter_RewriteErrorMessageNonSuccessIsAnError(t *testing.T) {
	be := &fakeBackend{
		resp: &pb.RewriteSQLResponse{
			Code:            pb.RewriteCode_Success,
			SqlAfterRewrite: "SELECT 1",
			StatementType:   pb.StatementType_STATEMENT_TYPE_SELECT,
		},
		errMsgResp: &pb.RewriteErrorMessageResponse{Code: pb.RewriteCode_SyntaxError, Message: "Syntax error"},
	}
	rw := newFakeFactory(be).NewRewriter(&fakeSession{})
	if _, err := rw.Rewrite(context.Background(), "SELECT 1", "acct"); err != nil {
		t.Fatalf("Rewrite: %v", err)
	}
	if _, err := rw.RewriteErrorMessage(context.Background(), "Table phys.x does not exist"); err == nil {
		t.Fatal("a non-success RewriteErrorMessage answer must be an error")
	}
}

func acknowledgedSIResponse(resp *pb.RewriteSQLResponse) *pb.RewriteSQLResponse {
	resp.StorageIntegrityContractVersion = StorageIntegrityContractV2
	return resp
}

// enabledArgs is the args source of the tests that need storage integrity
// enabled but not its table state: every statement gets the same contract-V2
// block naming db1.t, and no second pass. The source that builds the block
// from a table snapshot is tested in the package that owns it.
type enabledArgs struct{}

func (enabledArgs) Begin(context.Context, string) (StorageIntegrityArgsPass, error) {
	return enabledArgs{}, nil
}

func (enabledArgs) LocalizeRoutes(map[string]string) {}

func (enabledArgs) First(ReadMode) (*pb.StorageIntegrityArgs, error) {
	return &pb.StorageIntegrityArgs{
		Tables:              map[string]*pb.StorageIntegrityArgs_Table{"db1.t": {SafeTable: "hg_safe.db1__t", UnsafeTable: "hg_unsafe.db1__t"}},
		ReadMode:            pb.StorageIntegrityArgs_READ_MODE_SAFE,
		ReservedRowIdColumn: DefaultReservedRowIDColumn,
		ContractVersion:     StorageIntegrityContractV2,
		ReservedDatabases:   reservedns.Databases(),
	}, nil
}

func (enabledArgs) Second(ReadMode, []string) (*pb.StorageIntegrityArgs, error) { return nil, nil }

// siOpts is the read surface of a server with storage integrity enabled.
func siOpts() StorageIntegrityOptions {
	return StorageIntegrityOptions{Enabled: true, Args: enabledArgs{}, DefaultReadMode: ReadModeSafe}
}

func newSIFactory(be Backend, insertLane bool) *SentioNetworkFactory {
	f := newFakeFactory(be)
	f.options.StorageIntegrity = siOpts()
	f.options.StorageIntegrity.InsertLaneEnabled = insertLane
	return f
}

func TestSentioRewriter_StorageIntegrityRejectIsFailClosed(t *testing.T) {
	for _, code := range []pb.RewriteCode{pb.RewriteCode_UnsupportedStatement, pb.RewriteCode_RewriteError} {
		be := &fakeBackend{resp: acknowledgedSIResponse(&pb.RewriteSQLResponse{
			Code: code, Message: "storage-integrity table db1.t is append-only: only INSERT and SELECT are accepted, and UPDATE, DELETE, ALTER, TRUNCATE and other statements on it are refused",
			OriginalAccessedTables: []*pb.AccessedTable{{OriginalDatabase: "db1", OriginalTable: "t", IsStorageIntegrity: true}},
		})}
		rw := newSIFactory(be, true).NewRewriter(&fakeSession{})
		_, err := rw.Rewrite(context.Background(), "DROP TABLE db1.t", "")
		var rej *RejectedError
		if !errors.As(err, &rej) || rej.Code != code || rej.Message != "storage-integrity table db1.t is append-only: only INSERT and SELECT are accepted, and UPDATE, DELETE, ALTER, TRUNCATE and other statements on it are refused" {
			t.Fatalf("code %v: err = %v, want RejectedError carrying the rewriter message", code, err)
		}
	}
	// With SI configured, even an Unsupported response naming an ordinary
	// table is refused: a non-Success answer cannot prove the statement is safe.
	be := &fakeBackend{resp: acknowledgedSIResponse(&pb.RewriteSQLResponse{Code: pb.RewriteCode_UnsupportedStatement, Message: "nope",
		OriginalAccessedTables: []*pb.AccessedTable{{OriginalDatabase: "other", OriginalTable: "u"}}})}
	_, err := newSIFactory(be, true).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "OPTIMIZE TABLE other.u", "")
	var rej *RejectedError
	if !errors.As(err, &rej) || rej.Code != pb.RewriteCode_UnsupportedStatement {
		t.Fatalf("configured-SI unsupported response = %v, want RejectedError", err)
	}
}

func TestSentioRewriter_FailsClosedOnAnyNonSuccessWhenSIConfigured(t *testing.T) {
	for _, tc := range []struct {
		name     string
		code     pb.RewriteCode
		accessed []*pb.AccessedTable
	}{
		{"unsupported with no accessed table", pb.RewriteCode_UnsupportedStatement, nil},
		{"rewrite error with no accessed table", pb.RewriteCode_RewriteError, nil},
		{"syntax error with no accessed table", pb.RewriteCode_SyntaxError, nil},
		{"invalid request with no accessed table", pb.RewriteCode_InvalidRewriteRequest, nil},
		{"unsupported naming an ordinary table", pb.RewriteCode_UnsupportedStatement,
			[]*pb.AccessedTable{{OriginalDatabase: "other", OriginalTable: "u"}}},
		{"unsupported naming an SI table", pb.RewriteCode_UnsupportedStatement,
			[]*pb.AccessedTable{{OriginalDatabase: "db1", OriginalTable: "t", IsStorageIntegrity: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			be := &fakeBackend{resp: acknowledgedSIResponse(&pb.RewriteSQLResponse{
				Code:                   tc.code,
				Message:                "storage-integrity physical database hg_safe is not directly addressable",
				SqlAfterRewrite:        "TRUNCATE DATABASE hg_safe",
				OriginalAccessedTables: tc.accessed,
			})}
			_, err := newSIFactory(be, true).NewRewriter(&fakeSession{}).
				Rewrite(context.Background(), "TRUNCATE DATABASE hg_safe", "")
			var rej *RejectedError
			if !errors.As(err, &rej) {
				t.Fatalf("err = %v, want *RejectedError", err)
			}
			if rej.Code != tc.code {
				t.Fatalf("rejected code = %v, want %v", rej.Code, tc.code)
			}
			if !strings.Contains(rej.Message, "hg_safe is not directly addressable") {
				t.Fatalf("rejected message = %q, want the engine message", rej.Message)
			}
		})
	}
}

// TestSentioRewriter_EmptySIRejectsUnsupported flips the former empty-SI
// pass-through pin (spec 2026-09-26 T8): OPTIMIZE TABLE of another tenant's
// table is no longer forwarded when storage integrity is disabled.
func TestSentioRewriter_EmptySIRejectsUnsupported(t *testing.T) {
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{
		Code: pb.RewriteCode_UnsupportedStatement, Message: "nope",
		OriginalAccessedTables: []*pb.AccessedTable{{OriginalDatabase: "other", OriginalTable: "u"}}}}
	_, err := newFakeFactory(be).NewRewriter(&fakeSession{}).
		Rewrite(context.Background(), "OPTIMIZE TABLE other.u", "")
	var rej *RejectedError
	if !errors.As(err, &rej) || rej.Code != pb.RewriteCode_UnsupportedStatement {
		t.Fatalf("err = %v, want RejectedError(UnsupportedStatement)", err)
	}
}

func TestSentioRewriter_OldSuccessfulBackendWithoutSIAcknowledgementFailsClosed(t *testing.T) {
	// Simulates an older protobuf server: it ignores StorageIntegrityArgs,
	// returns Success, and leaves the additive response field at zero.
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{Code: pb.RewriteCode_Success, SqlAfterRewrite: "SELECT 1"}}
	_, err := newSIFactory(be, true).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT 1", "")
	var rej *RejectedError
	if !errors.As(err, &rej) || !strings.Contains(rej.Message, "contract acknowledgement") {
		t.Fatalf("err = %v, want fail-closed missing-ack RejectedError", err)
	}
}

func TestSentioRewriter_BackendWithWrongSIAcknowledgementFailsClosed(t *testing.T) {
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{
		Code: pb.RewriteCode_Success, SqlAfterRewrite: "SELECT 1",
		StorageIntegrityContractVersion: pb.StorageIntegrityContractVersion(99),
	}}
	_, err := newSIFactory(be, true).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT 1", "")
	var rej *RejectedError
	if !errors.As(err, &rej) || !strings.Contains(rej.Message, "contract acknowledgement") {
		t.Fatalf("err = %v, want fail-closed wrong-ack RejectedError", err)
	}
}

func TestSentioRewriter_AcknowledgedBackendAllowsNonSITableQuery(t *testing.T) {
	be := &fakeBackend{resp: acknowledgedSIResponse(&pb.RewriteSQLResponse{
		Code: pb.RewriteCode_Success, SqlAfterRewrite: "SELECT 1",
		OriginalAccessedTables: []*pb.AccessedTable{{OriginalDatabase: "system", OriginalTable: "one"}},
	})}
	res, err := newSIFactory(be, true).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT 1", "")
	if err != nil || res.StorageIntegrityContractVersion != StorageIntegrityContractV2 {
		t.Fatalf("acknowledged non-SI query = %+v, %v", res, err)
	}
}

func TestSentioRewriter_ConfiguredSISurfaceUnavailableFailsClosed(t *testing.T) {
	for name, be := range map[string]*fakeBackend{
		"transport":     {err: &UnavailableError{Cause: errors.New("transport down")}},
		"after receipt": {err: errors.New("engine failed")},
		"nil response":  {},
	} {
		for _, insertLane := range []bool{false, true} {
			_, err := newSIFactory(be, insertLane).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "INSERT INTO db1.t FORMAT Native", "")
			var rej *RejectedError
			if !errors.As(err, &rej) || rej.Code != pb.RewriteCode_RewriteError || !strings.Contains(rej.Message, "classification unavailable") {
				t.Fatalf("%s insertLane=%v err=%v, want fail-closed RejectedError", name, insertLane, err)
			}
		}
	}
	// Without storage integrity the identical outage retains an ordinary
	// error only under fail_open_on_unavailable; the plugin then forwards.
	be := &fakeBackend{err: &UnavailableError{Cause: errors.New("transport down")}}
	openFactory := newFakeFactory(be)
	openFactory.options.FailOpenOnUnavailable = true
	_, err := openFactory.NewRewriter(&fakeSession{}).Rewrite(context.Background(), "SELECT 1", "")
	var rej *RejectedError
	if err == nil || errors.As(err, &rej) {
		t.Fatalf("empty-SI backend error under the switch = %v, want ordinary error", err)
	}

	siClosed := newSIFactory(&fakeBackend{}, false).NewRewriter(&fakeSession{})
	if err := siClosed.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = siClosed.Rewrite(context.Background(), "INSERT INTO db1.t FORMAT Native", "")
	if !errors.As(err, &rej) || !strings.Contains(rej.Message, "classification unavailable") {
		t.Fatalf("configured-SI closed rewriter = %v, want RejectedError", err)
	}
	openClosedFactory := newFakeFactory(&fakeBackend{})
	openClosedFactory.options.FailOpenOnUnavailable = true
	emptyClosed := openClosedFactory.NewRewriter(&fakeSession{})
	if err := emptyClosed.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = emptyClosed.Rewrite(context.Background(), "SELECT 1", "")
	if err == nil || errors.As(err, &rej) {
		t.Fatalf("empty-SI closed rewriter = %v, want ordinary error", err)
	}
}

func TestSentioRewriter_ConfiguredSIFailurePreservesBackendCause(t *testing.T) {
	backendErr := errors.New("backend unavailable")
	rw := newSIFactory(&fakeBackend{err: backendErr}, true).NewRewriter(&fakeSession{})
	_, err := rw.Rewrite(context.Background(), "SELECT 1", "")
	var rej *RejectedError
	if !errors.As(err, &rej) {
		t.Fatalf("err = %v, want fail-closed RejectedError", err)
	}
	if !errors.Is(err, backendErr) {
		t.Fatalf("SI rejection must preserve backend cause: %v", err)
	}
}

func TestSentioRewriter_InsertIntoSITableWithoutLaneIsRejected(t *testing.T) {
	be := &fakeBackend{resp: acknowledgedSIResponse(&pb.RewriteSQLResponse{
		Code: pb.RewriteCode_Success, SqlAfterRewrite: `INSERT INTO phys."db1.t" (a) VALUES (1)`, StatementType: pb.StatementType_STATEMENT_TYPE_INSERT,
		OriginalAccessedTables: []*pb.AccessedTable{{OriginalDatabase: "db1", OriginalTable: "t", LogicalDatabase: "db1", IsStorageIntegrity: true}},
	})}
	_, err := newSIFactory(be, false).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "INSERT INTO db1.t (a) VALUES (1)", "")
	var rej *RejectedError
	if !errors.As(err, &rej) || rej.Message != "storage-integrity table db1.t accepts INSERT only through the signed statement lane, which is not enabled on this server" {
		t.Fatalf("err = %v", err)
	}
	res, err := newSIFactory(be, true).NewRewriter(&fakeSession{}).Rewrite(context.Background(), "INSERT INTO db1.t (a) VALUES (1)", "")
	if err != nil || res.StatementType != sqlmeta.StatementTypeInsert {
		t.Fatalf("with the lane enabled the INSERT proceeds to the ingress: %v %v", res, err)
	}
}

func TestErrorInversionRequiresExecutionContext(t *testing.T) {
	ctx := context.Background()
	be := &fakeBackend{resp: &pb.RewriteSQLResponse{Code: pb.RewriteCode_Success, SqlAfterRewrite: "SELECT 2"}}
	rw := newFakeFactory(be).NewRewriter(&fakeSession{}).(*sentioRewriter)
	if _, err := rw.Rewrite(ctx, "SELECT 1", "acct"); err != nil {
		t.Fatal(err)
	}
	be.errMsgResp = &pb.RewriteErrorMessageResponse{Code: pb.RewriteCode_Success, ErrorAfterRewrite: "unsafe"}
	if got, err := rw.RewriteErrorMessage(ctx, "upstream"); err == nil || got != "" {
		t.Fatal("legacy backend was trusted")
	}
	if be.lastErrReq.GetExecutedSql() != "SELECT 2" || be.lastErrReq.GetOptions()[0].GetTableNameArgs().GetDynamicArgs() != be.lastReq.GetOptions()[0].GetTableNameArgs().GetDynamicArgs() {
		t.Fatal("lost execution inputs")
	}
	be.errMsgResp.ExecutionContextApplied = true
	rw.last.args.RemoteUpstreams = map[string]*pb.RewriteTableDynamicArgs_RemoteUpstream{"peer": {User: "__route__|two.example:9002|__peer__|0x00000000000000000000000000000000000000aa", Password: "fixture-secret"}}
	be.lastErrReq = nil
	rw.last = errorExecutionContext(rw.last.original, "SELECT * FROM remote('', 'phys', 't', '__route__|two.example:9002|__peer__|0x00000000000000000000000000000000000000aa', 'fixture-secret')", rw.last.args)
	if got, err := rw.RewriteErrorMessage(ctx, "partial fixture-sec"); err == nil || got != "" {
		t.Fatal("credential-bearing execution was not withheld")
	}
	if be.lastErrReq != nil || rw.last != nil {
		t.Fatal("credential-bearing execution was retained or sent for inversion")
	}
	if _, err := rw.Rewrite(ctx, "SELECT 2", "acct"); err != nil || rw.last == nil {
		t.Fatal("expected a fresh execution context")
	}
	be.err = errors.New("refusal")
	if _, err := rw.Rewrite(ctx, "SELECT 3", "acct"); err == nil {
		t.Fatal("expected failure")
	}
	if rw.last != nil {
		t.Fatal("failed rewrite retained previous context")
	}
}

// The routes of an account are in the arguments of every statement it sends. A
// statement that uses none of them keeps its context, without the passwords;
// one that uses a route has none.
func TestErrorExecutionContext_OnlyStatementsThatUseARouteAreSensitive(t *testing.T) {
	const user = "__route__|two.example:9002|__peer__|0x00000000000000000000000000000000000000aa"
	args := func(user string) *pb.RewriteTableDynamicArgs {
		return &pb.RewriteTableDynamicArgs{
			DatabaseMap:                          map[string]string{"db1": "phys", "db2": "phys"},
			LogicalDatabaseToRemoteUpstreamIndex: map[string]string{"db2": "2"},
			RemoteUpstreams: map[string]*pb.RewriteTableDynamicArgs_RemoteUpstream{
				"2": {Addr: "callback.example:9001", User: user, Password: "fixture'secret"},
				"3": {Addr: "callback.example:9001", User: "__route__|three.example:9002|"},
			},
		}
	}
	for name, tc := range map[string]struct {
		user     string
		executed string
		keeps    bool
	}{
		"local table":                  {user, "SELECT a FROM phys.`db1.t`", true},
		"route without a password":     {user, "SELECT a FROM remote('callback.example:9001', phys, `db3.t`, '__route__|three.example:9002|', '')", false},
		"the mark in a literal":        {user, "SELECT a, '__route__' FROM phys.`db1.t`", false},
		"route":                        {user, "SELECT a FROM remote('callback.example:9001', phys, `db2.t`, '__route__|two.example:9002|__peer__|0x00000000000000000000000000000000000000aa', 'x')", false},
		"route, every part is quoted":  {"__route__|two'example:9002|__peer__|0x00000000000000000000000000000000000000aa", `SELECT a FROM remote('callback\'example', phys, t, '__route__|two\'example:9002|__peer__|0x00000000000000000000000000000000000000aa', 'fixture\'secret')`, false},
		"stored password, local table": {"__route__|two.example:9002|default", "SELECT a FROM phys.`db1.t`", false},
		"route whose user has no mark": {"__peer__|0x00000000000000000000000000000000000000aa", "SELECT a FROM phys.`db1.t`", false},
	} {
		t.Run(name, func(t *testing.T) {
			in := args(tc.user)
			last := errorExecutionContext("SELECT 1", tc.executed, in)
			if !proto.Equal(in, args(tc.user)) {
				t.Fatalf("the arguments of the rewrite were changed: %v", in)
			}
			if !tc.keeps {
				if last != nil {
					t.Fatalf("context = %+v, want none", last)
				}
				return
			}
			want := args(tc.user)
			want.RemoteUpstreams["2"].Password = ""
			if last == nil || last.original != "SELECT 1" || last.executed != tc.executed || !proto.Equal(last.args, want) {
				t.Fatalf("context = %+v, want the statement and the arguments without the password", last)
			}
		})
	}
}

// Whether an error is withheld must not depend on a secret that the client
// wrote into a literal: the client would see when its guess is right.
func TestErrorExecutionContext_DoesNotConfirmAGuess(t *testing.T) {
	remote := &pb.RewriteTableDynamicArgs_RemoteUpstream{Addr: "callback.example:9001", User: "__route__|two.example:9002|__peer__|0x00000000000000000000000000000000000000aa", Password: "fixture-secret"}
	args := &pb.RewriteTableDynamicArgs{RemoteUpstreams: map[string]*pb.RewriteTableDynamicArgs_RemoteUpstream{"2": remote}}
	for _, guess := range []string{"wrong", remote.Password, remote.Addr, "two.example:9002", "__peer__|0x00000000000000000000000000000000000000aa"} {
		executed := "SELECT missing, '" + guess + "' FROM phys.`db1.t`"
		if last := errorExecutionContext("SELECT 1", executed, args); last == nil {
			t.Errorf("the error of %q is withheld", executed)
		}
	}
}

func TestNewSnapshotQueryBackend_NativeRequiresExplicitPaths(t *testing.T) {
	const want = "snapshot query native analyzer requires explicit native_library_path and snapshot_query_profile_path"
	// The ordinary native loader falls back to this variable; the snapshot-query
	// one must not.
	t.Setenv("POLYGLOT_SQL_FFI_PATH", "/nonexistent/from-env")
	for name, opts := range map[string]Options{
		"neither path":    {Engine: EngineNative},
		"no library path": {Engine: EngineNative, SnapshotQueryProfilePath: "/nonexistent/profile.json"},
		"no profile path": {Engine: EngineNative, NativeLibraryPath: "/nonexistent/lib"},
		"blank paths":     {Engine: EngineNative, NativeLibraryPath: " ", SnapshotQueryProfilePath: "\t"},
	} {
		t.Run(name, func(t *testing.T) {
			be, err := NewSnapshotQueryBackend(opts)
			if err == nil || err.Error() != want {
				t.Fatalf("err = %v, want %q", err, want)
			}
			if be != nil {
				t.Fatalf("backend = %T, want nil on a refusal", be)
			}
		})
	}
	// With both paths given, a construction failure is wrapped and returns a
	// nil interface, not a backend holding a nil pointer.
	t.Run("missing profile file", func(t *testing.T) {
		be, err := NewSnapshotQueryBackend(Options{Engine: EngineNative, NativeLibraryPath: "/nonexistent/lib", SnapshotQueryProfilePath: "/nonexistent/profile.json"})
		if !errors.Is(err, os.ErrNotExist) || !strings.HasPrefix(err.Error(), "create snapshot query analyzer: ") {
			t.Fatalf("err = %v, want a wrapped missing-file error", err)
		}
		if be != nil {
			t.Fatalf("backend = %T, want nil on a refusal", be)
		}
	})
}

func TestNewSnapshotQueryBackend_UnknownEngine(t *testing.T) {
	// EngineAuto is an engine of the ordinary factory only.
	for _, engine := range []string{"carrier-pigeon", EngineAuto} {
		t.Run(engine, func(t *testing.T) {
			want := `unknown rewriter engine "` + engine + `" (want "grpc" or "native")`
			be, err := NewSnapshotQueryBackend(Options{Engine: engine, ServiceAddr: "127.0.0.1:1"})
			if err == nil || err.Error() != want {
				t.Fatalf("err = %v, want %q", err, want)
			}
			if be != nil {
				t.Fatalf("backend = %T, want nil on a refusal", be)
			}
		})
	}
}
