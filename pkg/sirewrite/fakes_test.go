package sirewrite

import (
	"context"
	"errors"

	pb "github.com/housegate/rewriter-proto/gen/pb"

	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/rewriter"
)

// fakeBackend scripts the rewrite transport, so the tests run without a gRPC
// server or the FFI library. It answers every Rewrite with resp and err and
// keeps the last request.
type fakeBackend struct {
	resp    *pb.RewriteSQLResponse
	err     error
	lastReq *pb.RewriteSQLRequest
}

func (f *fakeBackend) Rewrite(_ context.Context, req *pb.RewriteSQLRequest) (*pb.RewriteSQLResponse, error) {
	f.lastReq = req
	return f.resp, f.err
}

func (*fakeBackend) RewriteErrorMessage(context.Context, *pb.RewriteErrorMessageRequest) (*pb.RewriteErrorMessageResponse, error) {
	return nil, errors.New("not scripted")
}

func (*fakeBackend) MaterializeSQL(context.Context, *pb.MaterializeSQLRequest) (*pb.MaterializeSQLResponse, error) {
	return nil, errors.New("not scripted")
}

func (*fakeBackend) AnalyzeSnapshotQuery(context.Context, *pb.AnalyzeSnapshotQueryRequest) (*pb.AnalyzeSnapshotQueryResponse, error) {
	return nil, errors.New("not scripted")
}

func (*fakeBackend) PrepareSnapshotQuery(context.Context, *pb.PrepareSnapshotQueryRequest) (*pb.PrepareSnapshotQueryResponse, error) {
	return nil, errors.New("not scripted")
}

func (*fakeBackend) Close() error { return nil }

var _ rewriter.Backend = (*fakeBackend)(nil)

// fakeSession is the session a rewriter reads its database context from.
type fakeSession struct {
	account, logical, physical string
	setLogical                 []string
}

func (s *fakeSession) Account() string              { return s.account }
func (s *fakeSession) LogicalDatabaseName() string  { return s.logical }
func (s *fakeSession) PhysicalDatabaseName() string { return s.physical }
func (s *fakeSession) SetLogicalDatabase(n string)  { s.setLogical = append(s.setLogical, n) }

// newFakeFactory is a rewriter factory over be for a host that knows the
// logical database db1 and maps it to the physical database phys.
func newFakeFactory(be rewriter.Backend, si rewriter.StorageIntegrityOptions) *rewriter.SentioNetworkFactory {
	st := network.NewInMemoryNetworkState()
	st.DatabaseInfos["db1"] = network.DatabaseInfo{DatabaseId: "db1"}
	return rewriter.NewSentioNetworkFactoryWithBackend(rewriter.Options{PhysicalDatabase: "phys", StorageIntegrity: si}, st, be)
}

// newSIFactory is newFakeFactory with storage integrity enabled over the one
// Active table db1.t.
func newSIFactory(be rewriter.Backend, rs ReadState, insertLane bool) *rewriter.SentioNetworkFactory {
	args := siOpts(rs)
	return newFakeFactory(be, rewriter.StorageIntegrityOptions{
		Enabled:           true,
		Args:              NewArgsSource(args),
		DefaultReadMode:   rewriter.ReadModeSafe,
		InsertLaneEnabled: insertLane,
	})
}

// acknowledgedSIResponse adds the contract-V2 echo a storage-integrity request
// requires.
func acknowledgedSIResponse(resp *pb.RewriteSQLResponse) *pb.RewriteSQLResponse {
	resp.StorageIntegrityContractVersion = rewriter.StorageIntegrityContractV2
	return resp
}
