package rewriter

import (
	"context"
	"errors"
	"fmt"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/housegate/housegate/pkg/log"

	"github.com/housegate/housegate/pkg/cluster"
	"github.com/housegate/housegate/pkg/credentials"
	"github.com/housegate/housegate/pkg/peer"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/route"
	"github.com/housegate/housegate/pkg/sqlmeta"
	pb "github.com/housegate/rewriter-proto/gen/pb"
	"google.golang.org/protobuf/proto"
)

// statementTypeFromProto narrows the protobuf enum to the
// sqlmeta-owned type. Unrecognised values pass through as-is so
// future proto additions don't get silently dropped to UNSPECIFIED.
func statementTypeFromProto(t pb.StatementType) sqlmeta.StatementType {
	return sqlmeta.StatementType(t)
}

// existenceClauseFromProto narrows the protobuf enum to the
// sqlmeta-owned type. Unrecognised values pass through as-is so
// future proto additions don't get silently dropped to UNSPECIFIED.
func existenceClauseFromProto(c pb.ExistenceClause) sqlmeta.ExistenceClause {
	return sqlmeta.ExistenceClause(c)
}

// accessedTablesFromProto converts the proto AccessedTable list into
// the sqlmeta-owned struct form. Returns nil for empty input so
// downstream "did the rewriter populate this?" checks via len() / nil
// continue to work.
func accessedTablesFromProto(in []*pb.AccessedTable) []sqlmeta.AccessedTable {
	if len(in) == 0 {
		return nil
	}
	out := make([]sqlmeta.AccessedTable, len(in))
	for i, t := range in {
		out[i] = sqlmeta.AccessedTable{
			OriginalDatabase:   t.GetOriginalDatabase(),
			OriginalTable:      t.GetOriginalTable(),
			LogicalDatabase:    t.GetLogicalDatabase(),
			PhysicalDatabase:   t.GetPhysicalDatabase(),
			IsRemote:           t.GetIsRemote(),
			IsStorageIntegrity: t.GetIsStorageIntegrity(),
		}
	}
	return out
}

// privilegesDeltasFromProto converts the proto PrivilegeDelta list into
// the sqlmeta-owned struct form. Returns nil for empty input so the
// "did the rewriter populate this?" check via len()/nil keeps working.
func privilegesDeltasFromProto(in []*pb.PrivilegeDelta) []sqlmeta.PrivilegeDelta {
	if len(in) == 0 {
		return nil
	}
	out := make([]sqlmeta.PrivilegeDelta, len(in))
	for i, d := range in {
		var grantees []sqlmeta.PrivilegeGrantee
		if g := d.GetGrantees(); len(g) > 0 {
			grantees = make([]sqlmeta.PrivilegeGrantee, len(g))
			for j, gg := range g {
				grantees[j] = sqlmeta.PrivilegeGrantee{
					Name:          gg.GetName(),
					IsCurrentUser: gg.GetIsCurrentUser(),
				}
			}
		}
		privs := d.GetPrivileges()
		out[i] = sqlmeta.PrivilegeDelta{
			Action:           sqlmeta.PrivilegeAction(d.GetAction()),
			Scope:            sqlmeta.PrivilegeScope(d.GetScope()),
			OriginalDatabase: d.GetOriginalDatabase(),
			LogicalDatabase:  d.GetLogicalDatabase(),
			PhysicalDatabase: d.GetPhysicalDatabase(),
			OriginalTable:    d.GetOriginalTable(),
			PhysicalTable:    d.GetPhysicalTable(),
			Privileges:       privs,
			Category:         sqlmeta.CategorizePrivileges(privs),
			Grantees:         grantees,
		}
		out[i].GrantOption = d.GetGrantOption()
	}
	return out
}

// SentioNetworkFactory is the production Factory implementation. It
// owns the shared rewrite backend (gRPC client to the sql-rewriter
// service or the in-process rewriter-go engine, per Options.Engine) and
// the long-lived references the per-connection Rewriters need
// (NetworkState, callback addr, and optional cluster manager /
// credential provider).
//
// Construction builds the configured backend synchronously — dialing
// the gRPC service or loading the native FFI library — and fails fast
// either way rather than retrying forever; buildServer then refuses
// startup unless rewriter.fail_open_on_unavailable allows running without
// the rewriter.
type SentioNetworkFactory struct {
	options  Options
	registry registry.Registry
	backend  Backend // transport: grpc service or in-process rewriter-go
	// engine is the backend actually serving (EngineGRPC or EngineNative);
	// under EngineAuto it records the startup choice, fixed for the
	// factory's lifetime.
	engine        string
	engineVersion string
	callbackAddr  string                         // resolved address for remote() callback
	clusterMgr    cluster.Cluster                // optional, for multi-replica isLocal detection
	credProvider  credentials.CredentialProvider // optional, for remote() credential replacement
	getIndexerId  func() uint64                  // optional, identifies "this proxy" for remote-upstream routing
	peerSigner    PeerSigner                     // optional, mints peer-relay JWS for remote() calls
	peerTokenTTL  time.Duration                  // peer JWS validity window; 0 → 5m default
}

// peerLoginTokenTTL is the default validity window of the peer-relay
// JWS the rewriter mints for outbound remote() user/password fields.
//
// Has to cover more than just "rewrite → first dial". ClickHouse keeps
// the rewritten SQL (with the JWS embedded as remote() user/password
// args) inside its Cluster object and re-uses it whenever it needs to
// re-dial — connection-pool eviction, server restart on the upstream
// proxy, query plan referenced from an MV refresh, etc. A 5-minute
// window gets routinely outrun in practice; 1 hour is the sweet spot
// where most stale-conn re-handshakes still succeed and exposure if a
// query log leaks is bounded.
//
// Operators can override via Options.PeerTokenTTL when 1h is too
// generous (high-leak risk) or not enough (very long pipeline waits).
const peerLoginTokenTTL = 1 * time.Minute

// NewSentioNetworkFactory constructs the configured rewrite backend
// (gRPC dial or native FFI load, per Options.Engine) and returns a
// Factory that produces per-connection Rewriters.
func NewSentioNetworkFactory(opts Options, reg registry.Registry) (*SentioNetworkFactory, error) {
	callbackAddr := resolveCallbackAddr(opts.CallbackAddr, opts.Upstream, opts.Listen)
	log.Infow("resolved remote() callback address", "addr", callbackAddr)

	sel, err := newBackend(opts)
	if err != nil {
		return nil, err
	}

	return &SentioNetworkFactory{
		options:       opts,
		registry:      reg,
		backend:       sel.backend,
		engine:        sel.engine,
		engineVersion: sel.version,
		callbackAddr:  callbackAddr,
	}, nil
}

// NewSentioNetworkFactoryWithBackend is NewSentioNetworkFactory over a
// transport the caller built: it selects, dials and loads nothing, and resolves
// the remote() callback address from opts as NewSentioNetworkFactory does. The
// factory owns be from here on (Close closes it). It records no serving
// engine, so Engine reports opts.Engine (gRPC when empty) and EngineVersion
// reports EngineVersionUnknown.
func NewSentioNetworkFactoryWithBackend(opts Options, reg registry.Registry, be Backend) *SentioNetworkFactory {
	return &SentioNetworkFactory{
		options:      opts,
		registry:     reg,
		backend:      be,
		callbackAddr: resolveCallbackAddr(opts.CallbackAddr, opts.Upstream, opts.Listen),
	}
}

// SetClusterManager wires a cluster manager so isLocal detection can
// account for multi-replica shards. Optional. The argument may be a
// *cluster.Manager (the production case) or any other cluster.Cluster
// implementation.
func (f *SentioNetworkFactory) SetClusterManager(m cluster.Cluster) { f.clusterMgr = m }

// SetCredentialProvider wires a credential provider so remote() calls
// substitute real ClickHouse credentials instead of the
// client-supplied ones. Optional.
func (f *SentioNetworkFactory) SetCredentialProvider(cp credentials.CredentialProvider) {
	f.credProvider = cp
}

// SetPeerTokenTTL overrides the default peer-relay JWS validity window
// (peerLoginTokenTTL = 1h). Operators tune this when the default trade-off
// — long enough to outlive ClickHouse connection-pool churn, short enough
// to bound replay if a query log leaks — does not match their threat
// model. Values <= 0 are treated as "use the default". Optional.
func (f *SentioNetworkFactory) SetPeerTokenTTL(d time.Duration) {
	f.peerTokenTTL = d
}

// SetPeerSigner wires a peer-relay JWS signer so the rewriter can
// authenticate this proxy to other housegates when emitting remote()
// clauses. With a signer set, every remote() target is given:
//
//	user     = "__peer__|<signer.Address()>"  (wrapped in route envelope
//	            when going through the local callback)
//	password = peer-relay JWS bound to the receiving proxy's indexer id
//
// The receiving proxy's credential plugin verifies the JWS and marks
// the session SessionState.IsPeerTrusted, which causes its auth and
// rewrite plugins to bypass themselves so the inner SQL emitted by
// this rewriter is not re-validated or re-rewritten.
//
// Optional. With no signer, the rewriter falls back to the legacy
// credProvider lookup (static ClickHouse user/password), which works
// only when the receiving end has not enabled peer auth.
func (f *SentioNetworkFactory) SetPeerSigner(s PeerSigner) {
	f.peerSigner = s
}

// SetGetIndexerId wires the getter that resolves this proxy's own
// indexer id. Used when populating
// RewriteTableDynamicArgs.remote_upstreams: a logical database whose
// DatabaseInfo.IndexerId differs from the value returned here is
// routed through `remote(...)` instead of the local physical DB.
//
// Optional. With no getter (or a getter returning 0), every logical
// is treated as local — the rewriter never emits a remote upstream
// for the dynamic-args path.
func (f *SentioNetworkFactory) SetGetIndexerId(getter func() uint64) {
	f.getIndexerId = getter
}

// NewRewriter implements Factory. The returned Rewriter holds a
// reference to sess and will read account / database state from it on
// every Rewrite call.
func (f *SentioNetworkFactory) NewRewriter(sess Session) Rewriter {
	return &sentioRewriter{factory: f, sess: sess}
}

// StorageIntegrityContractVersion implements StorageIntegrityCapableFactory.
// The marker is truthful because sentioRewriter requires the exact backend
// acknowledgement whenever storage integrity is enabled.
func (*SentioNetworkFactory) StorageIntegrityContractVersion() pb.StorageIntegrityContractVersion {
	return StorageIntegrityContractV2
}

// Close tears down the shared rewrite backend. Per-connection
// Rewriters share that backend, so Close on the factory ends rewriting
// for all of them. Safe to call multiple times.
// In-flight calls racing Close surface as Rewrite failures: a transport
// error follows rewriter.fail_open_on_unavailable, while under native they
// appear as Code=SyntaxError answers (see rewriter-go's Service.Close), which
// are rejections and always fail closed.
func (f *SentioNetworkFactory) Close() error {
	if f.backend == nil {
		return nil
	}
	return f.backend.Close()
}

// The last successful execution is immutable and scoped to this connection.
// Never reconstruct its routing or mint new credentials on the error path.
type executionContext struct {
	original, executed string
	args               *pb.RewriteTableDynamicArgs
}

// errorExecutionContext keeps what RewriteErrorMessage needs to map an error
// of executed back, and never a credential of a route. It returns nil for a
// statement whose error must be withheld without asking the backend.
//
// That is one that uses a route: executed holds route.Prefix, with which the
// user of every route starts (buildRemoteUpstreams) and which no quoting
// changes. Its error can quote the credential, whole or in part. args says
// nothing about this, since it holds the routes of every database the account
// can see. The check must not involve the credential: executed also holds the
// client's own literals, and whether an error is withheld would tell the client
// that a guess was right.
//
// It is also any statement of an account that has a route with a stored
// password, not the token that a peer route gets for one rewrite. The password
// may be in the definition of an older view, from where an error on a local
// table could quote it.
//
// Any other statement keeps args without the passwords. The addresses stay, so
// that the backend withholds a text that names one. The backend rewrites the
// original again and compares the result with executed: for a route that went
// unnoticed here the two differ and the client still gets no text.
func errorExecutionContext(original, executed string, args *pb.RewriteTableDynamicArgs) *executionContext {
	if strings.Contains(executed, route.Prefix) {
		return nil
	}
	secret := false
	for _, remote := range args.GetRemoteUpstreams() {
		if remote.GetPassword() == "" {
			continue
		}
		_, user, _ := route.ParseRouteFromUser(remote.GetUser())
		if _, _, isPeer := peer.ParseUser(user); !isPeer {
			return nil
		}
		secret = true
	}
	if secret {
		args = proto.Clone(args).(*pb.RewriteTableDynamicArgs)
		for _, remote := range args.GetRemoteUpstreams() {
			remote.Password = ""
		}
	}
	return &executionContext{original: original, executed: executed, args: args}
}

type sentioRewriter struct {
	factory *SentioNetworkFactory
	sess    Session

	mu     sync.Mutex
	last   *executionContext
	closed atomic.Bool
}

func (r *sentioRewriter) Close() error {
	r.closed.Store(true)
	r.mu.Lock()
	r.last = nil
	r.mu.Unlock()
	return nil
}

// Rewrite is the unified entry point. Flow:
//
//  1. Build DynamicArgs from the auth-filtered network state.
//  2. Call the rewriter gRPC service with the dynamic-args arm; the
//     rewriter applies whichever rule matches the parsed statement type.
//  3. Retain the final successful execution for error inversion.
//
// Error handling (spec 2026-09-26 T8): every non-Success engine answer,
// UnsupportedStatement included, and every failure after the request reached
// the engine returns *RejectedError and MUST reach the client as an
// Exception, with or without storage integrity. A failure before the request
// reached the engine is a *RejectedError too, unless
// Options.FailOpenOnUnavailable is set and storage integrity is disabled; only
// then is it an *UnavailableError the plugin may log and forward past.
func (r *sentioRewriter) Rewrite(ctx context.Context, sql, effectiveAccount string) (RewriteResult, error) {
	r.mu.Lock()
	r.last = nil
	r.mu.Unlock()
	if r.closed.Load() {
		return RewriteResult{}, r.rewriteFailure(&UnavailableError{Cause: errors.New("rewriter closed")})
	}
	// Re-review R1: the gRPC contract carries the statement in a proto3
	// string, which cannot hold invalid UTF-8, and a statement the engines
	// cannot even receive must not reach ClickHouse unexamined. Refused here,
	// above the backend seam, for every engine.
	if !utf8.ValidString(sql) {
		return RewriteResult{}, &RejectedError{Code: pb.RewriteCode_InvalidRewriteRequest, Message: invalidUTF8Message}
	}

	si := r.factory.options.StorageIntegrity
	// The storage_integrity block is built outside this package
	// (StorageIntegrityArgsSource). Without a source no block is sent and the
	// routing stays as built, which is a server without storage integrity.
	// Begin runs first: a source that takes a snapshot of its state takes it
	// before the database map and the routing are read, so a statement whose
	// context pins no snapshot sees the state as it was when Rewrite began.
	var pass StorageIntegrityArgsPass
	if si.Args != nil {
		var err error
		if pass, err = si.Args.Begin(ctx, sql); err != nil {
			return RewriteResult{}, err
		}
	}
	dbMap, knownPhys, err := r.factory.buildDatabaseMap(effectiveAccount)
	if err != nil {
		return RewriteResult{}, r.engineFailure(fmt.Errorf("build database map: %w", err))
	}
	logicalToRemote, remoteUpstreams := r.factory.buildRemoteUpstreams(dbMap)
	if pass != nil {
		// The pass may drop entries of logicalToRemote, so it runs before
		// the first request is built.
		pass.LocalizeRoutes(logicalToRemote)
	}
	mode := si.DefaultReadMode
	if m, ok := ReadModeFromContext(ctx); ok {
		mode = m
	}
	var siArgs *pb.StorageIntegrityArgs
	if pass != nil {
		if siArgs, err = pass.First(mode); err != nil {
			return RewriteResult{}, err
		}
	}
	// An enabled server sends the block on every request (spec 2026-09-24
	// H6). One without a source, or whose source built none, is a wiring
	// defect and fails closed here, before the engine sees the statement.
	if si.Enabled && siArgs == nil {
		return RewriteResult{}, r.engineFailure(errors.New("storage integrity is enabled but no storage_integrity block was built for the request"))
	}
	dynArgs := buildDynamicArgs(dbMap, knownPhys, protectedDatabases(r.factory.options.PhysicalDatabase), r.sess.LogicalDatabaseName(), r.sess.PhysicalDatabaseName(), r.factory.options.Delim, logicalToRemote, remoteUpstreams, siArgs)

	// Every statement reaches the engine, even with no mappings and no
	// session context (review L2): skipping it would forward the original
	// SQL unexamined, which is the pass-through spec 2026-09-26 T8 removed.

	resp, err := r.rewriteOnce(ctx, sql, dynArgs)
	if err != nil {
		return RewriteResult{}, err
	}
	// unsafe_latest needs the promoted-not-yet-cleaned parts of the Active
	// tables this query reads, and only the rewriter knows which those are.
	// The first pass classifies with no exclusions; the args source is then
	// given the SI-flagged accessed ids and either refuses them, keeps the
	// first answer (nil), or returns the block of a second pass that rewrites
	// with the exclusions (spec 2026-09-24 §6.2). The first pass never reaches
	// ClickHouse, so a refusal here sends nothing. The accessed SI set must
	// not move between the two passes, since the second block was chosen from
	// the first; that check stays here.
	if si.Enabled && mode == ReadModeUnsafeLatest && resp.GetCode() == pb.RewriteCode_Success {
		accessed := storageIntegrityAccessedIDs(resp.GetOriginalAccessedTables())
		partsArgs, err := pass.Second(mode, accessed)
		if err != nil {
			return RewriteResult{}, err
		}
		if partsArgs != nil {
			dynArgs = buildDynamicArgs(dbMap, knownPhys, protectedDatabases(r.factory.options.PhysicalDatabase), r.sess.LogicalDatabaseName(), r.sess.PhysicalDatabaseName(), r.factory.options.Delim, logicalToRemote, remoteUpstreams, partsArgs)
			second, err := r.rewriteOnce(ctx, sql, dynArgs)
			if err != nil {
				return RewriteResult{}, err
			}
			if got := storageIntegrityAccessedIDs(second.GetOriginalAccessedTables()); !slices.Equal(got, accessed) {
				return RewriteResult{}, &RejectedError{Code: pb.RewriteCode_RewriteError,
					Message: fmt.Sprintf("storage-integrity unsafe_latest rewrite accessed %v after classifying %v", got, accessed)}
			}
			resp = second
		}
	}
	// Publish the acknowledged engine mode only. A setting supplied to a
	// server without SI is never evidence of a safe read.
	var effectiveMode ReadMode
	if si.Enabled {
		effectiveMode = mode
		if effectiveMode == "" {
			effectiveMode = ReadModeSafe
		}
		args := dynArgs.GetStorageIntegrity()
		if args.GetContractVersion() != StorageIntegrityContractV2 ||
			!(effectiveMode == ReadModeSafe && args.GetReadMode() == pb.StorageIntegrityArgs_READ_MODE_SAFE ||
				effectiveMode == ReadModeUnsafeLatest && args.GetReadMode() == pb.StorageIntegrityArgs_READ_MODE_UNSAFE_LATEST) {
			return RewriteResult{}, &RejectedError{Code: pb.RewriteCode_RewriteError, Message: "storage-integrity rewrite arguments disagree with the requested read mode"}
		}
	}
	var safeCopy *sqlmeta.SafeInsertSelect
	// Spec G fail-closed rule (plan D-2): a non-Success answer that involves
	// a storage-integrity table must reach the client as an Exception.
	if key, isSI := storageIntegrityAccess(resp.GetOriginalAccessedTables()); isSI {
		if resp.GetCode() != pb.RewriteCode_Success {
			return RewriteResult{}, &RejectedError{Code: resp.GetCode(), Message: resp.GetMessage()}
		}
		if policy, ok := pass.(SafeInsertSelectPolicy); ok && si.Enabled && effectiveMode == ReadModeSafe {
			if proof := proveSafeInsertSelect(sql, dynArgs, resp); proof != nil && policy.AllowSafeInsertSelect(*proof) {
				safeCopy = proof
			}
		}
		if resp.GetStatementType() == pb.StatementType_STATEMENT_TYPE_INSERT && !si.InsertLaneEnabled && safeCopy == nil {
			return RewriteResult{}, &RejectedError{Code: pb.RewriteCode_UnsupportedStatement,
				Message: storageIntegrityInsertLaneDisabledMessage(key)}
		}
	}
	// Spec 2026-09-26 T8 (and Spec I D3 before it, for the SI surface only):
	// every non-Success answer is a rejection, with or without storage
	// integrity, even when the engine recorded no accessed table or only an
	// ordinary table. There is no way to tell a harmless unmodelled statement
	// from DETACH TABLE of another tenant's physical table, and several engine
	// paths reject before target collection, so forwarding the original SQL
	// would hand unexamined text to ClickHouse. The SI-specific branch above
	// stays first because it also owns the INSERT-lane decision.
	if resp.GetCode() != pb.RewriteCode_Success {
		return RewriteResult{}, &RejectedError{Code: resp.GetCode(), Message: resp.GetMessage()}
	}
	// A Success answer must carry the statement to execute (review L3);
	// forwarding an empty body would still let its classification drive
	// downstream policy.
	if resp.GetSqlAfterRewrite() == "" {
		return RewriteResult{}, &RejectedError{Code: pb.RewriteCode_RewriteError,
			Message: "rewriter returned an empty statement"}
	}
	r.mu.Lock()
	if !r.closed.Load() {
		r.last = errorExecutionContext(sql, resp.GetSqlAfterRewrite(), dynArgs)
	}
	r.mu.Unlock()
	r.maybeUpdateLogicalDatabase(sql, resp)
	return RewriteResult{
		SQL:                             resp.GetSqlAfterRewrite(),
		EffectiveReadMode:               effectiveMode,
		SafeInsertSelect:                safeCopy,
		StatementType:                   statementTypeFromProto(resp.GetStatementType()),
		AccessedTables:                  accessedTablesFromProto(resp.GetOriginalAccessedTables()),
		TableRewrites:                   resp.GetTableRewrites(),
		DatabaseRewrites:                resp.GetDatabaseRewrites(),
		PrivilegesDeltas:                privilegesDeltasFromProto(resp.GetPrivilegesDeltas()),
		ExistenceClause:                 existenceClauseFromProto(resp.GetExistenceClause()),
		StorageIntegrityContractVersion: resp.GetStorageIntegrityContractVersion(),
	}, nil
}

// rewriteOnce performs one backend call and applies the transport and
// acknowledgement checks every pass must satisfy.
func (r *sentioRewriter) rewriteOnce(ctx context.Context, sql string, dynArgs *pb.RewriteTableDynamicArgs) (*pb.RewriteSQLResponse, error) {
	req := &pb.RewriteSQLRequest{
		Sql:     sql,
		Options: []*pb.RewriteOption{rewriteOption(dynArgs)},
	}
	resp, err := r.callWithTimeout(ctx, req)
	if err != nil {
		var unavailable *UnavailableError
		if errors.As(err, &unavailable) {
			return nil, r.rewriteFailure(unavailable)
		}
		return nil, r.engineFailure(fmt.Errorf("rewrite: %w", err))
	}
	if resp == nil {
		return nil, r.engineFailure(errors.New("rewrite: nil response"))
	}
	// Spec G D-8: additive protobuf fields are not proof that the backend
	// understood SI. An old server can ignore the request and still return
	// Success, so require an exact positive acknowledgement first.
	if r.factory.options.StorageIntegrity.Enabled &&
		resp.GetStorageIntegrityContractVersion() != StorageIntegrityContractV2 {
		return nil, &RejectedError{Code: pb.RewriteCode_RewriteError,
			Message: fmt.Sprintf("storage-integrity rewriter contract acknowledgement unavailable: got %s, want %s",
				resp.GetStorageIntegrityContractVersion(), StorageIntegrityContractV2)}
	}
	return resp, nil
}

// Client-facing messages for rewrite failures (review L4). The cause, which
// can name the rewriter address or engine internals, stays on
// RejectedError.Cause for the server log and never reaches the client.
const (
	invalidUTF8Message          = "statement is not valid UTF-8"
	rewriteUnavailableMessage   = "rewriter unavailable"
	rewriteEngineFailureMessage = "rewriter failed to process the statement"
	siClassificationMessage     = "storage-integrity rewrite classification unavailable"
)

// rewriteFailure handles a failure before the request reached the engine
// (spec 2026-09-26 T8, review M1): a connect failure, a closed rewriter, or a
// deadline that expired before the request was sent. It returns the
// *UnavailableError itself, which the plugin may forward past, only when
// fail_open_on_unavailable is set and storage integrity is disabled; every
// other case is a *RejectedError that reaches the client as an Exception.
func (r *sentioRewriter) rewriteFailure(err *UnavailableError) error {
	opts := r.factory.options
	if opts.StorageIntegrity.Enabled {
		return &RejectedError{Code: pb.RewriteCode_RewriteError, Message: siClassificationMessage, Cause: err}
	}
	if opts.FailOpenOnUnavailable {
		return err
	}
	return &RejectedError{Code: pb.RewriteCode_RewriteError, Message: rewriteUnavailableMessage, Cause: err}
}

// engineFailure handles every other failure: an error after the request was
// sent (an engine status error, a crash mid-call, a deadline that expired
// while the engine worked, a native handler error, a nil response), or a
// failure building the request. Any of these can depend on the statement, so
// it is always a rejection, whatever fail_open_on_unavailable says.
func (r *sentioRewriter) engineFailure(err error) error {
	if r.factory.options.StorageIntegrity.Enabled {
		return &RejectedError{Code: pb.RewriteCode_RewriteError, Message: siClassificationMessage, Cause: err}
	}
	return &RejectedError{Code: pb.RewriteCode_RewriteError, Message: rewriteEngineFailureMessage, Cause: err}
}

// maybeUpdateLogicalDatabase mirrors a `USE` observation back into
// the session when the rewriter classified the SQL as
// STATEMENT_TYPE_USE. Two cases:
//
//   - Mapped USE (target was in `database_map`): `database_rewrites`
//     has a single entry whose KEY is the logical name the user
//     typed. Use that.
//   - Known-physical USE (target was in `known_physical_databases`):
//     `database_rewrites` is empty (the SQL was forwarded
//     unchanged), but the session still moved to that database.
//     Recover the name from the input SQL via a tiny regex.
//
// SHOW TABLES also populates `database_rewrites` per the proto, but
// it does not change the session's current database — we ignore it
// here.
func (r *sentioRewriter) maybeUpdateLogicalDatabase(sql string, resp *pb.RewriteSQLResponse) {
	if resp.GetStatementType() != pb.StatementType_STATEMENT_TYPE_USE {
		return
	}
	if rewrites := resp.GetDatabaseRewrites(); len(rewrites) > 0 {
		for k := range rewrites {
			r.sess.SetLogicalDatabase(k)
			return
		}
	}
	if name := extractUseTarget(sql); name != "" {
		r.sess.SetLogicalDatabase(name)
	}
}

// useTargetRE is the cheap fallback when database_rewrites is empty
// (the user typed a known-physical name and the rewriter forwarded
// the SQL unchanged). Anchored to the start of the statement; weird
// formatting is treated as "no USE detected" rather than risking a
// false positive.
var useTargetRE = regexp.MustCompile(`(?is)^\s*USE\s+([a-zA-Z_][a-zA-Z0-9_]*)\b`)

func extractUseTarget(sql string) string {
	if m := useTargetRE.FindStringSubmatch(sql); m != nil {
		return m[1]
	}
	return ""
}

// RewriteErrorMessage never returns unverified text, even if a legacy
// backend ignores the new fields and returns Success.
func (r *sentioRewriter) RewriteErrorMessage(ctx context.Context, message string) (string, error) {
	if message == "" {
		return "", nil
	}
	r.mu.Lock()
	last := r.last
	r.mu.Unlock()
	if r.closed.Load() || last == nil || last.original == "" || last.executed == "" {
		return "", errors.New("missing rewrite execution context")
	}
	executed := last.executed
	req := &pb.RewriteErrorMessageRequest{
		Sql: last.original, ExecutedSql: &executed, ErrorMessage: message,
		Options: []*pb.RewriteOption{rewriteOption(last.args)},
	}
	timeout := r.factory.options.Timeout
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	ctxWithTimeout, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	resp, err := r.factory.backend.RewriteErrorMessage(ctxWithTimeout, req)
	if err != nil || resp.GetCode() != pb.RewriteCode_Success || !resp.GetExecutionContextApplied() ||
		resp.GetErrorAfterRewrite() == "" {
		return "", errors.New("error inversion was not verified")
	}
	return resp.ErrorAfterRewrite, nil
}

// callWithTimeout wraps the backend Rewrite call with the configured
// per-call timeout.
func (r *sentioRewriter) callWithTimeout(ctx context.Context, req *pb.RewriteSQLRequest) (*pb.RewriteSQLResponse, error) {
	timeout := r.factory.options.Timeout
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	ctxWithTimeout, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return r.factory.backend.Rewrite(ctxWithTimeout, req)
}

// resolveRemoteCredentials returns the (user, password) pair the
// rewriter should put into a remote() clause that targets the given
// peer indexer.
//
// When a peer-relay signer is wired, the proxy authenticates itself
// as a peer: user = peer.FormatUser(signer.Address()) and password =
// freshly-minted peer-relay JWS. The receiving proxy's credential
// plugin validates the JWS at OnHello and marks the session
// IsPeerTrusted; downstream auth/rewrite plugins bypass themselves
// for the rest of the connection.
//
// Without a peer signer (or when signing fails), falls back to the
// legacy credential-provider lookup (static ClickHouse credentials).
func (f *SentioNetworkFactory) resolveRemoteCredentials(peerIndexerId uint64) (user, password string) {
	if f.peerSigner != nil {
		ttl := f.peerTokenTTL
		if ttl <= 0 {
			ttl = peerLoginTokenTTL
		}
		u, p, err := peer.SignPeerHello(f.peerSigner, ttl, peerIndexerId, nil)
		if err == nil {
			return u, p
		}
		log.Warnw("peer-relay sign failed; falling back to credProvider",
			"indexer_id", peerIndexerId, "err", err)
	}
	if f.credProvider != nil {
		u, p, err := peer.SignPeerHello(nil, 0, peerIndexerId, f.credProvider)
		if err == nil {
			return u, p
		}
		log.Warnw("credential lookup failed",
			"indexer_id", peerIndexerId, "err", err)
	}
	return "", ""
}

// buildDatabaseMap returns the database_map (logical → physical) and
// the list of "known physical" databases.
//
// Three branches, governed by Options.AuthEnabled and the account:
//
//   - AuthEnabled=false AND account=="" → "auth-off + anonymous":
//     every known logical database is mapped. There is no scoping
//     signal and treating it as "see nothing" would break local-dev
//     and auth-disabled deployments.
//   - AuthEnabled=true AND account=="" → "auth-on + unauthenticated":
//     restrictive empty map. The connection has not established an
//     identity yet, so no logical database is accessible.
//   - account != "" → permission-filtered: a database is included
//     when the account has any of Read / Write / Admin / Owner on it.
//     Each bit is checked independently — there is no implicit
//     Owner-⇒-Admin promotion at this layer; that promotion is the
//     PermissionCommitGateObserver's job. RetrieveDatabasePermissions
//     does merge in the wildcard (address(0)) row before returning.
//
// The physical name is always Options.PhysicalDatabase — current
// housegate convention is one physical DB per deployment. An empty
// PhysicalDatabase short-circuits to (nil, nil); the rewriter then
// has no map to consult.
func (f *SentioNetworkFactory) buildDatabaseMap(account string) (map[string]string, []string, error) {
	if f.options.PhysicalDatabase == "" {
		return nil, nil, nil
	}

	if account == "" {
		if f.options.AuthEnabled {
			// Auth is on but identity has not been established yet
			// (or the connection is genuinely anonymous and that's
			// not allowed). No DBs accessible.
			return nil, []string{f.options.PhysicalDatabase}, nil
		}
		// Auth disabled deployment — every known DB is fair game.
		all := f.registry.All()
		dbMap := make(map[string]string, len(all))
		for db, info := range all {
			if info.PendingDelete {
				continue
			}
			dbMap[db] = f.options.PhysicalDatabase
		}
		return dbMap, []string{f.options.PhysicalDatabase}, nil
	}

	perms, _ := f.registry.PermissionsFor(account)
	// Bulk-fetch the full database snapshot once so we can filter out
	// pending-delete logicals without an O(N) round-trip per permission
	// entry against the statemirror.
	allDBs := f.registry.All()
	dbMap := make(map[string]string, len(perms))
	for db, auth := range perms {
		if auth&(registry.DbAuthRead|registry.DbAuthWrite|registry.DbAuthAdmin|registry.DbAuthOwner) == 0 {
			continue
		}
		if info, ok := allDBs[db]; ok && info.PendingDelete {
			continue
		}
		dbMap[db] = f.options.PhysicalDatabase
	}
	return dbMap, []string{f.options.PhysicalDatabase}, nil
}

// buildRemoteUpstreams partitions databaseMap into local and remote
// logicals based on each logical's DatabaseInfo.IndexerId vs. this
// proxy's own indexer id, and returns the routing pair the rewriter
// expects:
//
//   - logicalToIndex: logical → key (the indexer id stringified) for
//     RewriteTableDynamicArgs.logical_database_to_remote_upstream_index.
//   - remoteUpstreams: key → (addr, user, password) for
//     RewriteTableDynamicArgs.remote_upstreams.
//
// Returns (nil, nil) when there is no getIndexerId getter wired (every
// logical is treated as local) or when nothing in databaseMap is
// remote.
//
// Each remote upstream's Addr is the local callback address and User
// is route.FormatRouteUser(peerAddr, ...) so CH-A dials the local
// proxy and the local proxy's Stripper forwards to the real peer —
// matching the static-path convention so a single firewall rule
// (CH-A → local proxy) covers all cross-shard traffic. The inner
// user / password come from resolveRemoteCredentials, which produces
// either a peer-relay envelope (when peerSigner is wired) or static
// credProvider creds.
//
// Logicals whose IndexerInfo lookup misses are skipped with a warn —
// we'd rather emit a partial map than reject the whole rewrite.
func (f *SentioNetworkFactory) buildRemoteUpstreams(databaseMap map[string]string) (map[string]string, map[string]*pb.RewriteTableDynamicArgs_RemoteUpstream) {
	if len(databaseMap) == 0 || f.getIndexerId == nil {
		return nil, nil
	}
	selfId := f.getIndexerId()

	// Both lookups are Redis round-trips against the statemirror in
	// production. Bulk-fetch each map once and resolve every logical
	// against the cached snapshot — keeps the rewrite path at two
	// Redis hits regardless of how many logicals the account holds.
	allDBs := f.registry.All()
	if len(allDBs) == 0 {
		return nil, nil
	}
	var allIndexers map[uint64]registry.ProxyAddress // lazy: only fetch if a remote logical is found

	var (
		logicalToIndex  map[string]string
		remoteUpstreams map[string]*pb.RewriteTableDynamicArgs_RemoteUpstream
	)

	for logical := range databaseMap {
		info, ok := allDBs[logical]
		if !ok {
			continue
		}
		if info.IndexerId == selfId {
			continue
		}
		if allIndexers == nil {
			allIndexers = f.registry.AllIndexers()
		}
		peerAddr, ok := allIndexers[info.IndexerId]
		if !ok {
			log.Warnw("remote upstream skipped: indexer info missing",
				"logical", logical, "indexer_id", info.IndexerId)
			continue
		}
		if peerAddr.Url == "" || peerAddr.HousegatePort == 0 {
			log.Warnw("remote upstream skipped: indexer info incomplete",
				"logical", logical, "indexer_id", info.IndexerId,
				"url", peerAddr.Url, "port", peerAddr.HousegatePort)
			continue
		}

		key := strconv.FormatUint(info.IndexerId, 10)
		if logicalToIndex == nil {
			logicalToIndex = make(map[string]string)
			remoteUpstreams = make(map[string]*pb.RewriteTableDynamicArgs_RemoteUpstream)
		}
		logicalToIndex[logical] = key
		if _, exists := remoteUpstreams[key]; !exists {
			user, password := f.resolveRemoteCredentials(info.IndexerId)
			peerAddrStr := fmt.Sprintf("%s:%d", peerAddr.Url, peerAddr.HousegatePort)
			// Mirror the static-path convention: dial the local
			// callback address and smuggle the real peer target via
			// the route envelope. CH-A only ever needs reachability to
			// the local proxy; the local proxy's Stripper peels the
			// outer __route__|<peer>| layer in OnHello and forwards to
			// the peer. Without the wrap, dynamic-path remote() would
			// require CH-A to dial every peer directly — different
			// failure mode than the static path and a firewall pain.
			remoteUpstreams[key] = &pb.RewriteTableDynamicArgs_RemoteUpstream{
				Addr:     f.callbackAddr,
				User:     route.FormatRouteUser(peerAddrStr, user),
				Password: password,
			}
		}
	}
	return logicalToIndex, remoteUpstreams
}

// PhysicalDatabase returns the Options.PhysicalDatabase value. The
// rewrite plugin's OnHello hook reads this so deployments wire the
// physical database name in exactly one place (rewriter.Options) and
// every layer that needs it agrees.
func (f *SentioNetworkFactory) PhysicalDatabase() string {
	return f.options.PhysicalDatabase
}

// resolveCallbackAddr determines the address ClickHouse should use to
// connect back to this proxy when executing remote() calls.
func resolveCallbackAddr(callback, upstream, listen string) string {
	var listenHost, port string
	if strings.HasPrefix(listen, ":") {
		port = listen[1:]
	} else if h, p, err := net.SplitHostPort(listen); err == nil {
		listenHost = h
		port = p
	} else {
		port = listen
	}
	if callback != "" {
		callbackHost, callbackPort, err := net.SplitHostPort(callback)
		if err != nil {
			log.Warnfe(err, "invalid callback address, falling back to listen parsing", "callback", callback)
		} else if callbackPort != port {
			log.Warnw("callback port differs from listen port, using listen port for remote() callback",
				"callback_port", callbackPort, "listen_port", port)
			return net.JoinHostPort(callbackHost, port)
		}
		return callback
	}

	if listenHost != "" && listenHost != "0.0.0.0" && listenHost != "::" {
		return listenHost + ":" + port
	}
	if upstream == "" {
		return "localhost:" + port
	}

	conn, err := net.Dial("udp", upstream)
	if err != nil {
		log.Warnfe(err, "failed to detect local IP for upstream upstream=%v", upstream)
		return "localhost:" + port
	}
	localAddr, ok := conn.LocalAddr().(*net.UDPAddr)
	conn.Close()

	if !ok || localAddr.IP.IsUnspecified() {
		return "localhost:" + port
	}
	if localAddr.IP.IsLoopback() {
		probe, err := net.Dial("udp", "8.8.8.8:53")
		if err == nil {
			if probeAddr, ok := probe.LocalAddr().(*net.UDPAddr); ok && !probeAddr.IP.IsUnspecified() && !probeAddr.IP.IsLoopback() {
				probe.Close()
				return fmt.Sprintf("%s:%s", probeAddr.IP.String(), port)
			}
			probe.Close()
		}
		return "localhost:" + port
	}
	return fmt.Sprintf("%s:%s", localAddr.IP.String(), port)
}
