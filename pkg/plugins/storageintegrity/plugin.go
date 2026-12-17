// Package storageintegrity implements the server-side storage-integrity ingress
// admission gate. It owns signature/kind/target validation and exact
// payload-byte capture; unsafe writes and Arbiter/SNode calls belong to later
// stages.
package storageintegrity

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/replay"
	"github.com/housegate/housegate/pkg/replay/payloadexec"
	"github.com/housegate/housegate/pkg/schemaregistry"
	"github.com/housegate/housegate/pkg/siauth"
	"github.com/housegate/housegate/pkg/sinetwork"
	"github.com/housegate/housegate/pkg/sitable"
	"github.com/housegate/housegate/pkg/sitable/querysnapshot"
	"github.com/housegate/housegate/pkg/sqlident"
	"github.com/housegate/housegate/pkg/sqlmeta"
	sicore "github.com/housegate/housegate/pkg/storageintegrity"
)

const (
	DefaultMaxPayloadBytes uint64 = 64 << 20
	DefaultRequestTimeout         = 5 * time.Second
)

type Kind string

const (
	KindInsert Kind = "INSERT"
	KindUpdate Kind = "UPDATE"
	KindDelete Kind = "DELETE"
)

type Config struct {
	Enabled           bool
	AuthValidator     auth.Validator
	Purpose           string
	RequestTimeout    time.Duration
	MaxPayloadBytes   uint64
	AdmissionConsumer AdmissionConsumer

	// TableSchemas resolves the declared network-state schema for the target
	// table so the ingress can compute its own schema_hash expectation
	// (fail closed when unresolvable). NetworkID is the genesis network id
	// every statement token must carry.
	TableSchemas sinetwork.TableSchemas
	NetworkID    string

	// RequireTableSnapshot is set when storage integrity is enabled: every
	// query must then carry its table-state snapshot, and one that arrives
	// without it is refused rather than resolved through TableSchemas (spec
	// 2026-09-24 §9.1: the registry's schema wins over the latest declaration).
	RequireTableSnapshot bool

	// Writers, Operators, DeniedAddresses and AllowedAddresses authorize every
	// signed write (spec 2026-10-09 §6.2). Writers and Operators are required;
	// a plugin built without them refuses every storage-integrity write.
	Writers          registry.WriterAccess
	Operators        registry.OperatorChecker
	DeniedAddresses  []string
	AllowedAddresses []string

	// ClientLanesEnabled reports whether the network committed client lanes
	// (the arbiter's client_lanes parameter, delivered by the host's registry
	// follower). Nil means disabled. Before activation a laned statement id is
	// refused here instead of reaching the arbiter as MALFORMED.
	ClientLanesEnabled func() bool

	// AccountQuota is the per-account signed-write budget. Nil (mode off)
	// admits every authorized statement without tracking it.
	AccountQuota *AccountQuota
}

type AdmissionConsumer interface {
	ConsumeStorageIntegrityAdmission(ctx context.Context, admission Admission) error
}

type Plugin struct {
	enabled           bool
	authValidator     auth.Validator
	purpose           string
	requestTimeout    time.Duration
	maxPayload        uint64
	admissionConsumer AdmissionConsumer
	schemaLoader      *schemaregistry.NetworkStateLoader
	networkID         string
	requireSnapshot   bool
	authorizer        *writeAuthorizer
	// clientLanesEnabled is Config.ClientLanesEnabled; nil means disabled.
	clientLanesEnabled func() bool
	quota              *AccountQuota

	mu      sync.Mutex
	active  map[int64]*admissionState
	pending map[int64]*admissionState
}

type Admission struct {
	StatementID string
	Kind        Kind
	TableID     string
	SQL         string
	SQLHash     string
	Signer      string
	// Owner is the SQL_x_payer account the signer validly operates for, empty
	// when the signer writes for itself; Principal is Owner, else Signer. Both
	// are authorization and audit data only: the signed statement binds the
	// signer (spec 2026-10-09 D3).
	Owner     string
	Principal string
	UserJWS   string
	// AuthToken is the SQL_x_auth_token query JWS (audit only). UserJWS is
	// the SQL_x_statement_token envelope-v2 token that is sequenced.
	AuthToken       string
	EnvelopeVersion uint32
	NetworkID       string
	KeeperShardID   uint32
	SettingsHash    string
	SchemaHash      string
	RowIDProfileID  string
	Payload         CapturedPayload
	// TableSchema is the target's schema from the query's table-state
	// snapshot (spec 2026-09-24 §9.1). Nil when storage integrity is disabled
	// and the schema came from the declared network-state loader.
	TableSchema *payloadexec.TableSchema
}

type CapturedPayload struct {
	Bytes    []byte
	Length   uint64
	SHA256   string
	Encoding string
	Revision int
	Complete bool
}

type admissionState struct {
	admission       Admission
	payload         bytes.Buffer
	payloadEncoding string
	revision        int
	statementToken  string
	schemaHash      string
	tableSchema     *payloadexec.TableSchema
	complete        bool
	// payer and database are re-authorized before the admission reaches the
	// consumer (spec 2026-10-09 §6.2).
	payer    string
	database string
	// quotaReserved is the payload reservation the account quota took for
	// this statement (quotaHeld while it is outstanding). It is settled to the
	// captured length once input is complete and released if the statement
	// ends before that.
	quotaReserved uint64
	quotaHeld     bool
}

type purposeValidator interface {
	ValidateQueryPurpose(context.Context, auth.QueryMeta, string) (auth.ValidationResult, error)
}

func New(cfg Config) *Plugin {
	purpose := cfg.Purpose
	if purpose == "" {
		purpose = auth.QueryPurpose
	}
	maxPayload := cfg.MaxPayloadBytes
	if maxPayload == 0 {
		maxPayload = DefaultMaxPayloadBytes
	}
	requestTimeout := cfg.RequestTimeout
	if requestTimeout == 0 {
		requestTimeout = DefaultRequestTimeout
	}
	p := &Plugin{
		enabled:            cfg.Enabled,
		authValidator:      cfg.AuthValidator,
		purpose:            purpose,
		requestTimeout:     requestTimeout,
		maxPayload:         maxPayload,
		admissionConsumer:  cfg.AdmissionConsumer,
		networkID:          cfg.NetworkID,
		requireSnapshot:    cfg.RequireTableSnapshot,
		authorizer:         newWriteAuthorizer(cfg.DeniedAddresses, cfg.AllowedAddresses, cfg.Writers, cfg.Operators),
		clientLanesEnabled: cfg.ClientLanesEnabled,
		quota:              cfg.AccountQuota,
		active:             map[int64]*admissionState{},
		pending:            map[int64]*admissionState{},
	}
	if cfg.TableSchemas != nil {
		p.schemaLoader = schemaregistry.NewNetworkStateLoader(cfg.TableSchemas, cfg.NetworkID)
	}
	return p
}

func (p *Plugin) OnQuery(ctx context.Context, qctx *plugin.QueryContext) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p == nil || !p.enabled || qctx == nil || qctx.Query == nil || qctx.Session == nil {
		return nil
	}
	if !accessesStorageIntegrity(qctx.AccessedTables) {
		return nil
	}
	forwardSQL := qctx.Query.Body
	signedSQL := qctx.OriginalSQL
	if signedSQL == "" {
		signedSQL = forwardSQL
	}
	kind, storageWrite, err := classifyStorageIntegrityKind(qctx.StatementType, forwardSQL)
	if err != nil {
		return err
	}
	if !storageWrite {
		return nil
	}
	if kind != KindInsert {
		return fmt.Errorf("storage_integrity insert-only ingress rejects %s; mutation integrity protocol is not available", kind)
	}
	if kind == KindInsert && qctx.Query.Compression == proto.CompressionEnabled {
		return fmt.Errorf("storage_integrity rejects compressed payloads; retry INSERT with ClickHouse query compression disabled (clickhouse-client: --compression=0)")
	}
	if len(signedSQL) > sicore.MaxStatementSQLBytes {
		return errors.New("storage_integrity: signed SQL exceeds byte limit")
	}
	if err := rejectInlineUserSettings(signedSQL); err != nil {
		return err
	}
	if forwardSQL != signedSQL {
		if err := rejectInlineUserSettings(forwardSQL); err != nil {
			return fmt.Errorf("storage_integrity rewritten SQL: %w", err)
		}
	}
	// These rejections are independent and all fail closed, so their order
	// decides only which cause the caller is told about. It is chosen, not
	// incidental:
	//
	// Nondeterminism stays first because it is the only one of the three whose
	// coverage depends on running early. A function is written into an INSERT
	// through VALUES or SELECT, and none of those reaches this guard carrying a
	// payload: a 25.8 client truncates the SQL after VALUES and streams the
	// rows, a 26.3+ client sends the full statement text with no payload at
	// all, and an agent running storage_integrity.agent.inline_values evaluates
	// those inline rows and rewrites the statement to FORMAT Native before
	// signing it. Checking shape first would therefore make this guard
	// unreachable by construction and quietly retire its tests; it stays ahead
	// of the shape gate as the defence that holds if any of those facts change.
	//
	// Shape then goes ahead of the statement id. An unsupported INSERT form
	// never carries an id, because the agent's signer claims only forms it can
	// sign and leaves the rest on the ordinary path. Asking for the id first
	// answered every plain `INSERT ... VALUES` into an SI table with "requires
	// structured statement id <client_account>:<client_seq>:<client_nonce>",
	// which reads as a malformed id the caller never had, while the real and
	// fixable cause was computed a few lines later and discarded.
	//
	// On the snapshot path (storage integrity enabled, spec 2026-09-24) the
	// target's table state also goes between shape and the statement id, for
	// the same reason: an unsigned INSERT carries no id, and its real cause is
	// the table's status. The target is resolved first, then a missing
	// snapshot is refused (392, fail closed), then the status is decided: a
	// non-Active table is refused non-retryably (392; Gone as sitablestate's
	// unknown table, 60), and only an Active table with no statement token is
	// told its agent's view is stale (733, retryable). Checking Active first
	// keeps an unsigned INSERT into an Ordinary table the rewriter flagged SI
	// from being told to retry forever. A disabled deployment has no snapshot
	// and keeps its original order, the statement id before the target (plan
	// decision R8).
	if fn, ok := containsUnmaterializedNondeterminism(signedSQL); ok {
		return fmt.Errorf("storage_integrity rejects unmaterialized nondeterministic function %s", fn)
	}
	if forwardSQL != signedSQL {
		if fn, ok := containsUnmaterializedNondeterminism(forwardSQL); ok {
			return fmt.Errorf("storage_integrity rejects rewritten nondeterministic function %s", fn)
		}
	}
	payloadEncoding, err := requirePayloadLocalInsert(signedSQL)
	if err != nil {
		return err
	}
	var (
		target      resolvedTableTarget
		schemaHash  string
		tableSchema *payloadexec.TableSchema
	)
	tableSnap := querysnapshot.From(qctx)
	snapshotPath := tableSnap != nil || p.requireSnapshot
	if snapshotPath {
		target, err = resolveTargetTable(qctx, signedSQL)
		if err != nil {
			return err
		}
		// Spec 2026-09-24 §9.1: with storage integrity enabled the registry's
		// schema must win, so a query without its snapshot is refused rather
		// than resolved against the latest declaration. sitablestate refuses
		// such a query first; this is the ingress's own fail-closed backstop.
		if tableSnap == nil {
			return &chproto.ClientError{Code: chproto.CodeQueryIsProhibited,
				Message: "storage_integrity: table state is unavailable for this query"}
		}
		tableSchema, schemaHash, err = snapshotSchema(tableSnap, target)
		if err != nil {
			return err
		}
		// Spec 2026-09-24 §10.3: an agent whose view is stale passes an INSERT
		// into an Active table through unsigned. Name that cause, retryable,
		// before the statement-id check reports a malformed id the client
		// never had.
		if !hasStatementToken(qctx) {
			return &chproto.ClientError{Code: chproto.CodeTableIsBeingRestarted,
				Message: fmt.Sprintf("storage_integrity: table %s requires a signed INSERT; the client's table state is stale (retryable)", target.id)}
		}
	}
	stmtID, err := statementID(qctx)
	if err != nil {
		return err
	}
	if forwardSQL != signedSQL {
		forwardEncoding, err := requirePayloadLocalInsert(forwardSQL)
		if err != nil {
			return err
		}
		if forwardEncoding != payloadEncoding {
			return fmt.Errorf("storage_integrity rewritten INSERT payload encoding mismatch: signed %s forwarded %s", payloadEncoding, forwardEncoding)
		}
	}
	if !snapshotPath {
		target, err = resolveTargetTable(qctx, signedSQL)
		if err != nil {
			return err
		}
	}
	tableID := target.id
	userJWS, err := queryAuthToken(qctx)
	if err != nil {
		return err
	}
	signer, err := p.authenticate(ctx, qctx, signedSQL)
	if err != nil {
		return err
	}
	if err := requireStatementIDSigner(stmtID, signer); err != nil {
		return err
	}
	if err := p.requireClientLanes(stmtID); err != nil {
		return err
	}
	payer := querySettings(qctx)[auth.PayerSettingKey]
	authz, result, err := p.authorizer.authorize(signer, payer, target.database)
	countAuthz(result)
	if err != nil {
		_, logger := log.FromContext(ctx)
		logger.Warnw("storage_integrity write refused",
			"statement_id", stmtID, "signer", signer, "owner", normalizeOwner(payer),
			"principal", claimedPrincipal(signer, payer), "table_id", target.id,
			"result", result, "err", err)
		return err
	}
	if (!snapshotPath && p.schemaLoader == nil) || strings.TrimSpace(p.networkID) == "" {
		return errors.New("storage_integrity ingress requires a network-state TableSchemas source and network_id to verify envelope v2 statements")
	}
	statementToken, err := statementTokenFromSettings(querySettings(qctx))
	if err != nil {
		return err
	}
	// clickhouse-client 26.8+ sends --compression=0 as compression=false;
	// it restates the uncompressed packet, so it is dropped, not refused.
	qctx.Query.Settings = dropNoCompressionSetting(qctx.Query.Settings)
	if err := sicore.RejectUserSettings(settingKeys(qctx)); err != nil {
		return err
	}
	if !snapshotPath {
		schemaHash, err = p.resolveSchemaHash(ctx, target)
		if err != nil {
			return err
		}
	}
	state := &admissionState{
		admission: Admission{
			StatementID: stmtID,
			Kind:        kind,
			TableID:     tableID,
			SQL:         signedSQL,
			SQLHash:     replay.DigestString(signedSQL),
			Signer:      signer,
			Owner:       authz.owner,
			Principal:   authz.principal,
			UserJWS:     statementToken,
			AuthToken:   userJWS,
		},
		payloadEncoding: payloadEncoding,
		statementToken:  statementToken,
		schemaHash:      schemaHash,
		tableSchema:     tableSchema,
		payer:           payer,
		database:        target.database,
	}
	if qctx.Session.State() != nil {
		state.revision = qctx.Session.State().ClientRevision
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	id := qctx.Session.ID()
	if existing := p.active[id]; existing != nil {
		return fmt.Errorf("storage_integrity pending admission %s for session %d has not completed", existing.admission.StatementID, id)
	}
	if existing := p.pending[id]; existing != nil {
		return fmt.Errorf("storage_integrity pending admission %s for session %d has not been consumed", existing.admission.StatementID, id)
	}
	// The quota is the last refusal: a statement refused by any earlier check
	// spends nothing of its account's budget.
	held, err := p.admitQuota(ctx, stmtID, authz.principal)
	if err != nil {
		return err
	}
	state.quotaReserved, state.quotaHeld = p.maxPayload, held
	p.active[id] = state
	if p.admissionConsumer != nil {
		// A configured consumer means storage-integrity owns this INSERT's
		// write through the staged path. Relay may still forward the Query so
		// ClickHouse can return the Native sample block, but it must capture and
		// withhold non-empty client Data packets; forwarding those rows to
		// ordinary upstream would double-write beside the staged unsafe write.
		qctx.SuppressUpstreamExecution = true
	}
	return nil
}

// admitQuota applies the account quota to an authorized statement of
// principal. In enforce mode a statement over budget is refused with the
// retryable 201 before its payload is read; in dry_run it is only counted.
// The result reports whether the quota admitted (and so tracks) it.
func (p *Plugin) admitQuota(ctx context.Context, stmtID, principal string) (bool, error) {
	refusal, admitted := p.quota.Admit(principal, p.maxPayload)
	if refusal == nil {
		return admitted, nil
	}
	_, logger := log.FromContext(ctx)
	if p.quota.Mode() == AccountQuotaDryRun {
		logger.Debugw("storage_integrity account quota would refuse write (dry_run)",
			"statement_id", stmtID, "principal", refusal.Account, "dimension", refusal.Dimension,
			"retry_after", refusal.RetryAfter)
		return false, nil
	}
	logger.Infow("storage_integrity account quota refused write",
		"statement_id", stmtID, "principal", refusal.Account, "dimension", refusal.Dimension,
		"retry_after", refusal.RetryAfter)
	return false, refusal.clientError()
}

// settleQuota settles a statement's outstanding reservation to used bytes:
// the captured payload once input is complete, 0 when the statement ends
// before that. It runs at most once per statement.
func (p *Plugin) settleQuota(state *admissionState, used uint64) {
	if state == nil || !state.quotaHeld {
		return
	}
	state.quotaHeld = false
	p.quota.Settle(state.admission.Principal, state.quotaReserved, used)
}

// releaseQuota returns the reservation of a statement that ended unfinished.
func (p *Plugin) releaseQuota(state *admissionState) { p.settleQuota(state, 0) }

func accessesStorageIntegrity(tables []sqlmeta.AccessedTable) bool {
	for _, table := range tables {
		if table.IsStorageIntegrity {
			return true
		}
	}
	return false
}

func (p *Plugin) OnClientDataStrict(ctx context.Context, qctx *plugin.QueryContext, raw []byte) error {
	if p == nil || !p.enabled || qctx == nil || qctx.Session == nil || len(raw) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		p.abortQuery(qctx)
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	id := qctx.Session.ID()
	state := p.active[id]
	// Payload belongs only to the admission of this very statement.
	if state == nil || (qctx.Query != nil && state.admission.StatementID != strings.TrimSpace(qctx.Query.ID)) {
		return p.missingAdmission(qctx)
	}
	if state.admission.Kind != KindInsert {
		return nil
	}
	nextLen := uint64(state.payload.Len()) + uint64(len(raw))
	if p.maxPayload > 0 && nextLen > p.maxPayload {
		delete(p.active, id)
		p.releaseQuota(state)
		return fmt.Errorf("storage_integrity payload exceeds max_payload_bytes (%d > %d)", nextLen, p.maxPayload)
	}
	_, _ = state.payload.Write(raw)
	return nil
}

// missingAdmission decides what a strict input hook does when the query has
// no admission in p.active. A query this plugin claimed (OnQuery set
// SuppressUpstreamExecution, which only this plugin does) has its rows
// withheld from ClickHouse, so letting it finish without the admission would
// acknowledge a write that was never submitted. Such a query fails closed; any
// other query was never this plugin's and passes.
func (p *Plugin) missingAdmission(qctx *plugin.QueryContext) error {
	if p.admissionConsumer == nil || !qctx.SuppressUpstreamExecution {
		return nil
	}
	queryID := ""
	if qctx.Query != nil {
		queryID = strings.TrimSpace(qctx.Query.ID)
	}
	return fmt.Errorf("storage_integrity admission for query %q is no longer tracked; refusing to acknowledge the write", queryID)
}

func (p *Plugin) ClientDataReadLimit(qctx *plugin.QueryContext) (uint64, bool) {
	if p == nil || !p.enabled || qctx == nil || qctx.Session == nil {
		return 0, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	state := p.active[qctx.Session.ID()]
	if state == nil || state.admission.Kind != KindInsert {
		return 0, false
	}
	used := uint64(state.payload.Len())
	if used >= p.maxPayload {
		return 0, true
	}
	return p.maxPayload - used, true
}

func (p *Plugin) OnClientData(context.Context, *plugin.QueryContext, []byte) error {
	return nil
}

func (p *Plugin) OnQueryComplete(_ context.Context, sess chsession.Session) {
	// Admission readiness is driven by OnQueryInputComplete. The upstream
	// completion hook is best-effort and must not publish correctness state.
}

// OnQueryInputCompleteStrict is the correctness-critical end-of-input boundary.
// When an admission consumer is configured, OnQuery marks the query with
// SuppressUpstreamExecution, so Relay preserves Native sample-block negotiation
// but withholds non-empty client Data from ordinary upstream. The completed
// admission is driven through the consumer HERE; success lets Relay forward the
// terminating empty Data block so upstream finishes with zero rows, while
// rejection/unavailability returns an error before that commit boundary.
func (p *Plugin) OnQueryInputCompleteStrict(ctx context.Context, qctx *plugin.QueryContext) error {
	if p == nil || !p.enabled || qctx == nil || qctx.Session == nil || qctx.Query == nil {
		return nil
	}
	if p.admissionConsumer == nil {
		// No consumer: nothing correctness-critical to enforce here; the
		// post-splice OnQueryInputComplete records the admission as pending.
		return nil
	}
	p.mu.Lock()
	id := qctx.Session.ID()
	state := p.active[id]
	if state == nil || state.admission.StatementID != strings.TrimSpace(qctx.Query.ID) {
		p.mu.Unlock()
		return p.missingAdmission(qctx)
	}
	state.complete = true
	delete(p.active, id)
	p.mu.Unlock()
	p.settleQuota(state, uint64(state.payload.Len()))

	admission, err := p.admissionFromState(ctx, state)
	if err != nil {
		// Nothing has been submitted yet: every admissionFromState refusal
		// (JWS, signer, hashes, the authorizer re-check) leaves the coordinate
		// unspent (spec 2026-10-09 §6.6 (2)).
		return chproto.MarkSeqUnspent(fmt.Errorf("storage_integrity admission incomplete for %s: %w", state.admission.StatementID, err))
	}
	// The consumer may have submitted the statement, so its error is passed
	// through unmarked; the consumer marks only the refusals it can prove
	// left the coordinate unspent.
	if err := p.admissionConsumer.ConsumeStorageIntegrityAdmission(ctx, admission); err != nil {
		return fmt.Errorf("storage_integrity admission rejected for %s: %w", state.admission.StatementID, err)
	}
	return nil
}

func (p *Plugin) OnQueryInputComplete(ctx context.Context, qctx *plugin.QueryContext) {
	if p == nil || !p.enabled || qctx == nil || qctx.Session == nil || qctx.Query == nil {
		return
	}
	// When a consumer is configured, OnQueryInputCompleteStrict already consumed
	// (and cleared) the admission before Relay forwarded the terminating block,
	// so a consumed admission is no longer in p.active. This completion observer
	// only handles the no-consumer case: record the completed admission as
	// pending for a later ConsumeAdmission caller.
	if p.admissionConsumer != nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	id := qctx.Session.ID()
	state := p.active[id]
	if state == nil || state.admission.StatementID != strings.TrimSpace(qctx.Query.ID) {
		return
	}
	state.complete = true
	delete(p.active, id)
	p.settleQuota(state, uint64(state.payload.Len()))
	if p.pending[id] == nil {
		p.pending[id] = state
	}
}

func (p *Plugin) OnQueryAbort(_ context.Context, qctx *plugin.QueryContext) {
	if p == nil || !p.enabled || qctx == nil || qctx.Session == nil || qctx.Query == nil {
		return
	}
	p.abortQuery(qctx)
}

func (p *Plugin) OnClose(sess chsession.Session) {
	if p == nil || sess == nil {
		return
	}
	p.mu.Lock()
	p.releaseQuota(p.active[sess.ID()])
	delete(p.active, sess.ID())
	delete(p.pending, sess.ID())
	p.mu.Unlock()
}

func (p *Plugin) abortQuery(qctx *plugin.QueryContext) {
	sessionID := qctx.Session.ID()
	statementID := strings.TrimSpace(qctx.Query.ID)
	p.mu.Lock()
	if state := p.active[sessionID]; state != nil && state.admission.StatementID == statementID {
		delete(p.active, sessionID)
		p.releaseQuota(state)
	}
	if state := p.pending[sessionID]; state != nil && state.admission.StatementID == statementID {
		delete(p.pending, sessionID)
	}
	p.mu.Unlock()
}

func (p *Plugin) ConsumeAdmission(sessionID int64) (Admission, error) {
	if p == nil {
		return Admission{}, errors.New("storage_integrity admission plugin is nil")
	}
	p.mu.Lock()
	state := p.pending[sessionID]
	if state == nil {
		p.mu.Unlock()
		return Admission{}, fmt.Errorf("storage_integrity admission for session %d not found", sessionID)
	}
	delete(p.pending, sessionID)
	p.mu.Unlock()

	return p.admissionFromState(context.Background(), state)
}

func (p *Plugin) admissionFromState(ctx context.Context, state *admissionState) (Admission, error) {
	admission := state.admission
	if admission.Kind == KindInsert && state.payload.Len() == 0 {
		return Admission{}, fmt.Errorf("storage_integrity incomplete payload capture for statement %s", admission.StatementID)
	}
	payload := append([]byte(nil), state.payload.Bytes()...)
	payloadEncoding := state.payloadEncoding
	if state.revision <= 0 || uint64(state.revision) > uint64(^uint32(0)) {
		return Admission{}, fmt.Errorf("storage_integrity admission %s has invalid client protocol revision %d", admission.StatementID, state.revision)
	}
	kindCode, err := sicore.StatementKindCode(sicore.Kind(admission.Kind))
	if err != nil {
		return Admission{}, fmt.Errorf("storage_integrity admission %s: %w", admission.StatementID, err)
	}
	want := siauth.JWSStatementPayloadV2{
		NetworkID:      p.networkID,
		KeeperShardID:  0,
		StatementID:    admission.StatementID,
		SQLHash:        admission.SQLHash,
		SettingsHash:   sicore.EmptySettingsHash,
		SchemaHash:     state.schemaHash,
		PayloadHash:    replay.DigestBytes(payload),
		PayloadLength:  uint64(len(payload)),
		PayloadFormat:  sicore.PayloadEncodingClickHouseNativeData,
		ClientRevision: uint32(state.revision),
		TargetTableID:  admission.TableID,
		RowIDProfileID: payloadexec.RowIDProfileID,
		StatementKind:  kindCode,
	}
	validator, ok := p.authValidator.(siauth.StatementValidatorV2)
	if !ok {
		return Admission{}, errors.New("storage_integrity auth validator does not support envelope v2 statement tokens")
	}
	recovered, err := validator.ValidateStatementV2(state.statementToken, want)
	if err != nil {
		return Admission{}, fmt.Errorf("storage_integrity statement token rejected for %s: %w", admission.StatementID, err)
	}
	if !strings.EqualFold(recovered, admission.Signer) {
		return Admission{}, fmt.Errorf("storage_integrity statement token signer %s does not match query signer %s", recovered, admission.Signer)
	}
	if err := requireStatementIDSigner(admission.StatementID, recovered); err != nil {
		return Admission{}, err
	}
	// Spec 2026-10-09 §6.2: re-check before the admission reaches the consumer,
	// so a revocation the registry saw during the upload stops the write.
	authz, result, err := p.authorizer.authorize(admission.Signer, state.payer, state.database)
	if err != nil {
		countAuthz(result)
		_, logger := log.FromContext(ctx)
		logger.Warnw("storage_integrity write refused at admission",
			"statement_id", admission.StatementID, "signer", admission.Signer,
			"owner", normalizeOwner(state.payer), "principal", claimedPrincipal(admission.Signer, state.payer),
			"table_id", admission.TableID, "result", result, "err", err)
		return Admission{}, err
	}
	admission.Owner, admission.Principal = authz.owner, authz.principal
	admission.EnvelopeVersion = sicore.EnvelopeVersionV2
	admission.NetworkID = p.networkID
	admission.KeeperShardID = 0
	admission.SettingsHash = sicore.EmptySettingsHash
	admission.SchemaHash = state.schemaHash
	admission.TableSchema = state.tableSchema
	admission.RowIDProfileID = payloadexec.RowIDProfileID
	if p != nil && p.maxPayload > 0 && uint64(len(payload)) > p.maxPayload {
		return Admission{}, fmt.Errorf("storage_integrity payload exceeds max_payload_bytes (%d > %d)", len(payload), p.maxPayload)
	}
	sum := sha256.Sum256(payload)
	admission.Payload = CapturedPayload{
		Bytes:    payload,
		Length:   uint64(len(payload)),
		SHA256:   "sha256:" + hex.EncodeToString(sum[:]),
		Encoding: payloadEncoding,
		Revision: state.revision,
		Complete: state.complete,
	}
	if !admission.Payload.Complete {
		return Admission{}, fmt.Errorf("storage_integrity admission %s is not complete", admission.StatementID)
	}
	_, logger := log.FromContext(ctx)
	logger.Infow("storage_integrity statement admitted",
		"statement_id", admission.StatementID, "signer", admission.Signer,
		"owner", admission.Owner, "principal", admission.Principal, "table_id", admission.TableID)
	return admission, nil
}

func (p *Plugin) authenticate(ctx context.Context, qctx *plugin.QueryContext, sql string) (string, error) {
	if p.authValidator == nil {
		return "", errors.New("storage_integrity auth validator is required")
	}
	if p.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.requestTimeout)
		defer cancel()
	}
	settings := querySettings(qctx)
	if _, err := authTokenFromSettings(settings); err != nil {
		return "", err
	}
	meta := auth.QueryMeta{
		ConnID:   qctx.Session.ID(),
		SQL:      sql,
		Settings: settings,
	}
	var (
		res auth.ValidationResult
		err error
	)
	if p.purpose != "" {
		pv, ok := p.authValidator.(purposeValidator)
		if !ok {
			return "", errors.New("storage_integrity auth validator does not support purpose validation")
		}
		res, err = pv.ValidateQueryPurpose(ctx, meta, p.purpose)
	} else {
		res, err = p.authValidator.ValidateQuery(ctx, meta)
	}
	if err != nil {
		return "", fmt.Errorf("storage_integrity JWS validation: %w", err)
	}
	if res.Address != "" {
		return strings.ToLower(res.Address), nil
	}
	return "", errors.New("storage_integrity authenticated signer is required")
}

func queryAuthToken(qctx *plugin.QueryContext) (string, error) {
	return authTokenFromSettings(querySettings(qctx))
}

func authTokenFromSettings(settings map[string]string) (string, error) {
	token := strings.Trim(strings.TrimSpace(settings[auth.AuthTokenSettingKey]), "\"'")
	if token == "" {
		return "", fmt.Errorf("storage_integrity requires %s", auth.AuthTokenSettingKey)
	}
	return token, nil
}

func statementTokenFromSettings(settings map[string]string) (string, error) {
	if len(settings[auth.StatementTokenSettingKey]) > sicore.MaxStatementJWSBytes {
		return "", errors.New("storage_integrity: statement token exceeds byte limit")
	}
	token := strings.Trim(strings.TrimSpace(settings[auth.StatementTokenSettingKey]), "\"'")
	if token == "" {
		return "", fmt.Errorf("storage_integrity requires %s (envelope v2 statement token)", auth.StatementTokenSettingKey)
	}
	return token, nil
}

func settingKeys(qctx *plugin.QueryContext) []string {
	if qctx == nil || qctx.Query == nil {
		return nil
	}
	keys := make([]string, 0, len(qctx.Query.Settings))
	for _, setting := range qctx.Query.Settings {
		keys = append(keys, setting.Key)
	}
	return keys
}

// dropNoCompressionSetting removes the client's compression=false setting
// (sicore.IsNoCompressionClientSetting) and keeps every other setting in
// order. It returns the input slice when there is nothing to remove.
func dropNoCompressionSetting(settings []chproto.Setting) []chproto.Setting {
	for i, s := range settings {
		if !sicore.IsNoCompressionClientSetting(s.Key, s.Value) {
			continue
		}
		kept := append([]chproto.Setting(nil), settings[:i]...)
		for _, rest := range settings[i+1:] {
			if !sicore.IsNoCompressionClientSetting(rest.Key, rest.Value) {
				kept = append(kept, rest)
			}
		}
		return kept
	}
	return settings
}

func querySettings(qctx *plugin.QueryContext) map[string]string {
	settings := map[string]string{}
	if qctx == nil || qctx.Query == nil {
		return settings
	}
	for _, setting := range qctx.Query.Settings {
		settings[setting.Key] = setting.Value
	}
	return settings
}

func statementID(qctx *plugin.QueryContext) (string, error) {
	if qctx != nil && qctx.Query != nil {
		if id := qctx.Query.ID; id != "" {
			if _, err := parseIngressStatementID(id); err != nil {
				return "", err
			}
			return id, nil
		}
	}
	return "", errors.New("storage_integrity query id is required")
}

// parseIngressStatementID applies the shared grammar, both flat forms. It
// reports grammar errors only; whether a laned id may pass is
// requireClientLanes' decision.
func parseIngressStatementID(id string) (sicore.StatementID, error) {
	parsed, err := sicore.ParseStatementID(id)
	if err != nil {
		return sicore.StatementID{}, fmt.Errorf("storage_integrity requires structured statement id: %w", err)
	}
	return parsed, nil
}

// requireClientLanes refuses a laned statement id until the host reports that
// the network committed client lanes (spec 2026-10-09 §6.1, D13), so the
// client gets a stable message instead of the arbiter's MALFORMED. It runs
// after the id's account is bound to the authenticated signer and before any
// authorization, payload capture or intake side effect.
func (p *Plugin) requireClientLanes(id string) error {
	stmt, err := parseIngressStatementID(id)
	if err != nil {
		return err
	}
	if stmt.IsLaned() && !p.ClientLanesEnabled() {
		return sicore.ErrClientLanesNotEnabled
	}
	return nil
}

func requireStatementIDSigner(id, signer string) error {
	stmt, err := parseIngressStatementID(id)
	if err != nil {
		return err
	}
	if stmt.Account != strings.ToLower(signer) {
		return fmt.Errorf("storage_integrity statement id client_account %s does not match authenticated signer %s", stmt.Account, strings.ToLower(signer))
	}
	return nil
}

func classifyStorageIntegrityKind(typ sqlmeta.StatementType, sql string) (Kind, bool, error) {
	textKind, textWrite, textUnsupported := storageIntegrityKindFromSQL(sql)
	switch typ {
	case sqlmeta.StatementTypeInsert:
		if !textWrite || textKind != KindInsert {
			return "", false, fmt.Errorf("storage_integrity statement type mismatch: %s classified as %s", firstKeyword(sql), typ)
		}
		return KindInsert, true, nil
	case sqlmeta.StatementTypeUpdate:
		if !textWrite || textKind != KindUpdate {
			return "", false, fmt.Errorf("storage_integrity statement type mismatch: %s classified as %s", firstKeyword(sql), typ)
		}
		return KindUpdate, true, nil
	case sqlmeta.StatementTypeDelete:
		if !textWrite || textKind != KindDelete {
			return "", false, fmt.Errorf("storage_integrity statement type mismatch: %s classified as %s", firstKeyword(sql), typ)
		}
		return KindDelete, true, nil
	case sqlmeta.StatementTypeAlterTable:
		if textKind != KindUpdate && textKind != KindDelete {
			return "", false, fmt.Errorf("unsupported storage-integrity statement kind %s", firstKeyword(sql))
		}
		return textKind, true, nil
	case sqlmeta.StatementTypeDropTable:
		// Contract V2 (spec 2026-09-24 §8 rule 1): the rewriter answers DROP
		// TABLE of an SI table with Success, dropping only the ordinary
		// physical table and keeping the SI target in AccessedTables for
		// commitgate and the host Observer. It carries no rows, so the ingress
		// passes it; the text must still be a DROP TABLE whose target list
		// parses and names no reserved database (hg_*), which only the data
		// plane may drop.
		targets, ok := dropTableTargets(sql)
		if !ok {
			return "", false, fmt.Errorf("storage_integrity statement type mismatch: %s classified as %s", firstKeyword(sql), typ)
		}
		for _, target := range targets {
			if len(target) < 2 {
				continue
			}
			for _, reserved := range sitable.ReservedDatabases() {
				if strings.EqualFold(target[0], reserved) {
					return "", false, fmt.Errorf("storage-integrity physical table %s is not directly addressable", strings.Join(target, "."))
				}
			}
		}
		return "", false, nil
	case sqlmeta.StatementTypeSelect, sqlmeta.StatementTypeUse, sqlmeta.StatementTypeShowTables,
		sqlmeta.StatementTypeShowCreateTable, sqlmeta.StatementTypeExistsTable,
		sqlmeta.StatementTypeShowDatabases, sqlmeta.StatementTypeDescribe,
		sqlmeta.StatementTypeUnspecified:
		if textWrite || textUnsupported {
			return "", false, fmt.Errorf("storage_integrity statement type mismatch: %s classified as %s", firstKeyword(sql), typ)
		}
		return "", false, nil
	default:
		return "", false, fmt.Errorf("unsupported storage-integrity statement kind %s", typ)
	}
}

func storageIntegrityKindFromSQL(sql string) (Kind, bool, bool) {
	trimmed := strings.TrimSpace(sql)
	if _, err := sicore.ParseInsertTarget(sql); err == nil || !errors.Is(err, sicore.ErrNotInsert) {
		return KindInsert, true, false
	}
	switch {
	case updateTargetPattern.MatchString(trimmed), alterUpdateTargetPattern.MatchString(trimmed):
		return KindUpdate, true, false
	case deleteTargetPattern.MatchString(trimmed), alterDeleteTargetPattern.MatchString(trimmed):
		return KindDelete, true, false
	case readLikePattern.MatchString(trimmed):
		return "", false, false
	case unsupportedWritePattern.MatchString(trimmed):
		return "", false, true
	default:
		return "", false, false
	}
}

// dropTableTargets parses the comma-separated target list of a DROP TABLE
// [IF EXISTS] statement into unquoted identifier segments per target. Only a
// known trailing clause (ON CLUSTER, SYNC, NO DELAY, PERMANENTLY, SETTINGS,
// FORMAT) or a final semicolon may follow the list. It reports false, so the
// caller fails closed, when the text is not a DROP TABLE, a target does not
// parse, or anything else follows the list.
func dropTableTargets(sql string) ([][]string, bool) {
	head := dropTableHeadPattern.FindStringIndex(sql)
	if head == nil {
		return nil, false
	}
	rest := sql[head[1]:]
	var targets [][]string
	for {
		m := dropTableTargetPattern.FindStringSubmatchIndex(rest)
		if m == nil {
			return nil, false
		}
		var segments []string
		for _, raw := range dropTableSegmentPattern.FindAllString(rest[m[2]:m[3]], -1) {
			segments = append(segments, unquoteDropIdentifier(raw))
		}
		targets = append(targets, segments)
		rest = rest[m[1]:]
		comma := dropTableCommaPattern.FindStringIndex(rest)
		if comma == nil {
			break
		}
		rest = rest[comma[1]:]
	}
	if !dropTableTailPattern.MatchString(rest) {
		return nil, false
	}
	return targets, true
}

func unquoteDropIdentifier(raw string) string {
	if len(raw) < 2 {
		return raw
	}
	switch quote := raw[0]; quote {
	case '`', '"':
		body := raw[1 : len(raw)-1]
		var b strings.Builder
		for i := 0; i < len(body); i++ {
			switch {
			case body[i] == quote && i+1 < len(body) && body[i+1] == quote:
				i++
			case quote == '"' && body[i] == '\\' && i+1 < len(body):
				i++
			}
			b.WriteByte(body[i])
		}
		return b.String()
	default:
		return raw
	}
}

func rejectInlineUserSettings(sql string) error {
	keys, err := sicore.InlineInsertSettingKeys(sql)
	if err != nil {
		return fmt.Errorf("storage_integrity inspect inline SETTINGS: %w", err)
	}
	return sicore.RejectUserSettings(keys)
}

func requirePayloadLocalInsert(sql string) (string, error) {
	encoding, err := sicore.InsertPayloadEncoding(sql)
	if err != nil {
		return "", fmt.Errorf("storage_integrity %w", err)
	}
	return encoding, nil
}

type resolvedTableTarget struct {
	id       string
	database string
	table    string
}

func targetTableID(qctx *plugin.QueryContext, sql string) (string, error) {
	target, err := resolveTargetTable(qctx, sql)
	return target.id, err
}

func resolveTargetTable(qctx *plugin.QueryContext, sql string) (resolvedTableTarget, error) {
	sessionDB := ""
	if qctx.Session != nil && qctx.Session.State() != nil {
		sessionDB = qctx.Session.State().LogicalDatabaseName()
	}
	target, err := sicore.ParseInsertTarget(sql)
	if err != nil {
		return resolvedTableTarget{}, fmt.Errorf("storage_integrity target table: %w", err)
	}
	if target.Database == "" && sessionDB != "" {
		target.Database = sessionDB
	}
	canonicalTable := sqlident.NormalizePath(sqlident.Quote(target.Table))
	resolvedSQLTarget := canonicalTable
	if target.Database != "" {
		resolvedSQLTarget = target.CanonicalID()
	}
	matches := make(map[string]resolvedTableTarget)
	hasNamedMetadata := false
	for _, table := range qctx.AccessedTables {
		if strings.TrimSpace(table.OriginalTable) == "" {
			continue
		}
		hasNamedMetadata = true
		metadataTable, err := normalizeTablePath(sqlident.Quote(table.OriginalTable))
		if err != nil {
			return resolvedTableTarget{}, err
		}
		if metadataTable != canonicalTable {
			continue
		}
		referenceDB := firstNonEmpty(table.OriginalDatabase, table.LogicalDatabase, sessionDB)
		metadataTarget, err := normalizeStructuredTablePath(referenceDB, table.OriginalTable)
		if err != nil {
			return resolvedTableTarget{}, err
		}
		if target.Database != "" {
			if metadataTarget != resolvedSQLTarget {
				continue
			}
		}
		logicalDB := firstNonEmpty(table.LogicalDatabase, table.OriginalDatabase, sessionDB)
		logicalID, err := normalizeStructuredTablePath(logicalDB, table.OriginalTable)
		if err != nil {
			return resolvedTableTarget{}, err
		}
		if logicalID == "" {
			continue
		}
		matches[logicalID] = resolvedTableTarget{id: logicalID, database: logicalDB, table: table.OriginalTable}
	}
	if len(matches) == 1 {
		for _, resolved := range matches {
			return resolved, nil
		}
	}
	if len(matches) > 1 {
		return resolvedTableTarget{}, fmt.Errorf("storage_integrity ambiguous target table %s in rewriter metadata", resolvedSQLTarget)
	}
	if hasNamedMetadata {
		return resolvedTableTarget{}, fmt.Errorf("storage_integrity target table mismatch: SQL target %s does not match rewriter metadata", resolvedSQLTarget)
	}
	return resolvedTableTarget{id: resolvedSQLTarget, database: target.Database, table: target.Table}, nil
}

// resolveSchemaHash computes this ingress's own expectation from the declared,
// hash-verified network-state schema. The structured target is carried from SQL
// parsing/rewriter metadata so quoted dots are never split from a canonical id.
func (p *Plugin) resolveSchemaHash(ctx context.Context, target resolvedTableTarget) (string, error) {
	if target.id == "" || target.database == "" || target.table == "" {
		return "", fmt.Errorf("storage_integrity target table id %q must be db.table for schema resolution", target.id)
	}
	schemas, err := p.schemaLoader.Load(ctx, []schemaregistry.TableRef{{
		TableID:         target.id,
		Database:        target.database,
		Table:           target.table,
		LogicalDatabase: target.database,
		LogicalTable:    target.table,
	}})
	if err != nil {
		return "", fmt.Errorf("storage_integrity cannot resolve declared schema for %s: %w", target.id, err)
	}
	if len(schemas) != 1 {
		return "", fmt.Errorf("storage_integrity schema source returned %d schemas for %s, want 1", len(schemas), target.id)
	}
	return payloadexec.TableSchemaHash(p.networkID, schemas[0]), nil
}

func hasStatementToken(qctx *plugin.QueryContext) bool {
	for _, setting := range qctx.Query.Settings {
		if setting.Key == auth.StatementTokenSettingKey {
			return true
		}
	}
	return false
}

// snapshotSchema is spec 2026-09-24 §9.1: the ingress admits only an Active
// table and binds the schema and hash the query's snapshot carries, the
// registry's schema rather than the latest chain declaration. Every refusal
// is a stable ClientError: Gone answers as the unknown table sitablestate
// reports, which does not reveal that the table exists; any other non-Active
// status, and an Active entry whose schema is missing or names a different
// table, is non-retryable.
func snapshotSchema(snap sitable.Snapshot, target resolvedTableTarget) (*payloadexec.TableSchema, string, error) {
	table := snap.Lookup(target.database, target.table)
	switch table.Status {
	case sitable.Active:
	case sitable.Gone:
		return nil, "", &chproto.ClientError{Code: chproto.CodeUnknownTable,
			Message: fmt.Sprintf("Table %s does not exist", target.id)}
	default:
		return nil, "", &chproto.ClientError{Code: chproto.CodeQueryIsProhibited,
			Message: fmt.Sprintf("storage_integrity: table %s is not active; the signed lane admits only active tables", target.id)}
	}
	if table.SchemaHash == "" || table.Schema.TableID != target.id {
		return nil, "", &chproto.ClientError{Code: chproto.CodeQueryIsProhibited,
			Message: fmt.Sprintf("storage_integrity: table %s has no schema bound to it in the table state (schema table %q)", target.id, table.Schema.TableID)}
	}
	schema := table.Schema
	return &schema, table.SchemaHash, nil
}

func normalizeStructuredTablePath(db, table string) (string, error) {
	if db == "" {
		return normalizeTablePath(sqlident.Quote(table))
	}
	return normalizeTablePath(sqlident.Quote(db) + "." + sqlident.Quote(table))
}

func normalizeTablePath(path string) (string, error) {
	normalized := sqlident.NormalizePath(path)
	if normalized == "" {
		return "", fmt.Errorf("storage_integrity target table path %q is invalid", path)
	}
	return normalized, nil
}

func containsUnmaterializedNondeterminism(sql string) (string, bool) {
	stripped := stripSQLLiteralsAndComments(sql)
	for _, loc := range functionPattern.FindAllStringSubmatchIndex(stripped, -1) {
		if len(loc) < 4 {
			continue
		}
		name := stripped[loc[2]:loc[3]]
		if sicore.IsKnownNondeterministicName(strings.ToLower(name)) {
			return name, true
		}
	}
	for _, loc := range identifierTokenPattern.FindAllStringSubmatchIndex(stripped, -1) {
		if len(loc) < 4 {
			continue
		}
		name := stripped[loc[2]:loc[3]]
		if sicore.IsKnownNondeterministicName(strings.ToLower(name)) {
			return name, true
		}
	}
	return "", false
}

func stripSQLLiteralsAndComments(sql string) string {
	out := []byte(sql)
	for i := 0; i < len(out); {
		switch {
		case out[i] == '\'':
			i = blankQuoted(out, i, '\'')
		case out[i] == '"' || out[i] == '`':
			i = blankQuoted(out, i, out[i])
		case out[i] == '-' && i+1 < len(out) && out[i+1] == '-':
			for i < len(out) && out[i] != '\n' {
				out[i] = ' '
				i++
			}
		case out[i] == '/' && i+1 < len(out) && out[i+1] == '*':
			out[i], out[i+1] = ' ', ' '
			i += 2
			for i+1 < len(out) {
				if out[i] == '*' && out[i+1] == '/' {
					out[i], out[i+1] = ' ', ' '
					i += 2
					break
				}
				out[i] = ' '
				i++
			}
		default:
			i++
		}
	}
	return string(out)
}

func blankQuoted(out []byte, i int, quote byte) int {
	out[i] = ' '
	i++
	for i < len(out) {
		if quote == '\'' && out[i] == '\\' && i+1 < len(out) {
			out[i], out[i+1] = ' ', ' '
			i += 2
			continue
		}
		if out[i] == quote {
			out[i] = ' '
			i++
			if i < len(out) && out[i] == quote {
				out[i] = ' '
				i++
				continue
			}
			return i
		}
		out[i] = ' '
		i++
	}
	return i
}

func firstKeyword(sql string) string {
	fields := strings.Fields(sql)
	if len(fields) == 0 {
		return "UNKNOWN"
	}
	return strings.ToUpper(fields[0])
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

// dropIdentifierSegment is one identifierPath segment, widened to the
// double-quoted form the native engine emits in a rewritten DROP TABLE
// (phys."db1.t").
const dropIdentifierSegment = "(?:`(?:``|[^`])+`|\"(?:\"\"|\\\\.|[^\"\\\\])+\"|[A-Za-z_][A-Za-z0-9_]*)"

const identifierPath = "(?:`(?:``|[^`])+`|[A-Za-z_][A-Za-z0-9_]*)(?:\\s*\\.\\s*(?:`(?:``|[^`])+`|[A-Za-z_][A-Za-z0-9_]*))*"

var (
	updateTargetPattern      = regexp.MustCompile(`(?is)^\s*UPDATE\s+(` + identifierPath + `)\s+SET\b`)
	deleteTargetPattern      = regexp.MustCompile(`(?is)^\s*DELETE\s+FROM\s+(` + identifierPath + `)(?:\s|;|$)`)
	alterUpdateTargetPattern = regexp.MustCompile(`(?is)^\s*ALTER\s+TABLE\s+(` + identifierPath + `)\s+UPDATE\b`)
	alterDeleteTargetPattern = regexp.MustCompile(`(?is)^\s*ALTER\s+TABLE\s+(` + identifierPath + `)\s+DELETE\b`)
	readLikePattern          = regexp.MustCompile(`(?is)^\s*(SELECT|SHOW|EXISTS|DESCRIBE|DESC|USE)\b`)
	dropTableHeadPattern     = regexp.MustCompile(`(?is)^\s*DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?`)
	dropTableTargetPattern   = regexp.MustCompile(`(?s)^\s*(` + dropIdentifierSegment + `(?:\s*\.\s*` + dropIdentifierSegment + `)*)`)
	dropTableCommaPattern    = regexp.MustCompile(`(?s)^\s*,`)
	dropTableTailPattern     = regexp.MustCompile(`(?is)^\s*(?:(?:ON\s+CLUSTER|SYNC|NO\s+DELAY|PERMANENTLY|SETTINGS|FORMAT)\b.*|;\s*)?$`)
	dropTableSegmentPattern  = regexp.MustCompile(dropIdentifierSegment)
	unsupportedWritePattern  = regexp.MustCompile(`(?is)^\s*(CREATE|DROP|ALTER|RENAME|TRUNCATE|GRANT|REVOKE|ATTACH|DETACH|OPTIMIZE)\b`)
	functionPattern          = regexp.MustCompile(`(?is)([A-Za-z_][A-Za-z0-9_]*)\s*\(`)
	identifierTokenPattern   = regexp.MustCompile(`(?is)\b([A-Za-z_][A-Za-z0-9_]*)\b`)
)

func (p *Plugin) RunOnPeerTrust() bool { return false }

func (p *Plugin) RunOnForward() bool { return false }

func (p *Plugin) RejectUndecodableQuery() bool { return p != nil && p.enabled }

// RequiresTableSnapshot reports whether every query must carry its
// table-state snapshot (storage integrity enabled).
func (p *Plugin) RequiresTableSnapshot() bool { return p != nil && p.requireSnapshot }

// ClientLanesEnabled reports whether the host's port currently says the
// network committed client lanes; without a port it is false, and the
// ingress refuses laned statement ids.
func (p *Plugin) ClientLanesEnabled() bool {
	return p != nil && p.clientLanesEnabled != nil && p.clientLanesEnabled()
}

// ResolvesDeclaredSchemas reports whether the ingress holds a declared
// network-state schema loader, the disabled deployment's schema source.
func (p *Plugin) ResolvesDeclaredSchemas() bool { return p != nil && p.schemaLoader != nil }

var (
	_ plugin.QueryPlugin              = (*Plugin)(nil)
	_ plugin.StrictQueryDecodePlugin  = (*Plugin)(nil)
	_ plugin.StrictDataPlugin         = (*Plugin)(nil)
	_ plugin.StrictDataLimitPlugin    = (*Plugin)(nil)
	_ plugin.DataPlugin               = (*Plugin)(nil)
	_ plugin.QueryInputCompletePlugin = (*Plugin)(nil)
	_ plugin.QueryAbortPlugin         = (*Plugin)(nil)
	_ plugin.QueryCompletePlugin      = (*Plugin)(nil)
	_ plugin.ClosePlugin              = (*Plugin)(nil)
	_ plugin.PeerTrustAware           = (*Plugin)(nil)
	_ plugin.ForwardAware             = (*Plugin)(nil)
)
