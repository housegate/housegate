package housegate

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/module"
	"github.com/housegate/housegate/pkg/plugin"
	lthashplugin "github.com/housegate/housegate/pkg/plugins/lthash"
	"github.com/housegate/housegate/pkg/plugins/sipeerguard"
	"github.com/housegate/housegate/pkg/plugins/sireserved"
	"github.com/housegate/housegate/pkg/plugins/sistatement"
	"github.com/housegate/housegate/pkg/plugins/sitablestate"
	"github.com/housegate/housegate/pkg/plugins/storageintegrity"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/replay/payloadexec"
	"github.com/housegate/housegate/pkg/reservedns"
	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/siauth"
	"github.com/housegate/housegate/pkg/sinetwork"
	"github.com/housegate/housegate/pkg/sirewrite"
	"github.com/housegate/housegate/pkg/sitable"
	sicore "github.com/housegate/housegate/pkg/storageintegrity"
)

// StorageIntegrityMergeGuard keeps native merges off the hg_* tables and
// reports per logical table (spec 2026-09-24 §9.4): activeTableIDs are
// required to exist, every other present hg_* table is checked when present.
// *storageintegrity.MergeGuard satisfies it; hosts may inject their own
// implementation at the library boundary. The error return is reserved for a
// failure that applies to every table.
type StorageIntegrityMergeGuard interface {
	AssertTables(ctx context.Context, activeTableIDs []string) (sicore.MergeGuardReport, error)
}

// StorageIntegrityRuntimeOptions supplies the host-owned C1/P1e runtime ports.
// HouseGate can adapt arbiter-proto clients into its core ports and can build
// its durable local journal/spool/merge-guard helpers from config, but the
// selected-SNode SourcePreparer remains host-owned because HouseGate does not
// import arbiter-core. Production construction requires that adapter to also
// implement PreparedStatementLookup.
type StorageIntegrityRuntimeOptions struct {
	ArbiterIngressClient pb.ArbiterIngressClient
	PayloadStoreClient   pb.PayloadStoreClient
	// PayloadPutAuthorizer, when set, authorises every put made through
	// PayloadStoreClient (the payload store's write authentication). Nil
	// sends puts without authorisation. It does not apply to a host-supplied
	// PayloadWriter.
	PayloadPutAuthorizer sicore.PayloadPutAuthorizer

	StatementSubmitter sicore.StatementSubmitter
	SourcePreparer     sicore.SourcePreparer
	StatusQuerier      sicore.IntakeStatusQuerier
	PayloadWriter      sicore.PayloadWriter
	Journal            sicore.IntakeJournal
	PayloadSpool       *sicore.FilePayloadSpool
	MergeConn          sicore.MergeConn
	MergeGuard         StorageIntegrityMergeGuard
	// TableSchemas is the complete authoritative startup schema set. Runtime
	// construction validates its frozen physical outputs globally before any
	// listener, DDL, or Keeper-backed role can mix distinct logical tables.
	TableSchemas  []payloadexec.TableSchema
	PartsPressure StorageIntegrityPartsPressure
	// RecoveryGate, when set, defers the drain of recovered intake records
	// past preServe. preServe then only restores them (their source frontiers
	// stay fenced, so a new admission for such a source waits behind them) and
	// the listeners open; a background task drains them once RecoveryGate
	// returns nil. An embedding host whose source can prepare only after its
	// listeners are up (sentio-node's SNode role starts after the HouseGate
	// surface is ready) must set it: without it a recovered statement that
	// needs a fresh source prepare blocks preServe forever. Nil drains in
	// preServe, before any listener admits a write.
	RecoveryGate func(context.Context) error
}

// buildStorageIntegrityRuntimeConsumer builds the runtime over the table-state
// port. state is always non-nil (the runtime requires storage_integrity.enabled);
// static is non-nil exactly when the table set is the configured
// storage_integrity.tables, and only then are the startup schema set, the
// physical-name injectivity and the config-to-schema bijection checked
// (dynamic hosts rely on the arbiter's physical_name_collision admission rule).
func buildStorageIntegrityRuntimeConsumer(runtimeCfg config.StorageIntegrityRuntimeConfig, state sitable.TableState, static *sitable.Static, opts StorageIntegrityRuntimeOptions) (*StorageIntegrityIngress, *StorageIntegrityMergeSupervisor, error) {
	expectedSource := strings.TrimSpace(runtimeCfg.ExpectedSource)

	submitter := opts.StatementSubmitter
	if submitter == nil && opts.ArbiterIngressClient != nil {
		submitter = sicore.NewArbiterStatementSubmitter(opts.ArbiterIngressClient)
	}
	statusQuerier := opts.StatusQuerier
	if statusQuerier == nil && opts.ArbiterIngressClient != nil {
		statusQuerier = sicore.NewArbiterIntakeStatusQuerier(opts.ArbiterIngressClient)
	}
	payloadWriter := opts.PayloadWriter
	if payloadWriter == nil && opts.PayloadStoreClient != nil {
		payloadWriter = sicore.NewAuthorizedArbiterPayloadStoreWriter(opts.PayloadStoreClient, opts.PayloadPutAuthorizer)
	}

	journal := opts.Journal
	if journal == nil && strings.TrimSpace(runtimeCfg.JournalDir) != "" {
		var err error
		journal, err = sicore.NewFileIntakeJournal(strings.TrimSpace(runtimeCfg.JournalDir))
		if err != nil {
			return nil, nil, fmt.Errorf("storage_integrity.runtime.journal: %w", err)
		}
	}

	spool := opts.PayloadSpool
	if spool == nil && strings.TrimSpace(runtimeCfg.PayloadSpoolDir) != "" {
		var err error
		spool, err = sicore.NewFilePayloadSpool(strings.TrimSpace(runtimeCfg.PayloadSpoolDir))
		if err != nil {
			return nil, nil, fmt.Errorf("storage_integrity.runtime.payload_spool: %w", err)
		}
	}
	var leaseManager sicore.PayloadLeaseManager
	if payloadWriter != nil && spool != nil {
		spoolingWriter := sicore.NewSpoolingPayloadWriterWithLeasePolicy(
			spool,
			payloadWriter,
			runtimeCfg.PayloadLease.RefreshBefore.Duration,
		)
		payloadWriter = spoolingWriter
		leaseManager = sicore.NewPayloadLeaseSupervisor(
			spoolingWriter,
			runtimeCfg.PayloadLease.RefreshInterval.Duration,
		)
	}

	rawMergeGuard := buildStorageIntegrityMergeGuard(opts)

	var errs []error
	if submitter == nil {
		errs = append(errs, errors.New("storage_integrity.runtime.statement_submitter is required"))
	}
	if opts.SourcePreparer == nil {
		errs = append(errs, errors.New("storage_integrity.runtime.source_preparer is required"))
	} else if _, ok := opts.SourcePreparer.(sicore.PreparedStatementLookup); !ok {
		errs = append(errs, errors.New("storage_integrity.runtime.source_preparer must implement prepared statement lookup"))
	}
	if statusQuerier == nil {
		errs = append(errs, errors.New("storage_integrity.runtime.status_querier is required"))
	}
	if payloadWriter == nil {
		errs = append(errs, errors.New("storage_integrity.runtime.payload_writer is required"))
	}
	if journal == nil {
		errs = append(errs, errors.New("storage_integrity.runtime.journal or journal_dir is required"))
	}
	if spool == nil {
		errs = append(errs, errors.New("storage_integrity.runtime.payload_spool or payload_spool_dir is required"))
	}
	if rawMergeGuard == nil {
		errs = append(errs, errors.New("storage_integrity.runtime.merge_guard or merge_conn is required"))
	}
	if state == nil {
		errs = append(errs, errors.New("storage_integrity.runtime requires storage_integrity.enabled and a table-state source"))
	}
	if static != nil {
		if len(opts.TableSchemas) == 0 {
			errs = append(errs, errors.New("storage_integrity.runtime requires the authoritative table schema set (StorageIntegrityRuntimeOptions.TableSchemas)"))
		} else {
			if err := sicore.ValidatePhysicalTableNames(opts.TableSchemas); err != nil {
				errs = append(errs, fmt.Errorf("storage_integrity.runtime schema set: %w", err))
			}
			if err := validateStorageIntegrityRuntimeTableSchemas(static.TableIDs(), opts.TableSchemas); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if joined := errors.Join(errs...); joined != nil {
		return nil, nil, joined
	}
	mergeGuard := NewStorageIntegrityMergeSupervisor(
		rawMergeGuard,
		state,
		runtimeCfg.MergeGuard.ReassertInterval.Duration,
	)

	var orch *sicore.Orchestrator
	orchCfg := sicore.OrchestratorConfig{
		ExpectedSource:        expectedSource,
		Journal:               journal,
		PayloadLeaseManager:   leaseManager,
		StageObserver:         intakeStageMetrics{},
		RecoveryRetryObserver: newRecoveryRetryLogger(time.Now, recoveryRetryLogEvery).observe,
	}
	orch = sicore.NewOrchestratorWithQuerier(submitter, opts.SourcePreparer, statusQuerier, orchCfg)
	ingress, err := NewStorageIntegrityIngressWithPayloadWriter(orch, mergeGuard, sicore.MaterializerNative, payloadWriter)
	if err != nil {
		return nil, nil, fmt.Errorf("storage_integrity.runtime: %w", err)
	}
	ingress.leaseManager = leaseManager
	ingress.mergeRunner = mergeGuard
	schemaResolver := tableStateSchemaResolver(state)
	ingress.WithTableSchemas(schemaResolver)
	ingress.requireAdmissionSchema = true
	if backpressure := runtimeCfg.Backpressure; backpressure.Enabled {
		unsafeDatabase := strings.TrimSpace(backpressure.UnsafeDatabase)
		safeDatabase := strings.TrimSpace(backpressure.SafeDatabase)
		if safeDatabase == "" || safeDatabase == unsafeDatabase {
			return nil, nil, errors.New("storage_integrity.runtime.backpressure requires a non-empty safe_database distinct from unsafe_database")
		}
		pressure := opts.PartsPressure
		var pressureRunner StorageIntegrityPartsPressureLifecycle
		if pressure == nil {
			if opts.MergeConn == nil {
				return nil, nil, errors.New("storage_integrity.runtime.backpressure requires merge_conn (or set storage_integrity.runtime.backpressure.enabled: false)")
			}
			guard := sicore.NewPartsPressureGuard(opts.MergeConn, sicore.PartsPressureConfig{
				UnsafeDatabase:        unsafeDatabase,
				SafeDatabase:          safeDatabase,
				SoftPartsPerPartition: backpressure.SoftPartsPerPartition,
				HardPartsPerPartition: backpressure.HardPartsPerPartition,
				RefreshTimeout:        backpressure.RefreshTimeout.Duration,
				SnapshotTTL:           backpressure.SnapshotTTL.Duration,
			})
			supervisor := NewStorageIntegrityPartsPressureSupervisor(
				guard,
				backpressure.PollInterval.Duration,
				unsafeDatabase,
				safeDatabase,
			)
			pressureRunner = supervisor
			pressure = supervisor
		} else {
			var ok bool
			pressureRunner, ok = pressure.(StorageIntegrityPartsPressureLifecycle)
			if !ok {
				return nil, nil, errors.New("storage_integrity.runtime injected parts pressure must implement the parts pressure lifecycle (Refresh and Run)")
			}
		}
		ingress.pressureRunner = pressureRunner
		ingress.WithPartsPressure(pressure, schemaResolver)
	}
	return ingress, mergeGuard, nil
}

func validateStorageIntegrityRuntimeTableSchemas(tables []string, schemas []payloadexec.TableSchema) error {
	configured := make(map[string]struct{}, len(tables))
	for _, tableID := range tables {
		configured[tableID] = struct{}{}
	}
	resolved := make(map[string]struct{}, len(schemas))
	var errs []error
	for _, schema := range schemas {
		resolved[schema.TableID] = struct{}{}
		if _, ok := configured[schema.TableID]; !ok {
			errs = append(errs, fmt.Errorf("storage_integrity.runtime table schema %q is not listed in storage_integrity.tables", schema.TableID))
		}
	}
	for _, tableID := range tables {
		if _, ok := resolved[tableID]; !ok {
			errs = append(errs, fmt.Errorf("storage_integrity.tables entry %q has no authoritative runtime table schema", tableID))
		}
	}
	return errors.Join(errs...)
}

// tableStateSchemaResolver resolves journal-recovery and cleanup schemas from
// the current snapshot, which answers Active and Gone tables (spec 2026-09-24
// §9.2), so statements admitted before a retirement still finish; a Refused
// table that carries a schema (a quarantined indexer's, spec 2026-10-10 §10),
// so statements admitted before a quarantine still recover and clean up while
// the host refuses the table; and a Pending table that carries one (an Active
// incarnation its host holds back, not ready on its SNode or with an unclean
// owner hg_safe audit, spec 2026-10-14 §14), so a record admitted while the
// table was Active still recovers when a restart finds it held. A table
// without a schema never resolves. Under sitable.Static it answers the
// startup schema set, exactly as before.
func tableStateSchemaResolver(state sitable.TableState) StorageIntegrityTableSchemaResolver {
	return StorageIntegrityTableSchemaResolverFunc(func(tableID string) (payloadexec.TableSchema, bool) {
		table, ok := state.Current().Schema(tableID)
		if !ok || table.Schema.TableID == "" {
			return payloadexec.TableSchema{}, false
		}
		return table.Schema, true
	})
}

// startStorageIntegrityRuntime asserts the merge guard once before recovery.
// failOnTableError keeps the static table set's startup fail-fast; a dynamic
// host starts with the failing tables' latches closed, so one unready table
// blocks only its own admissions (spec 2026-09-24 §9.4).
//
// With recoveryGate set, recovery is split: the pending records are restored
// here and drained in the background once the gate opens (see
// StorageIntegrityRuntimeOptions.RecoveryGate).
func startStorageIntegrityRuntime(ctx context.Context, runtime *StorageIntegrityIngress, guard *StorageIntegrityMergeSupervisor, failOnTableError bool, recoveryGate func(context.Context) error) error {
	if guard != nil {
		if err := guard.Assert(ctx); err != nil {
			if failOnTableError {
				return fmt.Errorf("storage_integrity.merge_guard: %w", err)
			}
			log.Warnw("storage_integrity: merge guard unhealthy at startup; affected tables refuse admission until a reassert succeeds", "error", err)
		}
	}
	if runtime == nil {
		return nil
	}
	if runtime.pressureRunner != nil {
		if err := runtime.pressureRunner.Refresh(ctx); err != nil {
			return fmt.Errorf("storage_integrity.backpressure: initial parts snapshot: %w", err)
		}
	}
	if recoveryGate != nil {
		if err := runtime.RestorePending(ctx); err != nil {
			return fmt.Errorf("storage_integrity.recovery: %w", err)
		}
		runtime.StartBackground(ctx)
		refresh := func(ctx context.Context) {
			if runtime.pressureRunner == nil {
				return
			}
			runtime.pressureRunner.Invalidate()
			if err := runtime.pressureRunner.Refresh(ctx); err != nil && ctx.Err() == nil {
				log.Warnw("storage_integrity.backpressure: post-recovery parts snapshot failed; the periodic refresh retries", "error", err)
			}
		}
		if !runtime.startRecoveryDrain(ctx, recoveryGate, refresh) {
			return fmt.Errorf("storage_integrity.recovery: the ingress is closed")
		}
		log.Info("storage_integrity durable intake records restored; the drain waits for the host's recovery gate")
		return nil
	}
	if err := runtime.RecoverPending(ctx); err != nil {
		return fmt.Errorf("storage_integrity.recovery: %w", err)
	}
	if runtime.pressureRunner != nil {
		runtime.pressureRunner.Invalidate()
		if err := runtime.pressureRunner.Refresh(ctx); err != nil {
			return fmt.Errorf("storage_integrity.backpressure: post-recovery parts snapshot: %w", err)
		}
	}
	runtime.StartBackground(ctx)
	log.Info("storage_integrity durable intake recovery completed")
	return nil
}

func buildStorageIntegrityMergeGuard(opts StorageIntegrityRuntimeOptions) StorageIntegrityMergeGuard {
	if opts.MergeGuard != nil {
		return opts.MergeGuard
	}
	if opts.MergeConn == nil {
		return nil
	}
	return sicore.NewMergeGuard(opts.MergeConn, nil)
}

// recoveryRetryLogEvery bounds how often one pending statement's recovery
// retries are logged: the first attempt that leaves it pending, then at most
// once per interval. Recovery retries every second, so an unbounded log would
// flood; a silent one hid why a devnet host could not finish starting
// (2026-11-14).
const recoveryRetryLogEvery = 30 * time.Second

// recoveryRetryLogger logs recovery attempts that left a statement pending,
// rate-limited per statement.
type recoveryRetryLogger struct {
	mu    sync.Mutex
	now   func() time.Time
	every time.Duration
	last  map[string]time.Time
	count map[string]int
}

func newRecoveryRetryLogger(now func() time.Time, every time.Duration) *recoveryRetryLogger {
	return &recoveryRetryLogger{now: now, every: every, last: map[string]time.Time{}, count: map[string]int{}}
}

// observe is a sicore.OrchestratorConfig.RecoveryRetryObserver.
func (l *recoveryRetryLogger) observe(statementID string, res sicore.IntakeResult, err error) {
	l.mu.Lock()
	l.count[statementID]++
	attempts := l.count[statementID]
	at := l.now()
	last, seen := l.last[statementID]
	if seen && at.Sub(last) < l.every {
		l.mu.Unlock()
		return
	}
	l.last[statementID] = at
	l.mu.Unlock()
	reason := res.Reason
	if reason == "" {
		reason = res.Submit.Reason
	}
	log.Warnw("storage_integrity: intake recovery attempt left the statement pending; retrying",
		"statement_id", statementID, "attempts", attempts, "lifecycle", res.Lifecycle,
		"submit", res.Submit.Category, "reason", reason, "error", err)
}

// storageIntegrityModule wires storage integrity into a server or an agent
// through the module interface. It has the plugins and ports that the
// Options.StorageIntegrity* fields and the storage_integrity and lthash config
// sections ask for; the two refusal hooks and the scope of an implicit
// materializer it contributes whatever the configuration says.
type storageIntegrityModule struct {
	// opts has only the StorageIntegrity* fields (storageIntegrityOptions).
	opts Options
	// newEvaluator is used by agents only.
	newEvaluator inlineValuesEvaluatorBuilder
}

func (*storageIntegrityModule) Name() string { return storageIntegrityModuleName }

// BeginServer resolves the table-set source, so that a configuration without a
// usable one is refused before the rewriter is built.
func (m *storageIntegrityModule) BeginServer(env module.ServerEnv) (module.ServerModule, error) {
	opts, cfg := m.opts, env.Config
	opts.Config = cfg
	readState := opts.StorageIntegrityReadState
	if isNilInterface(readState) {
		readState = nil
	}
	state, static, err := resolveStorageIntegrityTableState(opts, env.NetworkState)
	if err != nil {
		return nil, err
	}
	rewriterOptions := storageIntegrityRewriterOptions(cfg, readState, state)
	if rewriterOptions.DefaultReadMode == rewriter.ReadModeUnsafeLatest && readState == nil {
		return nil, fmt.Errorf("storage_integrity.read.default_mode unsafe_latest requires Options.StorageIntegrityReadState (co-located SNode promotion journal); reference binaries can only serve safe reads")
	}
	if rewriterOptions.Enabled && readState == nil {
		log.Warn("storage_integrity: no read-state port wired; unsafe_latest reads will be refused")
	}
	if warning := storageIntegrityInternalListenWarning(cfg); warning != "" {
		log.Warnw(warning, "internal_listen", cfg.InternalListen)
	}
	return &storageIntegrityServer{opts: opts, env: env, state: state, static: static, rewriterOptions: rewriterOptions}, nil
}

// storageIntegrityServer is the storage-integrity module in one server build.
type storageIntegrityServer struct {
	opts            Options // the module's, with Config
	env             module.ServerEnv
	state           sitable.TableState // nil when storage integrity is disabled
	static          *sitable.Static    // the state when it is the configured tables
	rewriterOptions rewriter.StorageIntegrityOptions
	runtime         *StorageIntegrityIngress // nil until Contribute built it
}

// RewriterOptions is nil when neither storage integrity nor the ingress is on:
// the args source then builds nothing, and another module may have the rewriter.
func (s *storageIntegrityServer) RewriterOptions() *rewriter.StorageIntegrityOptions {
	if !s.rewriterOptions.Enabled && !s.rewriterOptions.InsertLaneEnabled {
		return nil
	}
	return &s.rewriterOptions
}

// Contribute builds the guards of the sessions that skip the rewriter, the
// table-state gate, the signed ingress and, when configured, the runtime behind
// it.
func (s *storageIntegrityServer) Contribute() (module.ServerContribution, error) {
	cfg := s.opts.Config
	out := module.ServerContribution{
		KeepsSessionOnException: sicore.KeepsSessionOnIngressRefusal,
		MarkPreInputRefusal:     sicore.MarkUnspentIfSigned,
	}
	if s.rewriterOptions.Enabled {
		out.Plugins = append(out.Plugins, plugin.Registration{Name: "sireserved", Plugin: &sireserved.Plugin{
			ReservedDatabases:   reservedns.Databases(),
			ReservedRowIDColumn: rewriter.DefaultReservedRowIDColumn,
		}, Events: []plugin.Event{plugin.EventQuery}})
		log.Info("storage-integrity reserved-name guard enabled")
		// Spec 2026-10-09 §6.3: on the SI host, a peer-trusted read that names the
		// ordinary physical table of a governed table fails loudly instead of
		// reading the empty table. Without a physical database no such table can
		// exist.
		if physical := cfg.Rewriter.PhysicalDatabase; physical != "" {
			out.Plugins = append(out.Plugins, plugin.Registration{
				Name:   "sipeerguard",
				Plugin: &sipeerguard.Plugin{PhysicalDatabase: physical, TableState: s.state},
				Events: []plugin.Event{plugin.EventQuery},
			})
			log.Infow("storage-integrity peer guard enabled", "physical_database", physical)
		} else {
			log.Infow("storage-integrity peer guard off: rewriter.physical_database is empty, so no ordinary physical SI table can exist",
				"physical_database", physical)
		}
	}
	if cfg.LtHash.Enabled {
		out.Plugins = append(out.Plugins, plugin.Registration{
			Name:   "lthash",
			Plugin: lthashplugin.New(lthashplugin.DefaultRegistry),
			Events: []plugin.Event{plugin.EventQuery, plugin.EventData, plugin.EventQueryComplete, plugin.EventClose},
		})
		log.Infow("lthash commitment plugin enabled (MVP)")
	}
	if s.rewriterOptions.Enabled {
		out.LocalServing = sitable.Serving{State: s.state}
		out.RewriteExtension = sirewrite.NewQueryExtension(s.state)
		out.GrantsReadOnlyDatabases = grantsReadOnlyDatabases(cfg.UpstreamGrantsCheck.ReplicaCopies)
		// With the host's replica-read counter, sitablestate also admits each read
		// only before the host's fence and checks it against the current snapshot of
		// the state rewrite took the query's snapshot from, and ends it when the
		// query completes or its session closes (spec 2026-10-14 §11). Without the
		// counter there is no read to end.
		gate := &sitablestate.Plugin{ReplicaReads: s.opts.StorageIntegrityReplicaReads}
		events := []plugin.Event{plugin.EventQuery}
		if s.opts.StorageIntegrityReplicaReads != nil {
			gate.TableState = s.state
			events = append(events, plugin.EventQueryComplete, plugin.EventClose)
		}
		out.Plugins = append(out.Plugins, plugin.Registration{Name: "sitablestate", Plugin: gate, Events: events})
		log.Infow("storage-integrity table-state gate enabled", "table_state", storageIntegrityTableStateLabel(s.static))
	}
	if cfg.StorageIntegrity.Ingress.Enabled {
		if err := s.contributeIngress(&out); err != nil {
			// The caller gets no Teardown with an error.
			s.runtime.Close()
			return module.ServerContribution{}, err
		}
	}
	return out, nil
}

// contributeIngress adds the signed ingress to out, with the runtime that
// consumes its admissions unless the host injected a consumer. It does not close
// the runtime when it fails after it built one.
func (s *storageIntegrityServer) contributeIngress(out *module.ServerContribution) error {
	cfg, opts, reg := s.opts.Config, s.opts, s.env.NetworkState
	// Spec 2026-10-09 D17: writes are open to every database writer, so the
	// ingress cannot start without the host's contract predicate — whether
	// or not an allowlist is configured. It is resolved before the runtime
	// consumer is built, so a refusal tears nothing down.
	ingressWriters, ok := reg.(registry.WriterAccess)
	if !ok || isNilInterface(ingressWriters) {
		return errors.New("storage_integrity.ingress requires a registry that implements WriterAccess (contract isDatabaseWriter)")
	}
	admissionConsumer := opts.StorageIntegrityAdmissionConsumer
	if isNilInterface(admissionConsumer) {
		admissionConsumer = nil
	}
	if cfg.StorageIntegrity.Runtime.Enabled {
		if admissionConsumer != nil {
			return fmt.Errorf("storage_integrity.runtime.enabled cannot be combined with StorageIntegrityAdmissionConsumer")
		}
		consumer, guard, err := buildStorageIntegrityRuntimeConsumer(cfg.StorageIntegrity.Runtime, s.state, s.static, opts.StorageIntegrityRuntime)
		if err != nil {
			return err
		}
		if !isNilInterface(opts.StorageIntegrityWriteMeter) {
			consumer.SetWriteMeter(opts.StorageIntegrityWriteMeter)
		}
		consumer.SetAccountBudgetRetryAfter(cfg.StorageIntegrity.Ingress.AccountBudgetRetryAfter.Duration)
		admissionConsumer = consumer
		s.runtime = consumer
		out.Teardown = consumer.Close
		out.PreServe = func(ctx context.Context) error {
			if err := startStorageIntegrityRuntime(ctx, consumer, guard, s.static != nil, opts.StorageIntegrityRuntime.RecoveryGate); err != nil {
				return err
			}
			log.Info("storage_integrity merge guard asserted")
			return nil
		}
	}
	if admissionConsumer == nil {
		return fmt.Errorf("storage_integrity.ingress admission consumer is required when enabled")
	}
	ingressCfg := cfg.StorageIntegrity.Ingress
	// With storage integrity enabled the ingress reads each query's
	// snapshot; the declared-schema loader serves only the disabled case,
	// where a rewriter marks the table SI on its own.
	var ingressSchemas sinetwork.TableSchemas
	if !s.rewriterOptions.Enabled {
		var err error
		ingressSchemas, err = resolveTableSchemas(opts, reg, "storage_integrity.ingress")
		if err != nil {
			return err
		}
	}
	// The indexer address belongs here as much as it does on the
	// ordinary auth path. The agent sidecar in front of a co-located
	// indexer runs with -agent-driver and marks every query it signs
	// with SQL_sentio_driver, and that traffic is exactly what this
	// ingress admits. Built with an empty address, the validator
	// refuses the marker outright and the signed INSERT never reaches
	// the lane.
	//
	// Platform operators stay unset deliberately: the ingress is not an
	// operator surface, so an operator-marked statement is refused
	// rather than admitted on an allow-list this config does not carry.
	ingressValidator := auth.NewEthValidator(
		ingressCfg.AllowedAddresses,
		ingressCfg.MaxTokenAge.Duration,
		true,
		false,
		s.env.IndexerAddress,
		nil,
	)
	quotaCfg := ingressCfg.AccountQuota
	accountQuota, err := storageintegrity.NewAccountQuota(storageintegrity.AccountQuotaConfig{
		Mode:                storageintegrity.AccountQuotaMode(quotaCfg.Mode),
		StatementsPerSecond: quotaCfg.StatementsPerSecond,
		StatementBurst:      float64(quotaCfg.StatementBurst),
		BytesPerSecond:      float64(quotaCfg.BytesPerSecond),
		ByteBurst:           float64(quotaCfg.ByteBurst),
	})
	if err != nil {
		return fmt.Errorf("storage_integrity.ingress.account_quota: %w", err)
	}
	storageIntegrityIngress := storageintegrity.New(storageintegrity.Config{
		Enabled:           true,
		AuthValidator:     siauth.NewValidator(ingressValidator),
		Purpose:           auth.QueryPurpose,
		RequestTimeout:    ingressCfg.RequestTimeout.Duration,
		MaxPayloadBytes:   ingressCfg.MaxPayloadBytes,
		AdmissionConsumer: admissionConsumer,
		TableSchemas:      ingressSchemas,
		NetworkID:         ingressCfg.NetworkID,
		// Enabled: sitablestate already refuses a query without its
		// snapshot; the ingress refuses too rather than trust the order.
		RequireTableSnapshot: s.rewriterOptions.Enabled,
		Writers:              ingressWriters,
		Operators:            reg,
		DeniedAddresses:      ingressCfg.DeniedAddresses,
		AllowedAddresses:     ingressCfg.AllowedAddresses,
		ClientLanesEnabled:   opts.StorageIntegrityClientLanes,
		AccountQuota:         accountQuota,
	})
	out.Plugins = append(out.Plugins, plugin.Registration{Name: "si_ingress", Plugin: storageIntegrityIngress, Events: []plugin.Event{
		plugin.EventQuery, plugin.EventStrictData, plugin.EventQueryInputCompleteStrict,
		plugin.EventQueryInputComplete, plugin.EventQueryAbort, plugin.EventClose,
	}})
	log.Infow("storage_integrity ingress enabled",
		"network_id", ingressCfg.NetworkID,
		"requires_table_snapshot", storageIntegrityIngress.RequiresTableSnapshot(),
		"declared_schema_source", storageIntegrityIngress.ResolvesDeclaredSchemas(),
		"allowed_addresses", len(ingressCfg.AllowedAddresses),
		"denied_addresses", len(ingressCfg.DeniedAddresses),
		"max_token_age", ingressCfg.MaxTokenAge.Duration,
		"request_timeout", ingressCfg.RequestTimeout.Duration,
		"max_payload_bytes", ingressCfg.MaxPayloadBytes,
		"runtime_enabled", cfg.StorageIntegrity.Runtime.Enabled,
		"client_lanes_port", opts.StorageIntegrityClientLanes != nil,
		"account_quota_mode", accountQuota.Mode(),
	)
	return nil
}

// grantsReadOnlyDatabases lists the reserved databases on which the upstream
// user of a storage-integrity server is expected to hold read privileges only:
// hg_safe and hg_unsafe, which the rewritten reads of Active tables read, plus
// hg_replica, which the rewritten reads of stage-3 replica tables read, when
// upstream_grants_check.replica_copies is also set.
func grantsReadOnlyDatabases(replicaCopies bool) []string {
	out := []string{reservedns.SafeDatabase, reservedns.UnsafeDatabase}
	if replicaCopies {
		out = append(out, reservedns.ReplicaDatabase)
	}
	return out
}

// BeginAgent refuses inline VALUES without what it needs. Config.Validate
// already enforces this; the same rule runs here so a host that constructs the
// agent directly gets the identical startup refusal.
func (m *storageIntegrityModule) BeginAgent(env module.AgentEnv) (module.AgentModule, error) {
	opts, cfg := m.opts, env.Config
	opts.Config = cfg
	if prereq := errors.Join(cfg.StorageIntegrity.Agent.InlineValuesPrerequisiteErrors(cfg.Materialize.Enabled)...); prereq != nil {
		return nil, prereq
	}
	return &storageIntegrityAgent{opts: opts, newEvaluator: m.newEvaluator}, nil
}

// storageIntegrityAgent is the storage-integrity module in one agent build.
type storageIntegrityAgent struct {
	opts         Options // the module's, with Config
	newEvaluator inlineValuesEvaluatorBuilder
}

// Contribute builds the read-mode injector, the statement plugin and the replica
// read failover, each independent of the others.
func (a *storageIntegrityAgent) Contribute(env module.AgentChainEnv) (module.AgentContribution, error) {
	cfg := a.opts.Config
	out := module.AgentContribution{
		MaterializeScope:        sistatement.IsInlineValuesCandidate,
		KeepsSessionOnException: sicore.KeepsSessionOnIngressRefusal,
		MarkPreInputRefusal:     sicore.MarkUnspentIfSigned,
	}
	refuse := func(err error) (module.AgentContribution, error) {
		// The caller gets no Teardown with an error.
		if out.Teardown != nil {
			out.Teardown()
		}
		return module.AgentContribution{}, err
	}
	// Read-mode injection is independent of the SI statement lane (F20): it
	// only adds the owned setting to SELECT/WITH statements that lack one.
	if mode := cfg.StorageIntegrity.Agent.ReadMode; mode != "" {
		out.Plugins = append(out.Plugins, plugin.Registration{
			Name:   "si_read_mode",
			Plugin: &sistatement.ReadModeInjector{Mode: mode},
			Events: []plugin.Event{plugin.EventQuery},
		})
		log.Infow("agent read mode injected on SELECTs", "read_mode", mode)
	}
	if cfg.StorageIntegrity.Agent.Enabled {
		if err := a.contributeStatements(env, &out); err != nil {
			return refuse(err)
		}
	}
	failover, err := buildAgentReplicaFailover(cfg, env)
	if err != nil {
		return refuse(err)
	}
	if failover != nil {
		out.UpstreamFailover = failover
		log.Infow("agent replica read failover enabled: a read its owner refuses as quarantined, or a session whose owner cannot be reached, moves to a host serving the owner's copy",
			"network_state_source", cfg.NetworkState.Source)
	}
	return out, nil
}

// contributeStatements adds the statement plugin to out. out.Teardown releases
// what it has opened so far, also when it returns an error.
func (a *storageIntegrityAgent) contributeStatements(env module.AgentChainEnv, out *module.AgentContribution) error {
	cfg := a.opts.Config
	stmtSigner, err := siauth.StatementSignerFor(env.Signer)
	if err != nil {
		return fmt.Errorf("storage_integrity.agent: %w", err)
	}
	var reg registry.Registry
	if a.opts.StorageIntegrityTableSchemas == nil {
		reg, err = env.NetworkState()
		if err != nil {
			return fmt.Errorf("storage_integrity.agent: %w", err)
		}
	}
	siOpts, stateLabel, err := agentStatementOptions(cfg, a.opts, env, reg, env.Signer.Address())
	if err != nil {
		return err
	}
	// seqClose releases the client_seq counter's flock, so a same-process
	// rebuild can reopen it.
	var evaluatorClose, seqClose func() error
	out.Teardown = func() {
		if evaluatorClose != nil {
			_ = evaluatorClose()
		}
		if seqClose != nil {
			_ = seqClose()
		}
	}
	if siOpts.Seq != nil {
		// Until the plugin owns it.
		seqClose = siOpts.Seq.Close
	}
	inlineCfg := cfg.StorageIntegrity.Agent.InlineValues
	inlineEnabled := inlineCfg.Enabled && !env.MaterializerDegraded
	var evaluator sistatement.ValuesEvaluator
	if inlineEnabled {
		up := a.newEvaluator(func(ctx context.Context, address string) (net.Conn, error) {
			// Never invoke the per-session selector here: the request carries
			// the exact endpoint selected by this query's current session.
			codec, err := env.DialUpstream(ctx, address)
			if err != nil {
				return nil, err
			}
			return codec.Conn().(net.Conn), nil
		}, env.Signer)
		if up != nil {
			evaluator = up
			evaluatorClose = up.Close
		}
		log.Infow("storage_integrity agent inline VALUES enabled",
			"evaluation_timeout", inlineCfg.EvaluationTimeout.Duration, "max_rows", inlineCfg.MaxRows)
	}
	siOpts.Signer = stmtSigner
	siOpts.Evaluator = evaluator
	siOpts.InlineValues.Enabled = inlineEnabled
	siOpts.Observer = sistatement.Metrics{}
	siPlug, err := sistatement.New(siOpts)
	if err != nil {
		return fmt.Errorf("storage_integrity.agent: %w", err)
	}
	// The plugin owns the eager counter and every counter its lazy opener
	// hands out.
	seqClose = siPlug.Close
	// It also joins the exception chain, to recycle a seq the server proved
	// unspent.
	out.Plugins = append(out.Plugins, plugin.Registration{Name: "sistatement", Plugin: siPlug, Events: []plugin.Event{
		plugin.EventHandshakeComplete, plugin.EventQuery, plugin.EventStrictData, plugin.EventException,
		plugin.EventQueryInputCompleteStrict, plugin.EventQueryAbort, plugin.EventQuerySuccess,
		plugin.EventQueryComplete, plugin.EventClose,
	}})
	out.Enlist = map[string][]plugin.Event{
		"sessionstate": {plugin.EventHello},
		// The statement id is not final when OnQuery mints SQL_x_auth_token: the
		// SI plugin reserves client_seq and writes the statement id only at the
		// strict input-complete boundary (spec 2026-10-09 D16), and the auth
		// token does not bind the query id. Deferred payload collection can
		// outlive the auth token's max age, so the same agent plugin instance
		// also refreshes that token at the strict input-complete boundary.
		"agent": {plugin.EventQueryInputCompleteStrict},
	}
	log.Infow("storage_integrity agent statement plugin enabled",
		"network_id", cfg.StorageIntegrity.Agent.NetworkID,
		"discovery", siOpts.Discovery != nil,
		"state_dir", stateLabel,
		"lanes", agentLanesLabel(cfg.StorageIntegrity.Agent.Lanes),
		"max_inflight_per_lane", siOpts.MaxInflightPerLane,
		"writer_precheck", siOpts.WriterPrecheck,
		"upstream_switch", siOpts.Hosting != nil && !siOpts.PinnedUpstream,
		"max_payload_bytes", cfg.StorageIntegrity.Agent.MaxPayloadBytes)
	return nil
}

// inlineValuesEvaluator evaluates inline VALUES rows on the upstream that a
// session uses.
type inlineValuesEvaluator interface {
	sistatement.ValuesEvaluator
	Close() error
}

// inlineValuesEvaluatorBuilder builds the evaluator of an agent; dial opens a
// connection to the endpoint of the session. Tests replace it.
type inlineValuesEvaluatorBuilder func(dial func(ctx context.Context, address string) (net.Conn, error), signer auth.Signer) inlineValuesEvaluator

func newUpstreamValuesEvaluator(dial func(context.Context, string) (net.Conn, error), signer auth.Signer) inlineValuesEvaluator {
	return sistatement.NewUpstreamValuesEvaluator(dial, signer)
}

// agentStatementOptions resolves the agent's SI statement plugin options from
// the config and the agent registry (spec 2026-10-09 §6.4): the status source
// (cached when the registry both answers it and supports discovery, i.e.
// RpcNetworkState), network-id discovery,
// the client_seq store (opened here for an explicit state_dir, lazily per
// network otherwise; the caller owns an opened Options.Seq and must close it
// if the plugin is never built), the advisory writer pre-check (off for
// the driver sidecar), and the upstream switch to the hosting indexer. reg is
// nil when the host injects the declared schemas; discovery and the switch
// then stay off. The caller sets Signer, Evaluator and Observer.
func agentStatementOptions(cfg *config.Config, opts Options, env module.AgentChainEnv, reg registry.Registry, signerAddress string) (sistatement.Options, string, error) {
	agentCfg := cfg.StorageIntegrity.Agent
	statuses, fromRegistry, err := resolveAgentTableStatuses(opts, reg)
	if err != nil {
		return sistatement.Options{}, "", err
	}
	discovery := sinetwork.PortsOf(reg).Discovery
	if discovery != nil && fromRegistry {
		statuses = sinetwork.NewCachedTableStatuses(statuses, agentTableStatusCacheTTL, agentTableStatusFailureTTL, nil)
	}
	pinned := cfg.Agent.Upstream != ""
	var hosting registry.DatabaseHosting
	if h, ok := reg.(registry.DatabaseHosting); ok && !isNilInterface(h) {
		hosting = h
	} else if !pinned {
		log.Warnw("storage_integrity agent: the network state does not resolve database hosting (registry.DatabaseHosting), so the upstream switch to the indexer hosting an SI INSERT's database is disabled; such an INSERT runs on the session's upstream and the server decides",
			"network_state", fmt.Sprintf("%T", reg))
	}
	lanes, err := sistatement.ParseLaneMode(agentCfg.Lanes)
	if err != nil {
		return sistatement.Options{}, "", fmt.Errorf("storage_integrity.agent: %w", err)
	}
	// Last fallible step: on success the caller owns an eagerly opened Seq.
	seq, openSeq, laneDir, stateLabel, err := agentSeqOpener(agentCfg.StateDir, signerAddress, lanes, defaultAgentStateBase)
	if err != nil {
		return sistatement.Options{}, "", fmt.Errorf("storage_integrity.agent: %w", err)
	}
	dialTimeout := cfg.DialTimeout.Duration
	return sistatement.Options{
		Statuses:      statuses,
		Discovery:     discovery,
		NetworkID:     agentCfg.NetworkID,
		KeeperShardID: agentCfg.KeeperShardID,
		Seq:           seq,
		OpenSeq:       openSeq,
		Lanes:         lanes,
		// Unset means the default 16; only a plugin built directly (unit
		// tests) runs unbounded.
		MaxInflightPerLane: agentCfg.EffectiveMaxInflightPerLane(),
		LaneDir:            laneDir,
		// Task 13's host port, reused in agent mode: "client lanes are active
		// on this host's network". The plugin reads it only without RPC
		// discovery; with discovery the hosting indexer's
		// client_lanes_enabled decides.
		ClientLanesEnabled: opts.StorageIntegrityClientLanes,
		WriterPrecheck:     !cfg.Agent.Driver,
		MaxPayloadBytes:    agentCfg.MaxPayloadBytes,
		Owner:              cfg.Agent.Owner,
		IsDriver:           cfg.Agent.Driver,
		InlineValues: sistatement.InlineValuesOptions{
			Enabled:           agentCfg.InlineValues.Enabled,
			EvaluationTimeout: agentCfg.InlineValues.EvaluationTimeout.Duration,
			MaxRows:           agentCfg.InlineValues.MaxRows,
		},
		Hosting: hosting,
		// DialUpstream's conn keeps the configured address: the plugin compares
		// its UpstreamAddress with the hosting indexer's address, so without it
		// every INSERT would switch again.
		Dial:           env.DialUpstream,
		PinnedUpstream: pinned,
		SwitchTimeout:  agentSwitchTimeout(dialTimeout),
	}, stateLabel, nil
}

// agentSeqOpener resolves the legacy client_seq store, the client lane
// directory and a label for logs (plan decision P4).
//
// An explicit state_dir keeps one <state_dir>/<signer>.seq for every network
// (unchanged from Plan A1) and each network's client lanes for each key in
// <state_dir>/<network_id>/<signer>/lanes, mirroring the default base, so
// neither two networks nor two keys ever share a lane directory (controller
// ruling C3 as revised by final review m3: a shared pool lets a foreign key
// drain a lane's free list into up to 64 gap ranges and abandon a lane other
// keys use). With lanes off (the driver sidecar) the
// counter is opened here, at build: a directory that cannot be created or a
// counter another process holds (its flock admits a single opener) stops
// startup instead of refusing every SI INSERT later (final review I2); the
// caller owns the returned counter until the plugin takes it as Options.Seq.
// With lanes auto the counter is opened lazily, at the first statement that
// uses the legacy lane, and then shared by every network; at build the state
// directory is only created and probed for writing (a temp file is created,
// fsynced and removed), so a missing, uncreatable or read-only directory
// still stops startup (final review m1). A process that
// writes on a client lane must never take the legacy lock, or a second agent
// sharing the state directory (spec 2026-10-09 §6.5, §9.2) could not start;
// the per-lane flock is that mode's guard against two processes sharing a
// sequence (preflight F1).
//
// Without a state_dir the counter and the lanes live in
// <base>/si/<network_id>/<signer>/, already scoped by network, and are opened
// at the first SI write for that network. A failed lazy open is not
// remembered, so a later INSERT retries it. The plugin closes what it opened.
func agentSeqOpener(stateDir, signer string, lanes sistatement.LaneMode, defaultBase func() (string, bool)) (*sistatement.SeqCounter, func(string) (*sistatement.SeqCounter, error), func(string) (string, error), string, error) {
	if strings.TrimSpace(stateDir) != "" {
		laneDir := func(networkID string) (string, error) {
			if err := validNetworkDirName(networkID); err != nil {
				return "", err
			}
			return filepath.Join(stateDir, networkID, strings.ToLower(signer)), nil
		}
		if lanes == sistatement.LaneModeOff {
			seq, err := sistatement.OpenSeqCounter(stateDir, signer)
			if err != nil {
				return nil, nil, nil, "", fmt.Errorf("open client_seq counter in state_dir %s: %w", stateDir, err)
			}
			return seq, nil, laneDir, stateDir, nil
		}
		// Nothing is locked at build, but a state directory that cannot be
		// created or written still stops startup.
		if err := probeWritableDir(stateDir); err != nil {
			return nil, nil, nil, "", err
		}
		return nil, sharedSeqOpener(func() (*sistatement.SeqCounter, error) {
			return sistatement.OpenSeqCounter(stateDir, signer)
		}), laneDir, stateDir, nil
	}
	base, ok := defaultBase()
	if !ok {
		return nil, nil, nil, "", fmt.Errorf("state_dir is required on %s (no default state directory)", runtime.GOOS)
	}
	siDir := func(networkID string) (string, error) {
		if err := validNetworkDirName(networkID); err != nil {
			return "", err
		}
		return config.AgentSIStateDir(base, networkID, signer), nil
	}
	return nil, func(networkID string) (*sistatement.SeqCounter, error) {
		dir, err := siDir(networkID)
		if err != nil {
			return nil, err
		}
		return sistatement.OpenSeqCounter(dir, signer)
	}, siDir, filepath.Join(base, "si"), nil
}

// sharedSeqOpener opens one counter at its first successful call and returns
// it for every network: an explicit state_dir has a single
// <state_dir>/<signer>.seq, whose flock a second open in this process would
// find held. A failed open is not remembered.
func sharedSeqOpener(open func() (*sistatement.SeqCounter, error)) func(string) (*sistatement.SeqCounter, error) {
	var (
		mu     sync.Mutex
		opened *sistatement.SeqCounter
	)
	return func(string) (*sistatement.SeqCounter, error) {
		mu.Lock()
		defer mu.Unlock()
		if opened != nil {
			return opened, nil
		}
		c, err := open()
		if err != nil {
			return nil, err
		}
		opened = c
		return c, nil
	}
}
