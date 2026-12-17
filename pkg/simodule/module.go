// Package simodule is the storage-integrity module of housegate: it gives a
// server or an agent the plugins and ports that the storage_integrity and lthash
// sections of the configuration ask for (package module, internal design doc
// 2026-12-16-repo-consolidation). A host passes New(Options{...}) in
// housegate.Options.Modules; a process without it refuses these sections.
//
// This package does not import the root package, which takes the module through
// the interface only.
package simodule

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"time"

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
	"github.com/housegate/housegate/pkg/reservedns"
	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/siauth"
	"github.com/housegate/housegate/pkg/sinetwork"
	"github.com/housegate/housegate/pkg/sirewrite"
	"github.com/housegate/housegate/pkg/sitable"
	sicore "github.com/housegate/housegate/pkg/storageintegrity"
)

// Options are the parts of storage integrity that only an embedding host can
// supply. The zero value serves every configuration that needs none of them. A
// nil pointer in one of its interface fields, though not in those of Runtime,
// counts as not set. The caller owns what it passes and closes it after the proxy
// stopped.
type Options struct {
	// AdmissionConsumer receives completed, input-bound storage-integrity
	// admissions when storage_integrity.ingress.enabled is true. Server-mode
	// startup fails if ingress is enabled without this consumer and without
	// storage_integrity.runtime, because completed admissions would then remain
	// pending and block subsequent storage writes on persistent client sessions.
	// With storage_integrity.runtime.enabled the module has a consumer of its own
	// and refuses this one.
	AdmissionConsumer storageintegrity.AdmissionConsumer
	// Runtime supplies the real P1e runtime ports used when
	// config.storage_integrity.runtime.enabled is true. It lets HouseGate build
	// the admission consumer while the host supplies the source-side adapter.
	Runtime StorageIntegrityRuntimeOptions
	// ReadState supplies the promoted-but-not-yet-cleaned unsafe part names the
	// read rewrite excludes in unsafe_latest mode (Spec G D2). sentio-node
	// passes its embedded *snode.Role. Nil means unsafe_latest is refused per
	// query and rejected at startup as the configured default.
	ReadState sirewrite.ReadState
	// TableSchemas optionally supplies the declared table schema source used by
	// the agent-mode statement plugin (storage_integrity.agent) and the
	// server-mode ingress (storage_integrity.ingress) to resolve schema_hash.
	// When nil, the module takes the schemas that sinetwork.PortsOf finds in the
	// effective registry (housegate.Options.NetworkState or the config-loaded
	// one); the YAML-backed in-memory state and sentio-node's adapter provide
	// it, while the agent RPC backend does not. An agent with this field set does
	// not load the network state for its statement plugin, so it neither discovers
	// the network id nor switches to the indexer that hosts a table. For a server's
	// runtime over configured tables, Runtime.TableSchemas goes first.
	TableSchemas sinetwork.TableSchemas
	// TableState is the host's storage-integrity table-state port (spec
	// 2026-09-24 §5): versioned snapshots of every table's status. It requires
	// storage_integrity.enabled: true and excludes storage_integrity.tables;
	// when nil, an enabled server serves the configured tables through
	// sitable.Static.
	TableState sitable.TableState
	// ReplicaReads is the host-injected in-flight counter of replica-served
	// reads (spec 2026-10-14 §11). sitablestate counts every allowed query that
	// accesses a Replica table, once per database, until the query completes or
	// its session closes, and admits it only while the host's fence of each such
	// database (ServeUntil: its local lease deadline minus
	// serve.HostDeadlineMargin) is open; the host releases a database's serving
	// lease only once none is in flight. It requires TableState, the only source
	// of Replica tables. Nil counts nothing.
	ReplicaReads *sitable.ReplicaReads
	// ClientLanes reports whether the arbiter committed client lanes (spec
	// 2026-10-09 D13); sentio-node reads it from its table-registry follower.
	// Nil means disabled: the SI ingress refuses laned statement ids. It is
	// called on the query path once per laned SI INSERT. It receives no context,
	// so it must be cheap and non-blocking, for example an atomic read of a
	// follower snapshot, and never an RPC. In agent mode the same port says
	// "client lanes are active on this host's network": an agent without RPC
	// discovery (a host-injected or YAML status source) signs on a client lane
	// only while it reports true, and reads it once per SI INSERT.
	ClientLanes func() bool
	// WriteMeter optionally receives an OnStatementSequenced event for every
	// storage-integrity statement the built-in runtime got accepted by the
	// arbiter (spec 2026-10-09 §6.9). Best-effort and asynchronous; nil disables
	// it. An idempotent ACK2 replay of the same statement may fire again, so
	// implementations dedupe on StatementID.
	WriteMeter sicore.WriteMeter
}

// New returns the storage-integrity module. It has the plugins and ports that o
// and the storage_integrity and lthash config sections ask for; the two refusal
// hooks and the scope of an implicit materializer it contributes whatever the
// configuration says.
func New(o Options) module.Module {
	o.AdmissionConsumer = orNil(o.AdmissionConsumer)
	o.ReadState = orNil(o.ReadState)
	o.TableSchemas = orNil(o.TableSchemas)
	o.TableState = orNil(o.TableState)
	o.WriteMeter = orNil(o.WriteMeter)
	return &storageIntegrityModule{opts: o, newEvaluator: newUpstreamValuesEvaluator}
}

// orNil returns v, or a nil interface when v holds a nil pointer or the like,
// whose first method call would panic.
func orNil[T any](v T) T {
	if isNil(v) {
		var none T
		return none
	}
	return v
}

// isNil reports whether v is nil or holds a nil value.
func isNil(v any) bool {
	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return r.IsNil()
	default:
		return false
	}
}

// storageIntegrityModule wires storage integrity into a server or an agent
// through the module interface.
type storageIntegrityModule struct {
	opts Options
	// newEvaluator is used by agents only. Tests replace it.
	newEvaluator inlineValuesEvaluatorBuilder
}

// Name is the name that core gives in its refusal of a configuration that needs
// this module.
func (*storageIntegrityModule) Name() string { return "storage-integrity" }

// BeginServer resolves the table-set source, so that a configuration without a
// usable one is refused before the rewriter is built.
func (m *storageIntegrityModule) BeginServer(env module.ServerEnv) (module.ServerModule, error) {
	cfg, readState := env.Config, m.opts.ReadState
	state, static, err := resolveStorageIntegrityTableState(cfg, m.opts, env.NetworkState)
	if err != nil {
		return nil, err
	}
	rewriterOptions := storageIntegrityRewriterOptions(cfg, readState, state)
	if rewriterOptions.DefaultReadMode == rewriter.ReadModeUnsafeLatest && readState == nil {
		return nil, fmt.Errorf("storage_integrity.read.default_mode unsafe_latest requires simodule.Options.ReadState (co-located SNode promotion journal); reference binaries can only serve safe reads")
	}
	if rewriterOptions.Enabled && readState == nil {
		log.Warn("storage_integrity: no read-state port wired; unsafe_latest reads will be refused")
	}
	if warning := storageIntegrityInternalListenWarning(cfg); warning != "" {
		log.Warnw(warning, "internal_listen", cfg.InternalListen)
	}
	return &storageIntegrityServer{opts: m.opts, env: env, state: state, static: static, rewriterOptions: rewriterOptions}, nil
}

// storageIntegrityServer is the storage-integrity module in one server build.
type storageIntegrityServer struct {
	opts            Options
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
	cfg := s.env.Config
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
		gate := &sitablestate.Plugin{ReplicaReads: s.opts.ReplicaReads}
		events := []plugin.Event{plugin.EventQuery}
		if s.opts.ReplicaReads != nil {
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
	cfg, opts, reg := s.env.Config, s.opts, s.env.NetworkState
	// Spec 2026-10-09 D17: writes are open to every database writer, so the
	// ingress cannot start without the host's contract predicate — whether
	// or not an allowlist is configured. It is resolved before the runtime
	// consumer is built, so a refusal tears nothing down.
	ingressWriters, ok := reg.(registry.WriterAccess)
	if !ok || isNil(ingressWriters) {
		return errors.New("storage_integrity.ingress requires a registry that implements WriterAccess (contract isDatabaseWriter)")
	}
	admissionConsumer := opts.AdmissionConsumer
	if cfg.StorageIntegrity.Runtime.Enabled {
		if admissionConsumer != nil {
			return fmt.Errorf("storage_integrity.runtime.enabled cannot be combined with simodule.Options.AdmissionConsumer")
		}
		consumer, guard, err := buildStorageIntegrityRuntimeConsumer(cfg.StorageIntegrity.Runtime, s.state, s.static, opts.Runtime)
		if err != nil {
			return err
		}
		if opts.WriteMeter != nil {
			consumer.SetWriteMeter(opts.WriteMeter)
		}
		consumer.SetAccountBudgetRetryAfter(cfg.StorageIntegrity.Ingress.AccountBudgetRetryAfter.Duration)
		admissionConsumer = consumer
		s.runtime = consumer
		out.Teardown = consumer.Close
		out.PreServe = func(ctx context.Context) error {
			if err := startStorageIntegrityRuntime(ctx, consumer, guard, s.static != nil, opts.Runtime.RecoveryGate); err != nil {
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
		ingressSchemas, err = resolveTableSchemas(opts.TableSchemas, reg, "storage_integrity.ingress")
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
		ClientLanesEnabled:   opts.ClientLanes,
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
		"client_lanes_port", opts.ClientLanes != nil,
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
	cfg := env.Config
	if prereq := errors.Join(cfg.StorageIntegrity.Agent.InlineValuesPrerequisiteErrors(cfg.Materialize.Enabled)...); prereq != nil {
		return nil, prereq
	}
	return &storageIntegrityAgent{cfg: cfg, opts: m.opts, newEvaluator: m.newEvaluator}, nil
}

// storageIntegrityAgent is the storage-integrity module in one agent build.
type storageIntegrityAgent struct {
	cfg          *config.Config
	opts         Options
	newEvaluator inlineValuesEvaluatorBuilder
}

// Contribute builds the read-mode injector, the statement plugin and the replica
// read failover, each independent of the others.
func (a *storageIntegrityAgent) Contribute(env module.AgentChainEnv) (module.AgentContribution, error) {
	cfg := a.cfg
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
	cfg := a.cfg
	stmtSigner, err := siauth.StatementSignerFor(env.Signer)
	if err != nil {
		return fmt.Errorf("storage_integrity.agent: %w", err)
	}
	var reg registry.Registry
	if a.opts.TableSchemas == nil {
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
// connection to the endpoint of the session.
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
	statuses, fromRegistry, err := resolveAgentTableStatuses(opts.TableSchemas, reg)
	if err != nil {
		return sistatement.Options{}, "", err
	}
	discovery := sinetwork.PortsOf(reg).Discovery
	if discovery != nil && fromRegistry {
		statuses = sinetwork.NewCachedTableStatuses(statuses, agentTableStatusCacheTTL, agentTableStatusFailureTTL, nil)
	}
	pinned := cfg.Agent.Upstream != ""
	var hosting registry.DatabaseHosting
	if h, ok := reg.(registry.DatabaseHosting); ok && !isNil(h) {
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
		ClientLanesEnabled: opts.ClientLanes,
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

// storageIntegrityRewriterOptions derives the rewriter's SI options: the args
// source over the table-state port (nil when storage integrity is disabled)
// and the host read-state port, the default read mode, and whether the signed
// INSERT lane (ingress) is on. The source is built in both cases; with storage
// integrity disabled it builds no block.
func storageIntegrityRewriterOptions(cfg *config.Config, rs sirewrite.ReadState, state sitable.TableState) rewriter.StorageIntegrityOptions {
	return rewriter.StorageIntegrityOptions{
		Enabled:           state != nil,
		Args:              sirewrite.NewArgsSource(sirewrite.ArgsOptions{Enabled: state != nil, TableState: state, ReadState: rs}),
		DefaultReadMode:   rewriter.ReadMode(cfg.StorageIntegrity.Read.DefaultMode),
		InsertLaneEnabled: cfg.StorageIntegrity.Ingress.Enabled,
	}
}

// storageIntegrityInternalListenWarning returns the operator warnings for the
// Spec I D6 peer and privileged-operator boundaries, or an empty string when
// neither applies.
//
// A peer-trusted remote() loopback carries SQL already rewritten by its origin;
// running the rewriter again could double-prefix physical names, so the
// rewrite bypass is deliberate. sireserved's peer rules refuse every mention
// of a reserved name there (spec 2026-10-14 §14) and every object-carrier
// callable with a computed argument (Plan S3-C4 K48), but they are a lexical
// guard, so network isolation of the internal port remains the corresponding
// control.
func storageIntegrityInternalListenWarning(cfg *config.Config) string {
	if !cfg.StorageIntegrity.IsEnabled() {
		return ""
	}
	var warnings []string
	if cfg.InternalListen != "" {
		warnings = append(warnings, "storage_integrity: peer-trusted sessions arriving on internal_listen bypass storage-integrity rewrite; the reserved-name guard refuses any mention of the "+reservedDatabaseNames()+" databases and of "+rewriter.DefaultReservedRowIDColumn+" there, string literals included, and every object-carrier table function called with a computed argument, but it is a lexical guard, so internal_listen MUST still be reachable only from trusted peer subnets")
	}
	if count := len(cfg.Auth.PlatformOperatorAddresses); count > 0 {
		warnings = append(warnings, fmt.Sprintf("storage_integrity: %d platform-operator addresses use the raw-SQL bypass for SI tables; the operator guard conservatively rejects every %s / _hg_row_id mention (including ordinary columns and string literals), Identifier placeholders, any backslash-bearing literal or quoted identifier, and local-catalog object-carrier callables regardless of arguments; use a direct ClickHouse connection for physical access",
			count, reservedDatabaseNames()))
	}
	return strings.Join(warnings, "; ")
}

// reservedDatabaseNames renders the storage-integrity reserved databases for
// operator-facing messages, so they cannot drift from reservedns.Databases.
func reservedDatabaseNames() string {
	return strings.Join(reservedns.Databases(), " / ")
}

// resolveTableSchemas selects the declared-schema source used to bind SI
// statement envelopes. Routing-only Registry implementations may omit schema
// content, so embedders can supply the narrower interface independently.
func resolveTableSchemas(injected sinetwork.TableSchemas, reg registry.Registry, feature string) (sinetwork.TableSchemas, error) {
	if injected != nil {
		return injected, nil
	}
	if schemas := sinetwork.PortsOf(reg).Schemas; schemas != nil {
		return schemas, nil
	}
	return nil, fmt.Errorf("%s requires a NetworkState that implements sinetwork.TableSchemas (YAML source or host-injected state); set simodule.Options.TableSchemas explicitly otherwise", feature)
}

// resolveAgentTableStatuses selects the agent's per-INSERT table status source
// (spec 2026-09-24 §10.2): a host-injected declared-schema source, then a
// registry that answers sentio_getStorageIntegrityTableStatus (RpcNetworkState),
// then a registry with declared schemas (the YAML table_schemas fixture). A
// declared-schema source reports its declared tables Active and every other
// table Ordinary. fromRegistry reports the second case, where every answer
// is a lookup worth caching; callers must not compare interfaces to find it
// out, since a host registry's dynamic type may not be comparable.
func resolveAgentTableStatuses(injected sinetwork.TableSchemas, reg registry.Registry) (statuses sinetwork.TableStatuses, fromRegistry bool, err error) {
	if injected != nil {
		return sinetwork.TableStatusesFromSchemas(injected), false, nil
	}
	ports := sinetwork.PortsOf(reg)
	if ports.Statuses != nil {
		return ports.Statuses, true, nil
	}
	if ports.Schemas != nil {
		return sinetwork.TableStatusesFromSchemas(ports.Schemas), false, nil
	}
	return nil, false, fmt.Errorf("storage_integrity.agent requires a table status source: an RPC network state (sentio_getStorageIntegrityTableStatus), a YAML table_schemas fixture, or simodule.Options.TableSchemas")
}

// agentTableStatusCacheTTL bounds how long the agent reuses a table status
// answer: a burst of INSERTs costs one lookup (spec 2026-10-09 §6.4).
const agentTableStatusCacheTTL = 5 * time.Second

// agentTableStatusFailureTTL bounds how long a failed status lookup is
// reused (final review M4): an indexer that does not answer the status method
// costs three RPCs per INSERT without it. It is as short as the success TTL,
// not infoFailureTTL's minute: a failed lookup sends an INSERT into an Active
// table unsigned, which the server refuses as retryable, so a long negative
// entry would turn one transient failure into a minute of refusals.
const agentTableStatusFailureTTL = 5 * time.Second

// agentSwitchTimeout bounds one upstream switch: the hosting lookups, the
// dial and the replayed handshake. It is 10s, or the dial timeout plus 5s
// when that is longer.
func agentSwitchTimeout(dialTimeout time.Duration) time.Duration {
	return max(10*time.Second, dialTimeout+5*time.Second)
}

// defaultAgentStateBase is the running platform's default agent state base.
func defaultAgentStateBase() (string, bool) {
	home, _ := os.UserHomeDir()
	return config.DefaultAgentStateBase(runtime.GOOS, os.Getenv, home)
}

// probeWritableDir creates dir when missing and proves the agent can write
// there: MkdirAll alone accepts an existing read-only directory, after which
// every SI INSERT would fail at its first lazy open. Every lane and seq file
// lives below dir, so this is the startup check for all of them.
func probeWritableDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create state_dir %s: %w", dir, err)
	}
	f, err := os.CreateTemp(dir, ".housegate-write-probe-*")
	if err != nil {
		return fmt.Errorf("state_dir %s is not writable by the agent: %w", dir, err)
	}
	name := f.Name()
	syncErr := f.Sync()
	closeErr := f.Close()
	removeErr := os.Remove(name)
	if err := errors.Join(syncErr, closeErr, removeErr); err != nil {
		return fmt.Errorf("state_dir %s is not writable by the agent: %w", dir, err)
	}
	return nil
}

// validNetworkDirName refuses a network id that is not exactly one path
// element: the id comes from the hosting indexer and names a state directory.
func validNetworkDirName(networkID string) error {
	if networkID == "" || networkID == "." || networkID == ".." || strings.ContainsAny(networkID, `/\`) {
		return fmt.Errorf("network id %q cannot name a state directory", networkID)
	}
	return nil
}

// agentLanesLabel describes storage_integrity.agent.lanes for the startup log.
func agentLanesLabel(lanes string) string {
	if lanes == "off" {
		return "off"
	}
	return "auto (a client lane once the hosting indexer reports client lanes enabled)"
}

// buildAgentReplicaFailover returns the agent's replica read failover (spec
// 2026-10-14 §11, Plan S3-C4 K46), or nil. It exists only when the agent
// discovers its upstreams (no agent.upstream pin) through a network state that
// answers replica-host discovery, which only the RPC source does: a pinned
// upstream, a YAML file and a host-injected in-memory state keep every relay
// exactly as before.
func buildAgentReplicaFailover(cfg *config.Config, env module.AgentChainEnv) (plugin.UpstreamFailover, error) {
	if cfg.Agent.Upstream != "" || (!env.HostNetworkState && !cfg.NetworkState.IsRpcSource()) {
		return nil, nil
	}
	reg, err := env.NetworkState()
	if err != nil {
		return nil, err
	}
	// The agent's one replica-hosts cache lives in this value, as long as the
	// failover policy that holds it.
	discovery := sinetwork.PortsOf(reg).ReplicaHosts
	if discovery == nil {
		return nil, nil
	}
	return &sinetwork.ReplicaFailover{Discovery: discovery, Databases: reg, Topology: reg}, nil
}
