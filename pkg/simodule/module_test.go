package simodule

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/cluster"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/module"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/siconfig"
	"github.com/housegate/housegate/pkg/sinetwork"
	"github.com/housegate/housegate/pkg/sitable"
)

// eventLog records the startup log messages, and what else a test adds, in one
// order. No test that uses it may run in parallel with another one.
type eventLog struct {
	mu     sync.Mutex
	events []string
	lines  []string // the log lines with their fields
}

// captureEvents sends the default logger to the returned log until t ends.
func captureEvents(t *testing.T) *eventLog {
	t.Helper()
	l := &eventLog{}
	previous := log.Default()
	log.SetDefault(log.New(l))
	t.Cleanup(func() { log.SetDefault(previous) })
	return l
}

func (l *eventLog) add(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

// take returns the events since the last take.
func (l *eventLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	events := l.events
	l.events = nil
	return events
}

func (l *eventLog) Enabled(context.Context, slog.Level) bool { return true }

func (l *eventLog) Handle(_ context.Context, r slog.Record) error {
	line := r.Message
	r.Attrs(func(a slog.Attr) bool {
		line += fmt.Sprintf(" %s=%v", a.Key, a.Value)
		return true
	})
	l.add(r.Message)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, line)
	return nil
}

func (l *eventLog) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *eventLog) WithGroup(string) slog.Handler      { return l }

// TestBuild_StartupLogLines pins the log lines of a server and of an agent with
// their fields, and how often each appears, but not their order.
func TestBuild_StartupLogLines(t *testing.T) {
	events := captureEvents(t)
	check := func(t *testing.T, want ...string) {
		t.Helper()
		events.mu.Lock()
		got := events.lines
		events.lines = nil
		events.mu.Unlock()
		for i := range got {
			// The plugin lists the types of a map in no fixed order.
			if before, _, ok := strings.Cut(got[i], " subscribed_types="); ok {
				got[i] = before + " subscribed_types"
			}
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("startup log\n got %s\nwant %s", strings.Join(got, "\n     "), strings.Join(want, "\n     "))
		}
	}
	t.Run("server", func(t *testing.T) {
		opts := allPluginsServer(t)
		opts.Config.UpstreamGrantsCheck.Mode = "off"
		opts.Config.Observability.Collector.Enabled = false
		opts.Config.Upstream, opts.Cluster = "", fakeCluster{}
		check(t)
		bs, err := opts.build()
		if err != nil {
			t.Fatal(err)
		}
		check(t,
			"Ethereum signature auth enabled allowed_addresses=0 allow_no_auth=false indexer_address= platform_operator_addresses=0",
			"network state loaded source=",
			"permission gate enabled writer_predicate=contract",
			"storage_integrity: no read-state port wired; unsafe_latest reads will be refused",
			storageIntegrityInternalListenWarning(opts.Config)+" internal_listen=127.0.0.1:0",
			"rewriter table-reference policy verified",
			"storage-integrity rewriter build verified",
			"table-reference guard enabled mode=enforce rewriter_configured=true",
			"indexing_usage enabled reporter_injected=false",
			"concurrency limiter enabled per_user_quota=0 timeout=1m0s fail_open=true",
			"storage-integrity reserved-name guard enabled",
			"storage-integrity peer guard enabled physical_database=phys",
			"lthash commitment plugin enabled (MVP)",
			"storage-integrity table-state gate enabled table_state=injected",
			"storage_integrity ingress enabled network_id=testnet-v2 requires_table_snapshot=true declared_schema_source=false allowed_addresses=0 denied_addresses=0 max_token_age=1m0s request_timeout=5s max_payload_bytes=67108864 runtime_enabled=false client_lanes_port=false account_quota_mode=off",
			"commitgate enabled observers=3 subscribed_types",
			"upstream grants check: off",
		)
		bs.teardown()
	})
	t.Run("agent", func(t *testing.T) {
		ignoreHostConfig(t)
		cfg := agentSIConfig(t)
		cfg.Agent.Upstream = ""
		enableMaterializer(t, cfg)
		siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) {
			si.Agent.NetworkID = "test-net"
			si.Agent.Lanes = "off"
			si.Agent.ReadMode = "safe"
			si.Agent.InlineValues.Enabled = true
		})
		rpc, err := network.NewRpcNetworkState("http://source.example:10003", network.RpcOptions{})
		if err != nil {
			t.Fatal(err)
		}
		check(t)
		bs, err := build(housegate.Options{Config: cfg, NetworkState: rpcStateHost{rpc}}, Options{})
		if err != nil {
			t.Fatal(err)
		}
		signer := agentSignerAddress(t, cfg)
		check(t,
			"connected to rewriter service service_addr="+cfg.Materialize.ServiceAddr,
			"agent materialize enabled engine=grpc implicit=false scope=every query",
			"agent proxy mode: signing queries with NetworkState upstream auto-discovery signer_address="+signer+" routing_account="+signer+" network_state_source= endpoint_tls=false endpoint_signer_mode=false",
			"agent read mode injected on SELECTs read_mode=safe",
			"storage_integrity agent inline VALUES enabled evaluation_timeout=10s max_rows=65536",
			"storage_integrity agent statement plugin enabled network_id=test-net discovery=true state_dir="+siconfig.Of(cfg).Agent.StateDir+" lanes=off max_inflight_per_lane=16 writer_precheck=true upstream_switch=true max_payload_bytes=67108864",
			"agent replica read failover enabled: a read its owner refuses as quarantined, or a session whose owner cannot be reached, moves to a host serving the owner's copy network_state_source=",
		)
		bs.teardown()
	})
}

// probingRewriter fails the storage-integrity probe.
type probingRewriter struct {
	siProbeStubRewriterFactory
	err error
}

func (f probingRewriter) ProbeStorageIntegrityBuild(context.Context) error { return f.err }

// TestBuildServer_RefusalPrecedenceUnchanged breaks two checks at once for
// neighbours that the module calls separate: the first one is reported.
func TestBuildServer_RefusalPrecedenceUnchanged(t *testing.T) {
	tableSet := func(o *processOptions) {
		siconfig.Update(o.Config, func(si *siconfig.StorageIntegrityConfig) { si.Tables = []string{"tenant.events"} })
	}
	readMode := func(o *processOptions) {
		siconfig.Update(o.Config, func(si *siconfig.StorageIntegrityConfig) { si.Read.DefaultMode = "unsafe_latest" })
	}
	badRewriter := func(o *processOptions) { o.Rewriter = probingRewriter{err: errors.New("probe mismatch")} }
	// Nothing listens there.
	noRedis := func(o *processOptions) { o.RedisClients, o.Config.ConcurrencyLimit.RedisAddr = nil, "127.0.0.1:1" }
	badCluster := func(o *processOptions) { o.Config.Shard = &cluster.ShardConfig{Name: "empty"} }
	// The in-memory network state without its writer predicate. The permission
	// gate, which asks for it first, keeps to the stored bitmap.
	noWriters := func(o *processOptions) {
		o.Config.Auth.WriterPredicate = "bitmap"
		o.NetworkState = registryOnly{network.NewInMemoryNetworkState()}
	}
	noContractWriters := func(o *processOptions) { o.NetworkState = registryOnly{network.NewInMemoryNetworkState()} }
	noConsumer := func(o *processOptions) { o.SI.AdmissionConsumer = nil }
	nilConsumer := func(o *processOptions) { o.SI.AdmissionConsumer = (*recordingAdmissionConsumer)(nil) }
	badQuota := func(o *processOptions) {
		siconfig.Update(o.Config, func(si *siconfig.StorageIntegrityConfig) { si.Ingress.AccountQuota.Mode = "nonsense" })
	}
	nextModule := func(o *processOptions) {
		o.Modules = []housegate.Module{&refusingModule{err: errors.New("the next module refuses")}}
	}
	badRelayKey := func(o *processOptions) { o.Config.RelayPrivateKeyHex = "not a key" }

	for _, tc := range []struct {
		name          string
		first, second func(*processOptions)
		want          string
	}{
		{"relay key, table set", badRelayKey, tableSet, "failed to create relay signer"},
		{"writer predicate, table set", noContractWriters, tableSet, "auth.writer_predicate: contract"},
		{"table set, ingress writers", tableSet, noWriters, "configure exactly one table-set source"},
		{"table set, read mode", tableSet, readMode, "configure exactly one table-set source"},
		{"read mode, rewriter probe", readMode, badRewriter, "default_mode unsafe_latest requires"},
		{"rewriter probe, ingress writers", badRewriter, noWriters, "probe mismatch"},
		{"rewriter probe, cluster", badRewriter, badCluster, "probe mismatch"},
		{"cluster, ingress writers", badCluster, noWriters, "failed to create cluster manager"},
		{"redis, ingress writers", noRedis, noWriters, "concurrency limiter redis"},
		{"ingress writers, admission consumer", noWriters, noConsumer, "requires a registry that implements WriterAccess"},
		{"admission consumer, the next module", noConsumer, nextModule, "admission consumer is required"},
		{"typed-nil admission consumer, the next module", nilConsumer, nextModule, "admission consumer is required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := allPluginsServer(t)
			tc.second(&opts)
			tc.first(&opts)
			bs, err := opts.build()
			if err == nil {
				bs.teardown()
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}

	// Config.Validate refuses this quota before a build starts, so the module is
	// asked for it without housegate.
	for _, tc := range []struct {
		name          string
		first, second func(*processOptions)
		want          string
	}{
		{"admission consumer, account quota", noConsumer, badQuota, "admission consumer is required"},
		{"typed-nil admission consumer, account quota", nilConsumer, badQuota, "admission consumer is required"},
		{"account quota", badQuota, badQuota, "storage_integrity.ingress.account_quota"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := allPluginsServer(t)
			tc.second(&opts)
			tc.first(&opts)
			m, err := New(opts.SI).BeginServer(module.ServerEnv{Config: opts.Config, NetworkState: opts.NetworkState})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := m.Contribute(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

// runtimeServerOptions are the options of a router-only server with the
// storage-integrity runtime over one configured table.
func runtimeServerOptions(t *testing.T) processOptions {
	t.Helper()
	ignoreHostConfig(t)
	signer, err := auth.NewRelaySigner(testRelayKeyHex)
	if err != nil {
		t.Fatal(err)
	}
	cfg := minimalRouterOnlyCfg(t)
	cfg.Observability.Collector.Enabled = false
	enableStorageIntegrityRuntimeTestConfig(t, cfg, signer)
	return processOptions{housegate.Options{
		Config:       cfg,
		NetworkState: network.NewInMemoryNetworkState(),
		Rewriter:     siProbeStubRewriterFactory{},
	}, Options{Runtime: StorageIntegrityRuntimeOptions{
		ArbiterIngressClient: &rootArbiterIngressClient{},
		SourcePreparer:       &rootRecordingPreparer{},
		PayloadWriter:        &rootRecordingPayloadWriter{},
		MergeGuard:           &recordingBuildMergeGuard{},
		TableSchemas:         bpSchemas(),
	}}}
}

// TestBuildServer_PreServeStartsTheStorageIntegrityRuntime: the module starts the
// runtime with what the build decided. A merge guard that fails stops a server
// with configured tables, and the host's recovery gate defers the drain.
func TestBuildServer_PreServeStartsTheStorageIntegrityRuntime(t *testing.T) {
	events := captureEvents(t)
	run := func(t *testing.T, opts processOptions) (logged []string, err error) {
		bs, err := opts.build()
		if err != nil {
			t.Fatal(err)
		}
		defer bs.teardown()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		events.take()
		err = bs.server.PreServe(ctx)
		return events.take(), err
	}

	logged, err := run(t, runtimeServerOptions(t))
	if want := []string{"storage_integrity durable intake recovery completed", "storage_integrity merge guard asserted"}; err != nil || !slices.Equal(logged, want) {
		t.Errorf("preServe = %v and logs %q, want %q", err, logged, want)
	}

	opts := runtimeServerOptions(t)
	opts.SI.Runtime.MergeGuard = &recordingBuildMergeGuard{err: errors.New("merges are on")}
	if _, err := run(t, opts); err == nil || !strings.Contains(err.Error(), "storage_integrity.merge_guard") {
		t.Errorf("preServe = %v, want the merge guard to stop a server with configured tables", err)
	}

	opts = runtimeServerOptions(t)
	opts.SI.Runtime.RecoveryGate = func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	logged, err = run(t, opts)
	if err != nil || len(logged) == 0 || logged[0] != "storage_integrity durable intake records restored; the drain waits for the host's recovery gate" {
		t.Errorf("preServe = %v and logs %q, want the drain to wait for the gate", err, logged)
	}
}

// TestStorageIntegrityModule_FailedContributeClosesTheRuntime: a module that
// returns an error returns no Teardown, so it closes the runtime itself.
func TestStorageIntegrityModule_FailedContributeClosesTheRuntime(t *testing.T) {
	opts := runtimeServerOptions(t)
	cfg := opts.Config
	opts.SI.WriteMeter = recordingMeter{}
	siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) {
		si.Ingress.AccountBudgetRetryAfter.Duration = 7 * time.Second
	})
	begin := func() *storageIntegrityServer {
		sm, err := New(opts.SI).BeginServer(module.ServerEnv{Config: cfg, NetworkState: opts.NetworkState})
		if err != nil {
			t.Fatal(err)
		}
		return sm.(*storageIntegrityServer)
	}

	ok := begin()
	contributed, err := ok.Contribute()
	if err != nil {
		t.Fatal(err)
	}
	if ok.runtime == nil || ok.runtime.backgroundClosed {
		t.Fatal("a successful Contribute must leave the runtime open")
	}
	if ok.runtime.meter == nil || ok.runtime.accountBudgetRetryAfter != 7*time.Second {
		t.Errorf("meter = %v, budget retry-after = %s; want the host's meter and the configured 7s", ok.runtime.meter, ok.runtime.accountBudgetRetryAfter)
	}
	contributed.Teardown()
	if !ok.runtime.backgroundClosed {
		t.Fatal("Teardown left the runtime open")
	}

	siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Ingress.AccountQuota.Mode = "nonsense" })
	failed := begin()
	contributed, err = failed.Contribute()
	if err == nil || !strings.Contains(err.Error(), "account_quota") {
		t.Fatalf("err = %v, want the account quota refusal", err)
	}
	if failed.runtime == nil || !failed.runtime.backgroundClosed {
		t.Fatal("a failed Contribute left the runtime open")
	}
	if contributed.Teardown != nil {
		t.Fatal("a failed Contribute returned a Teardown as well")
	}
}

// fakeCluster is a cluster of the host that has no connection.
type fakeCluster struct{}

func (fakeCluster) GetConnection(context.Context) (*cluster.PooledConn, error) {
	return nil, errors.New("no connection")
}
func (fakeCluster) HasReplica(string) bool { return false }

// TestModule_ContributesTheRefusalHooks: every process with the module keeps a
// session on a refusal of the ingress and marks the refusals of signed
// statements, with storage integrity on or off, because the refusal may come
// from another housegate.
func TestModule_ContributesTheRefusalHooks(t *testing.T) {
	ignoreHostConfig(t)
	if name := New(Options{}).Name(); name != "storage-integrity" {
		t.Errorf("Name() = %q, want the name that the refusals of core give", name)
	}
	agentOff := agentSIConfig(t)
	siconfig.Update(agentOff, func(si *siconfig.StorageIntegrityConfig) { si.Agent.Enabled = false })
	for name, opts := range map[string]processOptions{
		"server":                        {Options: housegate.Options{Config: minimalRouterOnlyCfg(t)}},
		"server with storage integrity": allPluginsServer(t),
		"agent":                         {Options: housegate.Options{Config: agentOff}},
		"agent with storage integrity":  {Options: housegate.Options{Config: agentSIConfig(t), NetworkState: newDiscoveringState("itest-net")}},
	} {
		t.Run(name, func(t *testing.T) {
			if opts.NetworkState == nil {
				opts.NetworkState = network.NewInMemoryNetworkState()
			}
			bs, err := opts.build()
			if err != nil {
				t.Fatal(err)
			}
			defer bs.teardown()
			keeps, mark := bs.server.KeepsSessionOnException, bs.server.MarkPreInputRefusal
			if bs.chains["agent"] != nil {
				keeps, mark = bs.agent.KeepsSessionOnException, bs.agent.MarkPreInputRefusal
			}
			if keeps == nil || mark == nil {
				t.Fatalf("KeepsSessionOnException set = %v, MarkPreInputRefusal set = %v; want both", keeps != nil, mark != nil)
			}
			backpressure := &chproto.Exception{Code: proto.Error(chproto.CodeTooManyParts), Message: "storage_integrity: back-pressure: retry later"}
			native := &chproto.Exception{Code: proto.Error(chproto.CodeTooManyParts), Message: "Too many parts (300)"}
			if !keeps(backpressure) || keeps(native) {
				t.Error("KeepsSessionOnException does not tell an ingress refusal from a ClickHouse one")
			}
			refusal := errors.New("refused")
			signed := &chproto.Query{Settings: []proto.Setting{{Key: auth.StatementTokenSettingKey, Value: "'tok'", Custom: true}}}
			if !chproto.IsSeqUnspent(mark(signed, refusal)) || chproto.IsSeqUnspent(mark(&chproto.Query{}, refusal)) {
				t.Error("MarkPreInputRefusal must mark the refusals of signed statements and only those")
			}
		})
	}
}

// TestModule_GrantsReadOnlyDatabases: the databases follow storage integrity and
// replica copies, and replica copies mean nothing without storage integrity.
func TestModule_GrantsReadOnlyDatabases(t *testing.T) {
	ignoreHostConfig(t)
	for _, tc := range []struct {
		enabled, copies bool
		want            []string
	}{
		{false, false, nil},
		{false, true, nil},
		{true, false, []string{"hg_safe", "hg_unsafe"}},
		{true, true, []string{"hg_safe", "hg_unsafe", "hg_replica"}},
	} {
		cfg := minimalRouterOnlyCfg(t)
		cfg.UpstreamGrantsCheck.ReplicaCopies = tc.copies
		if tc.enabled {
			siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Tables = []string{"tenant.events"} })
		}
		bs, err := build(housegate.Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState(), Rewriter: siProbeStubRewriterFactory{}}, Options{})
		if err != nil {
			t.Fatal(err)
		}
		bs.teardown()
		if got := bs.server.GrantsReadOnlyDatabases; !slices.Equal(got, tc.want) {
			t.Errorf("enabled = %v, replica copies = %v: read-only databases %q, want %q", tc.enabled, tc.copies, got, tc.want)
		}
	}
}

// TestNew_NilPointersCountAsNotSet: a host may pass a nil pointer of its own type
// in a port, whose first method call would panic.
func TestNew_NilPointersCountAsNotSet(t *testing.T) {
	m := New(Options{
		AdmissionConsumer: (*recordingAdmissionConsumer)(nil),
		ReadState:         (*buildRecordingReadState)(nil),
		TableSchemas:      (*sinetwork.InMemorySchemas)(nil),
		TableState:        (*sitable.Static)(nil),
		WriteMeter:        (*recordingMeter)(nil),
	}).(*storageIntegrityModule)
	if o := m.opts; o.AdmissionConsumer != nil || o.ReadState != nil || o.TableSchemas != nil || o.TableState != nil || o.WriteMeter != nil {
		t.Errorf("options = %+v, want none set", o)
	}
	set := Options{AdmissionConsumer: &recordingAdmissionConsumer{}, ReadState: buildFakeReadState{}, TableSchemas: inMemorySchemas(network.NewInMemoryNetworkState()), TableState: sitable.NewFake(sitable.Pending), WriteMeter: recordingMeter{}}
	if o := New(set).(*storageIntegrityModule).opts; o.AdmissionConsumer != set.AdmissionConsumer || o.ReadState != set.ReadState || o.TableSchemas != set.TableSchemas || o.TableState != set.TableState || o.WriteMeter != set.WriteMeter {
		t.Errorf("options = %+v, want those of the host", o)
	}
}

// TestModule_UsesTheReadStateAndTheSchemasOfTheHost: the rewriter asks the host's
// read state for the parts to exclude, and the injected schemas stand in for a
// registry that declares none, for configured tables and for an ingress without
// storage integrity.
func TestModule_UsesTheReadStateAndTheSchemasOfTheHost(t *testing.T) {
	ignoreHostConfig(t)
	begin := func(cfg *config.Config, o Options) (module.ServerModule, error) {
		return New(o).BeginServer(module.ServerEnv{Config: cfg, NetworkState: newWriterRegistryOnly()})
	}
	schemas := inMemorySchemas(buildTestStorageIntegrityNetworkState())

	cfg := minimalRouterOnlyCfg(t)
	siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Tables = []string{"tenant.events"} })
	reads := &buildRecordingReadState{}
	sm, err := begin(cfg, Options{ReadState: reads})
	if err != nil {
		t.Fatal(err)
	}
	pass, err := sm.RewriterOptions().Args.Begin(context.Background(), "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pass.First(rewriter.ReadModeUnsafeLatest); err != nil {
		t.Fatal(err)
	}
	if _, err := pass.Second(rewriter.ReadModeUnsafeLatest, []string{"tenant.events"}); err != nil || !slices.Equal(reads.calls, []string{"tenant.events"}) {
		t.Errorf("the read state was asked for %q, %v; want tenant.events", reads.calls, err)
	}

	siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) {
		si.Ingress.Enabled = true
		si.Ingress.NetworkID = "testnet-v2"
	})
	if _, err := begin(cfg, Options{}); err == nil || !strings.Contains(err.Error(), "simodule.Options.TableSchemas") {
		t.Errorf("configured tables without a declared-schema source: %v", err)
	}
	sm, err = begin(cfg, Options{TableSchemas: schemas})
	if err != nil {
		t.Fatalf("configured tables with injected schemas: %v", err)
	}
	if table, _ := sm.(*storageIntegrityServer).state.Current().Schema("tenant.events"); len(table.Schema.Columns) != 2 {
		t.Errorf("schema = %+v, want the injected one", table)
	}

	siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Tables = nil })
	sm, err = begin(cfg, Options{TableSchemas: schemas, AdmissionConsumer: &recordingAdmissionConsumer{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sm.Contribute(); err != nil {
		t.Errorf("an ingress without storage integrity with injected schemas: %v", err)
	}
}

// TestModule_IsReleasedWhenTheBuildFailsAfterIt fails the build after the module
// contributed: the runtime of a server is closed, and the client_seq counter of
// an agent, which holds a file lock on the state directory, is free again.
func TestModule_IsReleasedWhenTheBuildFailsAfterIt(t *testing.T) {
	refused := errors.New("the next module refuses")
	t.Run("server", func(t *testing.T) {
		opts := runtimeServerOptions(t)
		opts.Modules = []housegate.Module{&refusingModule{err: refused}}
		m := &capturingServerModule{Module: New(opts.SI)}
		if _, err := buildWith(opts.Options, m); !errors.Is(err, refused) {
			t.Fatalf("err = %v, want %v", err, refused)
		}
		if m.server.runtime == nil || !m.server.runtime.backgroundClosed {
			t.Error("the runtime of the failed build is open")
		}
	})
	t.Run("agent", func(t *testing.T) {
		ignoreHostConfig(t)
		cfg := agentSIConfig(t)
		siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) {
			si.Agent.NetworkID = "test-net"
			si.Agent.Lanes = "off" // opens the counter at build
			si.Agent.InlineValues.Enabled = true
		})
		enableMaterializer(t, cfg)
		host := housegate.Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState()}
		failing := host
		failing.Modules = []housegate.Module{&refusingModule{err: refused}}
		evaluator := &recordingInlineEvaluator{}
		newEvaluator := func(func(context.Context, string) (net.Conn, error), auth.Signer) inlineValuesEvaluator {
			return evaluator
		}
		if _, err := buildWithEvaluator(failing, Options{}, newEvaluator); !errors.Is(err, refused) {
			t.Fatalf("err = %v, want %v", err, refused)
		}
		if evaluator.closeCalls != 1 {
			t.Errorf("evaluator closed %d times, want once", evaluator.closeCalls)
		}
		bs, err := buildWithEvaluator(host, Options{}, newEvaluator)
		if err != nil {
			t.Fatalf("a second build on the same state directory: %v", err)
		}
		bs.teardown()
	})
}

// capturingServerModule keeps the server half of the module.
type capturingServerModule struct {
	module.Module
	server *storageIntegrityServer
}

func (m *capturingServerModule) BeginServer(env module.ServerEnv) (module.ServerModule, error) {
	sm, err := m.Module.BeginServer(env)
	if err == nil {
		m.server = sm.(*storageIntegrityServer)
	}
	return sm, err
}

// TestAgentModule_DialsThroughTheEnvironment: the helper queries of inline VALUES
// and the switch to the hosting indexer carry the agent's tokens, so neither
// dials on its own: core decides about TLS.
func TestAgentModule_DialsThroughTheEnvironment(t *testing.T) {
	ignoreHostConfig(t)
	cfg := agentSIConfig(t)
	cfg.Agent.Upstream = ""
	siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) {
		si.Agent.NetworkID = "test-net"
		si.Agent.InlineValues.Enabled = true
	})
	cfg.Materialize.Enabled = true
	reg := network.NewInMemoryNetworkState()
	env := agentEnv(t, housegate.Options{Config: cfg, NetworkState: reg})
	var dialed []string
	refused := errors.New("dialed through the environment")
	env.DialUpstream = func(_ context.Context, address string) (*chproto.Codec, error) {
		dialed = append(dialed, address)
		return nil, refused
	}

	var evaluatorDial func(context.Context, string) (net.Conn, error)
	m := New(Options{}).(*storageIntegrityModule)
	m.newEvaluator = func(dial func(context.Context, string) (net.Conn, error), _ auth.Signer) inlineValuesEvaluator {
		evaluatorDial = dial
		return &recordingInlineEvaluator{}
	}
	am, err := m.BeginAgent(module.AgentEnv{Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	contributed, err := am.Contribute(env)
	if err != nil {
		t.Fatal(err)
	}
	defer contributed.Teardown()
	if _, err := evaluatorDial(context.Background(), "evaluator:1"); err != refused {
		t.Errorf("the evaluator dialed on its own: %v", err)
	}
	siOpts, _, err := agentStatementOptions(cfg, Options{}, env, reg, "0xaa")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := siOpts.Dial(context.Background(), "switch:2"); err != refused {
		t.Errorf("the switch dialed on its own: %v", err)
	}
	if !slices.Equal(dialed, []string{"evaluator:1", "switch:2"}) {
		t.Errorf("dialed %q", dialed)
	}
}

// TestNew_RefusesStorageIntegrityConfigWithoutModule: a host that links the
// configuration of storage integrity but forgot to pass the module gets no
// process for a setting that needs it. Without the setting the same host starts.
func TestNew_RefusesStorageIntegrityConfigWithoutModule(t *testing.T) {
	ignoreHostConfig(t)
	const module = ` is set, but no module in Options.Modules provides it: it needs the module "storage-integrity" of pkg/simodule`
	si := func(change func(*siconfig.StorageIntegrityConfig)) func(*config.Config) {
		return func(c *config.Config) { siconfig.Update(c, change) }
	}
	on := true
	ingress := func(c *siconfig.StorageIntegrityConfig) { c.Ingress.Enabled, c.Ingress.NetworkID = true, "testnet-v2" }
	for _, tc := range []struct {
		name  string
		agent bool
		set   func(*config.Config)
		want  string
	}{
		{"enabled", false, si(func(c *siconfig.StorageIntegrityConfig) { c.Enabled = &on }), "storage_integrity.enabled" + module},
		{"tables", false, si(func(c *siconfig.StorageIntegrityConfig) { c.Tables = []string{"tenant.events"} }), "storage_integrity.enabled" + module},
		{"ingress", false, si(ingress), "storage_integrity.ingress.enabled" + module},
		{"enabled and ingress", false, si(func(c *siconfig.StorageIntegrityConfig) { ingress(c); c.Enabled = &on }), "storage_integrity.enabled" + module},
		{"lthash", false, func(c *config.Config) { siconfig.SetLtHash(c, siconfig.LtHashConfig{Enabled: true}) }, "lthash.enabled" + module + `, with the plugin "lthash"`},
		{"agent", true, si(func(c *siconfig.StorageIntegrityConfig) {
			c.Agent.Enabled, c.Agent.RequireNetworkState, c.Agent.StateDir = true, false, t.TempDir()
		}), "storage_integrity.agent.enabled" + module + `, with the plugin "sistatement"`},
		{"agent read mode", true, si(func(c *siconfig.StorageIntegrityConfig) { c.Agent.ReadMode = "safe" }), "storage_integrity.agent.read_mode" + module + `, with the plugin "si_read_mode"`},
	} {
		cfg := config.Default()
		cfg.Listen, cfg.MetricsListen, cfg.RedisDefaultAddr = "127.0.0.1:0", "127.0.0.1:0", "127.0.0.1:1"
		if tc.agent {
			cfg.Agent.Mode, cfg.Agent.Upstream, cfg.Agent.PrivateKeyHex = true, "127.0.0.1:1", testRelayKeyHex
		}
		host := housegate.Options{Config: &cfg, NetworkState: network.NewInMemoryNetworkState()}
		_, teardown, err := housegate.BuildChains(host)
		if err != nil {
			t.Fatalf("%s: without the setting: %v", tc.name, err)
		}
		teardown()
		tc.set(&cfg)
		_, teardown, err = housegate.BuildChains(host)
		if err == nil {
			teardown()
		}
		if err == nil || err.Error() != tc.want {
			t.Errorf("%s: %v, want %s", tc.name, err, tc.want)
		}
	}
}
