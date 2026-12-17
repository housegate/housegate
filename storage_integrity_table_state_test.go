package housegate

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/plugins/commitgate"
	"github.com/housegate/housegate/pkg/plugins/rewrite"
	"github.com/housegate/housegate/pkg/plugins/sireserved"
	"github.com/housegate/housegate/pkg/plugins/sitablestate"
	"github.com/housegate/housegate/pkg/plugins/storageintegrity"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/sinetwork"
	"github.com/housegate/housegate/pkg/sitable"
	"github.com/housegate/housegate/pkg/sitable/querysnapshot"
	"github.com/housegate/housegate/pkg/sqlmeta"
)

func boolPtr(v bool) *bool { return &v }

func TestResolveStorageIntegrityTableState(t *testing.T) {
	fake := sitable.NewFake(sitable.Pending)
	for _, tc := range []struct {
		name     string
		enabled  *bool
		tables   []string
		injected sitable.TableState
		wantErr  string
		static   bool
		dynamic  bool
	}{
		{name: "disabled"},
		{name: "disabled with an injected state", injected: fake, wantErr: "requires storage_integrity.enabled: true"},
		{name: "tables default to enabled and static", tables: []string{"db1.t"}, static: true},
		{name: "explicit switch with an injected state", enabled: boolPtr(true), injected: fake, dynamic: true},
		{name: "both sources", enabled: boolPtr(true), tables: []string{"db1.t"}, injected: fake, wantErr: "not both"},
		{name: "neither source", enabled: boolPtr(true), wantErr: "requires a table-set source"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := minimalServerCfg(t)
			cfg.StorageIntegrity.Enabled = tc.enabled
			cfg.StorageIntegrity.Tables = tc.tables
			state, static, err := resolveStorageIntegrityTableState(Options{Config: cfg, StorageIntegrityTableState: tc.injected}, network.NewInMemoryNetworkState())
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case tc.static:
				if static == nil || state != sitable.TableState(static) || state.Current().Lookup("db1", "t").Status != sitable.Active {
					t.Fatalf("state = %v static = %v, want Static with db1.t Active", state, static)
				}
			case tc.dynamic:
				if static != nil || state != sitable.TableState(fake) {
					t.Fatalf("state = %v static = %v, want the injected state", state, static)
				}
			default:
				if state != nil || static != nil {
					t.Fatalf("disabled must return no state, got %v %v", state, static)
				}
			}
		})
	}
}

// TestStaticSchemasPreferTheRuntimeSet pins that sitable.Static serves the
// runtime's authoritative startup schemas when the host supplies them.
func TestStaticSchemasPreferTheRuntimeSet(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"net1.events"}
	opts := Options{Config: cfg, StorageIntegrityRuntime: StorageIntegrityRuntimeOptions{TableSchemas: bpSchemas()}}
	_, static, err := resolveStorageIntegrityTableState(opts, network.NewInMemoryNetworkState())
	if err != nil {
		t.Fatal(err)
	}
	table, ok := static.Current().Schema("net1.events")
	if !ok || table.Schema.PartitionBy != "region" || table.SchemaHash == "" {
		t.Fatalf("static schema = %+v ok=%v, want the runtime set's schema", table, ok)
	}
}

// TestBuildServer_InjectedTableStateEnablesTheSurface pins spec 2026-09-24
// §6.2: an explicit switch with an injected state and no tables wires the
// fail-closed rewrite plugin over that state and the reserved-name guard.
func TestBuildServer_InjectedTableStateEnablesTheSurface(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Enabled = boolPtr(true)
	fake := sitable.NewFake(sitable.Pending)
	bs, err := buildServer(Options{
		Config:                     cfg,
		NetworkState:               network.NewInMemoryNetworkState(),
		Rewriter:                   siProbeStubRewriterFactory{},
		StorageIntegrityTableState: fake,
	}, nil)
	if err != nil {
		t.Fatalf("build with an injected table state: %v", err)
	}
	defer bs.teardown()
	var rw *rewrite.Plugin
	guarded := false
	for _, candidate := range requireExternalChain(t, bs).QueryPlugins {
		switch typed := candidate.(type) {
		case *rewrite.Plugin:
			rw = typed
		case *sireserved.Plugin:
			guarded = true
		}
	}
	if rw == nil || rw.Extension == nil || rw.FailOpenOnUnavailable || rw.RequiredStorageIntegrityContractVersion != rewriter.StorageIntegrityContractV2 {
		t.Fatalf("rewrite plugin = %+v, want fail-closed V2 over the injected state", rw)
	}
	// The extension takes each query's snapshot from the injected state.
	qctx := &plugin.QueryContext{}
	rw.Extension.BeginQuery(context.Background(), qctx)
	if got := querysnapshot.From(qctx); got == nil || got != fake.Current() {
		t.Fatalf("query snapshot = %v, want the injected state's current snapshot", got)
	}
	if !guarded {
		t.Fatal("an enabled deployment must wire the reserved-name guard")
	}
}

// TestBuildServer_TableStateGateWiring is spec 2026-09-24 §7.1: sitablestate
// runs after rewrite and before the SI ingress and commitgate.
func TestBuildServer_TableStateGateWiring(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Enabled = boolPtr(true)
	cfg.StorageIntegrity.Ingress.Enabled = true
	cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"
	cfg.StorageIntegrity.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
	fake := sitable.NewFake(sitable.Pending)
	bs, err := buildServer(Options{
		Config:                            cfg,
		NetworkState:                      network.NewInMemoryNetworkState(),
		Rewriter:                          siProbeStubRewriterFactory{},
		StorageIntegrityTableState:        fake,
		StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
	}, nil)
	if err != nil {
		t.Fatalf("build with an injected table state: %v", err)
	}
	defer bs.teardown()
	rewriteAt, gateAt, ingressAt, commitAt := -1, -1, -1, -1
	for i, candidate := range requireExternalChain(t, bs).QueryPlugins {
		switch candidate.(type) {
		case *rewrite.Plugin:
			rewriteAt = i
		case *sitablestate.Plugin:
			gateAt = i
		case *storageintegrity.Plugin:
			ingressAt = i
		case *commitgate.Plugin:
			commitAt = i
		}
	}
	if !(rewriteAt >= 0 && rewriteAt < gateAt && gateAt < ingressAt && ingressAt < commitAt) {
		t.Fatalf("plugin order rewrite=%d sitablestate=%d ingress=%d commitgate=%d, want strictly increasing", rewriteAt, gateAt, ingressAt, commitAt)
	}
}

func TestBuildServer_DisabledWiresNoTableStateGate(t *testing.T) {
	bs, err := buildServer(Options{
		Config:       minimalServerCfg(t),
		NetworkState: network.NewInMemoryNetworkState(),
		Rewriter:     stubRewriterFactory{},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer bs.teardown()
	for _, candidate := range requireExternalChain(t, bs).QueryPlugins {
		if _, ok := candidate.(*sitablestate.Plugin); ok {
			t.Fatal("a disabled deployment must not wire sitablestate")
		}
		if p, ok := candidate.(*rewrite.Plugin); ok && p.Extension != nil {
			t.Fatal("a disabled deployment must not give the rewrite plugin a storage-integrity extension")
		}
	}
}

// registryOnly exposes only registry.Registry, hiding the declared-schema
// view the in-memory state also implements.
type registryOnly struct{ registry.Registry }

// writerRegistryOnly is registryOnly plus registry.WriterAccess, which an
// enabled ingress requires at startup (spec 2026-10-09 D17).
type writerRegistryOnly struct {
	registry.Registry
	registry.WriterAccess
}

func newWriterRegistryOnly() writerRegistryOnly {
	ns := network.NewInMemoryNetworkState()
	return writerRegistryOnly{Registry: ns, WriterAccess: ns}
}

// TestBuildServer_EnabledIngressNeedsNoDeclaredSchemaSource pins spec
// 2026-09-24 §9.1: with storage integrity enabled the ingress binds the
// query snapshot's schema, so it needs no sinetwork.TableSchemas source; the
// disabled ingress still does.
func TestBuildServer_EnabledIngressNeedsNoDeclaredSchemaSource(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Enabled = boolPtr(true)
	cfg.StorageIntegrity.Ingress.Enabled = true
	cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"
	cfg.StorageIntegrity.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
	bs, err := buildServer(Options{
		Config:                            cfg,
		NetworkState:                      newWriterRegistryOnly(),
		Rewriter:                          siProbeStubRewriterFactory{},
		StorageIntegrityTableState:        sitable.NewFake(sitable.Pending),
		StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
	}, nil)
	if err != nil {
		t.Fatalf("an enabled ingress must build without a declared-schema source: %v", err)
	}
	bs.teardown()

	cfg.StorageIntegrity.Enabled = nil
	_, err = buildServer(Options{
		Config:                            cfg,
		NetworkState:                      newWriterRegistryOnly(),
		Rewriter:                          stubRewriterFactory{},
		StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "implements sinetwork.TableSchemas") {
		t.Fatalf("err = %v, want the disabled ingress to require a declared-schema source", err)
	}
}

// TestBuildServer_EnabledIngressRequiresSnapshotAndIgnoresDeclaredSchemas pins
// that an enabled build hands the ingress no declared-schema source even when
// the NetworkState offers one, and requires every query's snapshot.
func TestBuildServer_EnabledIngressRequiresSnapshotAndIgnoresDeclaredSchemas(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Enabled = boolPtr(true)
	cfg.StorageIntegrity.Ingress.Enabled = true
	cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"
	cfg.StorageIntegrity.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
	ns := network.NewInMemoryNetworkState()
	var _ sinetwork.TableSchemas = inMemorySchemas(ns) // the declared source is available
	bs, err := buildServer(Options{
		Config:                            cfg,
		NetworkState:                      ns,
		Rewriter:                          siProbeStubRewriterFactory{},
		StorageIntegrityTableState:        sitable.NewFake(sitable.Pending),
		StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer bs.teardown()
	var ingress *storageintegrity.Plugin
	for _, candidate := range requireExternalChain(t, bs).QueryPlugins {
		if p, ok := candidate.(*storageintegrity.Plugin); ok {
			ingress = p
		}
	}
	if ingress == nil {
		t.Fatal("the enabled build did not wire the ingress")
	}
	if !ingress.RequiresTableSnapshot() {
		t.Fatal("an enabled build must require the table-state snapshot")
	}
	if ingress.ResolvesDeclaredSchemas() {
		t.Fatal("an enabled build must not give the ingress a declared-schema source")
	}
}

// TestStaticIngressRequiresADeclaredSchemaSource pins final ruling I3: static
// tables with the ingress enabled and no runtime schema set refuse startup
// when no declared-schema source can be resolved, as before the dynamic table
// set; a single table missing its declaration only warns.
func TestStaticIngressRequiresADeclaredSchemaSource(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"db1.t"}
	cfg.StorageIntegrity.Ingress.Enabled = true
	cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"

	_, _, err := resolveStorageIntegrityTableState(Options{Config: cfg}, registryOnly{network.NewInMemoryNetworkState()})
	if err == nil || !strings.Contains(err.Error(), "implements sinetwork.TableSchemas") {
		t.Fatalf("err = %v, want startup refused without a declared-schema source", err)
	}

	_, static, err := resolveStorageIntegrityTableState(Options{Config: cfg}, network.NewInMemoryNetworkState())
	if err != nil {
		t.Fatalf("a resolvable source with an undeclared table must only warn: %v", err)
	}
	if table, _ := static.Current().Schema("db1.t"); table.SchemaHash != "" {
		t.Fatalf("an undeclared table must stay schema-less, got %+v", table)
	}

	cfg.StorageIntegrity.Ingress.Enabled = false
	if _, _, err := resolveStorageIntegrityTableState(Options{Config: cfg}, registryOnly{network.NewInMemoryNetworkState()}); err != nil {
		t.Fatalf("without the ingress no declared-schema source is needed: %v", err)
	}
}

// TestBuildServer_StaticIngressWithoutDeclaredSchemasFailsFast is the same
// rule through buildServer: startup fails instead of refusing every signed
// INSERT later.
func TestBuildServer_StaticIngressWithoutDeclaredSchemasFailsFast(t *testing.T) {
	cfg := minimalServerCfg(t)
	cfg.StorageIntegrity.Tables = []string{"db1.t"}
	cfg.StorageIntegrity.Ingress.Enabled = true
	cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"
	cfg.StorageIntegrity.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
	bs, err := buildServer(Options{
		Config:                            cfg,
		NetworkState:                      registryOnly{network.NewInMemoryNetworkState()},
		Rewriter:                          siProbeStubRewriterFactory{},
		StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
	}, nil)
	if err == nil {
		bs.teardown()
		t.Fatal("buildServer succeeded, want startup refused without a declared-schema source")
	}
	if !strings.Contains(err.Error(), "implements sinetwork.TableSchemas") {
		t.Fatalf("err = %v, want the declared-schema source error", err)
	}
}

// TestBuildServer_ThreadsTheClientLanesPortToTheIngress pins that the host's
// Options.StorageIntegrityClientLanes reaches the SI ingress, and that a host
// without the port leaves laned statement ids refused (spec 2026-10-09 §6.1).
func TestBuildServer_ThreadsTheClientLanesPortToTheIngress(t *testing.T) {
	for _, tc := range []struct {
		name string
		port func() bool
		want bool
	}{
		{name: "no port", port: nil, want: false},
		{name: "port reports disabled", port: func() bool { return false }, want: false},
		{name: "port reports enabled", port: func() bool { return true }, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := minimalServerCfg(t)
			cfg.StorageIntegrity.Enabled = boolPtr(true)
			cfg.StorageIntegrity.Ingress.Enabled = true
			cfg.StorageIntegrity.Ingress.NetworkID = "testnet-v2"
			cfg.StorageIntegrity.Ingress.AllowedAddresses = []string{"0x1111111111111111111111111111111111111111"}
			bs, err := buildServer(Options{
				Config:                            cfg,
				NetworkState:                      network.NewInMemoryNetworkState(),
				Rewriter:                          siProbeStubRewriterFactory{},
				StorageIntegrityTableState:        sitable.NewFake(sitable.Pending),
				StorageIntegrityAdmissionConsumer: &recordingAdmissionConsumer{},
				StorageIntegrityClientLanes:       tc.port,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer bs.teardown()
			var ingress *storageintegrity.Plugin
			for _, candidate := range requireExternalChain(t, bs).QueryPlugins {
				if p, ok := candidate.(*storageintegrity.Plugin); ok {
					ingress = p
				}
			}
			if ingress == nil {
				t.Fatal("the enabled build did not wire the ingress")
			}
			if got := ingress.ClientLanesEnabled(); got != tc.want {
				t.Fatalf("ingress.ClientLanesEnabled() = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestBuildRefusesReplicaReadsWithoutATableState: only a host-injected table
// state answers Replica (spec 2026-10-14 §11), so an in-flight counter is
// refused with the static table set and with storage integrity off.
func TestBuildRefusesReplicaReadsWithoutATableState(t *testing.T) {
	const want = "Options.StorageIntegrityReplicaReads requires Options.StorageIntegrityTableState"
	static := minimalServerCfg(t)
	static.StorageIntegrity.Tables = []string{"db1.t"}
	for name, cfg := range map[string]*config.Config{"static tables": static, "disabled": minimalServerCfg(t)} {
		_, err := buildServer(Options{
			Config:                       cfg,
			NetworkState:                 network.NewInMemoryNetworkState(),
			Rewriter:                     siProbeStubRewriterFactory{},
			StorageIntegrityReplicaReads: sitable.NewReplicaReads(),
		}, nil)
		if err == nil || err.Error() != want {
			t.Fatalf("%s: err = %v, want %q", name, err, want)
		}
	}
}

// TestBuildWiresReplicaReadsIntoSitablestate is clarification K44 of Plan
// S3-C4: the host's counter and its table state reach the table-state gate,
// which then admits a read of a copy whose fence the host opened and the
// current snapshot still serves, and ends it at query completion and at
// session close. Without a counter the chain is today's: the gate is a query
// plugin only.
func TestBuildWiresReplicaReadsIntoSitablestate(t *testing.T) {
	reads := sitable.NewReplicaReads()
	for _, tc := range []struct {
		name  string
		reads *sitable.ReplicaReads
		hooks int
	}{
		{name: "with a counter", reads: reads, hooks: 1},
		{name: "without a counter", hooks: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := minimalServerCfg(t)
			cfg.StorageIntegrity.Enabled = boolPtr(true)
			state := sitable.NewFake(sitable.Pending)
			bs, err := buildServer(Options{
				Config:                       cfg,
				NetworkState:                 network.NewInMemoryNetworkState(),
				Rewriter:                     siProbeStubRewriterFactory{},
				StorageIntegrityTableState:   state,
				StorageIntegrityReplicaReads: tc.reads,
			}, nil)
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			defer bs.teardown()
			chain := requireExternalChain(t, bs)
			var gate *sitablestate.Plugin
			for _, candidate := range chain.QueryPlugins {
				if typed, ok := candidate.(*sitablestate.Plugin); ok {
					gate = typed
				}
			}
			if gate == nil || gate.ReplicaReads != tc.reads {
				t.Fatalf("sitablestate = %+v, want the plugin with ReplicaReads %p", gate, tc.reads)
			}
			wantState := sitable.TableState(nil)
			if tc.reads != nil {
				wantState = state
			}
			if gate.TableState != wantState {
				t.Fatalf("sitablestate TableState = %v, want %v (the injected state, with a counter only)", gate.TableState, wantState)
			}
			completes, closes := 0, 0
			for _, candidate := range chain.QueryCompletePlugins {
				if candidate == plugin.QueryCompletePlugin(gate) {
					completes++
				}
			}
			for _, candidate := range chain.ClosePlugins {
				if candidate == plugin.ClosePlugin(gate) {
					closes++
				}
			}
			if completes != tc.hooks || closes != tc.hooks {
				t.Fatalf("sitablestate is %d complete and %d close plugins, want %d each", completes, closes, tc.hooks)
			}
			if tc.reads == nil {
				return
			}
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			sess := chsession.New(77, client)
			reads.ServeUntil("db2", time.Now().Add(time.Hour)) // the host holds db2's lease
			state.Set(sitable.Table{ID: "db2.a", Status: sitable.Replica, CopyTable: sitable.CopyTable("db2.a", 4), ReplicaOf: 2})
			snap := state.Current()
			qctx := &plugin.QueryContext{
				Session: sess, OriginalSQL: "SELECT * FROM db2.a", Query: &chproto.Query{Body: "SELECT * FROM db2.a"},
				StatementType:  sqlmeta.StatementTypeSelect,
				AccessedTables: []sqlmeta.AccessedTable{{OriginalDatabase: "db2", OriginalTable: "a", LogicalDatabase: "db2"}},
			}
			querysnapshot.Attach(qctx, snap)
			if err := gate.OnQuery(context.Background(), qctx); err != nil || reads.InFlight("db2") != 1 {
				t.Fatalf("OnQuery = %v, db2 in flight %d; want an allowed, counted read", err, reads.InFlight("db2"))
			}
			chain.OnQueryComplete(context.Background(), sess)
			if reads.InFlight("db2") != 0 {
				t.Fatalf("after the chain's OnQueryComplete db2 in flight = %d, want 0", reads.InFlight("db2"))
			}
		})
	}
}
