package siintegration

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/integration/testenv"
	siplugin "github.com/housegate/housegate/pkg/plugins/storageintegrity"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/siconfig"
	"github.com/housegate/housegate/pkg/simodule"
	sicore "github.com/housegate/housegate/pkg/storageintegrity"
)

// throttlingConsumer refuses the first admission the way the real ingress does
// under back-pressure, then accepts later admissions.
type throttlingConsumer struct {
	mu   sync.Mutex
	seen int
}

func (c *throttlingConsumer) ConsumeStorageIntegrityAdmission(_ context.Context, _ siplugin.Admission) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen++
	if c.seen > 1 {
		return nil
	}
	return &chproto.ClientError{
		Code:        chproto.CodeTooManyParts,
		Message:     "storage_integrity: back-pressure: hg_unsafe.db__si_events partition p_eu has 2400 active parts (soft limit 2400); retry later",
		Err:         sicore.ErrBackpressure,
		KeepSession: true,
	}
}

// Spec L D6 end-to-end acceptance: the official client receives Exception 252
// and continues to SELECT 42. ClickHouse 25.8 deliberately disconnects after
// any native INSERT Exception before its next --query, even when the server
// kept the stream framed; proxy's relay-level same-connection contract is
// therefore pinned separately by TestRelay_DeferredUpstreamBackpressure_*.
func TestStorageIntegrity_BackpressureKeepsTheClientSession(t *testing.T) {
	const networkID = "itest-net"
	bin := testenv.ClickHouseCLI(t)
	signer, err := auth.NewRelaySigner(testenv.AuthTestKey1)
	if err != nil {
		t.Fatal(err)
	}
	ch := testenv.OpenConn(t, chEnv.Addr)
	if err := ch.Exec(context.Background(),
		"CREATE TABLE IF NOT EXISTS "+siEventsPhysical()+" (id UInt64, region String) ENGINE = MergeTree ORDER BY id"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	consumer := &throttlingConsumer{}
	rewriterOpt := siTenantMock(t)
	server := testenv.StartServerProxy(t, chEnv.Addr,
		rewriterOpt,
		testenv.WithExtraDatabases(siTenantDB),
		testenv.AuthProxyConfig([]string{signer.Address()}, false),
		testenv.WithDatabasePermission(signer.Address(), siTenantDB, registry.DbAuthWrite),
		withDeclaredSchema(t, networkID),
		testenv.WithConfigMutator(func(cfg *config.Config) {
			// The physical database is configured, so the table-reference
			// guard's physical-database rule is live; the client writes the
			// logical siTenantDB and the mock maps it (spec 2026-09-26 G2).
			cfg.Rewriter.PhysicalDatabase = chEnv.Database
			siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) {
				si.Ingress.Enabled = true
				si.Ingress.AllowedAddresses = []string{signer.Address()}
				si.Ingress.NetworkID = networkID
			})
		}),
		withStorageIntegrity(simodule.Options{AdmissionConsumer: consumer}),
	)
	agentProxy := testenv.StartAgentProxy(t, testenv.AuthTestKey1, server.Addr,
		withStorageIntegrity(simodule.Options{}),
		withDeclaredSchema(t, networkID),
		testenv.WithConfigMutator(func(cfg *config.Config) {
			siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) {
				si.Agent.Enabled = true
				si.Agent.NetworkID = networkID
				si.Agent.StateDir = t.TempDir()
				si.Agent.RequireNetworkState = false
			})
		}),
	)

	// The SQL is fully qualified with the logical database, so leave
	// ClientHello.Database unset. The 25.8 client used by CI otherwise copies
	// --database into Query settings; that unsigned setting is correctly
	// refused before pressure admission.
	out, err := testenv.RunCLIMultiqueryIgnoreError(t, bin, agentProxy.Addr, "",
		"INSERT INTO "+siTenantDB+".si_events FORMAT CSVWithNames; SELECT 42", "id,region\n1,eu\n")
	if !strings.Contains(out, "252") && !strings.Contains(out, "TOO_MANY_PARTS") {
		t.Fatalf("client did not see exception 252 (exec err %v):\n%s", err, out)
	}
	if !strings.Contains(out, "back-pressure") {
		t.Fatalf("client did not see the back-pressure message:\n%s", out)
	}
	if !strings.Contains(out, "42") {
		t.Fatalf("the connection did not survive the throttle; follow-up query never ran (exec err %v):\n%s", err, out)
	}
	consumer.mu.Lock()
	seen := consumer.seen
	consumer.mu.Unlock()
	if seen != 1 {
		t.Fatalf("consumer saw %d admissions, want exactly the refused one", seen)
	}
}
