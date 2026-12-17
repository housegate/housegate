package simodule

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/module"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/plugins/materialize"
	"github.com/housegate/housegate/pkg/plugins/sistatement"
	"github.com/housegate/housegate/pkg/siconfig"
)

// TestBuildAgent_InlineValuesPrerequisites calls the module itself: housegate.New
// refuses some of these configurations in Config.Validate already.
func TestBuildAgent_InlineValuesPrerequisites(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		mutate     func(*config.Config)
	}{
		{"materializer disabled", "requires materialize.enabled", func(c *config.Config) { c.Materialize.Enabled = false }},
		{"statement lane disabled", "requires storage_integrity.agent.enabled", func(c *config.Config) {
			siconfig.Update(c, func(si *siconfig.StorageIntegrityConfig) { si.Agent.Enabled = false })
		}},
		{"timeout too small", "evaluation timeout", func(c *config.Config) {
			siconfig.Update(c, func(si *siconfig.StorageIntegrityConfig) {
				si.Agent.InlineValues.EvaluationTimeout.Duration = time.Millisecond
			})
		}},
		{"row bound missing", "max rows", func(c *config.Config) {
			siconfig.Update(c, func(si *siconfig.StorageIntegrityConfig) { si.Agent.InlineValues.MaxRows = 0 })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := agentSICfg(t)
			cfg.Materialize.Enabled = true
			siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Agent.InlineValues.Enabled = true })
			env := agentEnv(t, housegate.Options{Config: cfg})
			tc.mutate(cfg)
			m, err := New(Options{TableSchemas: inMemorySchemas(network.NewInMemoryNetworkState())}).BeginAgent(module.AgentEnv{Config: cfg})
			if err == nil {
				var contributed module.AgentContribution
				if contributed, err = m.Contribute(env); err == nil {
					contributed.Teardown()
				}
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("build error=%v, want %q", err, tc.want)
			}
		})
	}
	// What core refuses before the module contributes.
	for _, tc := range []struct {
		name, want string
		mutate     func(*config.Config)
	}{
		{"signer missing", "private_key_hex", func(c *config.Config) { c.Agent.PrivateKeyHex = "" }},
		{"selector unavailable", "network_state", func(c *config.Config) { c.Agent.Upstream = ""; c.NetworkState.Source = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := agentSICfg(t)
			enableMaterializer(t, cfg)
			siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Agent.InlineValues.Enabled = true })
			tc.mutate(cfg)
			bs, err := build(housegate.Options{Config: cfg}, Options{TableSchemas: inMemorySchemas(network.NewInMemoryNetworkState())})
			if err == nil {
				bs.teardown()
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("build error=%v, want %q", err, tc.want)
			}
		})
	}
}

type recordingInlineEvaluator struct{ closeCalls int }

func (*recordingInlineEvaluator) Evaluate(context.Context, sistatement.ValuesEvaluation) ([][]proto.InputColumn, error) {
	return nil, errors.New("unused evaluator")
}
func (e *recordingInlineEvaluator) Close() error { e.closeCalls++; return nil }

func TestBuildAgent_InlineValuesLifecycleAndSelectedEndpoint(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(map[bool]string{false: "normal teardown", true: "failed build"}[failed], func(t *testing.T) {
			cfg := agentSICfg(t)
			enableMaterializer(t, cfg)
			siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Agent.InlineValues.Enabled = true })
			cfg.Agent.Upstream = ""
			if failed {
				siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Agent.NetworkID = "" })
			}
			e := &recordingInlineEvaluator{}
			var capturedDial func(context.Context, string) (net.Conn, error)
			bs, err := buildWithEvaluator(housegate.Options{Config: cfg, NetworkState: network.NewInMemoryNetworkState()}, Options{TableSchemas: inMemorySchemas(network.NewInMemoryNetworkState())},
				func(dial func(context.Context, string) (net.Conn, error), signer auth.Signer) inlineValuesEvaluator {
					if signer == nil {
						t.Fatal("evaluator signer missing")
					}
					capturedDial = dial
					return e
				})
			if failed {
				if err == nil || !strings.Contains(err.Error(), "network id is required") {
					t.Fatalf("build error=%v", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if e.closeCalls != 0 {
					t.Fatal("evaluator closed before teardown")
				}
				// Empty topology makes Selector.Pick fail. The helper callback
				// must instead dial the supplied, already selected endpoint.
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer listener.Close()
				if err := listener.(*net.TCPListener).SetDeadline(time.Now().Add(time.Second)); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				conn, err := capturedDial(ctx, listener.Addr().String())
				if err != nil {
					t.Fatalf("dial selected address: %v", err)
				}
				defer conn.Close()
				accepted, err := listener.Accept()
				if err != nil {
					t.Fatal(err)
				}
				accepted.Close()
				if got := conn.(interface{ UpstreamAddress() string }).UpstreamAddress(); got != listener.Addr().String() {
					t.Fatalf("endpoint identity=%q", got)
				}
				canceled, cancelNow := context.WithCancel(context.Background())
				cancelNow()
				if _, err := capturedDial(canceled, listener.Addr().String()); !errors.Is(err, context.Canceled) {
					t.Fatalf("dial ignored cancellation: %v", err)
				}
				bs.teardown()
			}
			if e.closeCalls != 1 {
				t.Fatalf("evaluator close calls = %d, want 1", e.closeCalls)
			}
		})
	}
}

func TestBuildAgent_InlineValuesDisabledDoesNotBuildEvaluator(t *testing.T) {
	cfg := agentSICfg(t)
	called := false
	bs, err := buildWithEvaluator(housegate.Options{Config: cfg}, Options{TableSchemas: inMemorySchemas(network.NewInMemoryNetworkState())},
		func(func(context.Context, string) (net.Conn, error), auth.Signer) inlineValuesEvaluator {
			called = true
			return &recordingInlineEvaluator{}
		})
	if err != nil {
		t.Fatal(err)
	}
	bs.teardown()
	if called {
		t.Fatal("disabled inline lane constructed evaluator")
	}
}

func TestBuildAgent_InlineValuesHelperPreservesConfiguredAccountContext(t *testing.T) {
	const owner = "0xABCDEFabcdefABCDEFabcdefABCDEFabcdefABCD"
	for _, tc := range []struct {
		name, owner     string
		driver, enabled bool
	}{
		{"default", "", false, true},
		{"owner", owner, false, true},
		{"driver", "", true, true},
		{"owner and driver", owner, true, true},
		{"disabled", owner, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := agentSICfg(t)
			enableMaterializer(t, cfg)
			cfg.Agent.Owner, cfg.Agent.Driver = tc.owner, tc.driver
			siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Agent.InlineValues.Enabled = tc.enabled })
			seen := make(chan *chproto.Query, 1)
			serveErr := make(chan error, 1)
			stop := make(chan struct{})
			defer close(stop)
			builtEvaluator := false
			bs, err := buildWithEvaluator(housegate.Options{Config: cfg}, Options{TableSchemas: inMemorySchemas(buildTestStorageIntegrityNetworkState())},
				func(_ func(context.Context, string) (net.Conn, error), signer auth.Signer) inlineValuesEvaluator {
					builtEvaluator = true
					return sistatement.NewUpstreamValuesEvaluator(func(context.Context, string) (net.Conn, error) {
						client, server := net.Pipe()
						go func() {
							defer server.Close()
							err := serveInlineAccountContext(server, seen)
							serveErr <- err
							if err == nil {
								// Keep the pooled connection alive through the
								// evaluator's successful deadline reset/release.
								<-stop
							}
						}()
						return client, nil
					}, signer)
				})
			if err != nil {
				t.Fatal(err)
			}
			defer bs.teardown()
			chain := bs.chains["agent"]
			var si *sistatement.Plugin
			for _, p := range chain.QueryPlugins {
				if p, ok := p.(*sistatement.Plugin); ok {
					si = p
				}
			}
			if si == nil {
				t.Fatal("sistatement missing")
			}
			client, peer := net.Pipe()
			defer peer.Close()
			sess := chsession.New(1, client)
			defer sess.Close()
			upClient, upPeer := net.Pipe()
			defer upPeer.Close()
			up := chproto.NewCodec(namedConn{upClient, "selected:9000"}, chproto.DirToUpstream)
			up.SetRevision(54460)
			if err := sess.BindUpstream(context.Background(), up); err != nil {
				t.Fatal(err)
			}
			sess.State().ClientRevision = 54460
			sess.State().SetUpstreamHello(&chproto.ClientHello{ProtocolVersion: 54460, User: "writer", Database: "tenant"})
			sql := "INSERT INTO tenant.events VALUES (1, 'eu')"
			qctx := &plugin.QueryContext{Session: sess, Query: &chproto.Query{Body: sql, ID: "original"}, Values: map[string]any{plugin.ValuesKeyMaterialized: "noop"}}
			if err := si.OnQuery(context.Background(), qctx); err != nil {
				t.Fatal(err)
			}
			if !tc.enabled {
				if builtEvaluator || len(seen) != 0 || qctx.SynthesizedInsert != nil || qctx.Query.Body != sql {
					t.Fatal("disabled inline behavior changed")
				}
				return
			}
			if !builtEvaluator || qctx.SynthesizedInsert == nil {
				t.Fatal("enabled inline lane did not evaluate")
			}
			if err := <-serveErr; err != nil {
				t.Fatal(err)
			}
			q := <-seen
			settings := map[string]string{}
			for _, s := range q.Settings {
				if _, exists := settings[s.Key]; exists {
					t.Fatalf("duplicate helper setting %s", s.Key)
				}
				settings[s.Key] = s.Value
				if (s.Key == auth.PayerSettingKey || s.Key == auth.DriverSettingKey) && !s.Custom {
					t.Fatalf("context setting not Custom: %+v", s)
				}
			}
			wantPayer, wantDriver := "", ""
			if tc.owner != "" {
				wantPayer = "'" + tc.owner + "'"
			}
			if tc.driver {
				wantDriver = "'1'"
			}
			if settings[auth.PayerSettingKey] != wantPayer || settings[auth.DriverSettingKey] != wantDriver {
				t.Fatalf("configured owner/driver lost before helper wire: payer=%q driver=%q, want %q/%q", settings[auth.PayerSettingKey], settings[auth.DriverSettingKey], wantPayer, wantDriver)
			}
			signer, err := auth.NewRelaySigner(cfg.Agent.PrivateKeyHex)
			if err != nil {
				t.Fatal(err)
			}
			validator := auth.NewEthValidator([]string{signer.Address()}, time.Minute, true, false, signer.Address(), nil)
			result, err := validator.ValidateQuery(context.Background(), auth.QueryMeta{SQL: q.Body, Settings: settings})
			if err != nil || result.IsDriver != tc.driver {
				t.Fatalf("helper auth context=%+v, err=%v", result, err)
			}
		})
	}
}

// serveInlineAccountContext decodes the real helper Query from its Native wire.
func serveInlineAccountContext(conn net.Conn, seen chan<- *chproto.Query) error {
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return err
	}
	srv := chproto.NewCodec(conn, chproto.DirFromClient)
	pkt, err := srv.ReadPacket(uint64(chproto.ClientHelloCode))
	if err != nil {
		return err
	}
	hello, ok := pkt.Decoded.(*chproto.ClientHello)
	if !ok {
		return fmt.Errorf("hello type %T", pkt.Decoded)
	}
	revision := int(hello.ProtocolVersion)
	srv.SetRevision(revision)
	if err := srv.WriteServerHello(&chproto.ServerHello{Name: "fake", Major: 25, Minor: 8, Revision: revision, Timezone: "UTC", DisplayName: "fake"}); err != nil {
		return err
	}
	if chproto.SupportsAddendum(revision) {
		if _, err := srv.NegotiateAddendum(chproto.AddendumOpts{ProposedRecv: "notchunked", ProposedSend: "notchunked"}); err != nil {
			return err
		}
	}
	pkt, err = srv.ReadPacket(uint64(chproto.ClientQueryCode))
	if err != nil {
		return err
	}
	q, ok := pkt.Decoded.(*chproto.Query)
	if !ok {
		return fmt.Errorf("query type %T", pkt.Decoded)
	}
	if _, err := srv.ReadPacket(); err != nil {
		return err
	}
	seen <- q
	id, region := &proto.ColUInt64{}, &proto.ColStr{}
	id.Append(1)
	region.Append("eu")
	var b proto.Buffer
	b.PutUVarInt(uint64(proto.ServerCodeData))
	b.PutString("")
	if err := (proto.Block{Rows: 1, Columns: 2}).EncodeBlock(&b, revision, proto.Input{{Name: "id", Data: id}, {Name: "region", Data: region}}); err != nil {
		return err
	}
	if err := srv.WriteRawPacket(b.Buf); err != nil {
		return err
	}
	var end proto.Buffer
	end.PutUVarInt(uint64(proto.ServerCodeEndOfStream))
	return srv.WriteRawPacket(end.Buf)
}

func TestBuildAgent_OptionalMaterializerFailureDisablesInlineValues(t *testing.T) {
	cfg := agentSICfg(t)
	cfg.Materialize.Enabled, cfg.Materialize.Engine, cfg.Materialize.Optional = true, "native", true
	cfg.Materialize.NativeLibraryPath = filepath.Join(t.TempDir(), "missing") // cannot be loaded
	siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Agent.InlineValues.Enabled = true })
	built := 0
	evaluator := func(func(context.Context, string) (net.Conn, error), auth.Signer) inlineValuesEvaluator {
		built++
		return &recordingInlineEvaluator{}
	}
	bs, err := buildWithEvaluator(housegate.Options{Config: cfg}, Options{TableSchemas: inMemorySchemas(network.NewInMemoryNetworkState())}, evaluator)
	if err != nil {
		t.Fatalf("an optional materializer must not fail startup: %v", err)
	}
	bs.teardown()
	if built != 0 {
		t.Fatal("inline VALUES is on without a materializer")
	}

	cfg.Materialize.Optional = false
	if bs, err := buildWithEvaluator(housegate.Options{Config: cfg}, Options{TableSchemas: inMemorySchemas(network.NewInMemoryNetworkState())}, evaluator); err == nil {
		bs.teardown()
		t.Fatal("an explicit materializer must stay fail-fast")
	}
}

// Final review I3 (ruling): the materializer the quickstart enables for the
// inline VALUES lane rewrites only the statements that lane's classifier
// recognises as an inline VALUES INSERT. A row-generating SELECT or
// INSERT ... SELECT keeps its per-row values. An explicit
// materialize.enabled keeps rewriting every agent query.
func TestBuildAgent_ImplicitMaterializerRewritesOnlyInlineValues(t *testing.T) {
	const (
		selectRand   = "SELECT rand() FROM numbers(3)"
		insertSelect = "INSERT INTO t SELECT generateUUIDv4() FROM src"
		inlineValues = "INSERT INTO t VALUES (now())"
	)
	for _, tc := range []struct {
		name      string
		implicit  bool
		untouched []string
		rewritten map[string]string
	}{
		{"implicit", true, []string{selectRand, insertSelect}, map[string]string{
			inlineValues: "INSERT INTO t VALUES ('2026-10-09 00:00:00')",
		}},
		{"explicit", false, nil, map[string]string{
			selectRand:   "SELECT 42 FROM numbers(3)",
			insertSelect: "INSERT INTO t SELECT '00000000-0000-0000-0000-000000000001' FROM src",
			inlineValues: "INSERT INTO t VALUES ('2026-10-09 00:00:00')",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := agentSICfg(t)
			service := enableMaterializer(t, cfg)
			// The quickstart's -si-inline-values auto sets both.
			cfg.Materialize.Optional, cfg.Materialize.Implicit = tc.implicit, tc.implicit
			siconfig.Update(cfg, func(si *siconfig.StorageIntegrityConfig) { si.Agent.InlineValues.Enabled = true })
			bs, err := buildWithEvaluator(housegate.Options{Config: cfg}, Options{TableSchemas: inMemorySchemas(network.NewInMemoryNetworkState())},
				func(func(context.Context, string) (net.Conn, error), auth.Signer) inlineValuesEvaluator {
					return &recordingInlineEvaluator{}
				})
			if err != nil {
				t.Fatalf("buildAgent: %v", err)
			}
			defer bs.teardown()
			chain := bs.chains["agent"]
			var mp *materialize.Plugin
			for _, p := range chain.QueryPlugins {
				if p, ok := p.(*materialize.Plugin); ok {
					mp = p
				}
			}
			if mp == nil {
				t.Fatal("materialize plugin missing from the agent chain")
			}
			run := func(sql string) string {
				qctx := &plugin.QueryContext{Query: &chproto.Query{Body: sql}}
				if err := mp.OnQuery(context.Background(), qctx); err != nil {
					t.Fatalf("OnQuery(%q): %v", sql, err)
				}
				return qctx.Query.Body
			}
			for _, sql := range tc.untouched {
				if got := run(sql); got != sql {
					t.Errorf("%q rewritten to %q; the implicit materializer must leave it untouched", sql, got)
				}
			}
			for sql, want := range tc.rewritten {
				if got := run(sql); got != want {
					t.Errorf("%q -> %q, want %q", sql, got, want)
				}
			}
			for _, sql := range service.statements() {
				for _, untouched := range tc.untouched {
					if sql == untouched {
						t.Errorf("materializer was called for %q", sql)
					}
				}
			}
		})
	}
}
