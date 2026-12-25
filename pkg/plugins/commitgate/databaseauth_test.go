package commitgate_test

import (
	"context"
	"encoding/hex"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/databaseauth"
	"github.com/housegate/housegate/pkg/ffifetch/ffitest"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/plugins/agent"
	"github.com/housegate/housegate/pkg/plugins/commitgate"
	"github.com/housegate/housegate/pkg/plugins/rewrite"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/sqlmeta"
)

type ddlObserver struct {
	commitgate.ArgsValidatorObserver
	kind sqlmeta.StatementType
}

func (*ddlObserver) HandlesDatabaseAuthorization() {}

func (o *ddlObserver) SubscribedTypes() []sqlmeta.StatementType {
	return []sqlmeta.StatementType{o.kind}
}

type nonceReader struct{}

func (nonceReader) ChainID(context.Context) (*big.Int, error) { return big.NewInt(31337), nil }
func (nonceReader) CallContract(context.Context, ethereum.CallMsg, *big.Int) ([]byte, error) {
	return make([]byte, 32), nil
}

// Only the observer receives the full signed SQL. The engine receives the body.
func TestDatabaseAuthorizationNative(t *testing.T) {
	ffitest.LibOrSkip(t)
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	signer, err := auth.NewRelaySigner(hex.EncodeToString(crypto.FromECDSA(key)))
	if err != nil {
		t.Fatal(err)
	}
	account := signer.Address()
	sidecar := agent.Plugin{Signer: signer}
	validator := auth.NewEthValidator([]string{account}, time.Minute, true, false, "", nil)
	for _, tc := range []struct {
		action    databaseauth.Action
		kind      sqlmeta.StatementType
		tableType string
		sql       string
	}{
		{databaseauth.CreateDatabase, sqlmeta.StatementTypeCreateDatabase, "", "CREATE DATABASE demo"},
		{databaseauth.DeleteDatabase, sqlmeta.StatementTypeDropDatabase, "", "DROP DATABASE demo"},
		{databaseauth.CreateTable, sqlmeta.StatementTypeCreateTable, "", "CREATE TABLE demo.foo (id UInt64) ENGINE = MergeTree ORDER BY id"},
		{databaseauth.CreateTable, sqlmeta.StatementTypeCreateTable, "user_si", "CREATE TABLE demo.foo (id UInt64) ENGINE = MergeTree ORDER BY id"},
		{databaseauth.Grant, sqlmeta.StatementTypeGrant, "", "GRANT SELECT ON demo.* TO `0x2222222222222222222222222222222222222222`"},
		{databaseauth.Revoke, sqlmeta.StatementTypeRevoke, "", "REVOKE SELECT ON demo.* FROM `0x2222222222222222222222222222222222222222`"},
	} {
		t.Run(tc.kind.String(), func(t *testing.T) {

			state := network.NewInMemoryNetworkState()
			if tc.action != databaseauth.CreateDatabase {
				state.DatabaseInfos["demo"] = network.DatabaseInfo{DatabaseId: "demo"}
				state.DatabasePermissions[network.AccountAddress(account)] = network.DatabasePermissions{"demo": registry.DbAuthOwner}
			}
			f, err := rewriter.NewSentioNetworkFactory(rewriter.Options{Engine: rewriter.EngineNative, PhysicalDatabase: "phys", Listen: ":9000"}, state)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			req := databaseauth.Request{ChainID: 31337, Contract: common.HexToAddress("0x1111111111111111111111111111111111111111"), Database: "demo", Action: tc.action, Deadline: time.Now().Add(time.Minute), MaxFee: big.NewInt(0)}
			if tc.action == databaseauth.CreateTable {
				req.Table = "foo"
				req.TableType = tc.tableType
			}
			if tc.action == databaseauth.Grant || tc.action == databaseauth.Revoke {
				req.Bits = 1
				req.Grantee = common.HexToAddress("0x2222222222222222222222222222222222222222")
			}
			prefix, err := req.SignPrefix(t.Context(), nonceReader{}, key)
			if err != nil {
				t.Fatal(err)
			}
			sql := prefix + tc.sql
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			session := chsession.New(1, client)

			q := &plugin.QueryContext{Session: session, OriginalSQL: sql, Query: &chproto.Query{Body: sql}, Values: make(map[string]any)}
			if err := sidecar.OnQuery(t.Context(), q); err != nil {
				t.Fatal(err)
			}
			meta := auth.QueryMeta{SQL: q.Query.Body, Settings: make(map[string]string)}
			for _, setting := range q.Query.Settings {
				meta.Settings[setting.Key] = setting.Value
			}
			identity, err := validator.ValidateQuery(t.Context(), meta)
			if err != nil || identity.Address != account {
				t.Fatalf("agent authorization: %v", err)
			}
			meta.SQL = tc.sql
			if _, err := validator.ValidateQuery(t.Context(), meta); err == nil {
				t.Fatal("query JWS did not bind authorization prefix")
			}
			session.State().Identity.UserID = identity.Address
			rw := &rewrite.Plugin{Factory: f}
			defer rw.OnClose(q.Session)
			q.Authenticated = true
			observer := &ddlObserver{kind: tc.kind}
			gate := commitgate.NewPlugin([]commitgate.Observer{observer})
			guard := &commitgate.AuthorizationGuard{Gate: gate, RewriteEnabled: true}
			chain := plugin.PluginChain{QueryPlugins: []plugin.QueryPlugin{guard, rw, gate}}
			if err := chain.OnQuery(t.Context(), q); err != nil {
				t.Fatal(err)
			}
			if q.Authorization == nil || q.Authorization.StatementSQL != tc.sql || q.Authorization.AcceptedSQL != q.Query.Body || strings.Contains(q.Query.Body, "sentio-dba") {
				t.Fatal("authorization reached the execution packet")
			}
			ev, ok := session.State().TakeCommitGateEvent().(*commitgate.Event)
			if !ok || ev.OriginalSQL != sql {
				t.Fatalf("expected original signed SQL in %v event, got %v", tc.kind, q.StatementType)
			}
		})
	}
}

type localDDL struct {
	commitgate.ArgsValidatorObserver
}

func (*localDDL) SubscribedTypes() []sqlmeta.StatementType {
	return []sqlmeta.StatementType{sqlmeta.StatementTypeCreateTable}
}
func (*localDDL) BeforeStatement(context.Context, *commitgate.Event) error {
	return commitgate.ErrAbortWithSuccess
}

type localAuthorizer struct{ localDDL }

func (*localAuthorizer) HandlesDatabaseAuthorization() {}

type hook func(*plugin.QueryContext) error

func (h hook) OnQuery(_ context.Context, q *plugin.QueryContext) error { return h(q) }

func TestDatabaseAuthorizationRequiresLocalConsumption(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	req := databaseauth.Request{ChainID: 31337, Contract: common.HexToAddress("0x1111111111111111111111111111111111111111"), Database: "demo", Action: databaseauth.CreateTable, Table: "foo", Deadline: time.Now().Add(time.Minute), MaxFee: big.NewInt(0)}
	const body = "CREATE TABLE demo.foo (id UInt64) ENGINE = MergeTree ORDER BY id"
	for _, kind := range []string{"user", "user_si"} {
		req.TableType = kind
		prefix, err := req.SignPrefix(t.Context(), nonceReader{}, key)
		if err != nil {
			t.Fatal(err)
		}
		for _, mode := range []string{"local", "forward", "router", "router altered", "router anonymous", "router abort", "router synth", "forwarded", "peer", "driver", "maintenance", "operator", "routed", "anonymous", "no observer", "no rewrite", "skipped rewrite", "skipped gate", "altered packet", "mismatched action", "setting", "custom setting", "early success", "handled locally", "duplicate observer"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				client, server := net.Pipe()
				defer client.Close()
				defer server.Close()
				sess := chsession.New(1, client)
				s := sess.State()
				s.Identity.UserID = crypto.PubkeyToAddress(key.PublicKey).Hex()
				sql := prefix + body
				q := &plugin.QueryContext{Session: sess, OriginalSQL: sql, Query: &chproto.Query{Body: sql}, Authenticated: mode != "anonymous" && mode != "router anonymous"}
				obs := &ddlObserver{kind: sqlmeta.StatementTypeCreateTable}
				gate := commitgate.NewPlugin([]commitgate.Observer{obs})
				router := strings.HasPrefix(mode, "router")
				guard := &commitgate.AuthorizationGuard{Gate: gate, RewriteEnabled: mode != "no rewrite" && !router, PeerOnly: router}
				switch mode {
				case "peer":
					s.SetPeerTrust("peer")
				case "forward":
					s.SetForwarding(true)
				case "forwarded":
					s.SetPeerTrustForwarded("peer", true)
				case "driver":
					s.SetIsDriver(true)
				case "operator":
					s.SetPlatformOperator(true)
				case "maintenance":
					s.SetMaintenance(true)
				case "routed":
					s.SetRouteTarget("somewhere")
				case "early success":
					gate = commitgate.NewPlugin([]commitgate.Observer{&localDDL{}, obs})
					guard.Gate = gate
				case "handled locally":
					gate = commitgate.NewPlugin([]commitgate.Observer{&localAuthorizer{}})
					guard.Gate = gate
				case "duplicate observer":
					guard.Gate = commitgate.NewPlugin([]commitgate.Observer{obs, obs})
				case "no observer":
					guard.Gate = commitgate.NewPlugin([]commitgate.Observer{&commitgate.ArgsValidatorObserver{}})
				case "custom setting":
					q.Query.Settings = []chproto.Setting{{Key: "SQL_storage_integrity", Value: "1", Custom: true}}
				case "setting":
					q.Query.Settings = []chproto.Setting{{Key: "storage_integrity", Value: "1"}}
				}
				chain := plugin.PluginChain{QueryPlugins: []plugin.QueryPlugin{guard}}
				if mode != "skipped rewrite" && mode != "forward" && !router {
					chain.QueryPlugins = append(chain.QueryPlugins, hook(func(q *plugin.QueryContext) error {
						if q.Authorization == nil || q.Authorization.StatementSQL != body {
							t.Fatal("did not strip prefix before rewrite")
						}
						q.StatementType = sqlmeta.StatementTypeCreateTable
						if mode == "mismatched action" {
							q.StatementType = sqlmeta.StatementTypeDropTable
						}
						q.RewrittenSQL = body
						q.Query.Body = body
						return nil
					}))
				}
				if mode != "skipped gate" {
					chain.QueryPlugins = append(chain.QueryPlugins, gate)
				}
				if mode == "router altered" || mode == "router abort" || mode == "router synth" {
					chain.QueryPlugins = append(chain.QueryPlugins, hook(func(q *plugin.QueryContext) error {
						if mode == "router synth" {
							q.SynthesizedInsert = &plugin.SynthesizedInsertPlan{}
						} else if mode == "router altered" {
							q.Query.Body = body
						} else {
							q.AbortWithSuccess = true
						}
						return nil
					}))
				}
				if mode == "altered packet" {
					chain.QueryPlugins = append(chain.QueryPlugins, hook(func(q *plugin.QueryContext) error { q.Query.Body = sql; return nil }))
				}
				err := chain.OnQuery(t.Context(), q)
				allowed := mode == "router" || mode == "local" || mode == "forwarded" || mode == "forward" || mode == "handled locally"
				if q.AbortWithSuccess != (mode == "handled locally" || mode == "router abort") {
					t.Fatalf("unexpected local success: %v", q.AbortWithSuccess)
				}
				if (err == nil) != allowed {
					t.Fatalf("allowed=%v, result %v", allowed, err)
				}
				if err != nil && strings.Contains(err.Error(), prefix) {
					t.Fatal("error contains database authorization")
				}
				if (mode == "forward" || mode == "router") && (q.Query.Body != sql || q.Authorization != nil || !q.ForwardingAuthorization) {
					t.Fatal("forwarding changed signed SQL")
				}
				if allowed && mode != "forward" && !router && q.Query.Body != body {
					t.Fatal("execution saw bearer")
				}
			})
		}
	}
}
