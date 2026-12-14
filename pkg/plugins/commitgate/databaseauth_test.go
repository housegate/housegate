package commitgate_test

import (
	"context"
	"encoding/hex"
	"math/big"
	"net"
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

func (o *ddlObserver) SubscribedTypes() []sqlmeta.StatementType {
	return []sqlmeta.StatementType{o.kind}
}

type nonceReader struct{}

func (nonceReader) ChainID(context.Context) (*big.Int, error) { return big.NewInt(31337), nil }
func (nonceReader) CallContract(context.Context, ethereum.CallMsg, *big.Int) ([]byte, error) {
	return make([]byte, 32), nil
}

// Signed DDL must remain classifiable without losing its authorization when
// the engine rewrites the physical SQL (including stripping SQL comments).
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
		action databaseauth.Action
		kind   sqlmeta.StatementType
		sql    string
	}{
		{databaseauth.CreateDatabase, sqlmeta.StatementTypeCreateDatabase, "CREATE DATABASE demo"},
		{databaseauth.DeleteDatabase, sqlmeta.StatementTypeDropDatabase, "DROP DATABASE demo"},
		{databaseauth.CreateTable, sqlmeta.StatementTypeCreateTable, "CREATE TABLE demo.foo (id UInt64) ENGINE = MergeTree ORDER BY id"},
		{databaseauth.Grant, sqlmeta.StatementTypeGrant, "GRANT SELECT ON demo.* TO `0x2222222222222222222222222222222222222222`"},
		{databaseauth.Revoke, sqlmeta.StatementTypeRevoke, "REVOKE SELECT ON demo.* FROM `0x2222222222222222222222222222222222222222`"},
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
			if err := rw.OnQuery(t.Context(), q); err != nil {
				t.Fatal(err)
			}
			observer := &ddlObserver{kind: tc.kind}
			gate := commitgate.NewPlugin([]commitgate.Observer{observer})
			if err := gate.OnQuery(t.Context(), q); err != nil {
				t.Fatal(err)
			}
			ev, ok := session.State().TakeCommitGateEvent().(*commitgate.Event)
			if !ok || ev.OriginalSQL != sql {
				t.Fatalf("expected original signed SQL in %v event, got %v", tc.kind, q.StatementType)
			}
		})
	}
}
