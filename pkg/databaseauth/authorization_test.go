package databaseauth

import (
	"context"
	"encoding/hex"
	"math/big"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

var proxy = common.HexToAddress("0x1111111111111111111111111111111111111111")

type mockReader struct {
	t     *testing.T
	chain int64
	reply []byte
}

func (m mockReader) ChainID(context.Context) (*big.Int, error) { return big.NewInt(m.chain), nil }
func (m mockReader) CallContract(_ context.Context, msg ethereum.CallMsg, block *big.Int) ([]byte, error) {
	// cast calldata 'databaseNonce(string)' demo
	if msg.To == nil || *msg.To != proxy || block != nil || hex.EncodeToString(msg.Data) != "141f766d0000000000000000000000000000000000000000000000000000000000000020000000000000000000000000000000000000000000000000000000000000000464656d6f00000000000000000000000000000000000000000000000000000000" {
		m.t.Fatalf("unexpected nonce lookup: %+v", msg)
	}
	return m.reply, nil
}

func TestSignPrefix(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Independent cast wallet sign --data vectors for test scalar 1,
		// deadline 946684860, database nonce 7, chain 31337.
		key, err := crypto.ToECDSA(big.NewInt(1).FillBytes(make([]byte, 32)))
		if err != nil {
			t.Fatal(err)
		}
		rpc := mockReader{t, 31337, big.NewInt(7).FillBytes(make([]byte, 32))}
		for action, want := range map[Action]string{
			CreateDatabase: "ae541d4d6ae486260f45d0c07c401a9d9fa77ddb48ccba1548f179a716dbbe0440bdd84c0412c4843e3e870225d768bcbe7425575249aad1dd9062f8705ba3d41c",
			DeleteDatabase: "9b4422fb137f5f52c1f183a71dc2242ddf3458a7cf1af8e0e0c80a99406f854a178c48825ac761718024484fdaf4d33c16a94419c10f3d77d11f6822b060af081c",
			CreateTable:    "56f58d3e89d87ac7b56f1608f16f7028a4c284890ecea974f2f371c191fb79374972a483f06c7df20107c30fe3def45e9ff348ad177f99d25eedb45e97892beb1c",
			Grant:          "23e50a73cdd3b7b7b9c3ff5d7de162580a3aa8abd6e95840b5588767da4494a16d2beebac9187e9b29244fee641311279506ae04274b4276270bb8fede9221cf1c",
			Revoke:         "d8759df22025599672f515feeef3b6a994f7746e178873853c041f11c37efd015e8094a4aa812f848fc94d09bd2ac6ae51049552b0b1ea41eeb7d07da21c3f6d1c",
		} {
			req := Request{ChainID: 31337, Contract: proxy, Database: "demo", Action: action, Deadline: time.Now().Add(time.Minute), MaxFee: big.NewInt(0)}
			switch action {
			case CreateTable:
				req.Table = "foo"
				fallthrough
			case CreateDatabase:
				req.MaxFee = big.NewInt(123)
			case Grant, Revoke:
				req.Grantee = common.HexToAddress("0x2222222222222222222222222222222222222222")
				req.Bits = 3
			}
			got, err := req.SignPrefix(t.Context(), rpc, key)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := hex.DecodeString(strings.TrimSuffix(strings.TrimPrefix(got, "/*sentio-dba:0x"), "*/ "))
			if err != nil || len(encoded) != 256 {
				t.Fatalf("invalid prefix for action %d", action)
			}
			fields, err := envelope.Unpack(encoded)
			if err != nil {
				t.Fatal(err)
			}
			if fields[0] != crypto.PubkeyToAddress(key.PublicKey) || fields[1].(*big.Int).Int64() != 946684860 || fields[2].(*big.Int).Cmp(req.MaxFee) != 0 || hex.EncodeToString(fields[3].([]byte)) != want {
				t.Fatalf("incorrect envelope for action %d", action)
			}
		}
	})
}

func TestRejectUnapprovedParameters(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	valid := Request{ChainID: 31337, Contract: proxy, Database: "demo", Action: CreateDatabase, Deadline: time.Now().Add(time.Minute), MaxFee: big.NewInt(0)}
	rpc := mockReader{t, 31337, make([]byte, 32)}
	for name, modify := range map[string]func(*Request){
		"contract":                    func(r *Request) { r.Contract = common.Address{} },
		"wrong chain":                 func(r *Request) { r.ChainID++ },
		"unbounded":                   func(r *Request) { r.MaxFee = nil },
		"negative":                    func(r *Request) { r.MaxFee = big.NewInt(-1) },
		"overflow":                    func(r *Request) { r.MaxFee = new(big.Int).Lsh(big.NewInt(1), 256) },
		"expired":                     func(r *Request) { r.Deadline = time.Now() },
		"long":                        func(r *Request) { r.Deadline = time.Now().Add(time.Hour) },
		"action":                      func(r *Request) { r.Action = 0 },
		"reserved":                    func(r *Request) { r.Database = "x_0" },
		"path":                        func(r *Request) { r.Action = CreateTable; r.Table = "a/b" },
		"wrong action for table type": func(r *Request) { r.TableType = TableTypeUser },
		"unknown type":                func(r *Request) { r.Action = CreateTable; r.Table = "foo"; r.TableType = "event" },
		"implicit wildcard":           func(r *Request) { r.Action = Grant; r.Bits = 1 },
		"public write":                func(r *Request) { r.Action = Grant; r.PublicRead = true; r.Bits = 2 },
		"owner":                       func(r *Request) { r.Action = Grant; r.Grantee = proxy; r.Bits = 8 },
	} {
		req := valid
		modify(&req)
		if got, err := req.SignPrefix(t.Context(), rpc, key); err == nil || got != "" {
			t.Errorf("signed %s", name)
		}
	}
	rpc.reply = make([]byte, 31)
	if got, err := valid.SignPrefix(t.Context(), rpc, key); err == nil || got != "" {
		t.Error("accepted short nonce")
	}
}
