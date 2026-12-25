package databaseauth

import (
	"encoding/hex"
	"math/big"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
)

func TestCreateTableTypes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key, err := crypto.ToECDSA(big.NewInt(1).FillBytes(make([]byte, 32)))
		if err != nil {
			t.Fatal(err)
		}
		rpc := mockReader{t, 31337, big.NewInt(7).FillBytes(make([]byte, 32))}
		req := Request{ChainID: 31337, Contract: proxy, Database: "demo", Action: CreateTable, Table: "foo", Deadline: time.Now().Add(time.Minute), MaxFee: big.NewInt(123)}
		legacy, err := req.SignPrefix(t.Context(), rpc, key)
		if err != nil {
			t.Fatal(err)
		}
		sql := "CREATE TABLE demo.foo (id UInt64) ENGINE=MergeTree ORDER BY id"
		// Independent cast abi-encode 'f(string,string)' foo <type> and cast
		// wallet sign --data vectors for the same inputs as TestSignPrefix.
		for _, tc := range []struct{ kind, hash, signature string }{
			{"user", "58f8db7b9d7b3679556c131ebf51c2b4417b01479bbaaa216e5335776e554200", "56f58d3e89d87ac7b56f1608f16f7028a4c284890ecea974f2f371c191fb79374972a483f06c7df20107c30fe3def45e9ff348ad177f99d25eedb45e97892beb1c"},
			{"user_si", "861c02ed3e2e0d3745286ef356d81e7a5b09fa0bf51b8ca06213d9d872a60407", "d699b7d55590fe84cfa6b7df0226f378c64035ec03b8f52eba9b3212b9e00046143e9b4563e11a6212a75871079ac72b5f3041c415b5da4629142ca2e26e4b941b"},
		} {
			req.TableType = tc.kind
			params, err := req.paramsHash()
			if err != nil || hex.EncodeToString(params[:]) != tc.hash {
				t.Fatalf("parameters for %s: %v", tc.kind, err)
			}
			prefix, err := req.SignPrefix(t.Context(), rpc, key)
			if err != nil {
				t.Fatal(err)
			}
			if (tc.kind == "user") != (prefix == legacy) {
				t.Fatalf("legacy compatibility for %s", tc.kind)
			}
			body, auth, err := ParseSQL(prefix + sql)
			if err != nil || body != sql || auth == nil || auth.TableType != tc.kind || auth.Deadline != 946684860 || auth.Account != crypto.PubkeyToAddress(key.PublicKey) {
				t.Fatalf("invalid round trip for %s: %v", tc.kind, err)
			}
			values, err := envelope.Unpack(auth.SignedQuery)
			if err != nil || hex.EncodeToString(values[3].([]byte)) != tc.signature {
				t.Fatalf("wrong signature for %s", tc.kind)
			}
		}
	})
}

func TestParseSQL(t *testing.T) {
	sig := make([]byte, 65)
	sig[64] = 27
	raw, err := envelope.Pack(proxy, big.NewInt(1000), big.NewInt(100), sig)
	if err != nil {
		t.Fatal(err)
	}
	encoded := hex.EncodeToString(raw)
	si := "/*sentio-dba:user_si:0x" + encoded + "*/ "
	old := "/*sentio-dba:0x" + encoded + "*/ "
	create := "CREATE TABLE t (i UInt64) ENGINE=MergeTree ORDER BY i"
	for _, sql := range []string{
		"INSERT INTO db1.o SELECT 1 FORMAT CSV\n-- sentio-dba", "INSERT INTO db1.o /*sentio-dba:bad*/ FORMAT CSV\nabc", si, si + "SELECT 1", si + "CREATE DATABASE db", si + "DROP TABLE t", old + "INSERT INTO t VALUES (1)",
		si + create + "; DROP TABLE t", si + create + " SETTINGS storage_integrity=1", old + create + " SETTINGS sql_STORAGE_INTEGRITY=1",
		old + create + " SETTINGS \"STORAGE_INTEGRITY\" /* x */ = 0",
		old + si + create, si + old + create, si + create + " /* nested " + old + " */", " " + si + create, "/*other*/" + old + create, create + " -- " + si,
		"/*sentio-dba:user:0x" + encoded + "*/ " + create, strings.Replace(si, "user_si", "USER_SI", 1) + create,
		strings.Replace(si, "user_si", "bogus", 1) + create, strings.TrimSpace(si) + create,
		siPrefix + strings.ToUpper(encoded) + "*/ " + create, siPrefix + encoded[2:] + "*/ " + create, siPrefix + encoded + "00*/ " + create,
		siPrefix + encoded[:len(encoded)-1] + "1*/ " + create, siPrefix + strings.Repeat("0", 512) + "*/ " + create,
	} {
		if body, auth, err := ParseSQL(sql); err == nil || auth != nil || body != "" || strings.Contains(err.Error(), encoded) {
			t.Errorf("accepted or disclosed malformed prefix for input of length %d", len(sql))
		}
	}
	for _, body := range []string{create + ";", create + " COMMENT '/*sentio-dba:x*/'", create + " COMMENT $$/*sentio-dba:y*/$$", create + " COMMENT 'storage_integrity=1'", "CREATE TABLE t (storage_integrity UInt8, CONSTRAINT c CHECK storage_integrity=1) ENGINE=Memory"} {
		if got, auth, err := ParseSQL(si + body); err != nil || auth == nil || got != body {
			t.Errorf("valid create: %v", err)
		}
	}
	for _, body := range []string{create, "GRANT SELECT ON db.* TO user", "REVOKE SELECT ON db.* FROM user", "CREATE DATABASE db", "DROP DATABASE db"} {
		if got, auth, err := ParseSQL(old + body); err != nil || auth == nil || got != body || (body != create && auth.TableType != "") {
			t.Errorf("legacy action: %v", err)
		}
	}
	for _, body := range []string{"SELECT '/*sentio-dba:hello*/'", "INSERT INTO t VALUES ('sentio-dba')", "SELECT $$/*sentio-dba:0x*/$$", "SELECT $tag$/*sentio-dba:0x*/$tag$", "INSERT INTO demo.t FORMAT RowBinary\n\x00\xff/*sentio-dba:0x*/",
		"INSERT INTO db1.o (id) FORMAT TSV\nabc /*sentio-dba*/",
		"INSERT INTO db1.o (id) FORMAT CSV\n-- sentio-dba",
		"INSERT INTO `db1`.`o` FORMAT TSV\n-- sentio-dba",
		"INSERT INTO \"db1\".\"o\" (id, `b`)\nFORMAT RowBinary\r\n\xff-- sentio-dba",
		"SELECT 1"} {
		if got, auth, err := ParseSQL(body); err != nil || auth != nil || got != body {
			t.Errorf("ordinary query changed: %v", err)
		}
	}
}
