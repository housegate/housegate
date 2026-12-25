package authorize

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"

	"github.com/housegate/housegate/pkg/databaseauth"
)

const (
	// Test scalars 1 and 2.
	keyOne = "0000000000000000000000000000000000000000000000000000000000000001"
	keyTwo = "0000000000000000000000000000000000000000000000000000000000000002"

	presetRPC = "http://preset.invalid"
)

var (
	presetContract = common.HexToAddress("0x1111111111111111111111111111111111111111")
	otherContract  = common.HexToAddress("0x3333333333333333333333333333333333333333")
	grantee        = common.HexToAddress("0x2222222222222222222222222222222222222222")
)

// chain answers as the chain with the given id and database nonce 7, and
// records the contract it was asked about.
type chain struct {
	id    int64
	asked *common.Address
	// callErr is what the nonce lookup fails with, if set.
	callErr error
}

func (c chain) ChainID(context.Context) (*big.Int, error) { return big.NewInt(c.id), nil }
func (c chain) CallContract(_ context.Context, msg ethereum.CallMsg, _ *big.Int) ([]byte, error) {
	*c.asked = *msg.To
	if c.callErr != nil {
		return nil, c.callErr
	}
	return big.NewInt(7).FillBytes(make([]byte, 32)), nil
}

type run struct {
	exit           int
	stdout, stderr string
	dialed         []string
	asked          common.Address
}

// exec runs the command with a preset network "testnet" (chain 31337) as the
// default, the given environment, and a chain that answers as chainID.
func exec(t *testing.T, chainID int64, env map[string]string, args ...string) run {
	t.Helper()
	var r run
	var stdout, stderr bytes.Buffer
	cmd := Command{
		Networks:       map[string]Network{"testnet": {ChainID: 31337, Contract: presetContract, RPCURL: presetRPC}},
		DefaultNetwork: "testnet",
		Stdout:         &stdout,
		Stderr:         &stderr,
		Getenv:         func(name string) string { return env[name] },
		Dial: func(_ context.Context, url string) (databaseauth.Reader, func(), error) {
			r.dialed = append(r.dialed, url)
			return chain{id: chainID, asked: &r.asked}, func() {}, nil
		},
	}
	r.exit = cmd.Run("housegate", args)
	r.stdout, r.stderr = stdout.String(), stderr.String()
	return r
}

func mustKey(t *testing.T, hexKey string) (key *big.Int, address common.Address) {
	t.Helper()
	k, err := crypto.HexToECDSA(hexKey)
	if err != nil {
		t.Fatal(err)
	}
	return k.D, crypto.PubkeyToAddress(k.PublicKey)
}

// sign is what a Go client gets from pkg/databaseauth for the same request.
func sign(t *testing.T, hexKey string, req databaseauth.Request) string {
	t.Helper()
	key, err := crypto.HexToECDSA(hexKey)
	if err != nil {
		t.Fatal(err)
	}
	var asked common.Address
	prefix, err := req.SignPrefix(t.Context(), chain{id: int64(req.ChainID), asked: &asked}, key)
	if err != nil {
		t.Fatal(err)
	}
	return prefix
}

// The command prints exactly the prefix that the library signs for the request
// its arguments describe, and nothing else on stdout.
func TestRun_PrintsTheLibrarysPrefix(t *testing.T) {
	env := map[string]string{EnvKey: keyOne}
	base := databaseauth.Request{ChainID: 31337, Contract: presetContract, Database: "demo", MaxFee: big.NewInt(0)}
	for name, tc := range map[string]struct {
		args []string
		edit func(*databaseauth.Request)
	}{
		"create-database": {
			[]string{"create-database", "-database", "demo", "-max-fee", "123"},
			func(r *databaseauth.Request) { r.Action, r.MaxFee = databaseauth.CreateDatabase, big.NewInt(123) },
		},
		"create-database for free": {
			[]string{"create-database", "-database", "demo", "-max-fee", "0"},
			func(r *databaseauth.Request) { r.Action = databaseauth.CreateDatabase },
		},
		"drop-database": {
			[]string{"drop-database", "-database", "demo"},
			func(r *databaseauth.Request) { r.Action = databaseauth.DeleteDatabase },
		},
		"create-table": {
			[]string{"create-table", "-database", "demo", "-table", "foo", "-max-fee", "123"},
			func(r *databaseauth.Request) {
				r.Action, r.Table, r.MaxFee = databaseauth.CreateTable, "foo", big.NewInt(123)
			},
		},
		"create-table with storage integrity": {
			[]string{"create-table", "-database", "demo", "-table", "foo", "-table-type", "user_si", "-max-fee", "123"},
			func(r *databaseauth.Request) {
				r.Action, r.Table, r.TableType, r.MaxFee = databaseauth.CreateTable, "foo", "user_si", big.NewInt(123)
			},
		},
		"create-table with explicit default": {
			[]string{"create-table", "-database", "demo", "-table", "foo", "-table-type", "user", "-max-fee", "123"},
			func(r *databaseauth.Request) {
				r.Action, r.Table, r.MaxFee = databaseauth.CreateTable, "foo", big.NewInt(123)
			},
		},
		"grant": {
			[]string{"grant", "-database", "demo", "-grantee", grantee.Hex(), "-privileges", "read,write"},
			func(r *databaseauth.Request) { r.Action, r.Grantee, r.Bits = databaseauth.Grant, grantee, 3 },
		},
		"grant, every privilege, any order and case": {
			[]string{"grant", "-database", "demo", "-grantee", grantee.Hex(), "-privileges", "Admin, READ,write"},
			func(r *databaseauth.Request) { r.Action, r.Grantee, r.Bits = databaseauth.Grant, grantee, 7 },
		},
		"grant to everyone": {
			[]string{"grant", "-database", "demo", "-public", "-privileges", "read"},
			func(r *databaseauth.Request) { r.Action, r.PublicRead, r.Bits = databaseauth.Grant, true, 1 },
		},
		"revoke": {
			[]string{"revoke", "-database", "demo", "-grantee", grantee.Hex(), "-privileges", "admin"},
			func(r *databaseauth.Request) { r.Action, r.Grantee, r.Bits = databaseauth.Revoke, grantee, 4 },
		},
		"revoke from everyone": {
			[]string{"revoke", "-database", "demo", "-public", "-privileges", "read"},
			func(r *databaseauth.Request) { r.Action, r.PublicRead, r.Bits = databaseauth.Revoke, true, 1 },
		},
		"-public=false beside a grantee": {
			[]string{"grant", "-database", "demo", "-public=false", "-grantee", grantee.Hex(), "-privileges", "read"},
			func(r *databaseauth.Request) { r.Action, r.Grantee, r.Bits = databaseauth.Grant, grantee, 1 },
		},
		"the longest name of a new database": {
			[]string{"create-database", "-database", strings.Repeat("a", 63), "-max-fee", "1"},
			func(r *databaseauth.Request) {
				r.Action, r.Database, r.MaxFee = databaseauth.CreateDatabase, strings.Repeat("a", 63), big.NewInt(1)
			},
		},
		// The narrower rule is for new databases only: one that exists keeps its name.
		"a database that exists, with a hyphen": {
			[]string{"drop-database", "-database", "de-mo_"},
			func(r *databaseauth.Request) { r.Action, r.Database = databaseauth.DeleteDatabase, "de-mo_" },
		},
		"a longer life": {
			[]string{"drop-database", "-database", "demo", "-expires", "10m"},
			func(r *databaseauth.Request) {
				r.Action, r.Deadline = databaseauth.DeleteDatabase, time.Now().Add(10*time.Minute)
			},
		},
		"the shortest life": {
			[]string{"drop-database", "-database", "demo", "-expires", "10s"},
			func(r *databaseauth.Request) {
				r.Action, r.Deadline = databaseauth.DeleteDatabase, time.Now().Add(10*time.Second)
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				want := base
				want.Deadline = time.Now().Add(defaultExpiry)
				tc.edit(&want)
				got := exec(t, 31337, env, tc.args...)
				if got.exit != 0 {
					t.Fatalf("exit %d: %s", got.exit, got.stderr)
				}
				if want.Action == databaseauth.CreateTable {
					kind := want.TableType
					if kind == "" {
						kind = "user"
					}
					if !strings.Contains(got.stderr, "type "+kind+" for account") {
						t.Errorf("missing table type in summary %q", got.stderr)
					}
				}
				if got.stdout != sign(t, keyOne, want)+"\n" {
					t.Fatalf("stdout %q is not the library's prefix", got.stdout)
				}
				if len(got.dialed) != 1 || got.dialed[0] != presetRPC || got.asked != presetContract {
					t.Fatalf("dialed %v, asked %s", got.dialed, got.asked)
				}
			})
		})
	}
}

// What is signed for comes from the preset or from the flags, flag by flag.
func TestRun_Target(t *testing.T) {
	_, one := mustKey(t, keyOne)
	args := []string{"drop-database", "-database", "demo"}
	for name, tc := range map[string]struct {
		chain    int64
		env      map[string]string
		args     []string
		wantExit int
		wantRPC  string
		want     databaseauth.Request // ChainID and Contract
		wantErr  string
	}{
		"the default network": {chain: 31337, wantRPC: presetRPC,
			want: databaseauth.Request{ChainID: 31337, Contract: presetContract}},
		"the network of the environment": {chain: 31337, env: map[string]string{EnvNetwork: "testnet"}, wantRPC: presetRPC,
			want: databaseauth.Request{ChainID: 31337, Contract: presetContract}},
		"an RPC of the environment": {chain: 31337, env: map[string]string{EnvRPCURL: "http://env.invalid"}, wantRPC: "http://env.invalid",
			want: databaseauth.Request{ChainID: 31337, Contract: presetContract}},
		"the flag wins over the environment": {chain: 31337, env: map[string]string{EnvRPCURL: "http://env.invalid"},
			args: []string{"-rpc-url", "http://flag.invalid"}, wantRPC: "http://flag.invalid",
			want: databaseauth.Request{ChainID: 31337, Contract: presetContract}},
		"another contract and chain": {chain: 5, args: []string{"-chain-id", "5", "-contract", otherContract.Hex()}, wantRPC: presetRPC,
			want: databaseauth.Request{ChainID: 5, Contract: otherContract}},
		"a network without a preset, all given": {chain: 5, env: map[string]string{EnvNetwork: "elsewhere"},
			args: []string{"-rpc-url", "http://flag.invalid", "-chain-id", "5", "-contract", otherContract.Hex()}, wantRPC: "http://flag.invalid",
			want: databaseauth.Request{ChainID: 5, Contract: otherContract}},
		"a network without a preset, the RPC of the environment": {chain: 5, env: map[string]string{EnvNetwork: "elsewhere", EnvRPCURL: "http://env.invalid"},
			args: []string{"-chain-id", "5", "-contract", otherContract.Hex()}, wantRPC: "http://env.invalid",
			want: databaseauth.Request{ChainID: 5, Contract: otherContract}},
		"a network without a preset": {args: []string{"-network", "elsewhere"}, wantExit: 2, wantErr: `no Databases contract is known for network "elsewhere"`},
		"a network without a preset, only the contract": {args: []string{"-network", "elsewhere", "-rpc-url", "http://flag.invalid", "-contract", otherContract.Hex()},
			wantExit: 2, wantErr: `no Databases contract is known for network "elsewhere"`},
		"a network without a preset, no RPC": {args: []string{"-network", "elsewhere", "-chain-id", "5", "-contract", otherContract.Hex()},
			wantExit: 2, wantErr: "an RPC URL (-rpc-url or $" + EnvRPCURL + ") are required"},
		// An empty flag is not "not given": the preset and the environment do not fill in.
		"an empty RPC URL": {env: map[string]string{EnvRPCURL: "http://env.invalid"}, args: []string{"-rpc-url", ""}, wantExit: 2, wantErr: "-rpc-url is empty"},
		// The RPC does not decide what is signed for: another chain behind it is refused.
		"the RPC serves another chain":               {chain: 1, wantExit: 1, wantRPC: presetRPC, wantErr: "unexpected chain ID"},
		"chain id zero":                              {args: []string{"-chain-id", "0"}, wantExit: 2, wantErr: "-chain-id is a positive number"},
		"no contract address":                        {args: []string{"-contract", "0x12"}, wantExit: 2, wantErr: "-contract is not a contract address"},
		"an RPC URL that is none":                    {args: []string{"-rpc-url", "rpc.invalid/token-c0ffee"}, wantExit: 2, wantErr: "the RPC URL is not an http, https, ws or wss URL"},
		"an RPC URL of the environment that is none": {env: map[string]string{EnvRPCURL: "file:///token-c0ffee"}, wantExit: 2, wantErr: "the RPC URL is not an http, https, ws or wss URL"},
		"the zero contract":                          {args: []string{"-contract", common.Address{}.Hex()}, wantExit: 2, wantErr: "-contract is not a contract address"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				env := map[string]string{EnvKey: keyOne}
				for k, v := range tc.env {
					env[k] = v
				}
				got := exec(t, tc.chain, env, append(append([]string{}, args...), tc.args...)...)
				if got.exit != tc.wantExit || !strings.Contains(got.stderr, tc.wantErr) {
					t.Fatalf("exit %d, stderr %q", got.exit, got.stderr)
				}
				if (tc.wantRPC == "") != (len(got.dialed) == 0) || (tc.wantRPC != "" && got.dialed[0] != tc.wantRPC) {
					t.Fatalf("dialed %v, want %q", got.dialed, tc.wantRPC)
				}
				if tc.wantExit != 0 {
					if got.stdout != "" {
						t.Fatalf("stdout %q after an error", got.stdout)
					}
					return
				}
				tc.want.Action, tc.want.Database, tc.want.MaxFee = databaseauth.DeleteDatabase, "demo", big.NewInt(0)
				tc.want.Deadline = time.Now().Add(defaultExpiry)
				if got.stdout != sign(t, keyOne, tc.want)+"\n" || got.asked != tc.want.Contract {
					t.Fatalf("stdout %q, asked %s", got.stdout, got.asked)
				}
				if !strings.Contains(got.stderr, one.Hex()) {
					t.Fatalf("the summary %q does not name the account", got.stderr)
				}
			})
		})
	}
}

// The key is the file's, else HOUSEGATE_DATABASE_KEY's, else the agent's, and
// no message shows it.
func TestRun_Key(t *testing.T) {
	_, one := mustKey(t, keyOne)
	_, two := mustKey(t, keyTwo)
	dir := t.TempDir()
	file := filepath.Join(dir, "key")
	if err := os.WriteFile(file, []byte("0x"+keyTwo+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	large := filepath.Join(dir, "large")
	if err := os.WriteFile(large, []byte(strings.Repeat(" ", maxKeyFile)+keyTwo), 0o600); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(dir, "bad")
	const secret = "not-a-key-c0ffee"
	if err := os.WriteFile(bad, []byte(secret), 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{"drop-database", "-database", "demo"}
	for name, tc := range map[string]struct {
		env      map[string]string
		args     []string
		wantExit int
		want     common.Address
		wantErr  string
	}{
		"the agent's key":                {env: map[string]string{EnvAgentKey: keyOne}, want: one},
		"the agent's key, its own owner": {env: map[string]string{EnvAgentKey: keyOne, EnvAgentOwner: strings.ToLower(one.Hex())}, want: one},
		// An operator's key signs queries, not registry actions: the host would refuse the prefix.
		"an operator's key":                  {env: map[string]string{EnvAgentKey: keyOne, EnvAgentOwner: two.Hex()}, wantExit: 2, wantErr: EnvAgentKey + " is an operator key"},
		"an operator, the owner's key given": {env: map[string]string{EnvAgentKey: keyOne, EnvAgentOwner: two.Hex(), EnvKey: keyTwo}, want: two},
		"an operator, the owner's key file":  {env: map[string]string{EnvAgentKey: keyOne, EnvAgentOwner: two.Hex()}, args: []string{"-key-file", file}, want: two},
		"two prefixes on a key":              {env: map[string]string{EnvKey: "0x0X" + keyOne}, wantExit: 1, wantErr: EnvKey + " does not hold a private key"},
		"a file too large for a key":         {args: []string{"-key-file", large}, wantExit: 1, wantErr: "read -key-file: the file is too large for a key"},
		"the database key wins":              {env: map[string]string{EnvAgentKey: keyOne, EnvKey: "0X" + keyTwo}, want: two},
		"the file wins":                      {env: map[string]string{EnvAgentKey: keyOne, EnvKey: keyOne}, args: []string{"-key-file", file}, want: two},
		"no key":                             {wantExit: 2, wantErr: "no key"},
		"a variable that holds no key":       {env: map[string]string{EnvKey: secret}, wantExit: 1, wantErr: EnvKey + " does not hold a private key"},
		"a file that holds no key":           {args: []string{"-key-file", bad}, wantExit: 1, wantErr: "-key-file does not hold a private key"},
		"a file that is not there":           {args: []string{"-key-file", filepath.Join(dir, "none")}, wantExit: 1, wantErr: "read -key-file: no such file"},
		// A key in the place of its file: the message does not repeat it.
		"a key in place of the file": {args: []string{"-key-file", keyTwo}, wantExit: 1, wantErr: "read -key-file: no such file"},
		// An empty flag does not fall back to the environment, whose key may be another account's.
		"an empty file name":                {env: map[string]string{EnvAgentKey: keyOne, EnvKey: keyOne}, args: []string{"-key-file", ""}, wantExit: 2, wantErr: "-key-file is empty"},
		"a bad file is not passed over":     {env: map[string]string{EnvKey: keyOne}, args: []string{"-key-file", bad}, wantExit: 1, wantErr: "-key-file does not hold"},
		"a bad variable is not passed over": {env: map[string]string{EnvKey: secret, EnvAgentKey: keyOne}, wantExit: 1, wantErr: EnvKey + " does not hold"},
	} {
		t.Run(name, func(t *testing.T) {
			got := exec(t, 31337, tc.env, append(append([]string{}, args...), tc.args...)...)
			if got.exit != tc.wantExit || !strings.Contains(got.stderr, tc.wantErr) {
				t.Fatalf("exit %d, stderr %q", got.exit, got.stderr)
			}
			if strings.Contains(got.stderr, secret) || strings.Contains(got.stderr, keyOne) || strings.Contains(got.stderr, keyTwo) {
				t.Fatalf("stderr shows key material: %q", got.stderr)
			}
			if tc.wantExit != 0 {
				if got.stdout != "" || len(got.dialed) != 0 {
					t.Fatalf("stdout %q, dialed %v after a key error", got.stdout, got.dialed)
				}
				return
			}
			if account(t, got.stdout) != tc.want {
				t.Fatalf("signed by %s, want %s", account(t, got.stdout), tc.want)
			}
		})
	}
}

// account is the account inside a printed prefix.
func account(t *testing.T, stdout string) common.Address {
	t.Helper()
	body, ok := strings.CutPrefix(stdout, "/*sentio-dba:0x")
	body, ok2 := strings.CutSuffix(body, "*/ \n")
	raw, err := hex.DecodeString(body)
	if !ok || !ok2 || err != nil || len(raw) != 256 {
		t.Fatalf("not a prefix: %q", stdout)
	}
	return common.BytesToAddress(raw[:32])
}

// Arguments that describe no approvable action end with exit code 2 and the
// usage text, before a key is read or the chain is asked.
func TestRun_RefusesArguments(t *testing.T) {
	g := grantee.Hex()
	for name, tc := range map[string]struct {
		args    []string
		wantErr string
	}{
		"no action":                       {nil, "missing action"},
		"an unknown action":               {[]string{"alter-table", "-database", "demo"}, "unknown action"},
		"an unknown flag":                 {[]string{"drop-database", "-database", "demo", "-force"}, "flag provided but not defined"},
		"a stray argument":                {[]string{"drop-database", "-database", "demo", "now"}, "unexpected argument after the flags"},
		"no database":                     {[]string{"drop-database"}, "-database is required"},
		"table type on another action":    {[]string{"drop-database", "-database", "demo", "-table-type", "user"}, "-table-type"},
		"empty table type":                {[]string{"create-table", "-database", "demo", "-table", "foo", "-max-fee", "1", "-table-type="}, "-table-type"},
		"unknown table type":              {[]string{"create-table", "-database", "demo", "-table", "foo", "-max-fee", "1", "-table-type", "USER_SI"}, "-table-type"},
		"repeated table type":             {[]string{"create-table", "-database", "demo", "-table", "foo", "-max-fee", "1", "-table-type", "user", "-table-type", "user_si"}, "-table-type"},
		"a table for a database":          {[]string{"drop-database", "-database", "demo", "-table", "foo"}, "-table is required for create-table"},
		"create-table without a table":    {[]string{"create-table", "-database", "demo", "-max-fee", "1"}, "-table is required for create-table"},
		"create without a fee":            {[]string{"create-database", "-database", "demo"}, "-max-fee is required"},
		"a fee for a drop":                {[]string{"drop-database", "-database", "demo", "-max-fee", "0"}, "-max-fee is required"},
		"a fee for a grant":               {[]string{"grant", "-database", "demo", "-grantee", g, "-privileges", "read", "-max-fee", "1"}, "-max-fee is required"},
		"a negative fee":                  {[]string{"create-database", "-database", "demo", "-max-fee", "-1"}, "in decimal digits"},
		"a fee in ether":                  {[]string{"create-database", "-database", "demo", "-max-fee", "0.01"}, "in decimal digits"},
		"a fee in hex":                    {[]string{"create-database", "-database", "demo", "-max-fee", "0x10"}, "in decimal digits"},
		"an empty fee":                    {[]string{"create-database", "-database", "demo", "-max-fee", ""}, "in decimal digits"},
		"a fee beyond 256 bits":           {[]string{"create-database", "-database", "demo", "-max-fee", strings.Repeat("9", 78)}, "-max-fee is out of range"},
		"privileges for a create":         {[]string{"create-database", "-database", "demo", "-max-fee", "1", "-privileges", "read"}, "belong to grant and revoke"},
		"a grantee for a drop":            {[]string{"drop-database", "-database", "demo", "-grantee", g}, "belong to grant and revoke"},
		"a grant to nobody":               {[]string{"grant", "-database", "demo", "-privileges", "read"}, "either -grantee <address> or -public"},
		"a grant to both":                 {[]string{"grant", "-database", "demo", "-privileges", "read", "-grantee", g, "-public"}, "either -grantee <address> or -public"},
		"a grantee that is no address":    {[]string{"grant", "-database", "demo", "-privileges", "read", "-grantee", "alice"}, "-grantee is not an account address"},
		"the zero address as grantee":     {[]string{"grant", "-database", "demo", "-privileges", "read", "-grantee", common.Address{}.Hex()}, "-grantee is not an account address"},
		"a grant of nothing":              {[]string{"grant", "-database", "demo", "-grantee", g}, "-privileges is a comma-separated list"},
		"an unknown privilege":            {[]string{"grant", "-database", "demo", "-grantee", g, "-privileges", "read,select"}, "-privileges is a comma-separated list"},
		"write for everyone":              {[]string{"grant", "-database", "demo", "-public", "-privileges", "read,write"}, "-public takes -privileges read only"},
		"everyone and an empty grantee":   {[]string{"grant", "-database", "demo", "-public", "-grantee", "", "-privileges", "read"}, "either -grantee <address> or -public"},
		"an empty grantee":                {[]string{"grant", "-database", "demo", "-grantee", "", "-privileges", "read"}, "-grantee is not an account address"},
		"a new database, digit first":     {[]string{"create-database", "-database", "1foo", "-max-fee", "1"}, "the name of a new database"},
		"a new database with a hyphen":    {[]string{"create-database", "-database", "test-demo", "-max-fee", "1"}, "the name of a new database"},
		"a new database, underscores":     {[]string{"create-database", "-database", "foo__bar", "-max-fee", "1"}, "the name of a new database"},
		"a new database, underscore last": {[]string{"create-database", "-database", "foo_", "-max-fee", "1"}, "the name of a new database"},
		"a new database, 64 characters":   {[]string{"create-database", "-database", strings.Repeat("a", 64), "-max-fee", "1"}, "the name of a new database"},
		"no life":                         {[]string{"drop-database", "-database", "demo", "-expires", "0"}, "-expires is between"},
		"a life too short for the lookup": {[]string{"drop-database", "-database", "demo", "-expires", "9s"}, "-expires is between 10s and 10m0s"},
		"an empty table":                  {[]string{"create-table", "-database", "demo", "-table", "", "-max-fee", "1"}, "-table is required for create-table"},
		"privileges given twice":          {[]string{"grant", "-database", "demo", "-grantee", g, "-privileges", "read", "-privileges", "write"}, "-privileges: the flag is given twice"},
		"a database given twice":          {[]string{"drop-database", "-database", "demo", "-database", "other"}, "-database: the flag is given twice"},
		"a life given twice":              {[]string{"drop-database", "-database", "demo", "-expires", "30s", "-expires", "10m"}, "-expires: the flag is given twice"},
		"everyone given twice":            {[]string{"grant", "-database", "demo", "-privileges", "read", "-public=false", "-grantee", g, "-public"}, "-public: the flag is given twice"},
		"a life that is no duration":      {[]string{"drop-database", "-database", "demo", "-expires", "soon"}, "-expires: the value does not parse"},
		"everyone that is no boolean":     {[]string{"grant", "-database", "demo", "-privileges", "read", "-public=maybe"}, "-public: the value does not parse"},
		"too long a life":                 {[]string{"drop-database", "-database", "demo", "-expires", "10m1s"}, "-expires is between"},
	} {
		t.Run(name, func(t *testing.T) {
			// No key in the environment: a run that got as far as reading it
			// would say "no key".
			got := exec(t, 31337, nil, tc.args...)
			if got.exit != 2 || !strings.Contains(got.stderr, tc.wantErr) || !strings.Contains(got.stderr, "usage: housegate "+Name) {
				t.Fatalf("exit %d, stderr %q", got.exit, got.stderr)
			}
			if got.stdout != "" || len(got.dialed) != 0 {
				t.Fatalf("stdout %q, dialed %v", got.stdout, got.dialed)
			}
		})
	}
}

// No message repeats an argument: a value in the wrong place can be a key or
// an RPC URL with a credential in it.
func TestRun_MessagesRepeatNoArgument(t *testing.T) {
	const secret = "c0ffee-secret"
	rpc := "https://user:" + secret + "@rpc.invalid/" + secret + "?key=" + secret
	for name, args := range map[string][]string{
		"an RPC URL given twice":       {"drop-database", "-database", "demo", "-rpc-url", "https://rpc.invalid/first", "-rpc-url", rpc},
		"a key file given twice":       {"drop-database", "-database", "demo", "-key-file", "one", "-key-file", secret},
		"a key as the action":          {secret},
		"a key after the flags":        {"drop-database", "-database", "demo", secret},
		"an RPC URL with a line end":   {"drop-database", "-database", "demo", "-rpc-url", rpc + "\n"},
		"an RPC URL with a control":    {"drop-database", "-database", "demo", "-rpc-url", "https://user:" + secret + "\x7f@rpc.invalid"},
		"an RPC URL with a quote":      {"drop-database", "-database", "demo", "-rpc-url", `https://user:"` + secret + `@rpc.invalid`},
		"an RPC URL without a scheme":  {"drop-database", "-database", "demo", "-rpc-url", "user:" + secret + "@rpc.invalid"},
		"a life that is a secret":      {"drop-database", "-database", "demo", "-expires", secret},
		"a chain id that is a secret":  {"drop-database", "-database", "demo", "-chain-id", secret},
		"a contract that is a secret":  {"drop-database", "-database", "demo", "-contract", secret},
		"a grantee that is a secret":   {"grant", "-database", "demo", "-privileges", "read", "-grantee", secret},
		"a fee that is a secret":       {"create-database", "-database", "demo", "-max-fee", secret},
		"privileges that are a secret": {"grant", "-database", "demo", "-grantee", grantee.Hex(), "-privileges", secret},
	} {
		t.Run(name, func(t *testing.T) {
			got := exec(t, 31337, map[string]string{EnvKey: keyOne}, args...)
			if got.exit != 2 || got.stdout != "" || len(got.dialed) != 0 || strings.Contains(got.stderr, secret) {
				t.Fatalf("exit %d, stdout %q, dialed %v, stderr %q", got.exit, got.stdout, got.dialed, got.stderr)
			}
		})
	}
}

// What the library refuses is an error of the run, not a prefix.
func TestRun_LibraryRefusal(t *testing.T) {
	for name, args := range map[string][]string{
		"a database name out of the alphabet": {"drop-database", "-database", "de mo"},
		"a reserved database name":            {"create-database", "-database", "demo_1", "-max-fee", "1"},
		"a table name out of the alphabet":    {"create-table", "-database", "demo", "-table", "a.b", "-max-fee", "1"},
	} {
		t.Run(name, func(t *testing.T) {
			got := exec(t, 31337, map[string]string{EnvKey: keyOne}, args...)
			if got.exit != 1 || got.stdout != "" || !strings.Contains(got.stderr, "invalid") {
				t.Fatalf("exit %d, stdout %q, stderr %q", got.exit, got.stdout, got.stderr)
			}
		})
	}
}

// An error from the RPC is reported without its URL, which can hold a credential.
func TestRun_RPCErrorsHideTheURL(t *testing.T) {
	const rpcURL = "https://user:hunter2@rpc.invalid/v1/token-c0ffee?key=sesame"
	failure := errors.New(`Post "` + rpcURL + `": dial tcp: lookup rpc.invalid: no such host`)
	for name, tc := range map[string]struct {
		rpcURL           string
		dialErr, callErr error
		want             string
	}{
		"dial": {dialErr: failure, want: "connect to the chain RPC: Post \"<rpc-url>\": dial tcp"},
		// Quoted by the client, the URL has its special characters escaped.
		"dial, a backslash in the path": {rpcURL: `https://rpc.invalid/v1/tok\en-c0ffee?key=sesame`,
			dialErr: fmt.Errorf("Post %q: dial tcp: lookup rpc.invalid: no such host", `https://rpc.invalid/v1/tok\en-c0ffee?key=sesame`),
			want:    "connect to the chain RPC: Post \"<rpc-url>\": dial tcp"},
		"nonce lookup": {callErr: failure, want: "read database nonce: Post \"<rpc-url>\": dial tcp"},
		"a contract without databaseNonce": {callErr: errors.New("execution reverted"),
			want: "read database nonce: execution reverted (does the contract " + presetContract.Hex() + " on chain 31337 take signed actions?)"},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			var asked common.Address
			cmd := Command{
				Stdout: &stdout,
				Stderr: &stderr,
				Getenv: func(name string) string { return map[string]string{EnvKey: keyOne}[name] },
				Dial: func(context.Context, string) (databaseauth.Reader, func(), error) {
					if tc.dialErr != nil {
						return nil, nil, tc.dialErr
					}
					return chain{id: 31337, asked: &asked, callErr: tc.callErr}, func() {}, nil
				},
			}
			url := rpcURL
			if tc.rpcURL != "" {
				url = tc.rpcURL
			}
			exit := cmd.Run("housegate", []string{"drop-database", "-database", "demo", "-rpc-url", url, "-chain-id", "31337", "-contract", presetContract.Hex()})
			if exit != 1 || stdout.Len() != 0 || !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("exit %d, stdout %q, stderr %q", exit, stdout.String(), stderr.String())
			}
			for _, secret := range []string{"hunter2", "c0ffee", "sesame", "user:"} {
				if strings.Contains(stderr.String(), secret) {
					t.Fatalf("stderr shows %q: %q", secret, stderr.String())
				}
			}
		})
	}
}

func TestRun_DialError(t *testing.T) {
	var stdout, stderr bytes.Buffer
	cmd := Command{
		Networks:       map[string]Network{"testnet": {ChainID: 31337, Contract: presetContract, RPCURL: presetRPC}},
		DefaultNetwork: "testnet",
		Stdout:         &stdout,
		Stderr:         &stderr,
		Getenv:         func(name string) string { return map[string]string{EnvKey: keyOne}[name] },
		Dial: func(context.Context, string) (databaseauth.Reader, func(), error) {
			return nil, nil, errors.New("no route")
		},
	}
	if exit := cmd.Run("housegate", []string{"drop-database", "-database", "demo"}); exit != 1 || stdout.Len() != 0 ||
		!strings.Contains(stderr.String(), "connect to the chain RPC: no route") {
		t.Fatalf("exit %d, stdout %q, stderr %q", exit, stdout.String(), stderr.String())
	}
}

func TestRun_Help(t *testing.T) {
	for _, args := range [][]string{{"-h"}, {"--help"}, {"help"}, {"grant", "-h"}, {"create-database", "-database", "demo", "--help"}} {
		arg := strings.Join(args, " ")
		got := exec(t, 31337, nil, args...)
		if got.exit != 0 || got.stderr != "" || !strings.Contains(got.stdout, "usage: housegate "+Name) ||
			!strings.Contains(got.stdout, "known: testnet; default testnet") {
			t.Fatalf("%s: exit %d, stdout %q, stderr %q", arg, got.exit, got.stdout, got.stderr)
		}
	}
}
