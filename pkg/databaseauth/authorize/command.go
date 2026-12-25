// Package authorize is the command line of pkg/databaseauth: one run signs one
// Databases contract action and prints the prefix that goes in front of the
// matching SQL statement.
//
// It does not import pkg/cli. A program adds it to its command line as a
// cli.Subcommand with Name and Command.Run.
package authorize

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"

	"github.com/housegate/housegate/pkg/databaseauth"
)

// Name is the verb of the subcommand.
const Name = "database-authorize"

// Environment variables. A flag wins over its variable.
const (
	EnvNetwork  = "HOUSEGATE_NETWORK"
	EnvRPCURL   = "HOUSEGATE_CHAIN_RPC_URL"
	EnvKey      = "HOUSEGATE_DATABASE_KEY"
	EnvAgentKey = "HOUSEGATE_AGENT_KEY"
	// EnvAgentOwner names the account an agent with an operator key acts for.
	EnvAgentOwner = "HOUSEGATE_AGENT_OWNER"
)

const (
	defaultExpiry = 2 * time.Minute
	// minExpiry leaves room for the nonce lookup, which comes out of the life
	// of the prefix, and for the statement to reach the chain.
	minExpiry = 10 * time.Second
	// maxExpiry is the longest life pkg/databaseauth signs for.
	maxExpiry  = 10 * time.Minute
	rpcTimeout = 30 * time.Second
	// maxKeyFile is far more than a key in hex with its line end.
	maxKeyFile = 4096
)

// Network pins the Databases contract of a network. The chain id and the proxy
// address are part of what is signed, so they come from the program or from
// the operator, never from the RPC endpoint.
type Network struct {
	ChainID  uint64
	Contract common.Address
	// RPCURL is the chain RPC that is used when none is given. It cannot change
	// what is signed for, but it supplies the database nonce: a wrong nonce
	// yields a prefix that is refused now and, if it is the next one, becomes
	// good once another action of the database went through. So it has to be an
	// endpoint the user trusts, like every RPC given by hand.
	RPCURL string
}

// Command is the subcommand. Networks and DefaultNetwork are the presets that
// -network can name; without them every run has to give -rpc-url, -chain-id
// and -contract. The other fields are for tests and default to the process.
type Command struct {
	Networks       map[string]Network
	DefaultNetwork string

	Stdout, Stderr io.Writer
	Getenv         func(string) string
	// Dial opens the chain reader for an RPC URL and returns how to close it.
	Dial func(ctx context.Context, url string) (databaseauth.Reader, func(), error)
}

var actions = map[string]databaseauth.Action{
	"create-database": databaseauth.CreateDatabase,
	"drop-database":   databaseauth.DeleteDatabase,
	"create-table":    databaseauth.CreateTable,
	"grant":           databaseauth.Grant,
	"revoke":          databaseauth.Revoke,
}

// privilegeBits are the permission bits of the Databases contract. A GRANT or
// REVOKE statement names ClickHouse privileges; the host maps each to one of
// these and the signature has to cover the union.
var privilegeBits = map[string]uint8{"read": 1, "write": 2, "admin": 4}

// errHelp is the request for the usage text after an action.
var errHelp = errors.New("help requested")

// newDatabaseName is the rule of a HouseGate host for the name in CREATE
// DATABASE (pkg/plugins/commitgate, ArgsValidatorObserver), which is narrower
// than what the contract and pkg/databaseauth take: a letter first, letters and
// digits, single underscores between them, 63 characters at most. An
// authorization for another name could be signed and never used.
var newDatabaseName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9]*(?:_[a-zA-Z0-9]+)*$`)

const newDatabaseNameMaxLen = 63

// ValidNewDatabaseName reports whether a host takes name in CREATE DATABASE.
func ValidNewDatabaseName(name string) bool {
	return len(name) <= newDatabaseNameMaxLen && newDatabaseName.MatchString(name)
}

// usageError is an error of the command line: exit code 2 and the usage text.
type usageError struct{ msg string }

func (e usageError) Error() string { return e.msg }

// Run signs the action that args describe and prints its prefix on Stdout,
// followed by a newline, and a summary of what was signed on Stderr. program is
// the program's name in the usage text; args do not include the verb. It returns
// the exit code: 0, 2 for arguments it cannot use, 1 for every other error.
func (c Command) Run(program string, args []string) int {
	if c.Stdout == nil {
		c.Stdout = os.Stdout
	}
	if c.Stderr == nil {
		c.Stderr = os.Stderr
	}
	if c.Getenv == nil {
		c.Getenv = os.Getenv
	}
	if c.Dial == nil {
		c.Dial = dial
	}
	if len(args) == 1 && (args[0] == "-h" || args[0] == "-help" || args[0] == "--help" || args[0] == "help") {
		c.usage(c.Stdout, program)
		return 0
	}
	err := c.run(args)
	if err == nil {
		return 0
	}
	if err == errHelp {
		c.usage(c.Stdout, program)
		return 0
	}
	fmt.Fprintln(c.Stderr, Name+":", err)
	var usage usageError
	if errors.As(err, &usage) {
		c.usage(c.Stderr, program)
		return 2
	}
	return 1
}

func (c Command) run(args []string) error {
	if len(args) == 0 {
		return usageError{"missing action"}
	}
	// No message repeats an argument: a key or an RPC URL with a credential in
	// the wrong place would end up on the terminal and in logs.
	action, ok := actions[args[0]]
	if !ok {
		return usageError{"unknown action"}
	}

	fs := flag.NewFlagSet(Name, flag.ContinueOnError)
	fs.SetOutput(io.Discard) // Run prints the error and the usage itself.
	// A flag given twice would leave the first value unsigned without a word,
	// or lengthen a life or widen a grantee that was given first.
	// refused is the flag that did not take its value, and why. The flag
	// package's own error quotes the value.
	var refused string
	add := func(name string, isBool bool, set func(string) error) {
		fs.Var(&onceFlag{isBool: isBool, set: set, refuse: func(why string) { refused = "-" + name + ": " + why }}, name, "")
	}
	once := func(name string) *string {
		v := new(string)
		add(name, false, func(s string) error { *v = s; return nil })
		return v
	}
	database := once("database")
	table := once("table")
	tableType := once("table-type")
	grantee := once("grantee")
	public := new(bool)
	add("public", true, func(s string) (err error) { *public, err = strconv.ParseBool(s); return err })
	privileges := once("privileges")
	maxFee := once("max-fee")
	expires := new(time.Duration)
	*expires = defaultExpiry
	add("expires", false, func(s string) (err error) { *expires, err = time.ParseDuration(s); return err })
	network := once("network")
	rpcURL := once("rpc-url")
	chainID := once("chain-id")
	contract := once("contract")
	keyFile := once("key-file")
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return errHelp
		}
		if refused != "" {
			return usageError{refused}
		}
		// A flag that is not defined, or one without its value: the text names
		// the flag only.
		return usageError{err.Error()}
	}
	if fs.NArg() != 0 {
		return usageError{"unexpected argument after the flags"}
	}
	explicit := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })

	req := databaseauth.Request{Action: action, Database: *database, Table: *table, MaxFee: new(big.Int)}
	if *database == "" {
		return usageError{"-database is required"}
	}
	if action == databaseauth.CreateDatabase && !ValidNewDatabaseName(*database) {
		return usageError{"the name of a new database starts with a letter and has letters, digits and single underscores between them, 63 characters at most"}
	}
	creates := action == databaseauth.CreateDatabase || action == databaseauth.CreateTable
	permission := action == databaseauth.Grant || action == databaseauth.Revoke
	if (action == databaseauth.CreateTable) != explicit["table"] || (explicit["table"] && *table == "") {
		return usageError{"-table is required for create-table and belongs to no other action"}
	}
	if explicit["table-type"] && (action != databaseauth.CreateTable || (*tableType != databaseauth.TableTypeUser && *tableType != databaseauth.TableTypeUserSI)) {
		return usageError{"-table-type accepts user or user_si for create-table only"}
	}
	if action == databaseauth.CreateTable {
		req.TableType = databaseauth.TableTypeUser
		if explicit["table-type"] {
			req.TableType = *tableType
		}
	}
	if !permission && (explicit["grantee"] || explicit["public"] || explicit["privileges"]) {
		return usageError{"-grantee, -public and -privileges belong to grant and revoke"}
	}
	if creates != explicit["max-fee"] {
		return usageError{"-max-fee is required for create-database and create-table and belongs to no other action"}
	}
	if creates {
		// Decimal digits only: SetString would also take a sign and underscores.
		if *maxFee == "" || strings.Trim(*maxFee, "0123456789") != "" {
			return usageError{"-max-fee is a number of token base units (wei), in decimal digits"}
		}
		if _, ok := req.MaxFee.SetString(*maxFee, 10); !ok || req.MaxFee.BitLen() > 256 {
			return usageError{"-max-fee is out of range"}
		}
	}
	if permission {
		if *public == explicit["grantee"] {
			return usageError{"grant and revoke take either -grantee <address> or -public"}
		}
		if !*public {
			if !common.IsHexAddress(*grantee) || common.HexToAddress(*grantee) == (common.Address{}) {
				return usageError{"-grantee is not an account address"}
			}
			req.Grantee = common.HexToAddress(*grantee)
		}
		req.PublicRead = *public
		bits, err := parsePrivileges(*privileges)
		if err != nil {
			return err
		}
		if *public && bits != privilegeBits["read"] {
			return usageError{"-public takes -privileges read only"}
		}
		req.Bits = bits
	}
	if *expires < minExpiry || *expires > maxExpiry {
		return usageError{fmt.Sprintf("-expires is between %s and %s", minExpiry, maxExpiry)}
	}

	target, err := c.target(explicit, *network, *rpcURL, *chainID, *contract)
	if err != nil {
		return err
	}
	req.ChainID, req.Contract = target.ChainID, target.Contract

	if explicit["key-file"] && *keyFile == "" {
		return usageError{"-key-file is empty"}
	}
	key, err := c.key(*keyFile)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()
	rpc, closeRPC, err := c.Dial(ctx, target.RPCURL)
	if err != nil {
		return fmt.Errorf("connect to the chain RPC: %s", withoutURL(err, target.RPCURL))
	}
	defer closeRPC()
	req.Deadline = time.Now().Add(*expires)
	prefix, err := req.SignPrefix(ctx, rpc, key)
	if err != nil {
		msg := withoutURL(err, target.RPCURL)
		if strings.Contains(msg, "read database nonce") {
			// What a contract answers that has no databaseNonce: an older
			// implementation behind the proxy, or another contract.
			msg += fmt.Sprintf(" (does the contract %s on chain %d take signed actions?)", req.Contract, req.ChainID)
		}
		return errors.New(msg)
	}

	fmt.Fprintf(c.Stderr, "%s: signed %s on %s for account %s, chain %d, contract %s",
		Name, args[0], describe(req), crypto.PubkeyToAddress(key.PublicKey), req.ChainID, req.Contract)
	if creates {
		fmt.Fprintf(c.Stderr, ", fee at most %s", req.MaxFee)
	}
	fmt.Fprintf(c.Stderr, "; good for one statement until %s\n", req.Deadline.Format(time.RFC3339))
	_, err = fmt.Fprintln(c.Stdout, prefix)
	return err
}

func describe(req databaseauth.Request) string {
	switch req.Action {
	case databaseauth.CreateTable:
		return "table " + req.Database + "." + req.Table + ", type " + req.TableType
	case databaseauth.Grant, databaseauth.Revoke:
		who := req.Grantee.Hex()
		if req.PublicRead {
			who = "everyone"
		}
		names := make([]string, 0, len(privilegeBits))
		for name, bit := range privilegeBits {
			if req.Bits&bit != 0 {
				names = append(names, name)
			}
		}
		sort.Strings(names)
		return fmt.Sprintf("database %s, %s, %s", req.Database, strings.Join(names, "+"), who)
	default:
		return "database " + req.Database
	}
}

func parsePrivileges(list string) (uint8, error) {
	var bits uint8
	for _, name := range strings.Split(list, ",") {
		bit, ok := privilegeBits[strings.ToLower(strings.TrimSpace(name))]
		if !ok {
			return 0, usageError{"-privileges is a comma-separated list of read, write and admin"}
		}
		bits |= bit
	}
	return bits, nil
}

// target resolves what is signed for and which RPC is asked: the network's
// preset, with each value replaced by its flag, and the RPC URL also by its
// environment variable. All three values have to be known in the end.
func (c Command) target(explicit map[string]bool, network, rpcURL, chainID, contract string) (Network, error) {
	if !explicit["network"] {
		if network = c.Getenv(EnvNetwork); network == "" {
			network = c.DefaultNetwork
		}
	}
	var target Network
	if network != "" {
		preset, ok := c.Networks[network]
		// A named network that this program has no Databases contract for can
		// still be signed for, with what is signed for given by hand.
		if !ok && (!explicit["chain-id"] || !explicit["contract"]) {
			return Network{}, usageError{fmt.Sprintf("no Databases contract is known for network %q: give -chain-id, -contract and an RPC URL", network)}
		}
		target = preset
	}
	if explicit["rpc-url"] {
		if rpcURL == "" {
			return Network{}, usageError{"-rpc-url is empty"}
		}
	} else {
		rpcURL = c.Getenv(EnvRPCURL)
	}
	if rpcURL != "" {
		target.RPCURL = rpcURL
	}
	if explicit["chain-id"] {
		id, err := strconv.ParseUint(chainID, 10, 64)
		if err != nil || id == 0 {
			return Network{}, usageError{"-chain-id is a positive number"}
		}
		target.ChainID = id
	}
	if explicit["contract"] {
		if !common.IsHexAddress(contract) || common.HexToAddress(contract) == (common.Address{}) {
			return Network{}, usageError{"-contract is not a contract address"}
		}
		target.Contract = common.HexToAddress(contract)
	}
	if target.RPCURL != "" && !validRPCURL(target.RPCURL) {
		return Network{}, usageError{"the RPC URL is not an http, https, ws or wss URL"}
	}
	if target.RPCURL == "" || target.ChainID == 0 || target.Contract == (common.Address{}) {
		return Network{}, usageError{"-chain-id, -contract and an RPC URL (-rpc-url or $" + EnvRPCURL + ") are required without a network that has them"}
	}
	return target, nil
}

// key reads the signing key: the file, else the first of the two environment
// variables that is set. No error of it shows any part of the key.
func (c Command) key(file string) (*ecdsa.PrivateKey, error) {
	var text, source string
	switch {
	case file != "":
		b, err := readKeyFile(file)
		if err != nil {
			// Without the name: a key passed in place of its file would be shown.
			var pathErr *os.PathError
			if errors.As(err, &pathErr) {
				err = pathErr.Err
			}
			return nil, fmt.Errorf("read -key-file: %w", err)
		}
		text, source = string(b), "-key-file"
	case c.Getenv(EnvKey) != "":
		text, source = c.Getenv(EnvKey), EnvKey
	case c.Getenv(EnvAgentKey) != "":
		text, source = c.Getenv(EnvAgentKey), EnvAgentKey
	default:
		return nil, usageError{"no key: give -key-file, or set " + EnvKey + " or " + EnvAgentKey}
	}
	text = strings.TrimSpace(text)
	if strings.HasPrefix(text, "0x") || strings.HasPrefix(text, "0X") {
		text = text[2:]
	}
	key, err := crypto.HexToECDSA(text)
	if err != nil {
		return nil, fmt.Errorf("%s does not hold a private key (64 hex digits)", source)
	}
	// The agent's key is the account's own key, unless the agent acts for an
	// owner: then the statement runs as the owner, and a prefix signed by the
	// operator is refused.
	if owner := c.Getenv(EnvAgentOwner); source == EnvAgentKey && owner != "" &&
		(!common.IsHexAddress(owner) || common.HexToAddress(owner) != crypto.PubkeyToAddress(key.PublicKey)) {
		return nil, usageError{EnvAgentKey + " is an operator key (" + EnvAgentOwner + " is set): the owner's key signs here, give -key-file or " + EnvKey}
	}
	return key, nil
}

func readKeyFile(name string) ([]byte, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxKeyFile+1))
	if err == nil && len(b) > maxKeyFile {
		err = errors.New("the file is too large for a key")
	}
	return b, err
}

// onceFlag is a flag that refuses a second value. It reports a value it does
// not take through refuse, without the value.
type onceFlag struct {
	set    func(string) error
	refuse func(why string)
	isBool bool
	seen   bool
}

func (f *onceFlag) String() string { return "" }

// IsBoolFlag lets a boolean flag stand without a value.
func (f *onceFlag) IsBoolFlag() bool { return f.isBool }

func (f *onceFlag) Set(s string) error {
	why := ""
	if f.seen {
		why = "the flag is given twice"
	} else if f.seen = true; f.set(s) != nil {
		why = "the value does not parse"
	}
	if why == "" {
		return nil
	}
	f.refuse(why)
	return errors.New(why)
}

// validRPCURL reports whether raw is a URL the chain client can dial. Checked
// here because the client's own error for a URL that does not parse quotes it.
func validRPCURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return false
	}
	switch u.Scheme {
	case "http", "https", "ws", "wss":
		return true
	}
	return false
}

// withoutURL is the text of an error from the chain RPC without the URL, whose
// path, query or user information can hold a credential of the endpoint. An
// error text can hold the URL as it is or quoted, with its special characters
// escaped, so each part is looked for in both forms.
func withoutURL(err error, rawURL string) string {
	msg := err.Error()
	parts := []string{rawURL}
	if u, parseErr := url.Parse(rawURL); parseErr == nil {
		parts = append(parts, u.String(), u.Redacted(), u.RequestURI(), u.EscapedPath(), u.Path, u.RawQuery)
		if u.User != nil {
			password, _ := u.User.Password()
			parts = append(parts, u.User.String(), u.User.Username(), password)
		}
	}
	var secrets []string
	for _, part := range parts {
		if len(part) > 1 {
			quoted := strconv.Quote(part)
			secrets = append(secrets, part, quoted[1:len(quoted)-1])
		}
	}
	// Longest first, so that a part does not break up the whole.
	sort.Slice(secrets, func(i, j int) bool { return len(secrets[i]) > len(secrets[j]) })
	for _, secret := range secrets {
		msg = strings.ReplaceAll(msg, secret, "<rpc-url>")
	}
	return msg
}

func dial(ctx context.Context, url string) (databaseauth.Reader, func(), error) {
	client, err := ethclient.DialContext(ctx, url)
	if err != nil {
		return nil, nil, err
	}
	return client, client.Close, nil
}

func (c Command) usage(w io.Writer, program string) {
	fmt.Fprintf(w, `usage: %[1]s %[2]s <action> -database <db> [flags]

Signs one change of the on-chain database registry with the key of the account
the statement runs as, and prints the prefix to put in front of the SQL
statement, unchanged and followed by nothing but the statement. Send the
statement only when signing succeeded:

  p="$(%[1]s %[2]s create-database -database mydb -max-fee 10000000000000%[10]s)" &&
    printf '%%s' "${p}CREATE DATABASE mydb" | clickhouse-client --port 9000

For a database that exists, select it (--database mydb), so that the session is
on the indexer that hosts it.

Each prefix is good for one statement and for a short time. It is a bearer
authorization until then: keep it out of logs and out of command arguments.

actions:
  create-database  CREATE DATABASE <db>                 needs -max-fee
  drop-database    DROP DATABASE <db>
  create-table     CREATE TABLE <db>.<table> ...        needs -table and -max-fee
  grant            GRANT <privileges> ON <db>.* TO ...   needs -privileges and -grantee or -public
  revoke           REVOKE <privileges> ON <db>.* FROM ... needs -privileges and -grantee or -public

flags:
  -database <db>         the database the statement is about; a new one starts
                         with a letter and has letters, digits and single
                         underscores between them, 63 characters at most
  -table <table>         create-table: the table, without the database
  -table-type <type>     create-table only. Sign user (default) or user_si to
                         request storage integrity on a supporting network.
  -grantee <address>     grant, revoke: the account that gets or loses the privileges
  -public                grant, revoke: everyone instead of one account (read only);
                         the statement names the zero address in backquotes,
                         all 40 digits: 0x0000000000000000000000000000000000000000
  -privileges <list>     grant, revoke: read, write, admin, comma-separated; the
                         union of what the statement's privileges stand for
                         (SELECT is read, INSERT is write, CREATE TABLE, DROP
                         TABLE and schema ALTERs are admin, ALL is all three);
                         write includes reading and creating and dropping tables
  -max-fee <wei>         create-database, create-table: the most the creation may
                         cost, in token base units (10^18 to a token), paid from
                         the account's Billing balance; the statement is also
                         charged as a query, which this does not cap
  -expires <duration>    how long the prefix is good for (default %[3]s, at most %[4]s)
  -key-file <file>       file with the account's private key in hex; else $%[5]s,
                         else $%[6]s. With an operator key the agent signs the
                         query and the owner's key signs here.
                         A flag takes one value: none is given twice.
  -network <name>        network preset (also $%[7]s)%[8]s
  -rpc-url <url>         chain RPC, for the chain id check and the database nonce
                         (also $%[9]s); use one you trust
  -chain-id <id>         chain id that is signed for
  -contract <address>    Databases contract (its proxy) that is signed for
`, program, Name, defaultExpiry, maxExpiry, EnvKey, EnvAgentKey, EnvNetwork, c.networksHelp(), EnvRPCURL, c.targetExample())
}

// targetExample is what the example of the usage text needs besides the
// action: nothing in a program that signs for a network by default, else the
// three values that say what is signed for and which RPC is asked.
func (c Command) targetExample() string {
	if _, ok := c.Networks[c.DefaultNetwork]; ok {
		return ""
	}
	return " \\\n      -chain-id <id> -contract <address> -rpc-url <url>"
}

func (c Command) networksHelp() string {
	if len(c.Networks) == 0 {
		return "; this program knows none: give -chain-id, -contract and -rpc-url"
	}
	names := make([]string, 0, len(c.Networks))
	for name := range c.Networks {
		names = append(names, name)
	}
	sort.Strings(names)
	text := "; known: " + strings.Join(names, ", ")
	if c.DefaultNetwork != "" {
		text += "; default " + c.DefaultNetwork
	}
	return text
}
