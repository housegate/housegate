package databaseauth

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math/big"
	"regexp"
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/housegate/housegate/pkg/sqlsurface"
)

const (
	defaultPrefix = "/*sentio-dba:0x"
	siPrefix      = "/*sentio-dba:" + TableTypeUserSI + ":0x"
	// Four ABI head words, length and three words for a 65-byte signature.
	encodedSize = 8 * 32 * 2
)

var (
	ErrInvalidAuthorization = errors.New("invalid database authorization prefix")
	reserved                = regexp.MustCompile(`(?i)sentio-dba`)
	// The native protocol normally carries INSERT data in separate packets.
	// For a self-contained FORMAT block, never treat its bytes as SQL. Only
	// stop at an unambiguous, direct INSERT header, without SELECT or settings.
	formatHeader = regexp.MustCompile(`(?i)\bFORMAT[ \t]+[a-z_][a-z_0-9]*[ \t]*\r?\n`)
)

// Authorization holds a canonical envelope. The table type is the SQL
// declaration for CREATE TABLE. The contract must still verify that the
// signature actually covers it, the target, and the current database nonce.
// SignedQuery is a bearer credential. Never log or forward it to ClickHouse.
type Authorization struct {
	Action      Action
	TableType   string
	Account     common.Address
	Deadline    int64
	SignedQuery []byte
}

// inlineInsertData proves that any marker occurs exclusively in the
// payload. The line break must follow a complete INSERT header. In
// particular, FORMAT inside a SELECT, comment or string is not a boundary.
func inlineInsertData(sql string) bool {
	loc := formatHeader.FindStringIndex(sql)
	if loc == nil || reserved.MatchString(sql[:loc[1]]) {
		return false
	}
	s, err := sqlsurface.ScanWith(sql[:loc[1]], sqlsurface.Options{DecodeIdentifierEscapes: true})
	if err != nil {
		return false
	}
	tokens := s.Tokens
	take := func(k sqlsurface.TokenKind, word string) bool {
		if len(tokens) == 0 || tokens[0].Kind != k || !strings.EqualFold(tokens[0].Text, word) {
			return false
		}
		tokens = tokens[1:]
		return true
	}
	id := func() bool {
		if len(tokens) == 0 || tokens[0].Kind != sqlsurface.TokenWord && tokens[0].Kind != sqlsurface.TokenQuoted {
			return false
		}
		tokens = tokens[1:]
		return true
	}
	if !take(sqlsurface.TokenWord, "INSERT") || !take(sqlsurface.TokenWord, "INTO") {
		return false
	}
	take(sqlsurface.TokenWord, "TABLE")
	if !id() || take(sqlsurface.TokenPunct, ".") && !id() {
		return false
	}
	if take(sqlsurface.TokenPunct, "(") {
		if !id() {
			return false
		}
		for take(sqlsurface.TokenPunct, ",") {
			if !id() {
				return false
			}
		}
		if !take(sqlsurface.TokenPunct, ")") {
			return false
		}
	}
	return take(sqlsurface.TokenWord, "FORMAT") && len(tokens) == 1 && tokens[0].Kind == sqlsurface.TokenWord
}

// HasAuthorization reports valid or malformed reserved syntax. A string
// literal containing the marker is ordinary query content.
func HasAuthorization(sql string) bool {
	_, a, err := ParseSQL(sql)
	return a != nil || err != nil
}

// ParseSQL returns the SQL for the execution engine and, when present, the
// separate authorization for the host. It does not decide access rights.
func ParseSQL(sql string) (string, *Authorization, error) {
	if !strings.Contains(sql, "-") || !reserved.MatchString(sql) || inlineInsertData(sql) {
		return sql, nil, nil
	}
	var auth *Authorization
	body := sql
	switch {
	case strings.HasPrefix(sql, defaultPrefix), strings.HasPrefix(sql, siPrefix):
		kind, prefix := TableTypeUser, defaultPrefix
		if strings.HasPrefix(sql, siPrefix) {
			kind, prefix = TableTypeUserSI, siPrefix
		}
		raw := sql[len(prefix):]
		if len(raw) <= encodedSize+3 || raw[encodedSize:encodedSize+3] != "*/ " {
			return "", nil, ErrInvalidAuthorization
		}
		var err error
		auth, err = decodeAuthorization(kind, raw[:encodedSize])
		if err != nil {
			return "", nil, err
		}
		body = raw[encodedSize+3:]
	}
	var extra bool
	surface, err := sqlsurface.ScanWithComments(body, sqlsurface.Options{DecodeStringEscapes: true, DecodeIdentifierEscapes: true}, func(comment string) {
		if reserved.MatchString(comment) {
			extra = true
		}
	})
	if extra || err != nil {
		return "", nil, ErrInvalidAuthorization
	}
	if auth == nil {
		return sql, nil, nil
	}
	tokens := surface.Tokens
	word := func(i int, want string) bool {
		return i < len(tokens) && tokens[i].Kind == sqlsurface.TokenWord && strings.EqualFold(tokens[i].Text, want)
	}
	switch {
	case word(0, "CREATE") && word(1, "TABLE"):
		auth.Action = CreateTable
	case auth.TableType == TableTypeUserSI:
		return "", nil, ErrInvalidAuthorization
	case word(0, "CREATE") && word(1, "DATABASE"):
		auth.Action = CreateDatabase
	case word(0, "DROP") && word(1, "DATABASE"):
		auth.Action = DeleteDatabase
	case word(0, "GRANT"):
		auth.Action = Grant
	case word(0, "REVOKE"):
		auth.Action = Revoke
	default:
		return "", nil, ErrInvalidAuthorization
	}
	if auth.Action != CreateTable {
		auth.TableType = ""
	}
	depth := 0
	settings := false
	for i, tok := range tokens {
		if tok.Kind == sqlsurface.TokenPunct {
			switch tok.Text {
			case "(":
				depth++
			case ")":
				depth--
			}
		}
		if depth == 0 && word(i, "SETTINGS") {
			settings = true
		}
		if tok.Kind == sqlsurface.TokenPunct && tok.Text == ";" && i != len(tokens)-1 {
			return "", nil, ErrInvalidAuthorization
		}
		if auth.Action == CreateTable && settings && depth == 0 && (tok.Kind == sqlsurface.TokenWord || tok.Kind == sqlsurface.TokenQuoted) &&
			IsStorageIntegritySetting(tok.Text) && i+1 < len(tokens) &&
			tokens[i+1].Kind == sqlsurface.TokenPunct && tokens[i+1].Text == "=" {
			return "", nil, errors.New("storage_integrity is not a table setting. Use database-authorize create-table -table-type user_si")
		}
	}
	return body, auth, nil
}

// IsStorageIntegritySetting matches both the unsupported table setting
// and the SQL_ spelling that servers accepting custom settings would ignore.
func IsStorageIntegritySetting(key string) bool {
	return strings.EqualFold(key, "storage_integrity") || strings.EqualFold(key, "SQL_storage_integrity")
}

func decodeAuthorization(kind, encoded string) (*Authorization, error) {
	raw, err := hex.DecodeString(encoded)
	if err != nil || hex.EncodeToString(raw) != encoded {
		return nil, ErrInvalidAuthorization
	}
	values, err := envelope.Unpack(raw)
	if err != nil {
		return nil, ErrInvalidAuthorization
	}
	account := values[0].(common.Address)
	deadline := values[1].(*big.Int)
	sig := values[3].([]byte)
	if account == (common.Address{}) || !deadline.IsInt64() || deadline.Sign() <= 0 || len(sig) != 65 || (sig[64] != 27 && sig[64] != 28) {
		return nil, ErrInvalidAuthorization
	}
	canonical, err := envelope.Pack(values...)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, ErrInvalidAuthorization
	}
	return &Authorization{TableType: kind, Account: account, Deadline: deadline.Int64(), SignedQuery: raw}, nil
}
