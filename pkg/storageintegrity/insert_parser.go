package storageintegrity

import (
	"errors"
	"fmt"
	"strings"

	"github.com/housegate/housegate/pkg/sqlident"
	"github.com/housegate/housegate/pkg/sqlsurface"
)

// ErrBackslashEscapedIdentifier, ErrNestedBlockComment and ErrBareHash are
// declared by the lexer this parser runs on, sqlsurface.Scanner. Each name
// here is that same value, so errors.Is matches under either name.
var (
	// ErrNotInsert means the first SQL token is not INSERT.
	ErrNotInsert = errors.New("storage_integrity: statement is not an INSERT")
	// ErrInsertIntoFunction identifies ClickHouse's table-function INSERT form,
	// which has no declared logical table identity and cannot enter the SI lane.
	ErrInsertIntoFunction = errors.New("storage_integrity: INSERT INTO FUNCTION is not supported on the SI lane")
	// ErrBackslashEscapedIdentifier rejects quoted identifiers whose decoded
	// bytes depend on ClickHouse's C-style escape table. The SI lane supports
	// doubled quote escaping and fails closed rather than risk signing a
	// different structured target from the table ClickHouse executes against.
	ErrBackslashEscapedIdentifier = sqlsurface.ErrBackslashEscapedIdentifier
	// ErrNestedBlockComment rejects a block comment that opens another one.
	// ClickHouse nests block comments, so "/* /* */ x */" is one comment there
	// while a first-"*/" scanner resumes at x; measured on 26.8, that let
	// INSERT INTO t /* /* */ (a) -- */ (b) VALUES (7) write b while the
	// scanner read a. The SI lane refuses rather than model nesting.
	ErrNestedBlockComment = sqlsurface.ErrNestedBlockComment
	// ErrBareHash rejects a # that opens no ClickHouse comment: only "# " and
	// "#!" do, and ClickHouse refuses any other # as a syntax error. It is
	// sqlsurface.ErrScannerBareHash, not sqlsurface.ErrBareHash, which
	// sqlsurface.Scan reports under another text.
	ErrBareHash = sqlsurface.ErrScannerBareHash
)

// InsertTarget is the decoded, structured target of an INSERT. Database and
// Table never contain SQL quoting; ExplicitDatabase records whether the SQL
// supplied the database rather than inheriting the session database.
type InsertTarget struct {
	Database         string
	Table            string
	ExplicitDatabase bool
}

// CanonicalID returns the unambiguous logical table id used by envelopes.
// Segments containing dots, dashes, or backticks stay separately quoted.
func (t InsertTarget) CanonicalID() string {
	if t.Database == "" || t.Table == "" {
		return ""
	}
	return sqlident.NormalizePath(sqlident.Quote(t.Database) + "." + sqlident.Quote(t.Table))
}

type insertTargetParse struct {
	target InsertTarget
	end    int
}

// ParseInsertTarget parses INSERT [INTO] [TABLE] <db.table>, skipping SQL
// whitespace/comments and decoding quoted identifier segments. Table
// functions are rejected explicitly rather than being mistaken for a table
// named FUNCTION.
func ParseInsertTarget(sql string) (InsertTarget, error) {
	parsed, err := parseInsertTarget(sql)
	return parsed.target, err
}

// ResolveInsertTarget fills an unqualified target from the decoded session
// database. The returned value remains structured so registry lookup never has
// to split a canonical SQL identifier string.
func ResolveInsertTarget(sql, sessionDatabase string) (InsertTarget, error) {
	target, err := ParseInsertTarget(sql)
	if err != nil {
		return InsertTarget{}, err
	}
	if target.Database == "" {
		// SessionState stores the decoded identifier, not SQL source text. Spaces
		// can therefore be significant bytes of a quoted ClickHouse database name.
		target.Database = sessionDatabase
		if target.Database == "" {
			return InsertTarget{}, fmt.Errorf("storage_integrity: INSERT target %q must be database-qualified or the session must select a database", target.Table)
		}
	}
	if target.CanonicalID() == "" {
		return InsertTarget{}, fmt.Errorf("storage_integrity: invalid INSERT target database=%q table=%q", target.Database, target.Table)
	}
	return target, nil
}

func parseInsertTarget(sql string) (insertTargetParse, error) {
	s := sqlsurface.Scanner{SQL: sql}
	word, ok, err := s.BareWord()
	if err != nil {
		return insertTargetParse{}, err
	}
	if !ok || !strings.EqualFold(word, "INSERT") {
		return insertTargetParse{}, ErrNotInsert
	}
	word, ok, err = s.BareWord()
	if err != nil {
		return insertTargetParse{}, err
	}
	if !ok || !strings.EqualFold(word, "INTO") {
		return insertTargetParse{}, fmt.Errorf("storage_integrity: INSERT requires INTO followed by a table target")
	}

	if err := s.Skip(); err != nil {
		return insertTargetParse{}, err
	}
	first, quoted, ok, err := s.Identifier()
	if err != nil {
		return insertTargetParse{}, err
	}
	if !ok {
		return insertTargetParse{}, fmt.Errorf("storage_integrity: INSERT requires a table target")
	}
	if !quoted && strings.EqualFold(first, "FUNCTION") {
		return insertTargetParse{}, ErrInsertIntoFunction
	}
	if !quoted && strings.EqualFold(first, "TABLE") {
		first, quoted, ok, err = s.Identifier()
		if err != nil {
			return insertTargetParse{}, err
		}
		if !ok {
			return insertTargetParse{}, fmt.Errorf("storage_integrity: INSERT INTO TABLE requires a table target")
		}
		if !quoted && strings.EqualFold(first, "FUNCTION") {
			return insertTargetParse{}, ErrInsertIntoFunction
		}
	}

	if err := s.Skip(); err != nil {
		return insertTargetParse{}, err
	}
	target := InsertTarget{Table: first}
	if s.Take('.') {
		second, _, ok, err := s.Identifier()
		if err != nil {
			return insertTargetParse{}, err
		}
		if !ok {
			return insertTargetParse{}, fmt.Errorf("storage_integrity: INSERT target has an empty table segment")
		}
		target.Database = first
		target.Table = second
		target.ExplicitDatabase = true
		if err := s.Skip(); err != nil {
			return insertTargetParse{}, err
		}
		if s.Take('.') {
			return insertTargetParse{}, fmt.Errorf("storage_integrity: INSERT target must have at most database.table segments")
		}
	}
	return insertTargetParse{target: target, end: s.Pos}, nil
}

// InsertColumnList decodes the optional column list immediately following the
// INSERT target. Comments are ignored and the SQL order is preserved.
func InsertColumnList(sql string) ([]string, bool, error) {
	parsed, err := parseInsertTarget(sql)
	if err != nil {
		return nil, false, err
	}
	s := sqlsurface.Scanner{SQL: sql, Pos: parsed.end}
	if err := s.Skip(); err != nil {
		return nil, false, err
	}
	if !s.Take('(') {
		return nil, false, nil
	}
	var cols []string
	for {
		name, _, ok, err := s.Identifier()
		if err != nil {
			return nil, true, err
		}
		if !ok {
			return nil, true, fmt.Errorf("storage_integrity: empty column name in INSERT column list")
		}
		cols = append(cols, name)
		if err := s.Skip(); err != nil {
			return nil, true, err
		}
		switch {
		case s.Take(','):
			continue
		case s.Take(')'):
			return cols, true, nil
		default:
			return nil, true, fmt.Errorf("storage_integrity: expected ',' or ')' in INSERT column list")
		}
	}
}

// InlineInsertSettingKeys returns the names in a top-level INSERT SETTINGS
// clause. It skips comments, quoted text, and nested expressions so callers can
// apply the same empty-user-settings policy to protocol and inline settings.
func InlineInsertSettingKeys(sql string) ([]string, error) {
	parsed, err := parseInsertTarget(sql)
	if err != nil {
		return nil, err
	}
	s := sqlsurface.Scanner{SQL: sql, Pos: parsed.end}
	depth := 0
	for {
		if err := s.Skip(); err != nil {
			return nil, err
		}
		if s.Pos >= len(sql) {
			return nil, nil
		}
		switch sql[s.Pos] {
		case '\'', '"', '`':
			if err := s.SkipQuoted(sql[s.Pos]); err != nil {
				return nil, err
			}
		case '(':
			depth++
			s.Pos++
		case ')':
			if depth > 0 {
				depth--
			}
			s.Pos++
		default:
			if sqlsurface.IsIdentifierStartByte(sql[s.Pos]) {
				word := s.TakeBareWord()
				if depth == 0 && strings.EqualFold(word, "SETTINGS") {
					return parseInlineSettings(&s)
				}
				continue
			}
			s.Pos++
		}
	}
}

func parseInlineSettings(s *sqlsurface.Scanner) ([]string, error) {
	var keys []string
	for {
		key, _, ok, err := s.Identifier()
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("storage_integrity: malformed inline SETTINGS clause: setting name is required")
		}
		keys = append(keys, key)
		if err := s.Skip(); err != nil {
			return nil, err
		}
		if !s.Take('=') {
			return nil, fmt.Errorf("storage_integrity: malformed inline SETTINGS clause for %q: '=' is required", key)
		}
		haveValue := false
		depth := 0
		for {
			if err := s.Skip(); err != nil {
				return nil, err
			}
			if s.Pos >= len(s.SQL) {
				if !haveValue {
					return nil, fmt.Errorf("storage_integrity: malformed inline SETTINGS value for %q", key)
				}
				return keys, nil
			}
			ch := s.SQL[s.Pos]
			switch ch {
			case '\'', '"', '`':
				if err := s.SkipQuoted(ch); err != nil {
					return nil, err
				}
				haveValue = true
			case '(', '[', '{':
				depth++
				haveValue = true
				s.Pos++
			case ')', ']', '}':
				if depth > 0 {
					depth--
				}
				haveValue = true
				s.Pos++
			case ',':
				if depth != 0 {
					haveValue = true
					s.Pos++
					continue
				}
				if !haveValue {
					return nil, fmt.Errorf("storage_integrity: malformed inline SETTINGS value for %q", key)
				}
				s.Pos++
				goto nextSetting
			default:
				if sqlsurface.IsIdentifierStartByte(ch) {
					word := s.TakeBareWord()
					if depth == 0 && haveValue && isInsertPayloadSourceKeyword(word) {
						return keys, nil
					}
					haveValue = true
					continue
				}
				haveValue = true
				s.Pos++
			}
		}
	nextSetting:
	}
}

func isInsertPayloadSourceKeyword(word string) bool {
	return strings.EqualFold(word, "FORMAT") || strings.EqualFold(word, "VALUES") || strings.EqualFold(word, "SELECT") || strings.EqualFold(word, "WITH")
}
