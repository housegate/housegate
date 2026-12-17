package storageintegrity

import (
	"errors"
	"fmt"
	"strings"

	"github.com/housegate/housegate/pkg/sqlsurface"
)

// InlineValuesErrorPrefix starts every named refusal of the signed inline
// VALUES lane, so an operator can tell an agent-side refusal from a server
// Exception. Errors from this file already carry it; callers forward them
// unchanged rather than wrapping them again.
const InlineValuesErrorPrefix = "storage_integrity inline VALUES: "

// ErrNotInlineValues means the statement is not a 26.x-shaped inline
// INSERT ... VALUES and keeps today's behavior: FORMAT, SELECT, WITH,
// non-INSERT text, and the 25.x truncated shape whose rows text is empty.
var ErrNotInlineValues = errors.New("not an inline VALUES insert")

// InlineValuesInsert is a decoded inline INSERT ... VALUES statement. Columns
// is nil when the statement has no column list. Rows is the verbatim text
// after the VALUES keyword with surrounding ASCII whitespace and at most one
// trailing ';' removed; the evaluator sends it byte for byte, so it must never
// be normalized here.
type InlineValuesInsert struct {
	Target  InsertTarget
	Columns []string
	Rows    string
}

// ParseInlineValuesInsert decodes a complete inline
// INSERT INTO [db.]t [(cols)] VALUES <rows> statement (spec 2026-09-23 D1),
// reusing the SI lane's target scanner and identifier rules. The inline-only
// prefix parser requires VALUES to follow the target or optional column list
// directly, so a later statement or arbitrary token cannot supply the rows.
// ErrNotInlineValues means "leave this statement on the ordinary path"; every
// other error is a named refusal carrying InlineValuesErrorPrefix.
func ParseInlineValuesInsert(sql string) (InlineValuesInsert, error) {
	parsed, err := parseInsertTarget(sql)
	if err != nil {
		if errors.Is(err, ErrNotInsert) {
			return InlineValuesInsert{}, ErrNotInlineValues
		}
		return InlineValuesInsert{}, fmt.Errorf("%s%w", InlineValuesErrorPrefix, err)
	}
	cols, end, err := parseInlineValuesPrefix(sql, parsed.end)
	if err != nil {
		return InlineValuesInsert{}, err
	}
	if err := rejectInlineValuesSettings(sql); err != nil {
		return InlineValuesInsert{}, err
	}
	rows, err := trimTrailingStatement(trimInlineSpace(sql[end:]))
	if err != nil {
		return InlineValuesInsert{}, err
	}
	if rows == "" {
		// The 25.x truncated shape: the client streams the rows instead.
		return InlineValuesInsert{}, ErrNotInlineValues
	}
	return InlineValuesInsert{Target: parsed.target, Columns: cols, Rows: rows}, nil
}

// parseInlineValuesPrefix starts immediately after a parsed INSERT target and
// consumes only an optional column list followed by VALUES. It deliberately
// never uses insertDataSourceAt to accept rows: that shared classifier scans
// the whole SQL for legacy callers, while this admission boundary must reject
// intervening statements and arbitrary syntax. It consults that classifier
// only after leading SETTINGS to preserve non-inline FORMAT/SELECT/WITH
// fallthrough before applying the inline-only SETTINGS rejection.
func parseInlineValuesPrefix(sql string, pos int) ([]string, int, error) {
	s := sqlsurface.Scanner{SQL: sql, Pos: pos}
	if err := s.Skip(); err != nil {
		return nil, 0, fmt.Errorf("%s%w", InlineValuesErrorPrefix, err)
	}
	var cols []string
	if s.Take('(') {
		for {
			name, _, ok, err := s.Identifier()
			if err != nil {
				return nil, 0, fmt.Errorf("%s%w", InlineValuesErrorPrefix, err)
			}
			if !ok {
				return nil, 0, fmt.Errorf("%sempty column name in INSERT column list", InlineValuesErrorPrefix)
			}
			cols = append(cols, name)
			if err := s.Skip(); err != nil {
				return nil, 0, fmt.Errorf("%s%w", InlineValuesErrorPrefix, err)
			}
			switch {
			case s.Take(','):
				continue
			case s.Take(')'):
				goto source
			default:
				return nil, 0, fmt.Errorf("%sexpected ',' or ')' in INSERT column list", InlineValuesErrorPrefix)
			}
		}
	}

source:
	if err := s.Skip(); err != nil {
		return nil, 0, fmt.Errorf("%s%w", InlineValuesErrorPrefix, err)
	}
	if s.Pos >= len(sql) {
		return nil, 0, ErrNotInlineValues
	}
	if sql[s.Pos] == ';' {
		return nil, 0, inlinePrefixErr("multi-statement input is not supported; ';' appears before VALUES", s.Pos)
	}
	word, ok, err := s.BareWord()
	if err != nil {
		return nil, 0, fmt.Errorf("%s%w", InlineValuesErrorPrefix, err)
	}
	if !ok {
		return nil, 0, inlinePrefixErr(fmt.Sprintf("token %q is not accepted between the INSERT target and VALUES", string(sql[s.Pos])), s.Pos)
	}
	if strings.EqualFold(word, "VALUES") {
		return cols, s.Pos, nil
	}
	if strings.EqualFold(word, "FORMAT") && InsertFormatHasInlineData(sql) {
		// `FORMAT Values <rows>` means the same as `VALUES <rows>`; it is how
		// rewriter-grpc's materialization re-renders an inline VALUES
		// statement. Other formats with inline data are not supported.
		if err := s.Skip(); err != nil {
			return nil, 0, fmt.Errorf("%s%w", InlineValuesErrorPrefix, err)
		}
		format, ok, err := s.BareWord()
		if err != nil {
			return nil, 0, fmt.Errorf("%s%w", InlineValuesErrorPrefix, err)
		}
		if ok && strings.EqualFold(format, "Values") {
			return cols, s.Pos, nil
		}
		return nil, 0, inlinePrefixErr(fmt.Sprintf("inline data after FORMAT %s is not supported; only FORMAT Values may carry rows in the query text", format), s.Pos-len(format))
	}
	if isInsertPayloadSourceKeyword(word) {
		return nil, 0, ErrNotInlineValues
	}
	if strings.EqualFold(word, "SETTINGS") {
		source, _, _, ok := insertDataSourceAt(sql)
		if ok && source != "VALUES" && isInsertPayloadSourceKeyword(source) {
			return nil, 0, ErrNotInlineValues
		}
		if ok && source == "VALUES" {
			if err := rejectInlineValuesSettings(sql); err != nil {
				return nil, 0, err
			}
		}
	}
	return nil, 0, inlinePrefixErr(fmt.Sprintf("token %q is not accepted between the INSERT target and VALUES", word), s.Pos-len(word))
}

func rejectInlineValuesSettings(sql string) error {
	keys, err := InlineInsertSettingKeys(sql)
	if err != nil {
		return fmt.Errorf("%sinspect inline SETTINGS: %w", InlineValuesErrorPrefix, err)
	}
	if len(keys) > 0 {
		return fmt.Errorf("%sINSERT ... VALUES ... SETTINGS is not supported on the signed inline lane (setting %q)", InlineValuesErrorPrefix, keys[0])
	}
	return nil
}

func inlinePrefixErr(reason string, offset int) error {
	return fmt.Errorf("%s%s at SQL byte offset %d", InlineValuesErrorPrefix, reason, offset)
}

// inlineASCIISpace is the whitespace trimmed around the rows text and after
// its ';'. It is ASCII only on purpose: measured on ClickHouse 26.8, U+1680
// after VALUES is a syntax error and the Values input format refuses every
// non-ASCII space after the last row, so strings.TrimSpace would accept
// statements ClickHouse rejects. Untrimmed non-ASCII bytes reach
// ValuesClosure, which refuses them outside string literals.
const inlineASCIISpace = " \t\n\r\f\v"

func trimInlineSpace(s string) string {
	return strings.Trim(s, inlineASCIISpace)
}

// trimTrailingStatement removes at most one terminating ';' and refuses text
// after it (D1: multi-statement input is out of scope). Single-quoted spans are
// skipped permissively so a ';' inside a literal stays data; the literal's own
// escapes are validated later by ValuesClosure.
func trimTrailingStatement(rows string) (string, error) {
	for i := 0; i < len(rows); {
		switch rows[i] {
		case '\'':
			j := i + 1
			for j < len(rows) {
				if rows[j] == '\\' {
					j += 2
					continue
				}
				if rows[j] == '\'' {
					if j+1 < len(rows) && rows[j+1] == '\'' {
						j += 2
						continue
					}
					j++
					break
				}
				j++
			}
			i = j
		case ';':
			if trimInlineSpace(rows[i+1:]) != "" {
				return "", fmt.Errorf("%smulti-statement input is not supported; text follows the ';' at byte offset %d", InlineValuesErrorPrefix, i)
			}
			return trimInlineSpace(rows[:i]), nil
		default:
			i++
		}
	}
	return rows, nil
}

// refusedValuesKeywords are SQL keywords refused even when a '(' follows,
// which is what stops CAST(...), IN(...) and NOT(...) from passing the
// function-call rule. Every other non-call word is refused as a bare
// identifier, so this set buys clearer errors, not coverage.
var refusedValuesKeywords = map[string]bool{
	"select": true, "from": true, "with": true, "in": true, "default": true,
	"cast": true, "as": true, "interval": true, "and": true, "or": true, "not": true,
}

// ValuesClosure is the lexical closure gate of spec 2026-09-23 D3. It accepts
// only parenthesized row tuples separated by commas, with a closed expression
// alphabet inside each tuple, so no signed row can depend on the clock, on
// randomness, on server state, or on another table. It is a deny-list policy
// gate, not an expression evaluator: ClickHouse's VALUES table function still
// refuses anything that is not a constant expression.
//
// Token grammar (the complete accepted alphabet; every other byte is refused):
//
//	rows     := tuple (space* ',' space* tuple)*
//	tuple    := '(' token+ ')'                 ; nested parentheses balance
//	token    := space | number | string | boolean | null | call | punct | operator
//	space    := ' ' | '\t' | '\n' | '\r' | '\f'
//	number   := '0' ('x'|'X') hex+ | digit+ ('.' digit*)? exponent?
//	exponent := ('e'|'E') ('+'|'-')? digit+
//	string   := "'" ( "''" | escape | not("'" or '\\') )* "'"
//	escape   := '\\' ("'" | '\\' | 'n' | 't') | '\\' 'x' hex hex
//	boolean  := "true" | "false"              ; case-insensitive
//	null     := "null"                        ; case-insensitive, never a call
//	call     := word '('                       ; '(' immediately follows word
//	word     := [A-Za-z_] [A-Za-z0-9_]*
//	punct    := '(' | ')' | ','
//	operator := '+' | '-' | '*' | '/' | '%' | '=' | '!=' | '<>' | '<' | '<=' | '>' | '>='
//
// Refused with a named error and its byte offset in rows: comments ('--', '#',
// '/*' and '//', which ClickHouse also reads as a line comment), quoted
// identifiers ('`' and '"'), heredocs ('$'), query parameters ('{'), any byte
// >= 0x80 outside a string literal, every name in refusedValuesKeywords, a word
// not immediately followed by '(' that is neither true, false nor null, a call whose
// lowercased name IsKnownNondeterministicName or IsServerStateFunctionName
// accepts, and any other byte, including ';', '[', ']', '?', '@' and ':'.
//
// pkg/sqlsurface models heredocs, {name:Type} parameters and ClickHouse's
// comment forms for the proxy-side guards, but this gate never needs their
// extents: refusing the opener outright is never less safe than delimiting the
// span. That is also why it agrees with ClickHouse 26.8's lexer on the cases
// sqlsurface refuses: every '#' is refused, not only the "# " and "#!"
// comment openers; every '$' is refused, including one directly after an
// identifier byte, where ClickHouse continues the identifier (x$$, a$b)
// instead of opening a heredoc; and every non-ASCII byte outside a literal is
// refused, whether ClickHouse would read it as Unicode whitespace or reject it.
func ValuesClosure(rows string) error {
	if strings.TrimSpace(rows) == "" {
		return fmt.Errorf("%sthe VALUES row list is empty", InlineValuesErrorPrefix)
	}

	depth := 0
	expectTuple := true
	sawTuple := false
	tupleHasValue := false
	for i := 0; i < len(rows); {
		c := rows[i]
		if sqlsurface.IsScannerSpace(c) {
			i++
			continue
		}
		switch {
		case hasPrefixAt(rows, i, "--"), hasPrefixAt(rows, i, "/*"), hasPrefixAt(rows, i, "//"), c == '#':
			return closureErr("SQL comments are not accepted", i)
		case c == '`' || c == '"':
			return closureErr("quoted identifiers are not accepted", i)
		case c == '$':
			return closureErr("heredoc string literals are not accepted", i)
		case c == '{':
			return closureErr("query parameters are not accepted", i)
		case c >= 0x80:
			return closureErr("non-ASCII byte outside a string literal is not accepted", i)
		}

		if depth == 0 {
			switch {
			case c == ')':
				return closureErr("unbalanced ')'", i)
			case c == ';' || c == '[' || c == ']' || c == '?' || c == '@' || c == ':':
				return closureErr(fmt.Sprintf("token %q is not accepted", string(c)), i)
			case expectTuple:
				if c != '(' {
					return closureErr("expected a parenthesized row tuple", i)
				}
				depth = 1
				expectTuple = false
				tupleHasValue = false
				i++
				continue
			case c == ',':
				expectTuple = true
				i++
				continue
			default:
				return closureErr("expected ',' between row tuples", i)
			}
		}

		switch {
		case c == '\'':
			next, err := scanClosureString(rows, i)
			if err != nil {
				return err
			}
			tupleHasValue = true
			i = next
		case c >= '0' && c <= '9':
			next, err := scanClosureNumber(rows, i)
			if err != nil {
				return err
			}
			tupleHasValue = true
			i = next
		case sqlsurface.IsIdentifierStartByte(c):
			start := i
			for i++; i < len(rows) && sqlsurface.IsIdentifierByte(rows[i]); i++ {
			}
			word := rows[start:i]
			lower := strings.ToLower(word)
			if refusedValuesKeywords[lower] {
				return closureErr(fmt.Sprintf("keyword %q is not accepted", word), start)
			}
			if i < len(rows) && rows[i] == '(' {
				if lower == "null" {
					return closureErr(fmt.Sprintf("keyword %q is not accepted", word), start)
				}
				if IsKnownNondeterministicName(lower) {
					return closureErr(fmt.Sprintf("nondeterministic function %q is not accepted", word), start)
				}
				if IsServerStateFunctionName(lower) {
					return closureErr(fmt.Sprintf("server-state function %q is not accepted", word), start)
				}
				tupleHasValue = true
				continue // the '(' is consumed by the next iteration
			}
			// NULL is a constant: admission rules v2 admits Nullable columns,
			// and ClickHouse's VALUES table function refuses NULL for a
			// non-Nullable declared type ("Cannot convert NULL to ..."), so
			// it never reaches a signed row as a coerced default.
			if lower != "true" && lower != "false" && lower != "null" {
				return closureErr(fmt.Sprintf("bare identifier %q is not accepted", word), start)
			}
			tupleHasValue = true
		case c == '(':
			depth++
			i++
		case c == ')':
			depth--
			if depth == 0 {
				if !tupleHasValue {
					return closureErr("empty row tuple is not accepted", i)
				}
				sawTuple = true
			}
			i++
		case c == ',':
			i++
		case hasPrefixAt(rows, i, "!="), hasPrefixAt(rows, i, "<>"), hasPrefixAt(rows, i, "<="), hasPrefixAt(rows, i, ">="):
			i += 2
		case c == '+', c == '-', c == '*', c == '/', c == '%', c == '=', c == '<', c == '>':
			i++
		default:
			return closureErr(fmt.Sprintf("token %q is not accepted", string(c)), i)
		}
	}

	if depth != 0 {
		return fmt.Errorf("%sunbalanced '(' in the VALUES row list", InlineValuesErrorPrefix)
	}
	if expectTuple && sawTuple {
		return fmt.Errorf("%sexpected a row tuple after ',' in the VALUES row list", InlineValuesErrorPrefix)
	}
	return nil
}

func closureErr(reason string, offset int) error {
	return fmt.Errorf("%s%s at byte offset %d of the VALUES row list", InlineValuesErrorPrefix, reason, offset)
}

// scanClosureString returns the offset just past a single-quoted literal,
// admitting only the ClickHouse escapes spec D3 names.
func scanClosureString(rows string, start int) (int, error) {
	for i := start + 1; i < len(rows); {
		switch rows[i] {
		case '\\':
			if i+1 >= len(rows) {
				return 0, closureErr("unterminated string literal", start)
			}
			switch rows[i+1] {
			case '\'', '\\', 'n', 't':
				i += 2
			case 'x':
				if i+3 >= len(rows) || !isClosureHex(rows[i+2]) || !isClosureHex(rows[i+3]) {
					return 0, closureErr(`escape \x requires two hexadecimal digits`, i)
				}
				i += 4
			default:
				return 0, closureErr(fmt.Sprintf("string escape %q is not accepted", rows[i:i+2]), i)
			}
		case '\'':
			if i+1 < len(rows) && rows[i+1] == '\'' {
				i += 2
				continue
			}
			return i + 1, nil
		default:
			i++
		}
	}
	return 0, closureErr("unterminated string literal", start)
}

// scanClosureNumber returns the offset just past a numeric literal; a leading
// sign is an operator token, not part of the number. It enforces the token's
// own mandatory digits and refuses an identifier or another decimal point
// glued to the number instead of treating it as a second token.
func scanClosureNumber(rows string, start int) (int, error) {
	if rows[start] == '0' && start+1 < len(rows) && (rows[start+1] == 'x' || rows[start+1] == 'X') {
		i := start + 2
		if i >= len(rows) || !isClosureHex(rows[i]) {
			return 0, closureErr("hexadecimal literal requires at least one digit", start)
		}
		for ; i < len(rows) && isClosureHex(rows[i]); i++ {
		}
		if i < len(rows) && (sqlsurface.IsIdentifierByte(rows[i]) || rows[i] == '.') {
			return 0, closureErr("numeric literal is not delimited", i)
		}
		if len(strings.TrimLeft(rows[start+2:i], "0")) > 16 {
			return 0, closureErr(wideLiteralRefusal, start)
		}
		return i, nil
	}

	i := scanClosureDigits(rows, start)
	integerEnd := i
	if i < len(rows) && rows[i] == '.' {
		i = scanClosureDigits(rows, i+1)
	}
	if i < len(rows) && (rows[i] == 'e' || rows[i] == 'E') {
		exponent := i
		i++
		if i < len(rows) && (rows[i] == '+' || rows[i] == '-') {
			i++
		}
		if i >= len(rows) || rows[i] < '0' || rows[i] > '9' {
			return 0, closureErr("exponent requires at least one digit", exponent)
		}
		i = scanClosureDigits(rows, i)
	}
	if i < len(rows) && (sqlsurface.IsIdentifierByte(rows[i]) || rows[i] == '.') {
		return 0, closureErr("numeric literal is not delimited", i)
	}
	if i == integerEnd && exceedsUInt64(rows[start:i]) {
		return 0, closureErr(wideLiteralRefusal, start)
	}
	return i, nil
}

// wideLiteralRefusal names the integer literals ClickHouse cannot keep exact.
// ClickHouse types an unquoted integer literal above UInt64 (decimal above
// 18446744073709551615, or more than 16 significant hex digits) as Float64,
// measured on 25.8 and 26.8, so a 128- or 256-bit value would be rounded
// before it reached its column. A quoted string converts exactly.
const wideLiteralRefusal = "integer literal exceeds UInt64 and ClickHouse would round it through Float64; quote it as a string ('…') to keep it exact"

// exceedsUInt64 reports whether a run of decimal digits is above
// 18446744073709551615.
func exceedsUInt64(digits string) bool {
	const max = "18446744073709551615"
	digits = strings.TrimLeft(digits, "0")
	return len(digits) > len(max) || (len(digits) == len(max) && digits > max)
}

func scanClosureDigits(rows string, i int) int {
	for ; i < len(rows) && rows[i] >= '0' && rows[i] <= '9'; i++ {
	}
	return i
}

func isClosureHex(ch byte) bool {
	return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')
}

func hasPrefixAt(s string, i int, prefix string) bool {
	return strings.HasPrefix(s[i:], prefix)
}
