package sqlsurface

import (
	"errors"
	"fmt"
	"strings"
)

// Errors a Scanner reports. The texts are the ones clients have always seen:
// the scanner was written for the storage-integrity signed INSERT lane, whose
// storageintegrity package still exports each value under its own name
// (internal design doc 2026-12-16-repo-consolidation).
var (
	// ErrBackslashEscapedIdentifier reports a backslash inside a backquoted
	// or double-quoted identifier. ClickHouse decodes C-style escapes there
	// and Scanner.Identifier decodes only a doubled quote, so the scanner
	// returns this error instead of a name that may differ from the one
	// ClickHouse resolves.
	ErrBackslashEscapedIdentifier = errors.New("storage_integrity: backslash-escaped quoted identifiers are not supported on the SI lane")
	// ErrNestedBlockComment reports a block comment that opens another one.
	// ClickHouse nests block comments, so "/* /* */ x */" is one comment there
	// while a first-"*/" scanner resumes at x; measured on 26.8, that let
	// INSERT INTO t /* /* */ (a) -- */ (b) VALUES (7) write b while the
	// scanner read a. Scanner.Skip returns this error rather than model
	// nesting; Scan, which does track the depth, never returns it.
	ErrNestedBlockComment = errors.New("storage_integrity: nested block comments are not supported on the SI lane")
	// ErrScannerBareHash reports a # that opens no ClickHouse comment: only
	// "# " and "#!" do, and ClickHouse refuses any other # as a syntax error.
	// It is the Scanner's counterpart of ErrBareHash, which Scan returns for
	// the same input under another text; the two values are distinct.
	ErrScannerBareHash = errors.New("storage_integrity: # that is not followed by a space or ! opens no ClickHouse comment")
	// ErrScannerNonASCII reports a byte >= 0x80 between tokens. Measured on
	// ClickHouse 26.8, such a byte outside a quoted token and a comment is
	// either Unicode whitespace (U+00A0, U+0085, U+200B, U+2028, U+3000 and
	// U+FEFF separate tokens) or a syntax error, and the scanner reads
	// neither: taking the byte for the start of a token would hide the tokens
	// after it. It is the Scanner's counterpart of ErrNonASCII.
	ErrScannerNonASCII = errors.New("storage_integrity: non-ASCII byte outside a quoted identifier, string literal or comment is not supported on the SI lane")
)

// ParseUseDatabase returns the decoded database for a standalone USE command.
// It accepts comments and quoted ClickHouse identifiers, including doubled
// quote escapes. A scanner error is collapsed to no match; a caller that must
// tell an unreadable USE from a statement that is not one uses
// ParseUseDatabaseStrict.
func ParseUseDatabase(sql string) (string, bool) {
	db, ok, _ := ParseUseDatabaseStrict(sql)
	return db, ok
}

// ParseUseDatabaseStrict is the error-bearing form of ParseUseDatabase: it
// returns the scanner's error, ErrBackslashEscapedIdentifier included,
// instead of reporting no match. The storage-integrity agent uses it to
// refuse a USE whose database it cannot read exactly, rather than forward it
// and keep another session database for the next unqualified INSERT.
func ParseUseDatabaseStrict(sql string) (string, bool, error) {
	s := Scanner{SQL: sql}
	word, ok, err := s.BareWord()
	if err != nil {
		return "", false, err
	}
	if !ok || !strings.EqualFold(word, "USE") {
		return "", false, nil
	}
	db, _, ok, err := s.Identifier()
	if err != nil {
		return "", false, err
	}
	if !ok || db == "" {
		return "", false, nil
	}
	if err := s.Skip(); err != nil {
		return "", false, err
	}
	if s.Take(';') {
		if err := s.Skip(); err != nil {
			return "", false, err
		}
	}
	if s.Pos != len(sql) {
		return "", false, nil
	}
	return db, true, nil
}

// LeadingKeywords returns up to n leading bare words of sql, upper-cased,
// skipping comments and whitespace with the lexer ParseUseDatabaseStrict
// uses. It stops at the first token that is not a bare word; a lexer error
// (an unterminated or nested block comment, a bare '#', a non-ASCII byte
// between tokens) is returned.
func LeadingKeywords(sql string, n int) ([]string, error) {
	s := Scanner{SQL: sql}
	var out []string
	for len(out) < n {
		word, ok, err := s.BareWord()
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		out = append(out, strings.ToUpper(word))
	}
	return out, nil
}

// WithListLeadsASelect reports whether sql, a statement starting with WITH,
// is a WITH list followed by a SELECT: ClickHouse also takes a WITH list
// before INSERT, so the leading keyword alone does not make a read. It reads
// the list's top-level shape only, [RECURSIVE] then elements separated by
// commas, each `name AS (subquery)` or `expression AS alias`, and answers
// false for anything it cannot read that way, so a statement it cannot
// classify is never failed over.
func WithListLeadsASelect(sql string) bool {
	surfaces, err := ScanWith(sql, Options{AllowStringEscapes: true})
	if err != nil {
		return false
	}
	toks := surfaces.Tokens
	word := func(i int, w string) bool {
		return i < len(toks) && toks[i].Kind == TokenWord && strings.EqualFold(toks[i].Text, w)
	}
	punct := func(i int, p string) bool {
		return i < len(toks) && toks[i].Kind == TokenPunct && toks[i].Text == p
	}
	// skipGroup returns the index just past the parenthesised group opened
	// at i, or -1 when it is not closed.
	skipGroup := func(i int) int {
		depth := 0
		for ; i < len(toks); i++ {
			switch {
			case punct(i, "("):
				depth++
			case punct(i, ")"):
				depth--
				if depth == 0 {
					return i + 1
				}
			}
		}
		return -1
	}
	i := 1 // past WITH
	if word(i, "RECURSIVE") {
		i++
	}
	for {
		// One element: everything up to its top-level AS, then a
		// parenthesised subquery or an alias name.
		start := i
		for i < len(toks) && !word(i, "AS") {
			if punct(i, ")") || punct(i, ",") {
				return false
			}
			if punct(i, "(") {
				if i = skipGroup(i); i < 0 {
					return false
				}
				continue
			}
			i++
		}
		if i == start || i >= len(toks) {
			return false
		}
		i++ // past AS
		switch {
		case punct(i, "("):
			if i = skipGroup(i); i < 0 {
				return false
			}
		case i < len(toks) && (toks[i].Kind == TokenWord || toks[i].Kind == TokenQuoted):
			i++
		default:
			return false
		}
		switch {
		case punct(i, ","):
			i++
		case word(i, "SELECT"):
			return true
		default:
			return false
		}
	}
}

// Scanner is a cursor over one SQL text for callers that read a statement
// token by token from its start: SQL is the text and Pos the offset of the
// next unread byte. It is a smaller lexer than Scan. Between tokens it skips
// whitespace (IsScannerSpace), "--" and "//" line comments, "# " and "#!"
// line comments and block comments that do not nest; it does not read
// heredocs or string escapes as Scan does. The zero Pos starts at
// the beginning of SQL, and a caller may set Pos to resume a scan.
type Scanner struct {
	SQL string
	Pos int
}

// Skip advances Pos past whitespace and comments. It returns
// ErrScannerBareHash, ErrNestedBlockComment, ErrScannerNonASCII or an
// unterminated-comment error for a span it does not read the way ClickHouse
// does.
func (s *Scanner) Skip() error {
	for s.Pos < len(s.SQL) {
		switch {
		case IsScannerSpace(s.SQL[s.Pos]):
			s.Pos++
		case s.SQL[s.Pos] == '#':
			if !strings.HasPrefix(s.SQL[s.Pos:], "# ") && !strings.HasPrefix(s.SQL[s.Pos:], "#!") {
				return fmt.Errorf("%w at SQL byte %d", ErrScannerBareHash, s.Pos)
			}
			s.skipLineComment(2)
		case s.Pos+1 < len(s.SQL) && s.SQL[s.Pos] == '-' && s.SQL[s.Pos+1] == '-':
			s.skipLineComment(2)
		case s.Pos+1 < len(s.SQL) && s.SQL[s.Pos] == '/' && s.SQL[s.Pos+1] == '/':
			// ClickHouse reads "//" as a line comment wherever it stands
			// (measured on 25.8 and 26.8); a token that hid behind one would
			// be executed without having been read here.
			s.skipLineComment(2)
		case s.Pos+1 < len(s.SQL) && s.SQL[s.Pos] == '/' && s.SQL[s.Pos+1] == '*':
			if err := s.skipBlockComment(); err != nil {
				return err
			}
		case s.SQL[s.Pos] >= 0x80:
			return fmt.Errorf("%w at SQL byte %d", ErrScannerNonASCII, s.Pos)
		default:
			return nil
		}
	}
	return nil
}

// skipBlockComment consumes the block comment at s.Pos in ClickHouse's own
// scan order -- an opener is matched before a closer, so "/*/" opens -- and
// refuses the first nested opener instead of tracking depth.
func (s *Scanner) skipBlockComment() error {
	start := s.Pos
	for i := s.Pos + 2; i+1 < len(s.SQL); i++ {
		switch {
		case s.SQL[i] == '/' && s.SQL[i+1] == '*':
			return fmt.Errorf("%w at SQL byte %d", ErrNestedBlockComment, i)
		case s.SQL[i] == '*' && s.SQL[i+1] == '/':
			s.Pos = i + 2
			return nil
		}
	}
	return fmt.Errorf("storage_integrity: unterminated SQL block comment at SQL byte %d", start)
}

// skipLineComment consumes a line comment through, not including, its \n.
// Measured on ClickHouse 26.8, \n is the only terminator: \r, \v, \f, NUL
// and Unicode line separators are comment text.
func (s *Scanner) skipLineComment(prefix int) {
	s.Pos += prefix
	for s.Pos < len(s.SQL) && s.SQL[s.Pos] != '\n' {
		s.Pos++
	}
}

// BareWord skips whitespace and comments and consumes the unquoted word that
// follows, [A-Za-z_][A-Za-z0-9_]*. ok is false, and nothing more is consumed,
// when the next token is not such a word.
func (s *Scanner) BareWord() (string, bool, error) {
	if err := s.Skip(); err != nil {
		return "", false, err
	}
	if s.Pos >= len(s.SQL) || !IsIdentifierStartByte(s.SQL[s.Pos]) {
		return "", false, nil
	}
	return s.TakeBareWord(), true, nil
}

// TakeBareWord consumes the unquoted word that starts at Pos and returns it.
// It does not skip first and takes the byte at Pos unchecked: the caller has
// already seen that Pos is inside SQL and that IsIdentifierStartByte holds
// for the byte there.
func (s *Scanner) TakeBareWord() string {
	start := s.Pos
	s.Pos++
	for s.Pos < len(s.SQL) && IsIdentifierByte(s.SQL[s.Pos]) {
		s.Pos++
	}
	return s.SQL[start:s.Pos]
}

// Identifier skips whitespace and comments and consumes one identifier: an
// unquoted word, or a backquoted or double-quoted name whose doubled quote
// stands for one quote byte. value is the decoded name and quoted reports
// which form it had. ok is false without an error when the next token is not
// an identifier; a backslash inside a quoted name
// (ErrBackslashEscapedIdentifier), an empty quoted name and an unterminated
// one are errors.
func (s *Scanner) Identifier() (value string, quoted bool, ok bool, err error) {
	if err := s.Skip(); err != nil {
		return "", false, false, err
	}
	if s.Pos >= len(s.SQL) {
		return "", false, false, nil
	}
	if s.SQL[s.Pos] != '`' && s.SQL[s.Pos] != '"' {
		if !IsIdentifierStartByte(s.SQL[s.Pos]) {
			return "", false, false, nil
		}
		return s.TakeBareWord(), false, true, nil
	}
	quote := s.SQL[s.Pos]
	s.Pos++
	var b strings.Builder
	for s.Pos < len(s.SQL) {
		ch := s.SQL[s.Pos]
		if ch == '\\' {
			return "", true, false, fmt.Errorf("%w at SQL byte %d", ErrBackslashEscapedIdentifier, s.Pos)
		}
		if ch == quote {
			if s.Pos+1 < len(s.SQL) && s.SQL[s.Pos+1] == quote {
				b.WriteByte(quote)
				s.Pos += 2
				continue
			}
			s.Pos++
			if b.Len() == 0 {
				return "", true, false, fmt.Errorf("storage_integrity: empty quoted identifier")
			}
			return b.String(), true, true, nil
		}
		b.WriteByte(ch)
		s.Pos++
	}
	return "", true, false, fmt.Errorf("storage_integrity: unterminated quoted identifier")
}

// SkipQuoted consumes the quoted token that opens at Pos with quote, without
// decoding it: a backslash takes the next byte with it and a doubled quote
// does not close the token. Pos must be at the opening quote.
func (s *Scanner) SkipQuoted(quote byte) error {
	if s.Pos >= len(s.SQL) || s.SQL[s.Pos] != quote {
		return fmt.Errorf("storage_integrity: internal quoted-token cursor mismatch")
	}
	s.Pos++
	for s.Pos < len(s.SQL) {
		if s.SQL[s.Pos] == '\\' && s.Pos+1 < len(s.SQL) {
			s.Pos += 2
			continue
		}
		if s.SQL[s.Pos] == quote {
			if s.Pos+1 < len(s.SQL) && s.SQL[s.Pos+1] == quote {
				s.Pos += 2
				continue
			}
			s.Pos++
			return nil
		}
		s.Pos++
	}
	return fmt.Errorf("storage_integrity: unterminated quoted SQL token")
}

// Take consumes the byte at Pos when it is ch and reports whether it did. It
// does not skip whitespace or comments first.
func (s *Scanner) Take(ch byte) bool {
	if s.Pos < len(s.SQL) && s.SQL[s.Pos] == ch {
		s.Pos++
		return true
	}
	return false
}

// IsScannerSpace reports whether ch is whitespace to a Scanner: space, \t,
// \n, \r, \f or \v, the ASCII whitespace of ClickHouse's lexer and of Scan.
func IsScannerSpace(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '\f' || ch == '\v'
}

// IsIdentifierStartByte reports whether ch can start an unquoted word:
// [A-Za-z_], the bytes of IsIdentifierByte without the digits.
func IsIdentifierStartByte(ch byte) bool {
	return ch == '_' || (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z')
}
