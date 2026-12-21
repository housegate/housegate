package sqlsurface

import (
	"reflect"
	"testing"
)

// The cursor and ScanWith are one lexer: for every text they return the same
// tokens, and they refuse the same texts.
func TestCursorReadsTheTokensOfScanWith(t *testing.T) {
	texts := []string{
		"",
		"INSERT INTO a.b (c, `d`) VALUES",
		"INSERT INTO a.b /* outer /* inner */ . */ FORMAT Native",
		"INSERT INTO a.b // note\n .c VALUES",
		"INSERT INTO t SETTINGS log_comment = $$'$$ SELECT $$'$$ AS VALUES",
		"INSERT INTO t /* /* */ ' */ SELECT 1 AS /* ' */ VALUES",
		"INSERT INTO t -- \r '\nSELECT 'x' -- '\r VALUES",
		"SELECT 'a''b', 'a\\'b', \"c\"\"d\", `e``f`, $tag$ $$ ' $tag$, 1.5e3",
		"SELECT `a\\x2eb`, 'a\\x2eb', `a\\xZZ`",
		"a # b\n c #! d\n e #f",
		"a\vb\fc\r\nd",
		"x$$y$$",
		"1$$y$$",
		"$1$",
		"$ $",
		"'open",
		"`open",
		"\"open",
		"$$open",
		"/* open",
		"/* /* half */",
		"a \u00a0 b",
		"a\x00b",
		"'\u00e9' `\u00e9` /* \u00e9 */ -- \u00e9",
		"a;b;;",
		"-- only",
		"'a\\",
	}
	for _, opts := range []Options{
		{},
		{AllowStringEscapes: true},
		{DecodeStringEscapes: true},
		{AllowStringEscapes: true, DecodeIdentifierEscapes: true},
	} {
		for _, text := range texts {
			surfaces, scanErr := ScanWith(text, opts)
			cursor := Cursor{SQL: text, Opts: opts}
			var tokens []Token
			var cursorErr error
			for {
				tok, ok, err := cursor.Next()
				if err != nil {
					cursorErr = err
					break
				}
				if !ok {
					break
				}
				tokens = append(tokens, tok)
			}
			if (scanErr == nil) != (cursorErr == nil) {
				t.Errorf("%q with %+v: ScanWith error %v, Cursor error %v", text, opts, scanErr, cursorErr)
				continue
			}
			if scanErr != nil {
				if scanErr.Error() != cursorErr.Error() {
					t.Errorf("%q with %+v: ScanWith error %v, Cursor error %v", text, opts, scanErr, cursorErr)
				}
				continue
			}
			if !reflect.DeepEqual(tokens, surfaces.Tokens) {
				t.Errorf("%q with %+v:\n cursor   %q\n ScanWith %q", text, opts, tokens, surfaces.Tokens)
			}
			if cursor.Pos != len(text) {
				t.Errorf("%q: cursor stopped at %d of %d", text, cursor.Pos, len(text))
			}
		}
	}
}

// SkipIgnored stops at the first byte of a token and reads nothing of it.
func TestCursorSkipIgnoredStopsAtTheNextToken(t *testing.T) {
	for text, want := range map[string]int{
		"":                          0,
		" \t\r\n\v\f":               6,
		" -- c\n // d\n # e\n #! f": 22,
		"/* a /* b */ c */ x":       18,
		" 'never closed":            1,
		" \u00a0":                   1,
		"-- to the end \r x":        17,
	} {
		cursor := Cursor{SQL: text}
		if err := cursor.SkipIgnored(); err != nil || cursor.Pos != want {
			t.Errorf("SkipIgnored(%q) stopped at %d with %v, want %d", text, cursor.Pos, err, want)
		}
	}
	for _, text := range []string{"/* open", " /* a /* b */", " #x"} {
		cursor := Cursor{SQL: text}
		if err := cursor.SkipIgnored(); err == nil {
			t.Errorf("SkipIgnored(%q) = nil, want an error", text)
		}
	}
}
