package sqlsurface

import (
	"errors"
	"strings"
	"testing"
)

func TestLeadingKeywords(t *testing.T) {
	for sql, want := range map[string]string{
		"SET max_threads = 1":                    "SET,MAX_THREADS",
		"  -- c\n/* x */ create temporary table": "CREATE,TEMPORARY",
		"START TRANSACTION":                      "START,TRANSACTION",
		"begin":                                  "BEGIN",
		"(SELECT 1)":                             "",
	} {
		got, err := LeadingKeywords(sql, 2)
		if err != nil || strings.Join(got, ",") != want {
			t.Errorf("LeadingKeywords(%q) = %v, %v; want %q", sql, got, err, want)
		}
	}
}

func TestLeadingKeywordsLexerErrors(t *testing.T) {
	for _, sql := range []string{"/* unterminated", "#bare hash", "/* /* nested */ */ SET x = 1"} {
		if got, err := LeadingKeywords(sql, 2); err == nil {
			t.Errorf("LeadingKeywords(%q) = %v, nil; want the lexer error", sql, got)
		}
	}
}

func TestParseUseDatabaseHandlesCommentsAndEscapedQuotes(t *testing.T) {
	for _, tc := range []struct{ sql, want string }{
		{"USE /* comment */ `shop-2`;", "shop-2"},
		{" use -- line\n `shop``prod` ", "shop`prod"},
		{"USE \"shop.prod\";", "shop.prod"},
	} {
		got, ok := ParseUseDatabase(tc.sql)
		if !ok || got != tc.want {
			t.Fatalf("%q: got %q/%v, want %q/true", tc.sql, got, ok, tc.want)
		}
	}
	if _, ok := ParseUseDatabase("USE shop SETTINGS x=1"); ok {
		t.Fatal("USE with trailing clause must not match")
	}
}

// ClickHouse reads "//" as a line comment that ends at "\n" only, and "\v" as
// whitespace (measured on 25.8 and 26.8). The scanner reads both the same
// way, so a statement cannot keep its first tokens from a caller with one.
func TestScannerSkipsSlashSlashCommentsAndVerticalTabs(t *testing.T) {
	for sql, want := range map[string]string{
		"// c\nUSE db2":                     "USE,DB2",
		"USE // ( \n db2":                   "USE,DB2",
		"\vUSE\vdb2":                        "USE,DB2",
		"INSERT // (\nINTO t":               "INSERT,INTO",
		"// one\n// two\n/* three */ SET x": "SET,X",
		// A carriage return does not end the comment.
		"// c\rUSE db1\nUSE db2": "USE,DB2",
		// The comment runs to the end of the text.
		"SET // x": "SET",
		// One slash is not a comment.
		"/ USE db2": "",
	} {
		got, err := LeadingKeywords(sql, 2)
		if err != nil || strings.Join(got, ",") != want {
			t.Errorf("LeadingKeywords(%q) = %v, %v; want %q", sql, got, err, want)
		}
	}

	for _, tc := range []struct{ sql, want string }{
		{"// c\nUSE db2", "db2"},
		{"USE // c\n db2 // trailing", "db2"},
		{"\vUSE\vdb2\v;\v", "db2"},
		{"USE // c\r db1\n db2", "db2"},
	} {
		got, ok, err := ParseUseDatabaseStrict(tc.sql)
		if err != nil || !ok || got != tc.want {
			t.Errorf("ParseUseDatabaseStrict(%q) = %q, %v, %v; want %q", tc.sql, got, ok, err, tc.want)
		}
		if got, ok := ParseUseDatabase(tc.sql); !ok || got != tc.want {
			t.Errorf("ParseUseDatabase(%q) = %q, %v; want %q", tc.sql, got, ok, tc.want)
		}
	}

	s := Scanner{SQL: "(// )\n\va, b)"}
	if !s.Take('(') {
		t.Fatal("Take('(')")
	}
	if word, ok, err := s.BareWord(); err != nil || !ok || word != "a" {
		t.Fatalf("BareWord after a comment that holds a parenthesis = %q, %v, %v; want a", word, ok, err)
	}
	if !IsScannerSpace('\v') {
		t.Fatal(`IsScannerSpace('\v') = false`)
	}
}

// ClickHouse lexes several non-ASCII code points as whitespace (measured on
// 26.8: U+00A0, U+0085, U+200B, U+2028, U+3000, U+FEFF) and refuses the rest
// outside quoted tokens. The scanner reads none of them, so it refuses a
// statement that has one between tokens instead of misreading where its
// tokens are.
func TestScannerRefusesNonASCIIBetweenTokens(t *testing.T) {
	for _, space := range []string{"\u00a0", "\u0085", "\u200b", "\u2028", "\u3000", "\ufeff", "\u00e9", "\xff"} {
		for _, sql := range []string{
			space + "USE db2",
			"USE" + space + "db2",
			"USE db2" + space,
			"USE db2;" + space,
			"/* c */" + space + "USE db2",
		} {
			if db, ok, err := ParseUseDatabaseStrict(sql); !errors.Is(err, ErrScannerNonASCII) {
				t.Errorf("ParseUseDatabaseStrict(%q) = %q, %v, %v; want ErrScannerNonASCII", sql, db, ok, err)
			}
			// The fail-open form reports no match, as for every scanner error.
			if db, ok := ParseUseDatabase(sql); ok {
				t.Errorf("ParseUseDatabase(%q) = %q, true; want no match", sql, db)
			}
		}
		for _, sql := range []string{
			space + "CREATE TEMPORARY TABLE t (a UInt8)",
			"CREATE" + space + "TEMPORARY TABLE t (a UInt8)",
			"CREATE OR" + space + "REPLACE TEMPORARY TABLE t (a UInt8)",
		} {
			if words, err := LeadingKeywords(sql, 4); !errors.Is(err, ErrScannerNonASCII) {
				t.Errorf("LeadingKeywords(%q) = %v, %v; want ErrScannerNonASCII", sql, words, err)
			}
		}
		// A column list after a table name, as an INSERT has it.
		s := Scanner{SQL: "t" + space + "(b, a)"}
		if _, _, _, err := s.Identifier(); err != nil {
			t.Fatalf("Identifier: %v", err)
		}
		if err := s.Skip(); !errors.Is(err, ErrScannerNonASCII) {
			t.Errorf("Skip before a column list after %q: err = %v, want ErrScannerNonASCII", space, err)
		}
	}

	// Inside a comment or a quoted name the bytes are not between tokens.
	for sql, want := range map[string]string{
		"-- caf\u00e9\nUSE db2":        "db2",
		"// \u00a0\nUSE db2":           "db2",
		"# \u3000\nUSE db2":            "db2",
		"/* \u200b */ USE db2":         "db2",
		"USE `d\u00e9j\u00e0`":         "d\u00e9j\u00e0",
		"USE \"\u00a0\" /* \ufeff */;": "\u00a0",
	} {
		if db, ok, err := ParseUseDatabaseStrict(sql); err != nil || !ok || db != want {
			t.Errorf("ParseUseDatabaseStrict(%q) = %q, %v, %v; want %q", sql, db, ok, err, want)
		}
	}
	// The first word of a statement is read before the byte is met.
	if words, err := LeadingKeywords("SELECT\u00a01", 1); err != nil || len(words) != 1 || words[0] != "SELECT" {
		t.Errorf("LeadingKeywords of one word = %v, %v; want [SELECT]", words, err)
	}
}
