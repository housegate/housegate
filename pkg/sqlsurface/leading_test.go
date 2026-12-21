package sqlsurface

import (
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
