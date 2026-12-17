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
