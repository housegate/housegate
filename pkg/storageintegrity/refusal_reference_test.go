package storageintegrity

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/chproto"
)

// The refusal reference pins the text of every client-facing refusal, what
// each matcher and the session classification answer for it, and what marking
// does to an error. Clients read these texts and the agent parses them.
// testdata/refusal_reference.json was captured from the code as it was before
// the messages left pkg/chproto and the two functions left pkg/proxy (internal
// design doc 2026-12-16-repo-consolidation), with the same cases and the same
// serialization, so a difference here is a change of what a client sees or of
// what the agent concludes, not of this test.
//
// To record a deliberate change, write the file again with
//
//	HOUSEGATE_WRITE_REFUSAL_REFERENCE=<absolute path of the json file>
//
// and review its diff.
const refusalReferenceFile = "testdata/refusal_reference.json"

type refusalReference struct {
	// Constructed is every constructor call and its result, both Go-quoted so
	// that no byte is lost in JSON.
	Constructed []refConstructed `json:"constructed"`
	// Messages is every message the matchers and the classification were asked.
	Messages []refMessage `json:"messages"`
	// Marked is every query and error pair marking was asked.
	Marked []refMarked `json:"marked"`
}

type refConstructed struct {
	Call   string `json:"call"`
	Result string `json:"result"`
}

type refMessage struct {
	Message string `json:"message"`
	// Matchers names the matchers that accept the message; absent when none does.
	Matchers []string `json:"matchers,omitempty"`
	// KeepsSessionUnder lists every probed exception code under which the
	// message keeps the session; absent when there is none.
	KeepsSessionUnder []int32 `json:"keeps_session_under,omitempty"`
}

type refMarked struct {
	Query string `json:"query"`
	Err   string `json:"err"`
	// Unchanged: the returned error is the given one.
	Unchanged    bool   `json:"unchanged"`
	Text         string `json:"text"`
	Unspent      bool   `json:"unspent"`
	KeepsSession bool   `json:"keeps_session"`
	Code         int32  `json:"code"`
}

// refusalReferenceSubject is the code under test, behind function values so
// the same cases run whichever package it lives in.
type refusalReferenceSubject struct {
	accountQuota func(account, dimension string, retryAfter time.Duration) string
	writeBudget  func(account, dimension string, retryAfter time.Duration) string
	tableRefused func(tableID, code, reason string) string
	byTable      []refTableMessage
	matchers     []refMatcher
	keepsSession func(*chproto.Exception) bool
	mark         func(*chproto.Query, error) error
}

type refTableMessage struct {
	name  string
	build func(tableID string) string
}

type refMatcher struct {
	name  string
	match func(string) bool
}

func collectRefusalReference(s refusalReferenceSubject) refusalReference {
	var out refusalReference
	var built []string
	construct := func(result, name string, args ...any) {
		out.Constructed = append(out.Constructed, refConstructed{
			Call: fmt.Sprintf("%s%+q", name, args), Result: strconv.QuoteToASCII(result),
		})
		built = append(built, result)
	}

	ids := []string{
		"net1.events", "db1.t", "", "net1 events", " net1.events", "net1.events\t", "net1.events\n",
		"net1\u00a0events", "net1\u2003events", "\xff\xfe", "таблица.t",
		"net1.events" + chproto.SeqUnspentSuffix,
		// Identifiers that imitate the fixed text around them.
		"a is being activated; retry shortly (retryable) b",
		"a_is_being_activated;_retry_shortly",
		"x no longer accepts writes",
		"the", "storage_integrity:",
	}
	for _, m := range s.byTable {
		for _, id := range ids {
			construct(m.build(id), m.name, id)
		}
		// A whole refusal as the identifier of another one.
		for _, inner := range s.byTable {
			construct(m.build(inner.build("net1.events")), m.name, inner.build("net1.events"))
		}
	}

	accounts := []string{
		"0xabc", "", "0x a", "0xabc\n", "0xabc\u00a0d", "\xff",
		"0xabc exceeded its network write budget (bytes); retry in 1s (retryable)",
		"0xabc" + chproto.SeqUnspentSuffix,
	}
	waits := []time.Duration{
		math.MinInt64, -time.Second, 0, 1, time.Second - 1, time.Second, time.Second + 1,
		1500 * time.Millisecond, time.Minute, 24 * time.Hour, math.MaxInt64,
	}
	for _, f := range []struct {
		name  string
		build func(account, dimension string, retryAfter time.Duration) string
	}{
		{"AccountQuotaExceededMessage", s.accountQuota},
		{"WriteBudgetExceededMessage", s.writeBudget},
	} {
		for _, account := range accounts {
			for _, dimension := range []string{"statements", "bytes", "rows", ""} {
				construct(f.build(account, dimension, time.Minute), f.name, account, dimension, time.Minute.String())
			}
		}
		for _, wait := range waits {
			construct(f.build("0xabc", "bytes", wait), f.name, "0xabc", "bytes", wait.String())
			construct(f.build("", "statements", wait), f.name, "", "statements", wait.String())
		}
	}

	quarantined := "storage-integrity indexer 1 is quarantined"
	for _, id := range ids {
		construct(s.tableRefused(id, "indexer_quarantined", quarantined), "TableRefusedMessage", id, "indexer_quarantined", quarantined)
	}
	for _, code := range []string{"indexer_quarantined", "INDEXER_QUARANTINED", "SCHEMA_INVALID", "indexer_quarantined: x", ""} {
		for _, reason := range []string{
			quarantined, "", " ", "bad column", "line one\nline two",
			"x was refused: indexer_quarantined: y", "r" + chproto.SeqUnspentSuffix,
		} {
			construct(s.tableRefused("net1.events", code, reason), "TableRefusedMessage", "net1.events", code, reason)
		}
	}

	messages := []string{
		"", " ", chproto.SeqUnspentSuffix, strings.TrimSpace(chproto.SeqUnspentSuffix),
		"storage_integrity:", "storage_integrity: refused",
		"storage_integrity: back-pressure", "storage_integrity: back-pressure:",
		"storage_integrity: back-pressure: retry later",
		"storage_integrity: back-pressure: hg_unsafe.net1__events partition p_us has 2400 active parts (soft limit 2400); retry later",
		"storage_integrity: Back-pressure: retry later",
		"storage_integrity: table net1.events is pending activation (retryable)",
		"storage_integrity: table state is unavailable for this query",
		"storage_integrity: table net1.events was refused: indexer_quarantined",
		"storage_integrity: table net1.events is governed by storage integrity and must be read through its host indexer; connect with --database net1 or USE net1",
		"storage_integrity: the network write budget is exhausted (bytes); retry in 0s (retryable)",
		"storage_integrity: the network write budget is exhausted (bytes); retry in 01s (retryable)",
		"storage_integrity: the network write budget is exhausted (bytes); retry in 1s (retryable)\n",
		"Too many parts (300)",
		"Table db.t is being restarted",
		"Quota for user `default` for 3600s has been exceeded",
	}
	fixed := len(messages)
	messages = append(messages, built...)
	var probed []string
	for i, message := range messages {
		probed = append(probed, message, message+chproto.SeqUnspentSuffix)
		// The near misses of the messages that name an ordinary table or
		// account, which are the ones a matcher accepts.
		if i >= fixed && !strings.Contains(message, "net1.events ") && !strings.Contains(message, "account 0xabc ") {
			continue
		}
		probed = append(probed,
			message+chproto.SeqUnspentSuffix+chproto.SeqUnspentSuffix,
			message+chproto.SeqUnspentSuffix+" \n",
			"  "+message+"\t",
			message+": extra",
			"DB::Exception: "+message,
		)
		if message != "" {
			probed = append(probed, message[:len(message)-1], message[1:])
		}
	}
	// Every code of the ClickHouse range, so that a message kept under a code
	// it is not meant for shows.
	codes := []int32{math.MinInt32, -252, -1, math.MaxInt32}
	for code := int32(0); code <= 1100; code++ {
		codes = append(codes, code)
	}
	seen := make(map[string]bool)
	for _, message := range probed {
		if seen[message] {
			continue
		}
		seen[message] = true
		m := refMessage{Message: strconv.QuoteToASCII(message)}
		for _, matcher := range s.matchers {
			if matcher.match(message) {
				m.Matchers = append(m.Matchers, matcher.name)
			}
		}
		for _, code := range codes {
			if s.keepsSession(&chproto.Exception{Code: proto.Error(code), Name: "DB::Exception", Message: message}) {
				m.KeepsSessionUnder = append(m.KeepsSessionUnder, code)
			}
		}
		out.Messages = append(out.Messages, m)
	}

	settings := func(keys ...string) *chproto.Query {
		q := &chproto.Query{ID: "q", Body: "INSERT INTO net1.events FORMAT Native"}
		for _, key := range keys {
			q.Settings = append(q.Settings, proto.Setting{Key: key, Value: "'tok'", Custom: true})
		}
		return q
	}
	queries := []struct {
		name string
		q    *chproto.Query
	}{
		{"nil", nil},
		{"no settings", settings()},
		{"token", settings("SQL_x_statement_token")},
		{"token after others", settings("max_threads", "SQL_x_auth_token", "SQL_x_statement_token")},
		{"token twice", settings("SQL_x_statement_token", "SQL_x_statement_token")},
		{"empty token", &chproto.Query{Settings: []proto.Setting{{Key: "SQL_x_statement_token"}}}},
		{"other settings", settings("max_threads", "SQL_x_auth_token")},
		{"token in lower case", settings("sql_x_statement_token")},
		{"token without prefix", settings("x_statement_token")},
		{"token with a suffix", settings("SQL_x_statement_token_v2")},
		{"token only in the body", &chproto.Query{Body: "SELECT 1 SETTINGS SQL_x_statement_token = 'tok'"}},
	}
	plain := errors.New("storage_integrity: refused")
	errs := []struct {
		name string
		err  error
	}{
		{"nil", nil},
		{"plain", plain},
		{"plain with the marker text", errors.New("storage_integrity: refused" + chproto.SeqUnspentSuffix)},
		{"marked", chproto.MarkSeqUnspent(plain)},
		{"wrapped marked", fmt.Errorf("strict: %w", chproto.MarkSeqUnspent(plain))},
		{"client error", &chproto.ClientError{Code: 497, Message: "denied", Err: plain}},
		{"client error that keeps the session", &chproto.ClientError{Code: 252, Message: "retry later", KeepSession: true}},
		{"unspent client error", &chproto.ClientError{Code: 201, Message: "quota", KeepSession: true, SeqUnspent: true}},
		{"wrapped client error", fmt.Errorf("strict: %w", &chproto.ClientError{Code: 733, Message: "retry", KeepSession: true})},
	}
	for _, q := range queries {
		for _, e := range errs {
			got := s.mark(q.q, e.err)
			m := refMarked{Query: q.name, Err: e.name, Unchanged: got == e.err, Unspent: chproto.IsSeqUnspent(got), KeepsSession: chproto.KeepsSession(got)}
			if got != nil {
				m.Text = got.Error()
			}
			var clientErr *chproto.ClientError
			if errors.As(got, &clientErr) {
				m.Code = clientErr.Code
			}
			out.Marked = append(out.Marked, m)
		}
	}
	return out
}

func encodeRefusalReference(t *testing.T, ref refusalReference) []byte {
	t.Helper()
	var buf bytes.Buffer
	line := func(v any, last bool) {
		var one bytes.Buffer
		enc := json.NewEncoder(&one)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(v); err != nil {
			t.Fatal(err)
		}
		buf.WriteString("    ")
		buf.Write(bytes.TrimSuffix(one.Bytes(), []byte("\n")))
		if !last {
			buf.WriteByte(',')
		}
		buf.WriteByte('\n')
	}
	buf.WriteString("{\n  \"constructed\": [\n")
	for i, v := range ref.Constructed {
		line(v, i == len(ref.Constructed)-1)
	}
	buf.WriteString("  ],\n  \"messages\": [\n")
	for i, v := range ref.Messages {
		line(v, i == len(ref.Messages)-1)
	}
	buf.WriteString("  ],\n  \"marked\": [\n")
	for i, v := range ref.Marked {
		line(v, i == len(ref.Marked)-1)
	}
	buf.WriteString("  ]\n}\n")
	return buf.Bytes()
}

func TestRefusalReference(t *testing.T) {
	got := encodeRefusalReference(t, collectRefusalReference(newRefusalReferenceSubject()))
	if path := os.Getenv("HOUSEGATE_WRITE_REFUSAL_REFERENCE"); path != "" {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
		t.Skipf("wrote %s", path)
	}
	want, err := os.ReadFile(refusalReferenceFile)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(got, want) {
		return
	}
	gotLines, wantLines := strings.Split(string(got), "\n"), strings.Split(string(want), "\n")
	if len(gotLines) != len(wantLines) {
		t.Errorf("%d lines, reference has %d", len(gotLines), len(wantLines))
	}
	reported := 0
	for i := 0; i < len(gotLines) && i < len(wantLines) && reported < 20; i++ {
		if gotLines[i] != wantLines[i] {
			t.Errorf("line %d:\n got %s\nwant %s", i+1, gotLines[i], wantLines[i])
			reported++
		}
	}
}
