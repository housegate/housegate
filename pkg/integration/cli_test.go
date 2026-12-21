package integration

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/integration/testenv"
)

// CLI tests exercise the proxy through the official `clickhouse client`
// binary rather than the ch-go Go driver. They mirror the protocol-
// sensitive coverage in single_upstream_test.go and catch bugs that
// only surface when housegate's codec is talking to the official
// implementation — e.g. settings negotiation, addendum framing, or
// notchunked handshake quirks that ch-go-on-both-sides would not see.
//
// The binary is expected at tests/bin/clickhouse; ClickHouseCLI skips
// the test (does not fail) when it is missing.

// TestCLI_SelectOne is the smoke equivalent: `SELECT 1` round-trip
// through the proxy via the official CLI.
func TestCLI_SelectOne(t *testing.T) {
	bin := testenv.ClickHouseCLI(t)
	proxy := testenv.StartServerProxy(t, chEnv.Addr)

	out, err := testenv.RunCLI(t, bin, proxy.Addr, chEnv.Database, "SELECT 1")
	if err != nil {
		t.Fatalf("SELECT 1 via CLI: %v\nout: %s", err, out)
	}
	if out != "1" {
		t.Errorf("SELECT 1 via CLI = %q, want \"1\"", out)
	}
}

// TestCLI_AggregateStatePassthrough proves result framing does not depend on
// the connected Go driver's scannable type set. AggregateFunction states have
// implementation-specific Native encodings; the official client understands
// them, while Housegate must remain a transparent byte relay without decoding
// those values. The official CLI currently negotiates legacy notchunked
// transport, so every opaque result uses its own fail-closed connection.
func TestCLI_AggregateStatePassthrough(t *testing.T) {
	bin := testenv.ClickHouseCLI(t)
	proxy := testenv.StartServerProxy(t, chEnv.Addr)

	for _, tc := range []struct {
		name  string
		query string
	}{
		{name: "avg_uint64", query: "SELECT avgState(number) FROM numbers(10)"},
		{name: "uniq_uint64", query: "SELECT uniqState(number) FROM numbers(10)"},
		{name: "sum_float64", query: "SELECT sumState(toFloat64(number)) FROM numbers(10)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := testenv.RunCLICompressed(t, bin, proxy.Addr, chEnv.Database, tc.query)
			if err != nil {
				t.Fatalf("aggregate state via CLI: %v\nout: %q", err, out)
			}
			if len(out) == 0 {
				t.Fatal("aggregate-state result was empty")
			}
		})
	}

	// Ordinary framed queries remain reusable and preserve upstream session
	// state; only the legacy opaque fallback is terminal for its connection.
	out, err := testenv.RunCLICompressedMultiquery(t, bin, proxy.Addr, chEnv.Database,
		"CREATE TEMPORARY TABLE hg_framed_session_state (v UInt64);"+
			" INSERT INTO hg_framed_session_state VALUES (7);"+
			" SELECT sum(v) FROM hg_framed_session_state;"+
			" SELECT 42")
	if err != nil {
		t.Fatalf("framed session-state queries via CLI: %v\nout: %q", err, out)
	}
	if len(out) == 0 || !strings.HasSuffix(out, "7\n42") {
		t.Fatalf("framed multiquery did not preserve session state: %q", out)
	}
}

// TestCLI_InsertSelectRoundtrip drives CREATE / INSERT / SELECT / DROP
// entirely through the CLI. Validates the protocol's Data block path
// when the framing comes from the official client (which can encode
// settings, profile, and Data blocks differently from ch-go).
func TestCLI_InsertSelectRoundtrip(t *testing.T) {
	bin := testenv.ClickHouseCLI(t)
	proxy := testenv.StartServerProxy(t, chEnv.Addr)

	table := testenv.UniqueTable(t)
	mustCLI(t, bin, proxy.Addr,
		fmt.Sprintf("CREATE TABLE %s (v UInt64) ENGINE=Memory", table))
	t.Cleanup(func() {
		_, _ = testenv.RunCLI(t, bin, proxy.Addr, chEnv.Database,
			"DROP TABLE IF EXISTS "+table)
	})

	mustCLI(t, bin, proxy.Addr,
		fmt.Sprintf("INSERT INTO %s VALUES (1),(2),(3),(5),(8),(13),(21)", table))

	out := mustCLI(t, bin, proxy.Addr,
		fmt.Sprintf("SELECT v FROM %s ORDER BY v", table))
	wantLines := []string{"1", "2", "3", "5", "8", "13", "21"}
	got := strings.Split(out, "\n")
	if !equalStrings(got, wantLines) {
		t.Errorf("SELECT via CLI: got %v, want %v", got, wantLines)
	}
}

// TestCLI_LargeStream exercises the chunk-by-chunk upstream→client copy
// path under the official client. 100k rows is enough to span multiple
// Data block boundaries and the notchunked rewrite; we count via
// `SELECT count()` (one row out) instead of streaming all rows
// because the CLI text-formats every row and the test shouldn't pay
// that cost just to verify a count.
func TestCLI_LargeStream(t *testing.T) {
	bin := testenv.ClickHouseCLI(t)
	proxy := testenv.StartServerProxy(t, chEnv.Addr)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const n = 100_000
	out, err := testenv.RunCLIContext(ctx, t, bin, proxy.Addr, chEnv.Database,
		fmt.Sprintf("SELECT count() FROM (SELECT number FROM system.numbers LIMIT %d)", n))
	if err != nil {
		t.Fatalf("CLI count(): %v\nout: %s", err, out)
	}
	got, parseErr := strconv.Atoi(out)
	if parseErr != nil {
		t.Fatalf("parse count() output %q: %v", out, parseErr)
	}
	if got != n {
		t.Errorf("count() = %d, want %d", got, n)
	}
}

// TestCLI_Exception sends invalid SQL through the CLI and expects a
// non-zero exit with the offending identifier preserved. Verifies that
// proxy-side OnException best-effort handling does not swallow or
// rewrite the error text the CLI surfaces to the operator.
func TestCLI_Exception(t *testing.T) {
	bin := testenv.ClickHouseCLI(t)
	proxy := testenv.StartServerProxy(t, chEnv.Addr)

	out, err := testenv.RunCLI(t, bin, proxy.Addr, chEnv.Database,
		"SELECT * FROM table_that_does_not_exist_xyz")
	if err == nil {
		t.Fatalf("expected non-zero exit for unknown table, got success.\nout: %s", out)
	}
	if !strings.Contains(strings.ToLower(out), "table_that_does_not_exist_xyz") {
		t.Errorf("exception text lost its identifying detail; got: %s", out)
	}
}

// mustCLI is the t.Fatal variant of RunCLI for steps that should
// succeed unconditionally — keeps the test body short on setup
// statements where the value of stdout does not matter.
func mustCLI(t *testing.T, bin, proxyAddr, query string) string {
	t.Helper()
	out, err := testenv.RunCLI(t, bin, proxyAddr, chEnv.Database, query)
	if err != nil {
		t.Fatalf("CLI query %q failed: %v\nout: %s", query, err, out)
	}
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestCLI_InsertValuesIntoATableNamedValues inserts with the official client
// into a table called like the keyword, with a comment between VALUES and
// the rows and with the rows on standard input. A client older than 26.3
// sends the rows of each as Data blocks after a query text that ends at
// VALUES or at the comment; a newer one sends the first statement whole.
func TestCLI_InsertValuesIntoATableNamedValues(t *testing.T) {
	bin := testenv.ClickHouseCLI(t)
	proxy := testenv.StartServerProxy(t, chEnv.Addr)

	mustCLI(t, bin, proxy.Addr, "CREATE TABLE `values` (v UInt64) ENGINE=Memory")
	t.Cleanup(func() {
		_, _ = testenv.RunCLI(t, bin, proxy.Addr, chEnv.Database, "DROP TABLE IF EXISTS `values`")
	})
	mustCLI(t, bin, proxy.Addr, "INSERT INTO values VALUES /* rows */ (1),(2)")
	mustCLI(t, bin, proxy.Addr, "INSERT INTO values (v) VALUES -- rows\n(3)")
	for _, query := range []string{
		"INSERT INTO values VALUES",
		"INSERT INTO values VALUES -- rows follow",
		"INSERT INTO `values` VALUES;;",
		"INSERT INTO values SETTINGS max_execution_time = 1.0e+2, max_threads = DEFAULT VALUES",
	} {
		if out, err := testenv.RunCLIStdin(t, bin, proxy.Addr, chEnv.Database, query, "(10),(20)\n"); err != nil {
			t.Fatalf("%q with rows on standard input: %v\nout: %s", query, err, out)
		}
	}
	// One session: each INSERT has to end where the client ends it for the
	// next statement to be read.
	out, err := testenv.RunCLICompressedMultiquery(t, bin, proxy.Addr, chEnv.Database,
		"INSERT INTO values VALUES /* a */ (100); INSERT INTO values VALUES (200); SELECT count(), sum(v) FROM values")
	if err != nil {
		t.Fatalf("several statements on one session: %v\nout: %s", err, out)
	}
	if out != "13\t426" {
		t.Fatalf("count and sum = %q, want 13 rows that sum to 426", out)
	}
}
