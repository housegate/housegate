package sistatement

import (
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

// TestSIMetricsNamesUnchanged pins name, type, help text and label name of
// every series of this package as dashboards and alerts read them. The table
// was checked against the series' former owner, proxy.MetricsObserver.
func TestSIMetricsNamesUnchanged(t *testing.T) {
	var m Metrics
	m.InlineValuesSynthesized()
	m.InlineValuesEvaluationFailed()
	m.InlineValuesClosureRefused()
	m.TableStatusLookupFailed()
	m.SeqRecycled()
	m.SeqBurned("unknown_outcome")
	m.SIDiscoveryFailed("info")
	m.SIUpstreamSwitch("switched")
	m.LaneRotated("gap_budget")
	m.SIInflight(0)

	type series struct{ name, kind, help, label string }
	want := []series{
		{"clickhouse_proxy_agent_inline_values_total", "COUNTER", "Agent-mode signed inline INSERT ... VALUES outcomes", "result"},
		{"clickhouse_proxy_agent_si_discovery_failures_total", "COUNTER", "Agent-mode storage-integrity discovery failures by step", "step"},
		{"clickhouse_proxy_agent_si_inflight", "GAUGE", "Agent SI statements between client_seq reservation and outcome", ""},
		{"clickhouse_proxy_agent_si_lane_rotations_total", "COUNTER", "Agent client_seq lane changes by reason: gap_budget (abandoned after GAP_BUDGET_EXCEEDED), lost_state (no lane files existed), new_process (every existing lane was held or abandoned)", "reason"},
		{"clickhouse_proxy_agent_si_seq_burned_total", "COUNTER", "Agent-mode client_seq values that may have been spent or could not be recycled, by reason", "reason"},
		{"clickhouse_proxy_agent_si_seq_recycled_total", "COUNTER", "Agent-mode client_seq values returned to the free list after a provably-unspent refusal", ""},
		{"clickhouse_proxy_agent_si_table_status_failures_total", "COUNTER", "Agent-mode storage-integrity table status lookups that failed; the INSERT passed through unsigned", ""},
		{"clickhouse_proxy_agent_si_upstream_switches_total", "COUNTER", "Agent-mode upstream switches to the indexer hosting a storage-integrity INSERT's database, by result", "result"},
	}
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var got []series
	for _, family := range families {
		if !strings.HasPrefix(family.GetName(), "clickhouse_proxy_agent_si_") && family.GetName() != "clickhouse_proxy_agent_inline_values_total" {
			continue
		}
		var labels []string
		for _, label := range family.GetMetric()[0].GetLabel() {
			labels = append(labels, label.GetName())
		}
		got = append(got, series{family.GetName(), family.GetType().String(), family.GetHelp(), strings.Join(labels, ",")})
	}
	if !slices.Equal(got, want) {
		t.Fatalf("series =\n%+v\nwant\n%+v", got, want)
	}
}
