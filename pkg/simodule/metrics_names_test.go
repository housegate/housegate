package simodule

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/housegate/housegate"
)

// The module does not import the root package; this makes the test link it, so
// that the test sees the series of core and of the module.
var _ = housegate.New

// TestDefaultBinaryMetricNamesUnchanged pins the series that the packages of core
// and of the module register when they are loaded, with their labels, as
// dashboards and alerts read them. Describe also lists the series that have no
// sample yet, which Gather does not.
func TestDefaultBinaryMetricNamesUnchanged(t *testing.T) {
	want := []string{
		"clickhouse_proxy_active_connections",
		"clickhouse_proxy_agent_bootstrap_fallback_total",
		"clickhouse_proxy_agent_inline_values_total{result}",
		"clickhouse_proxy_agent_materialize_total{result,code}",
		"clickhouse_proxy_agent_replica_failover_exhausted_total{reason}",
		"clickhouse_proxy_agent_replica_failovers_total{reason}",
		"clickhouse_proxy_agent_si_discovery_failures_total{step}",
		"clickhouse_proxy_agent_si_inflight",
		"clickhouse_proxy_agent_si_lane_rotations_total{reason}",
		"clickhouse_proxy_agent_si_seq_burned_total{reason}",
		"clickhouse_proxy_agent_si_seq_recycled_total",
		"clickhouse_proxy_agent_si_table_status_failures_total",
		"clickhouse_proxy_agent_si_upstream_switches_total{result}",
		"clickhouse_proxy_agent_token_errors_total",
		"clickhouse_proxy_agent_tokens_injected_total",
		"clickhouse_proxy_bytes_transferred_total{direction}",
		"clickhouse_proxy_errors_total{type,error}",
		"clickhouse_proxy_handshake_duration_seconds",
		"clickhouse_proxy_packets_total{type}",
		"clickhouse_proxy_queries_forwarded_total",
		"clickhouse_proxy_query_settings_rejections_total{setting}",
		"clickhouse_proxy_rewrite_duration_seconds",
		"clickhouse_proxy_server_packets_total{type}",
		"clickhouse_proxy_streaming_data_blocks_total{mode}",
		"clickhouse_proxy_tableref_guard_rejections_total{rule}",
		"clickhouse_proxy_upstream_grant_check_errors_total{upstream}",
		"clickhouse_proxy_upstream_grant_violations{upstream}",
		"storage_integrity_account_budget_refusals_total{scope,dimension}",
		"storage_integrity_backpressure_total{table}",
		"storage_integrity_ingress_account_quota_accounts",
		"storage_integrity_ingress_account_quota_total{dimension,decision}",
		"storage_integrity_ingress_authz_total{result}",
		"storage_integrity_intake_seconds{outcome}",
		"storage_integrity_intake_stage_seconds{stage,outcome}",
		"storage_integrity_peer_guard_refusals_total",
		"storage_integrity_peer_reserved_name_refusals_total{reason}",
		"storage_integrity_safe_parts{table,partition}",
		"storage_integrity_unsafe_parts{table,partition}",
		"storage_integrity_write_meter_dropped_total",
	}
	descs := make(chan *prometheus.Desc)
	go func() {
		defer close(descs)
		prometheus.DefaultGatherer.(prometheus.Collector).Describe(descs)
	}()
	format := regexp.MustCompile(`(?s)^Desc\{fqName: "([^"]+)".*variableLabels: \{(.*)\}\}$`)
	var got []string
	for desc := range descs {
		m := format.FindStringSubmatch(desc.String())
		if m == nil {
			t.Fatalf("cannot read %s", desc)
		}
		name, labels := m[1], m[2]
		if strings.HasPrefix(name, "go_") || strings.HasPrefix(name, "process_") {
			continue // the runtime's
		}
		if name == "clickhouse_proxy_rewriter_engine" {
			continue // registered by the first server that starts with a rewriter, here one of another test
		}
		if labels != "" {
			name += "{" + labels + "}"
		}
		got = append(got, name)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("series =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
