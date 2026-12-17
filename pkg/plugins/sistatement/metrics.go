package sistatement

import "github.com/prometheus/client_golang/prometheus"

var (
	agentInlineValuesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_inline_values_total",
		Help: "Agent-mode signed inline INSERT ... VALUES outcomes",
	}, []string{"result"})
	agentSITableStatusFailuresTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_si_table_status_failures_total",
		Help: "Agent-mode storage-integrity table status lookups that failed; the INSERT passed through unsigned",
	})
	agentSISeqRecycledTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_si_seq_recycled_total",
		Help: "Agent-mode client_seq values returned to the free list after a provably-unspent refusal",
	})
	agentSISeqBurnedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_si_seq_burned_total",
		Help: "Agent-mode client_seq values that may have been spent or could not be recycled, by reason",
	}, []string{"reason"})
	agentSIDiscoveryFailuresTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_si_discovery_failures_total",
		Help: "Agent-mode storage-integrity discovery failures by step",
	}, []string{"step"})
	agentSIUpstreamSwitchesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_si_upstream_switches_total",
		Help: "Agent-mode upstream switches to the indexer hosting a storage-integrity INSERT's database, by result",
	}, []string{"result"})
	agentSILaneRotationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_si_lane_rotations_total",
		Help: "Agent client_seq lane changes by reason: gap_budget (abandoned after GAP_BUDGET_EXCEEDED), lost_state (no lane files existed), new_process (every existing lane was held or abandoned)",
	}, []string{"reason"})
	agentSIInflight = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "clickhouse_proxy_agent_si_inflight",
		Help: "Agent SI statements between client_seq reservation and outcome",
	})
)

func init() {
	prometheus.MustRegister(
		agentInlineValuesTotal,
		agentSITableStatusFailuresTotal,
		agentSISeqRecycledTotal,
		agentSISeqBurnedTotal,
		agentSIDiscoveryFailuresTotal,
		agentSIUpstreamSwitchesTotal,
		agentSILaneRotationsTotal,
		agentSIInflight,
	)
}

// Metrics counts the agent's storage-integrity statements in the process-wide
// Prometheus registry. It implements Observer and every optional observer of
// this package.
type Metrics struct{}

// The plugin finds the optional observers by a type assertion, so without these
// a missing method would stop a series and report nothing.
var (
	_ Observer          = Metrics{}
	_ StatusObserver    = Metrics{}
	_ SeqObserver       = Metrics{}
	_ DiscoveryObserver = Metrics{}
	_ SwitchObserver    = Metrics{}
	_ LaneObserver      = Metrics{}
)

func (Metrics) InlineValuesSynthesized() {
	agentInlineValuesTotal.WithLabelValues("synthesized").Inc()
}
func (Metrics) InlineValuesEvaluationFailed() {
	agentInlineValuesTotal.WithLabelValues("evaluation_failed").Inc()
}
func (Metrics) InlineValuesClosureRefused() {
	agentInlineValuesTotal.WithLabelValues("closure_refused").Inc()
}

func (Metrics) TableStatusLookupFailed() { agentSITableStatusFailuresTotal.Inc() }

// SeqRecycled and SeqBurned implement SeqObserver (spec 2026-10-09 §10).
// reason is unknown_outcome or free_list_overflow.
func (Metrics) SeqRecycled() { agentSISeqRecycledTotal.Inc() }
func (Metrics) SeqBurned(reason string) {
	agentSISeqBurnedTotal.WithLabelValues(reason).Inc()
}

// SIDiscoveryFailed counts an agent discovery failure by step ("info",
// "network_id", "precheck"; spec 2026-10-09 §10).
func (Metrics) SIDiscoveryFailed(step string) {
	agentSIDiscoveryFailuresTotal.WithLabelValues(step).Inc()
}

// SIUpstreamSwitch counts an agent upstream-switch outcome ("switched",
// "refused_state", "refused_database", "refused_revision", "dial_failed";
// spec 2026-10-09 §10).
func (Metrics) SIUpstreamSwitch(result string) {
	agentSIUpstreamSwitchesTotal.WithLabelValues(result).Inc()
}

// LaneRotated and SIInflight implement LaneObserver (spec 2026-10-09 §6.5, §10).
// reason is gap_budget, lost_state or new_process.
func (Metrics) LaneRotated(reason string) {
	agentSILaneRotationsTotal.WithLabelValues(reason).Inc()
}
func (Metrics) SIInflight(delta int) { agentSIInflight.Add(float64(delta)) }
