package proxy

import (
	"errors"
	"io"
	"net"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	activeConnections = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "clickhouse_proxy_active_connections",
		Help: "Number of currently active client connections",
	})
	packetsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_packets_total",
		Help: "Total count of ClickHouse protocol packets processed (client -> server)",
	}, []string{"type"})
	bytesTransferred = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_bytes_transferred_total",
		Help: "Total bytes transferred through the proxy",
	}, []string{"direction"})
	queriesForwarded = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "clickhouse_proxy_queries_forwarded_total",
		Help: "Total number of Query packets successfully written to upstream",
	})
	serverPacketsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_server_packets_total",
		Help: "Total count of ClickHouse protocol packets processed (server -> client)",
	}, []string{"type"})
	errorsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_errors_total",
		Help: "Total count of errors encountered",
	}, []string{"type", "error"})

	rewriteDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "clickhouse_proxy_rewrite_duration_seconds",
		Help:    "Time spent on SQL rewriting via gRPC service",
		Buckets: prometheus.DefBuckets,
	})
	streamingDataBlocksTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_streaming_data_blocks_total",
		Help: "Total count of Data/Scalar blocks processed in streaming mode",
	}, []string{"mode"})
	handshakeDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "clickhouse_proxy_handshake_duration_seconds",
		Help:    "Time spent on Hello/ServerHello/Addendum handshake",
		Buckets: prometheus.DefBuckets,
	})

	agentTokensInjected = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_tokens_injected_total",
		Help: "Total JWS tokens injected by agent proxy",
	})
	agentTokenErrors = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_token_errors_total",
		Help: "Total JWS token signing errors in agent mode",
	})
	agentBootstrapFallbackTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_bootstrap_fallback_total",
		Help: "Total agent upstream picks that fell back to the bootstrap tier (account had no permissioned indexer)",
	})
	agentMaterializeTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_materialize_total",
		Help: "Agent-mode Phase-1 materialization outcomes",
	}, []string{"result", "code"})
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
	agentReplicaFailoversTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_replica_failovers_total",
		Help: "Agent sessions moved to a replica host after their owner refused a read as quarantined or could not be reached, by reason",
	}, []string{"reason"})
	agentReplicaFailoverExhaustedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "clickhouse_proxy_agent_replica_failover_exhausted_total",
		Help: "Agent replica failovers in which no candidate replica host served and the client got the original error, by reason",
	}, []string{"reason"})
)

// replicaFailoverReasons are the reason label values of the two replica
// failover counters, exported at 0 from startup; sinetwork.ReplicaFailover's
// FailoverReasonOwnerQuarantined and FailoverReasonOwnerUnreachable.
var replicaFailoverReasons = [...]string{"owner_quarantined", "owner_unreachable"}

func init() {
	prometheus.MustRegister(activeConnections)
	prometheus.MustRegister(packetsTotal)
	prometheus.MustRegister(bytesTransferred)
	prometheus.MustRegister(queriesForwarded)
	prometheus.MustRegister(serverPacketsTotal)
	prometheus.MustRegister(errorsTotal)
	prometheus.MustRegister(rewriteDuration)
	prometheus.MustRegister(streamingDataBlocksTotal)
	prometheus.MustRegister(handshakeDuration)
	prometheus.MustRegister(agentTokensInjected)
	prometheus.MustRegister(agentTokenErrors)
	prometheus.MustRegister(agentBootstrapFallbackTotal)
	prometheus.MustRegister(agentMaterializeTotal)
	prometheus.MustRegister(agentInlineValuesTotal)
	prometheus.MustRegister(agentSITableStatusFailuresTotal)
	prometheus.MustRegister(agentSISeqRecycledTotal)
	prometheus.MustRegister(agentSISeqBurnedTotal)
	prometheus.MustRegister(agentSIDiscoveryFailuresTotal)
	prometheus.MustRegister(agentSIUpstreamSwitchesTotal)
	prometheus.MustRegister(agentSILaneRotationsTotal)
	prometheus.MustRegister(agentSIInflight)
	prometheus.MustRegister(agentReplicaFailoversTotal)
	prometheus.MustRegister(agentReplicaFailoverExhaustedTotal)
	for _, reason := range replicaFailoverReasons {
		agentReplicaFailoversTotal.WithLabelValues(reason)
		agentReplicaFailoverExhaustedTotal.WithLabelValues(reason)
	}
}

type MetricsObserver struct{}

func NewMetricsObserver() *MetricsObserver {
	return &MetricsObserver{}
}

func (m *MetricsObserver) ConnectionOpened() { activeConnections.Inc() }
func (m *MetricsObserver) ConnectionClosed() { activeConnections.Dec() }

func (m *MetricsObserver) ClientPacket(pktType string) {
	packetsTotal.WithLabelValues(pktType).Inc()
}

func (m *MetricsObserver) ServerPacket(pktType string) {
	serverPacketsTotal.WithLabelValues(pktType).Inc()
}

func (m *MetricsObserver) BytesTransferred(direction string, bytes float64) {
	bytesTransferred.WithLabelValues(direction).Add(bytes)
}

func (m *MetricsObserver) QueryForwarded() { queriesForwarded.Inc() }

func (m *MetricsObserver) Error(phase string, err error) {
	if err == nil {
		return
	}
	errorsTotal.WithLabelValues(phase, classifyError(err)).Inc()
}

func classifyError(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, io.EOF) {
		return "eof"
	}
	if nerr, ok := err.(net.Error); ok && nerr.Timeout() {
		return "timeout"
	}
	if errors.Is(err, net.ErrClosed) {
		return "closed"
	}
	return "other"
}

func (m *MetricsObserver) Rewritten(duration float64) {
	rewriteDuration.Observe(duration)
}

func (m *MetricsObserver) StreamingDataBlock(mode string) {
	streamingDataBlocksTotal.WithLabelValues(mode).Inc()
}

func (m *MetricsObserver) HandshakeCompleted(duration float64) {
	handshakeDuration.Observe(duration)
}

func (m *MetricsObserver) AgentTokenInjected()     { agentTokensInjected.Inc() }
func (m *MetricsObserver) AgentTokenError()        { agentTokenErrors.Inc() }
func (m *MetricsObserver) AgentBootstrapFallback() { agentBootstrapFallbackTotal.Inc() }

func (m *MetricsObserver) MaterializeApplied() {
	agentMaterializeTotal.WithLabelValues("applied", "").Inc()
}
func (m *MetricsObserver) MaterializeNoop() { agentMaterializeTotal.WithLabelValues("noop", "").Inc() }
func (m *MetricsObserver) MaterializeNonSuccess(code string) {
	agentMaterializeTotal.WithLabelValues("non_success", code).Inc()
}
func (m *MetricsObserver) MaterializeCallError() {
	agentMaterializeTotal.WithLabelValues("call_error", "").Inc()
}

func (m *MetricsObserver) TableStatusLookupFailed() { agentSITableStatusFailuresTotal.Inc() }

// SeqRecycled and SeqBurned implement sistatement.SeqObserver (spec 2026-10-09
// §10). reason is unknown_outcome or free_list_overflow.
func (m *MetricsObserver) SeqRecycled() { agentSISeqRecycledTotal.Inc() }
func (m *MetricsObserver) SeqBurned(reason string) {
	agentSISeqBurnedTotal.WithLabelValues(reason).Inc()
}

// SIDiscoveryFailed counts an agent discovery failure by step ("info",
// "network_id", "precheck"; spec 2026-10-09 §10).
func (m *MetricsObserver) SIDiscoveryFailed(step string) {
	agentSIDiscoveryFailuresTotal.WithLabelValues(step).Inc()
}

// SIUpstreamSwitch counts an agent upstream-switch outcome ("switched",
// "refused_state", "refused_database", "refused_revision", "dial_failed";
// spec 2026-10-09 §10).
func (m *MetricsObserver) SIUpstreamSwitch(result string) {
	agentSIUpstreamSwitchesTotal.WithLabelValues(result).Inc()
}

// LaneRotated and SIInflight implement sistatement.LaneObserver (spec
// 2026-10-09 §6.5, §10). reason is gap_budget, lost_state or new_process.
func (m *MetricsObserver) LaneRotated(reason string) {
	agentSILaneRotationsTotal.WithLabelValues(reason).Inc()
}
func (m *MetricsObserver) SIInflight(delta int) { agentSIInflight.Add(float64(delta)) }

// ReplicaFailover counts an agent session that a replica failover moved to a
// serving replica host; ReplicaFailoverExhausted counts a failover in which
// every candidate failed (spec 2026-10-14 §11, Plan S3-C4 K46).
func (m *MetricsObserver) ReplicaFailover(reason string) {
	agentReplicaFailoversTotal.WithLabelValues(reason).Inc()
}
func (m *MetricsObserver) ReplicaFailoverExhausted(reason string) {
	agentReplicaFailoverExhaustedTotal.WithLabelValues(reason).Inc()
}

func (m *MetricsObserver) InlineValuesSynthesized() {
	agentInlineValuesTotal.WithLabelValues("synthesized").Inc()
}
func (m *MetricsObserver) InlineValuesEvaluationFailed() {
	agentInlineValuesTotal.WithLabelValues("evaluation_failed").Inc()
}
func (m *MetricsObserver) InlineValuesClosureRefused() {
	agentInlineValuesTotal.WithLabelValues("closure_refused").Inc()
}
