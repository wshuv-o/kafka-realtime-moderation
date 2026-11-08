package pipeline

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// metrics are registered on a per-pipeline registry, so tests can run
// several pipelines in one process.
type metrics struct {
	reg *prometheus.Registry

	latency     prometheus.Histogram   // message timestamp -> verdict acknowledged
	consumed    prometheus.Counter     // records taken from the input topic
	verdicts    *prometheus.CounterVec // by decision; rate() of this is throughput
	degraded    *prometheus.CounterVec // by reason (model_timeout, model_error)
	dlq         *prometheus.CounterVec // by reason (parse, classifier)
	lag         *prometheus.GaugeVec   // high watermark - committed offset, per partition
	paused      prometheus.Gauge       // partitions currently paused by backpressure
	pauses      prometheus.Counter     // times a partition was paused
	assigned    prometheus.Gauge       // partitions this instance owns
	txnAborted  prometheus.Counter     // transactional mode: transactions aborted
	commitFails prometheus.Counter     // offset commits that failed (retried next interval)
}

func newMetrics() *metrics {
	m := &metrics{
		reg: prometheus.NewRegistry(),
		latency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "stream_safety_e2e_latency_seconds",
			Help:    "Time from the message's Kafka timestamp to its verdict being acknowledged by the broker.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .15, .2, .25, .5, 1, 2.5},
		}),
		consumed: prometheus.NewCounter(prometheus.CounterOpts{Name: "stream_safety_messages_consumed_total", Help: "Records taken from the input topic."}),
		verdicts: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "stream_safety_verdicts_total", Help: "Verdicts produced, by decision."}, []string{"decision"}),
		degraded: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "stream_safety_degraded_total", Help: "Verdicts that fell back to rules only, by reason."}, []string{"reason"}),
		dlq:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "stream_safety_dlq_total", Help: "Records sent to the dead-letter topic, by reason."}, []string{"reason"}),
		lag:      prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "stream_safety_consumer_lag", Help: "High watermark minus committed offset."}, []string{"partition"}),
		paused:   prometheus.NewGauge(prometheus.GaugeOpts{Name: "stream_safety_paused_partitions", Help: "Partitions whose fetching is paused because their window is full."}),
		pauses:   prometheus.NewCounter(prometheus.CounterOpts{Name: "stream_safety_backpressure_pauses_total", Help: "Times a partition was paused."}),
		assigned: prometheus.NewGauge(prometheus.GaugeOpts{Name: "stream_safety_assigned_partitions", Help: "Partitions owned by this instance."}),
		txnAborted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "stream_safety_transactions_aborted_total", Help: "Transactions aborted (rebalance or produce failure)."}),
		commitFails: prometheus.NewCounter(prometheus.CounterOpts{Name: "stream_safety_commit_failures_total", Help: "Offset commits that failed."}),
	}
	m.reg.MustRegister(m.latency, m.consumed, m.verdicts, m.degraded, m.dlq, m.lag, m.paused, m.pauses, m.assigned, m.txnAborted, m.commitFails)
	return m
}

func partitionLabel(p int32) string { return strconv.Itoa(int(p)) }

// Handler serves /metrics and /healthz.
//
// /healthz is 200 only while this instance owns at least one partition. An
// instance that hasn't joined the group, was kicked out, or is idle because
// there are more instances than partitions reports 503.
func (p *Pipeline) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(p.m.reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		n := p.assignedCount()
		w.Header().Set("Content-Type", "application/json")
		if n == 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		json.NewEncoder(w).Encode(map[string]any{"assigned_partitions": n})
	})
	return mux
}
