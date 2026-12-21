package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	QueriesTotal      *prometheus.CounterVec
	QueryDuration     *prometheus.HistogramVec
	ActiveClientConns prometheus.Gauge
	RoutingErrors     *prometheus.CounterVec
}

func New(reg prometheus.Registerer) *Metrics {
	f := promauto.With(reg)
	return &Metrics{
		QueriesTotal: f.NewCounterVec(prometheus.CounterOpts{
			Namespace: "pg_shard_router",
			Name:      "queries_total",
			Help:      "Total routed SQL queries by shard, role, reason, and outcome.",
		}, []string{"shard", "role", "reason", "status"}),

		QueryDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "pg_shard_router",
			Name:      "query_duration_seconds",
			Help:      "End-to-end query latency through the router.",
			Buckets:   []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
		}, []string{"shard", "role"}),

		ActiveClientConns: f.NewGauge(prometheus.GaugeOpts{
			Namespace: "pg_shard_router",
			Name:      "active_client_connections",
			Help:      "Number of currently connected PostgreSQL clients.",
		}),

		RoutingErrors: f.NewCounterVec(prometheus.CounterOpts{
			Namespace: "pg_shard_router",
			Name:      "routing_errors_total",
			Help:      "Total routing errors categorized by reason.",
		}, []string{"reason"}),
	}
}
