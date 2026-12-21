package metrics

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/umeshinduranga/slidra/internal/config"
	"github.com/umeshinduranga/slidra/internal/engine"
)

// Metrics holds Slidra's Prometheus registry and instruments.
// Labels are strictly low-cardinality (rule, algorithm, decision, reason) —
// never put user keys or request IDs in Prometheus labels.
type Metrics struct {
	registry *prometheus.Registry
	checks   *prometheus.CounterVec
	errors   *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

// New builds an isolated Prometheus registry with Slidra's counters and latency histogram.
func New() *Metrics {
	reg := prometheus.NewRegistry()

	checks := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "slidra_checks_total",
		Help: "Total number of rate-limit checks grouped by rule, algorithm, and decision.",
	}, []string{"rule", "algorithm", "decision"})

	errs := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "slidra_errors_total",
		Help: "Total number of rate-limit backend or internal errors grouped by rule, algorithm, and reason.",
	}, []string{"rule", "algorithm", "reason"})

	// Fine-grained buckets tuned around sub-millisecond to tens-of-milliseconds Redis checks.
	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "slidra_check_duration_seconds",
		Help:    "Latency distribution of rate-limit check evaluations in seconds.",
		Buckets: []float64{0.00025, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1},
	}, []string{"rule", "algorithm"})

	reg.MustRegister(checks, errs, duration)

	return &Metrics{
		registry: reg,
		checks:   checks,
		errors:   errs,
		duration: duration,
	}
}

// Handler returns the HTTP handler serving GET /metrics in Prometheus format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// RecordDecision records outcome, optional degraded error reason, and latency for one check.
func (m *Metrics) RecordDecision(dec engine.Decision, duration time.Duration) {
	if m == nil {
		return
	}

	rule := dec.Rule.Name
	algo := dec.Rule.Algorithm

	decision := "denied"
	if dec.Result.Allowed {
		decision = "allowed"
	}
	if dec.Degraded {
		if dec.FailMode == config.FailOpen {
			decision = "fail_open"
		} else {
			decision = "fail_closed"
		}
		reason := "backend_error"
		if errors.Is(dec.Err, context.DeadlineExceeded) {
			reason = "timeout"
		}
		m.errors.WithLabelValues(rule, algo, reason).Inc()
	}

	m.checks.WithLabelValues(rule, algo, decision).Inc()
	m.duration.WithLabelValues(rule, algo).Observe(duration.Seconds())
}

// RecordError records an unexpected non-degraded error (for example an unregistered algorithm).
func (m *Metrics) RecordError(rule, algo, reason string) {
	if m == nil {
		return
	}
	m.errors.WithLabelValues(rule, algo, reason).Inc()
}