package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/umeshinduranga/slidra/internal/config"
	"github.com/umeshinduranga/slidra/internal/engine"
	"github.com/umeshinduranga/slidra/internal/metrics"
)

const (
	maxBodyBytes     int64 = 64 << 10 // 64 KiB cap prevents oversized request bodies
	maxKeyLength     int   = 256
	maxWindowMs      int64 = int64(config.MaxWindow / time.Millisecond)
	readinessTimeout       = time.Second
)

// Checker evaluates a rate-limit request against the configured rules.
type Checker interface {
	Check(ctx context.Context, req engine.Request) (engine.Decision, error)
}

// Pinger checks whether the backing store is reachable.
type Pinger interface {
	Ping(ctx context.Context) error
}

// Server exposes Slidra's HTTP API, health probes, and Prometheus metrics.
type Server struct {
	checker Checker
	pinger  Pinger
	metrics *metrics.Metrics
	logger  *slog.Logger
}

// NewServer creates an HTTP Server wired to the rule engine, store pinger, metrics, and logger.
func NewServer(checker Checker, pinger Pinger, m *metrics.Metrics, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		checker: checker,
		pinger:  pinger,
		metrics: m,
		logger:  logger,
	}
}

// Handler returns the HTTP router for Slidra.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /check", s.handleCheck)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	if s.metrics != nil {
		mux.Handle("GET /metrics", s.metrics.Handler())
	}
	return mux
}

// CheckRequest is the JSON body accepted by POST /check.
type CheckRequest struct {
	Key      string `json:"key"`
	Rule     string `json:"rule,omitempty"`
	Limit    int64  `json:"limit,omitempty"`
	WindowMs int64  `json:"window_ms,omitempty"`
}

func (s *Server) handleCheck(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	var req CheckRequest
	jsonDec := json.NewDecoder(r.Body)
	jsonDec.DisallowUnknownFields()
	if err := jsonDec.Decode(&req); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request body too large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	var extra struct{}
	if err := jsonDec.Decode(&extra); err != io.EOF {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "request body must contain a single JSON object"})
		return
	}

	key := strings.TrimSpace(req.Key)
	if key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key is required"})
		return
	}
	if len(key) > maxKeyLength {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key exceeds maximum length"})
		return
	}
	if req.Limit < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be positive"})
		return
	}
	if req.WindowMs < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "window_ms must be positive"})
		return
	}
	if req.WindowMs > maxWindowMs {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "window_ms exceeds maximum allowed window"})
		return
	}

	start := time.Now()
	decision, err := s.checker.Check(r.Context(), engine.Request{
		Key:    key,
		Rule:   req.Rule,
		Limit:  req.Limit,
		Window: time.Duration(req.WindowMs) * time.Millisecond,
	})
	elapsed := time.Since(start)

	if err != nil {
		switch {
		case errors.Is(err, config.ErrUnknownRule):
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unknown rule"})
		case errors.Is(err, engine.ErrInvalidInput):
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		case errors.Is(err, context.Canceled):
			return
		default:
			s.metrics.RecordError("unknown", "unknown", "internal")
			s.logger.Error("rate limit check failed", "error", err, "rule", req.Rule)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "rate limiter unavailable"})
		}
		return
	}

	s.metrics.RecordDecision(decision, elapsed)

	res := decision.Result
	w.Header().Set("X-RateLimit-Limit", strconv.FormatInt(res.Limit, 10))
	w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(res.Remaining, 10))

	if decision.Degraded {
		w.Header().Set("X-RateLimit-Degraded", "true")
		s.logger.Warn("rate limiter degraded",
			"rule", decision.Rule.Name,
			"algorithm", decision.Rule.Algorithm,
			"fail_mode", decision.FailMode,
			"key", key,
			"duration_ms", elapsed.Milliseconds(),
			"error", decision.Err,
		)
	} else {
		// Debug level avoids log-volume overhead during high-QPS traffic.
		s.logger.Debug("rate limit check",
			"rule", decision.Rule.Name,
			"algorithm", decision.Rule.Algorithm,
			"allowed", res.Allowed,
			"remaining", res.Remaining,
			"duration_us", elapsed.Microseconds(),
		)
	}

	status := http.StatusOK
	if !res.Allowed {
		status = http.StatusTooManyRequests
		retryAfterSec := (res.RetryAfterMs + 999) / 1000
		if retryAfterSec < 1 {
			retryAfterSec = 1
		}
		w.Header().Set("Retry-After", strconv.FormatInt(retryAfterSec, 10))
	}

	writeJSON(w, status, res)
}

// handleHealthz reports whether the HTTP process itself is alive.
// It stays 200 even if Redis is down so orchestrators do not restart healthy nodes.
func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleReadyz reports whether the backing store is reachable.
func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if s.pinger == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not ready", "error": "store unavailable"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
	defer cancel()

	if err := s.pinger.Ping(ctx); err != nil {
		s.logger.Warn("readiness check failed", "error", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not ready", "error": "store unavailable"})
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}