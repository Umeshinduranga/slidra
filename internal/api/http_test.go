package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/umeshinduranga/slidra/internal/config"
	"github.com/umeshinduranga/slidra/internal/engine"
	"github.com/umeshinduranga/slidra/internal/limiter"
	"github.com/umeshinduranga/slidra/internal/metrics"
)

type stubChecker struct {
	fn func(ctx context.Context, req engine.Request) (engine.Decision, error)
}

func (s *stubChecker) Check(ctx context.Context, req engine.Request) (engine.Decision, error) {
	return s.fn(ctx, req)
}

type stubPinger struct {
	err error
}

func (s *stubPinger) Ping(_ context.Context) error {
	return s.err
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestCheckAllowedAndDeniedHeadersAndMetrics(t *testing.T) {
	call := 0
	checker := &stubChecker{fn: func(_ context.Context, _ engine.Request) (engine.Decision, error) {
		call++
		rule := config.Rule{
			Name:      "api-default",
			Limit:     100,
			Window:    time.Minute,
			Algorithm: config.AlgoSlidingCounter,
			FailMode:  config.FailOpen,
		}
		if call == 1 {
			return engine.Decision{
				Rule: rule,
				Result: limiter.Result{
					Allowed:      true,
					Limit:        100,
					Remaining:    99,
					ResetAfterMs: 60_000,
					RetryAfterMs: 0,
				},
			}, nil
		}
		return engine.Decision{
			Rule: rule,
			Result: limiter.Result{
				Allowed:      false,
				Limit:        100,
				Remaining:    0,
				ResetAfterMs: 1200,
				RetryAfterMs: 1200,
			},
		}, nil
	}}

	reg := metrics.New()
	handler := NewServer(checker, &stubPinger{}, reg, quietLogger()).Handler()

	// Allowed request -> 200 OK, no Retry-After header.
	req := httptest.NewRequest(http.MethodPost, "/check", strings.NewReader(`{"key":"user:42"}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-RateLimit-Limit") != "100" || rec.Header().Get("X-RateLimit-Remaining") != "99" {
		t.Fatalf("unexpected rate-limit headers: %v", rec.Header())
	}
	if rec.Header().Get("Retry-After") != "" {
		t.Fatalf("did not expect Retry-After on allowed response, got %q", rec.Header().Get("Retry-After"))
	}

	var body limiter.Result
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode allowed body: %v", err)
	}
	if !body.Allowed || body.Remaining != 99 || body.ResetAfterMs != 60_000 {
		t.Fatalf("unexpected allowed body: %+v", body)
	}

	// Denied request -> 429 Too Many Requests, Retry-After rounded up (1200ms -> 2s).
	req = httptest.NewRequest(http.MethodPost, "/check", strings.NewReader(`{"key":"user:42"}`))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Retry-After") != "2" || rec.Header().Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("unexpected denied headers: %v", rec.Header())
	}

	// Verify Prometheus exposition output.
	metricsReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metricsRec := httptest.NewRecorder()
	handler.ServeHTTP(metricsRec, metricsReq)

	if metricsRec.Code != http.StatusOK {
		t.Fatalf("expected 200 from /metrics, got %d", metricsRec.Code)
	}
	out := metricsRec.Body.String()
	for _, want := range []string{
		`slidra_checks_total{algorithm="sliding_counter",decision="allowed",rule="api-default"} 1`,
		`slidra_checks_total{algorithm="sliding_counter",decision="denied",rule="api-default"} 1`,
		`slidra_check_duration_seconds_bucket{algorithm="sliding_counter",rule="api-default",`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected /metrics output to contain %q, got:\n%s", want, out)
		}
	}
}

func TestCheckDegradedFailOpenAndClosed(t *testing.T) {
	call := 0
	checker := &stubChecker{fn: func(_ context.Context, _ engine.Request) (engine.Decision, error) {
		call++
		if call == 1 {
			return engine.Decision{
				Rule: config.Rule{
					Name:      "api-default",
					Limit:     100,
					Window:    time.Minute,
					Algorithm: config.AlgoSlidingCounter,
					FailMode:  config.FailOpen,
				},
				Result:   limiter.Result{Allowed: true, Limit: 100, Remaining: 100},
				Degraded: true,
				FailMode: config.FailOpen,
				Err:      context.DeadlineExceeded,
			}, nil
		}
		return engine.Decision{
			Rule: config.Rule{
				Name:      "auth-login",
				Limit:     5,
				Window:    15 * time.Minute,
				Algorithm: config.AlgoSlidingLog,
				FailMode:  config.FailClosed,
			},
			Result:   limiter.Result{Allowed: false, Limit: 5, Remaining: 0, RetryAfterMs: engine.FailClosedRetryAfterMs},
			Degraded: true,
			FailMode: config.FailClosed,
			Err:      errors.New("redis down"),
		}, nil
	}}

	reg := metrics.New()
	handler := NewServer(checker, &stubPinger{err: errors.New("down")}, reg, quietLogger()).Handler()

	// Fail-open -> 200 OK with X-RateLimit-Degraded: true.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/check", strings.NewReader(`{"key":"user:42"}`)))
	if rec.Code != http.StatusOK || rec.Header().Get("X-RateLimit-Degraded") != "true" {
		t.Fatalf("expected degraded 200, got code=%d headers=%v", rec.Code, rec.Header())
	}

	// Fail-closed -> 429 with X-RateLimit-Degraded: true and Retry-After: 1.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/check", strings.NewReader(`{"key":"user:42","rule":"auth-login"}`)))
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("X-RateLimit-Degraded") != "true" || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("expected degraded 429 with Retry-After=1, got code=%d headers=%v", rec.Code, rec.Header())
	}

	// Check degraded error counters.
	metricsRec := httptest.NewRecorder()
	handler.ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := metricsRec.Body.String()
	for _, want := range []string{
		`slidra_checks_total{algorithm="sliding_counter",decision="fail_open",rule="api-default"} 1`,
		`slidra_checks_total{algorithm="sliding_log",decision="fail_closed",rule="auth-login"} 1`,
		`slidra_errors_total{algorithm="sliding_counter",reason="timeout",rule="api-default"} 1`,
		`slidra_errors_total{algorithm="sliding_log",reason="backend_error",rule="auth-login"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected /metrics output to contain %q, got:\n%s", want, out)
		}
	}
}

func TestCheckInputValidationAndUnknownRule(t *testing.T) {
	checker := &stubChecker{fn: func(_ context.Context, req engine.Request) (engine.Decision, error) {
		if req.Rule == "missing" {
			return engine.Decision{}, config.ErrUnknownRule
		}
		t.Fatalf("checker should not have been called for invalid input: %+v", req)
		return engine.Decision{}, nil
	}}

	handler := NewServer(checker, &stubPinger{}, metrics.New(), quietLogger()).Handler()

	cases := []struct {
		name     string
		body     string
		wantCode int
	}{
		{name: "malformed json", body: `{bad`, wantCode: http.StatusBadRequest},
		{name: "unknown field", body: `{"key":"user:42","bogus":1}`, wantCode: http.StatusBadRequest},
		{name: "trailing json object", body: `{"key":"user:42"}{"key":"user:43"}`, wantCode: http.StatusBadRequest},
		{name: "empty key", body: `{"key":"   "}`, wantCode: http.StatusBadRequest},
		{name: "overlong key", body: `{"key":"` + strings.Repeat("a", maxKeyLength+1) + `"}`, wantCode: http.StatusBadRequest},
		{name: "negative limit", body: `{"key":"user:42","limit":-5}`, wantCode: http.StatusBadRequest},
		{name: "negative window", body: `{"key":"user:42","window_ms":-100}`, wantCode: http.StatusBadRequest},
		{name: "overflow window", body: `{"key":"user:42","window_ms":99999999999999}`, wantCode: http.StatusBadRequest},
		{name: "unknown rule", body: `{"key":"user:42","rule":"missing"}`, wantCode: http.StatusBadRequest},
		{name: "oversized body", body: `{"key":"` + strings.Repeat("a", int(maxBodyBytes)+1) + `"}`, wantCode: http.StatusRequestEntityTooLarge},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/check", strings.NewReader(tc.body)))
			if rec.Code != tc.wantCode {
				t.Fatalf("expected %d, got %d (%s)", tc.wantCode, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestHealthzAndReadyz(t *testing.T) {
	// Healthy store: both return 200.
	okHandler := NewServer(&stubChecker{}, &stubPinger{}, metrics.New(), quietLogger()).Handler()

	rec := httptest.NewRecorder()
	okHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected /healthz 200, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	okHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected /readyz 200, got %d", rec.Code)
	}

	// Unreachable store: /healthz stays 200, /readyz returns 503.
	downHandler := NewServer(&stubChecker{}, &stubPinger{err: errors.New("connection refused")}, metrics.New(), quietLogger()).Handler()

	rec = httptest.NewRecorder()
	downHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected /healthz to stay 200 when store is down, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	downHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected /readyz 503 when store is down, got %d", rec.Code)
	}
}