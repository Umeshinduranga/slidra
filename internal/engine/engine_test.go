package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/umeshinduranga/slidra/internal/config"
	"github.com/umeshinduranga/slidra/internal/limiter"
	"github.com/umeshinduranga/slidra/internal/store"
)

type stubLimiter struct {
	fn         func(ctx context.Context, key string, limit int64, window time.Duration) (limiter.Result, error)
	calls      int
	lastCtx    context.Context
	lastKey    string
	lastLimit  int64
	lastWindow time.Duration
}

func (s *stubLimiter) Check(ctx context.Context, key string, limit int64, window time.Duration) (limiter.Result, error) {
	s.calls++
	s.lastCtx = ctx
	s.lastKey = key
	s.lastLimit = limit
	s.lastWindow = window
	return s.fn(ctx, key, limit, window)
}

type stubStore struct{}

func (stubStore) EvalScript(context.Context, string, string, []string, ...any) (any, error) {
	return nil, nil
}
func (stubStore) IncrWithTTL(context.Context, string, time.Duration) (int64, error) {
	return 1, nil
}
func (stubStore) Time(context.Context) (time.Time, error) { return time.Now(), nil }
func (stubStore) Ping(context.Context) error              { return nil }
func (stubStore) Close() error                            { return nil }

func testConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(`
default_rule: api-default
redis_timeout: 20ms
rules:
  api-default:
    limit: 100
    window: 1m
    algorithm: sliding_counter
    fail_mode: open
  auth-login:
    limit: 5
    window: 15m
    algorithm: sliding_log
    fail_mode: closed
  checkout:
    limit: 1
    window: 10s
    algorithm: sliding_log
    fail_mode: closed
  ai-gateway:
    limit: 20
    window: 1m
    algorithm: token_bucket
    fail_mode: open
`))
	if err != nil {
		t.Fatalf("parse test config: %v", err)
	}
	return cfg
}

func okResult(limit int64) limiter.Result {
	return limiter.Result{
		Allowed:      true,
		Limit:        limit,
		Remaining:    limit - 1,
		ResetAfterMs: 60_000,
	}
}

func TestEngineSelectsAlgorithmAndIsolatesRuleKeys(t *testing.T) {
	cfg := testConfig(t)
	counter := &stubLimiter{fn: func(_ context.Context, _ string, limit int64, _ time.Duration) (limiter.Result, error) {
		return okResult(limit), nil
	}}
	logLim := &stubLimiter{fn: func(_ context.Context, _ string, limit int64, _ time.Duration) (limiter.Result, error) {
		return okResult(limit), nil
	}}
	bucket := &stubLimiter{fn: func(_ context.Context, _ string, limit int64, _ time.Duration) (limiter.Result, error) {
		return okResult(limit), nil
	}}

	eng, err := New(cfg, map[string]limiter.Limiter{
		config.AlgoSlidingCounter: counter,
		config.AlgoSlidingLog:     logLim,
		config.AlgoTokenBucket:    bucket,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	// Empty rule and explicit default_rule map to the exact same scoped key.
	d1, err := eng.Check(context.Background(), Request{Key: "user:42"})
	if err != nil || d1.Degraded || !d1.Result.Allowed {
		t.Fatalf("default check failed: d=%+v err=%v", d1, err)
	}
	defaultKey := counter.lastKey
	if defaultKey != "user:42:api-default" {
		t.Fatalf("expected scoped key user:42:api-default, got %q", defaultKey)
	}

	if _, err := eng.Check(context.Background(), Request{Key: "user:42", Rule: "api-default"}); err != nil {
		t.Fatalf("explicit default check failed: %v", err)
	}
	if counter.lastKey != defaultKey {
		t.Fatalf("empty rule and api-default used different keys: %q vs %q", defaultKey, counter.lastKey)
	}

	// Two rules sharing sliding_log must use different scoped keys.
	if _, err := eng.Check(context.Background(), Request{Key: "user:42", Rule: "auth-login"}); err != nil {
		t.Fatalf("auth-login check failed: %v", err)
	}
	loginKey := logLim.lastKey
	if _, err := eng.Check(context.Background(), Request{Key: "user:42", Rule: "checkout"}); err != nil {
		t.Fatalf("checkout check failed: %v", err)
	}
	checkoutKey := logLim.lastKey
	if loginKey == checkoutKey {
		t.Fatalf("expected distinct keys for auth-login and checkout, both got %q", loginKey)
	}

	// Optional limit and window overrides flow through to the selected algorithm.
	if _, err := eng.Check(context.Background(), Request{
		Key:    "user:99",
		Rule:   "ai-gateway",
		Limit:  50,
		Window: 30 * time.Second,
	}); err != nil {
		t.Fatalf("ai-gateway override check failed: %v", err)
	}
	if bucket.lastLimit != 50 || bucket.lastWindow != 30*time.Second {
		t.Fatalf("expected override limit=50 window=30s, got limit=%d window=%s",
			bucket.lastLimit, bucket.lastWindow)
	}
}

func TestEnginePinsShardKeyToBaseUserKey(t *testing.T) {
	cfg := testConfig(t)
	stub := &stubLimiter{fn: func(_ context.Context, _ string, limit int64, _ time.Duration) (limiter.Result, error) {
		return okResult(limit), nil
	}}

	eng, err := New(cfg, map[string]limiter.Limiter{
		config.AlgoSlidingCounter: stub,
		config.AlgoSlidingLog:     stub,
		config.AlgoTokenBucket:    stub,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ss, err := store.NewShardedStore(map[string]store.Store{
		"redis-1:6379": stubStore{},
		"redis-2:6379": stubStore{},
		"redis-3:6379": stubStore{},
	}, store.DefaultReplicas)
	if err != nil {
		t.Fatalf("NewShardedStore failed: %v", err)
	}

	sawScopedDifference := false
	for i := 0; i < 30; i++ {
		userKey := fmt.Sprintf("user:%d", i)
		wantShard := ss.ShardAddr(store.WithShardKey(context.Background(), userKey), "sentinel")

		if _, err := eng.Check(context.Background(), Request{Key: userKey, Rule: "auth-login"}); err != nil {
			t.Fatalf("auth-login check failed for %s: %v", userKey, err)
		}
		gotLoginShard := ss.ShardAddr(stub.lastCtx, "sentinel")
		if gotLoginShard != wantShard {
			t.Fatalf("auth-login for %s routed to %s, want %s", userKey, gotLoginShard, wantShard)
		}
		if stub.lastKey != userKey+":auth-login" {
			t.Fatalf("expected scoped key %s:auth-login, got %q", userKey, stub.lastKey)
		}

		if _, err := eng.Check(context.Background(), Request{Key: userKey, Rule: "checkout"}); err != nil {
			t.Fatalf("checkout check failed for %s: %v", userKey, err)
		}
		gotCheckoutShard := ss.ShardAddr(stub.lastCtx, "sentinel")
		if gotCheckoutShard != wantShard {
			t.Fatalf("checkout for %s routed to %s, want %s", userKey, gotCheckoutShard, wantShard)
		}

		scopedShard := ss.ShardAddr(store.WithShardKey(context.Background(), userKey+":auth-login"), "sentinel")
		if scopedShard != wantShard {
			sawScopedDifference = true
		}
	}

	if !sawScopedDifference {
		t.Fatal("expected base user key and scoped key to map to different shards for at least one user")
	}
}

func TestEngineFailOpenAndFailClosed(t *testing.T) {
	cfg := testConfig(t)
	redisDown := errors.New("connection refused")
	failing := &stubLimiter{fn: func(_ context.Context, _ string, _ int64, _ time.Duration) (limiter.Result, error) {
		return limiter.Result{}, redisDown
	}}

	eng, err := New(cfg, map[string]limiter.Limiter{
		config.AlgoSlidingCounter: failing,
		config.AlgoSlidingLog:     failing,
		config.AlgoTokenBucket:    failing,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	// api-default is fail_mode: open -> allow traffic, mark degraded.
	openDec, err := eng.Check(context.Background(), Request{Key: "user:42"})
	if err != nil {
		t.Fatalf("fail-open should not return an error, got %v", err)
	}
	if !openDec.Result.Allowed || !openDec.Degraded || openDec.FailMode != config.FailOpen || !errors.Is(openDec.Err, redisDown) {
		t.Fatalf("unexpected fail-open decision: %+v", openDec)
	}
	if openDec.Result.Remaining != 100 {
		t.Fatalf("expected remaining=100 on fail-open, got %d", openDec.Result.Remaining)
	}

	// auth-login is fail_mode: closed -> block traffic with RetryAfterMs, mark degraded.
	closedDec, err := eng.Check(context.Background(), Request{Key: "user:42", Rule: "auth-login"})
	if err != nil {
		t.Fatalf("fail-closed should not return an error, got %v", err)
	}
	if closedDec.Result.Allowed || !closedDec.Degraded || closedDec.FailMode != config.FailClosed || !errors.Is(closedDec.Err, redisDown) {
		t.Fatalf("unexpected fail-closed decision: %+v", closedDec)
	}
	if closedDec.Result.RetryAfterMs != FailClosedRetryAfterMs {
		t.Fatalf("expected retry_after_ms=%d on fail-closed, got %d", FailClosedRetryAfterMs, closedDec.Result.RetryAfterMs)
	}
}

func TestEngineEnforcesRedisTimeout(t *testing.T) {
	cfg := testConfig(t) // redis_timeout: 20ms
	slow := &stubLimiter{fn: func(ctx context.Context, _ string, _ int64, _ time.Duration) (limiter.Result, error) {
		select {
		case <-time.After(200 * time.Millisecond):
			return okResult(100), nil
		case <-ctx.Done():
			return limiter.Result{}, ctx.Err()
		}
	}}

	eng, err := New(cfg, map[string]limiter.Limiter{
		config.AlgoSlidingCounter: slow,
		config.AlgoSlidingLog:     slow,
		config.AlgoTokenBucket:    slow,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	start := time.Now()
	dec, err := eng.Check(context.Background(), Request{Key: "user:42"})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("timeout check returned unexpected error: %v", err)
	}
	if !dec.Degraded || !dec.Result.Allowed || !errors.Is(dec.Err, context.DeadlineExceeded) {
		t.Fatalf("expected degraded fail-open on DeadlineExceeded, got %+v", dec)
	}
	if elapsed >= 120*time.Millisecond {
		t.Fatalf("expected timeout near 20ms, took %s", elapsed)
	}

	// Same timeout on a fail_mode: closed rule must deny.
	closedDec, err := eng.Check(context.Background(), Request{Key: "user:42", Rule: "auth-login"})
	if err != nil {
		t.Fatalf("closed timeout check returned unexpected error: %v", err)
	}
	if !closedDec.Degraded || closedDec.Result.Allowed || !errors.Is(closedDec.Err, context.DeadlineExceeded) {
		t.Fatalf("expected degraded fail-closed on DeadlineExceeded, got %+v", closedDec)
	}
}

func TestEngineValidationAndCanceledContext(t *testing.T) {
	cfg := testConfig(t)
	stub := &stubLimiter{fn: func(ctx context.Context, _ string, limit int64, _ time.Duration) (limiter.Result, error) {
		if ctx.Err() != nil {
			return limiter.Result{}, ctx.Err()
		}
		return okResult(limit), nil
	}}

	eng, err := New(cfg, map[string]limiter.Limiter{
		config.AlgoSlidingCounter: stub,
		config.AlgoSlidingLog:     stub,
		config.AlgoTokenBucket:    stub,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	invalidReqs := []Request{
		{Key: "   "},
		{Key: "user:42", Limit: -1},
		{Key: "user:42", Window: -time.Second},
		{Key: "user:42", Window: 500 * time.Microsecond},
		{Key: "user:42", Window: config.MaxWindow + time.Hour},
	}
	for _, req := range invalidReqs {
		if _, err := eng.Check(context.Background(), req); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("expected ErrInvalidInput for %+v, got %v", req, err)
		}
	}

	if _, err := eng.Check(context.Background(), Request{Key: "user:42", Rule: "nope"}); !errors.Is(err, config.ErrUnknownRule) {
		t.Fatalf("expected ErrUnknownRule, got %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := eng.Check(ctx, Request{Key: "user:42"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestNewValidatesMissingAlgorithm(t *testing.T) {
	cfg := testConfig(t)
	stub := &stubLimiter{fn: func(_ context.Context, _ string, limit int64, _ time.Duration) (limiter.Result, error) {
		return okResult(limit), nil
	}}

	// Missing token_bucket (needed by ai-gateway).
	if _, err := New(cfg, map[string]limiter.Limiter{
		config.AlgoSlidingCounter: stub,
		config.AlgoSlidingLog:     stub,
	}); err == nil {
		t.Fatal("expected error for missing algorithm, got nil")
	}
}