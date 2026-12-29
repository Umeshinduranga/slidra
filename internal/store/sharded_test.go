package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

type stubStore struct {
	name      string
	evalCalls int
	incrCalls int
	timeCalls int
	timeVal   time.Time
	timeErr   error
	pingErr   error
	closed    bool
}

func (s *stubStore) EvalScript(_ context.Context, _, _ string, _ []string, _ ...any) (any, error) {
	s.evalCalls++
	return s.name, nil
}

func (s *stubStore) IncrWithTTL(_ context.Context, _ string, _ time.Duration) (int64, error) {
	s.incrCalls++
	return 1, nil
}

func (s *stubStore) Time(_ context.Context) (time.Time, error) {
	s.timeCalls++
	if s.timeErr != nil {
		return time.Time{}, s.timeErr
	}
	if !s.timeVal.IsZero() {
		return s.timeVal, nil
	}
	return time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC), nil
}

func (s *stubStore) Ping(_ context.Context) error {
	return s.pingErr
}

func (s *stubStore) Close() error {
	s.closed = true
	return nil
}

func TestExtractHashTag(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{in: "ratelimit:{user:42}:sliding_log", want: "user:42"},
		{in: "ratelimit:{user42}:fixed:123", want: "user42"},
		{in: "plain-key", want: "plain-key"},
		{in: "ratelimit:{}:sliding_log", want: "ratelimit:{}:sliding_log"},
		{in: "ratelimit:{unclosed", want: "ratelimit:{unclosed"},
	}

	for _, tc := range cases {
		if got := extractHashTag(tc.in); got != tc.want {
			t.Fatalf("extractHashTag(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestShardedStorePinsUserRulesWithContextShardKey(t *testing.T) {
	s1 := &stubStore{name: "redis-1:6379"}
	s2 := &stubStore{name: "redis-2:6379"}
	s3 := &stubStore{name: "redis-3:6379"}

	ss, err := NewShardedStore(map[string]Store{
		s1.name: s1,
		s2.name: s2,
		s3.name: s3,
	}, DefaultReplicas)
	if err != nil {
		t.Fatalf("NewShardedStore failed: %v", err)
	}

	ctx := WithShardKey(context.Background(), "user:42")
	ruleKeys := []string{
		"ratelimit:{user:42:auth-login}:sliding_log",
		"ratelimit:{user:42:checkout}:sliding_log",
		"ratelimit:{user:42:api-default}:sliding_counter",
	}

	var firstShard string
	for _, rk := range ruleKeys {
		raw, err := ss.EvalScript(ctx, "test", "return 1", []string{rk})
		if err != nil {
			t.Fatalf("EvalScript(%q) failed: %v", rk, err)
		}
		got := raw.(string)
		if firstShard == "" {
			firstShard = got
		} else if got != firstShard {
			t.Fatalf("expected all rules for user:42 on %s, got %s for %s", firstShard, got, rk)
		}
	}
}

func TestShardedStoreHashTagFallbackAndCrossSlotError(t *testing.T) {
	s1 := &stubStore{name: "redis-1:6379"}
	s2 := &stubStore{name: "redis-2:6379"}
	s3 := &stubStore{name: "redis-3:6379"}

	ss, err := NewShardedStore(map[string]Store{
		s1.name: s1,
		s2.name: s2,
		s3.name: s3,
	}, DefaultReplicas)
	if err != nil {
		t.Fatalf("NewShardedStore failed: %v", err)
	}

	ctx := context.Background()
	a, err := ss.EvalScript(ctx, "test", "return 1", []string{"ratelimit:{user:99}:a"})
	if err != nil {
		t.Fatalf("first EvalScript failed: %v", err)
	}
	b, err := ss.EvalScript(ctx, "test", "return 1", []string{"ratelimit:{user:99}:b"})
	if err != nil {
		t.Fatalf("second EvalScript failed: %v", err)
	}
	if a != b {
		t.Fatalf("same hash tag routed to different shards: %v vs %v", a, b)
	}

	// Find two keys that land on different shards and verify cross-shard EvalScript fails loudly.
	keyA := "ratelimit:{user:0}:a"
	addrA := ss.ShardAddr(ctx, keyA)
	var keyB string
	for i := 1; i < 1000; i++ {
		cand := fmt.Sprintf("ratelimit:{user:%d}:b", i)
		if ss.ShardAddr(ctx, cand) != addrA {
			keyB = cand
			break
		}
	}
	if keyB == "" {
		t.Fatal("failed to find two keys on different shards")
	}

	if _, err := ss.EvalScript(ctx, "test", "return 1", []string{keyA, keyB}); err == nil || !strings.Contains(err.Error(), "cross-shard") {
		t.Fatalf("expected cross-shard error, got %v", err)
	}
}

func TestShardedStoreTime(t *testing.T) {
	errDown := errors.New("connection refused")
	t1 := time.Date(2026, 12, 29, 10, 0, 1, 0, time.UTC)
	t2 := time.Date(2026, 12, 29, 10, 0, 2, 0, time.UTC)
	t3 := time.Date(2026, 12, 29, 10, 0, 3, 0, time.UTC)

	s1 := &stubStore{name: "redis-1:6379", timeErr: errDown}
	s2 := &stubStore{name: "redis-2:6379", timeVal: t2}
	s3 := &stubStore{name: "redis-3:6379", timeVal: t3}

	ss, err := NewShardedStore(map[string]Store{
		s1.name: s1,
		s2.name: s2,
		s3.name: s3,
	}, DefaultReplicas)
	if err != nil {
		t.Fatalf("NewShardedStore failed: %v", err)
	}

	// Without a shard key in ctx, falls back from failing redis-1 to redis-2.
	got, err := ss.Time(context.Background())
	if err != nil {
		t.Fatalf("expected fallback Time to succeed, got %v", err)
	}
	if !got.Equal(t2) {
		t.Fatalf("expected fallback time %v from redis-2, got %v", t2, got)
	}

	// With a shard key in ctx, routes strictly to that user's shard.
	ctx := WithShardKey(context.Background(), "user:42")
	wantAddr := ss.ShardAddr(ctx, "user:42")
	s1.timeErr = nil
	s1.timeVal = t1
	wantTime := map[string]time.Time{
		s1.name: t1,
		s2.name: t2,
		s3.name: t3,
	}[wantAddr]

	got, err = ss.Time(ctx)
	if err != nil {
		t.Fatalf("shard-pinned Time failed: %v", err)
	}
	if !got.Equal(wantTime) {
		t.Fatalf("expected time %v from %s, got %v", wantTime, wantAddr, got)
	}
}

func TestShardedStorePingAndClose(t *testing.T) {
	errDown := errors.New("connection refused")
	s1 := &stubStore{name: "redis-1:6379"}
	s2 := &stubStore{name: "redis-2:6379", pingErr: errDown}
	s3 := &stubStore{name: "redis-3:6379"}

	ss, err := NewShardedStore(map[string]Store{
		s1.name: s1,
		s2.name: s2,
		s3.name: s3,
	}, DefaultReplicas)
	if err != nil {
		t.Fatalf("NewShardedStore failed: %v", err)
	}

	if err := ss.Ping(context.Background()); !errors.Is(err, errDown) {
		t.Fatalf("expected Ping to report shard error, got %v", err)
	}
	if err := ss.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if !s1.closed || !s2.closed || !s3.closed {
		t.Fatalf("expected every shard to close, got closed=%v,%v,%v", s1.closed, s2.closed, s3.closed)
	}
}