package algo

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSlidingCounterWorkedExample(t *testing.T) {
	ctx := context.Background()
	rdb, s := sharedTestStore(t)

	window := time.Minute
	limit := int64(100)
	key := fmt.Sprintf("counter-worked-%d", time.Now().UnixNano())
	redisKey := fmt.Sprintf("ratelimit:{%s}:sliding_counter", key)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), redisKey).Err()
	})

	tPrev := time.Date(2026, 12, 20, 10, 0, 30, 0, time.UTC)
	tCurr := time.Date(2026, 12, 20, 10, 1, 15, 0, time.UTC)
	tStale := time.Date(2026, 12, 20, 10, 3, 15, 0, time.UTC)

	l := NewSlidingCounter(s)
	currentMs := tPrev.UnixMilli()
	l.nowMs = func() int64 { return currentMs }

	// Seed 80 requests in the previous minute (10:00).
	for i := 0; i < 80; i++ {
		res, err := l.Check(ctx, key, limit, window)
		if err != nil {
			t.Fatalf("previous-window request %d failed: %v", i+1, err)
		}
		if !res.Allowed {
			t.Fatalf("expected previous-window request %d to be allowed", i+1)
		}
	}

	// Move 15s into the next minute (10:01:15): overlap = 45/60 = 0.75.
	// Send 20 requests so curr = 20 and prev = 80.
	currentMs = tCurr.UnixMilli()
	for i := 0; i < 20; i++ {
		res, err := l.Check(ctx, key, limit, window)
		if err != nil {
			t.Fatalf("current-window request %d failed: %v", i+1, err)
		}
		if !res.Allowed {
			t.Fatalf("expected current-window request %d to be allowed", i+1)
		}
	}

	// Next check sees estimated = 20 + 80 * 0.75 = 80 -> allowed (81 <= 100), remaining = 19.
	res, err := l.Check(ctx, key, limit, window)
	if err != nil {
		t.Fatalf("worked-example check failed: %v", err)
	}
	t.Logf("10:01:15 (prev=80, curr=20, overlap=0.75): allowed=%v remaining=%d reset_after_ms=%d",
		res.Allowed, res.Remaining, res.ResetAfterMs)

	if !res.Allowed || res.Remaining != 19 || res.ResetAfterMs != 45_000 {
		t.Fatalf("expected allowed=true remaining=19 reset_after_ms=45000, got allowed=%v remaining=%d reset_after_ms=%d",
			res.Allowed, res.Remaining, res.ResetAfterMs)
	}

	// Jump 2 full windows ahead (10:03:15): both prev and curr must reset to 0.
	currentMs = tStale.UnixMilli()
	res, err = l.Check(ctx, key, limit, window)
	if err != nil {
		t.Fatalf("stale-window check failed: %v", err)
	}
	if !res.Allowed || res.Remaining != 99 {
		t.Fatalf("expected fresh bucket after gap (allowed=true remaining=99), got allowed=%v remaining=%d",
			res.Allowed, res.Remaining)
	}
}

func TestSlidingCounterBoundaryBurst(t *testing.T) {
	ctx := context.Background()
	rdb, s := sharedTestStore(t)

	window := time.Minute
	limit := int64(100)
	key := fmt.Sprintf("counter-burst-%d", time.Now().UnixNano())
	redisKey := fmt.Sprintf("ratelimit:{%s}:sliding_counter", key)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), redisKey).Err()
	})

	t1 := time.Date(2026, 12, 20, 10, 0, 59, 0, time.UTC)
	t2 := time.Date(2026, 12, 20, 10, 1, 1, 0, time.UTC)
	t3 := time.Date(2026, 12, 20, 10, 1, 1, 199_000_000, time.UTC) // 1ms before 1 slot opens
	t4 := time.Date(2026, 12, 20, 10, 1, 1, 200_000_000, time.UTC) // exact millisecond slot opens

	l := NewSlidingCounter(s)
	currentMs := t1.UnixMilli()
	l.nowMs = func() int64 { return currentMs }

	allowedBefore := 0
	for i := 0; i < 100; i++ {
		res, err := l.Check(ctx, key, limit, window)
		if err != nil {
			t.Fatalf("request %d at %s failed: %v", i+1, t1.Format(time.TimeOnly), err)
		}
		if res.Allowed {
			allowedBefore++
		}
		if i == 0 && res.Remaining != 99 {
			t.Fatalf("expected remaining=99 on first request, got %d", res.Remaining)
		}
		if i == 99 && res.Remaining != 0 {
			t.Fatalf("expected remaining=0 on 100th request, got %d", res.Remaining)
		}
	}

	// Jump 2s across the 10:01:00 boundary: overlap = 59/60, so estimated = 98.33.
	// 1st request fits (99.33 <= 100); 2nd exceeds limit (100.33 > 100) with retry_after_ms = 200.
	currentMs = t2.UnixMilli()
	allowedAfter := 0
	for i := 0; i < 100; i++ {
		res, err := l.Check(ctx, key, limit, window)
		if err != nil {
			t.Fatalf("request %d at %s failed: %v", i+1, t2.Format(time.TimeOnly), err)
		}
		if res.Allowed {
			allowedAfter++
		}
		if i == 1 && (res.Allowed || res.RetryAfterMs != 200) {
			t.Fatalf("expected 2nd request at t2 denied with retry_after_ms=200, got allowed=%v retry_after_ms=%d",
				res.Allowed, res.RetryAfterMs)
		}
	}

	totalAllowed := allowedBefore + allowedAfter
	t.Logf("limit=%d/min | %s: %d allowed | %s: %d allowed | total=%d in %s",
		limit, t1.Format(time.TimeOnly), allowedBefore, t2.Format(time.TimeOnly), allowedAfter, totalAllowed, t2.Sub(t1))

	if allowedBefore != 100 || allowedAfter != 1 || totalAllowed != 101 {
		t.Fatalf("expected 100 + 1 = 101 allowed across boundary, got %d + %d = %d",
			allowedBefore, allowedAfter, totalAllowed)
	}

	// 1ms before overlap shrinks enough: still denied with 1ms retry-after.
	currentMs = t3.UnixMilli()
	res, err := l.Check(ctx, key, limit, window)
	if err != nil {
		t.Fatalf("check at t3 failed: %v", err)
	}
	if res.Allowed || res.RetryAfterMs != 1 {
		t.Fatalf("expected denied with retry_after_ms=1 at t3, got allowed=%v retry_after_ms=%d",
			res.Allowed, res.RetryAfterMs)
	}

	// At 10:01:01.200: overlap = 58.8/60 = 0.98, estimated = 1 + 98 = 99 -> allowed.
	currentMs = t4.UnixMilli()
	res, err = l.Check(ctx, key, limit, window)
	if err != nil {
		t.Fatalf("check at t4 failed: %v", err)
	}
	if !res.Allowed || res.Remaining != 0 {
		t.Fatalf("expected allowed with remaining=0 at t4, got allowed=%v remaining=%d",
			res.Allowed, res.Remaining)
	}
}

func TestSlidingCounterParallelRace(t *testing.T) {
	ctx := context.Background()
	rdb, s := sharedTestStore(t)

	const (
		totalRequests = 1000
		limit         = int64(100)
	)
	window := time.Minute
	key := fmt.Sprintf("counter-race-%d", time.Now().UnixNano())
	redisKey := fmt.Sprintf("ratelimit:{%s}:sliding_counter", key)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), redisKey).Err()
	})

	// Pin all 1,000 concurrent requests to the exact same millisecond.
	fixedNowMs := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC).UnixMilli()
	l := NewSlidingCounter(s)
	l.nowMs = func() int64 { return fixedNowMs }

	var (
		allowed atomic.Int64
		denied  atomic.Int64
		wg      sync.WaitGroup
	)
	start := make(chan struct{})
	errCh := make(chan error, totalRequests)

	for i := 0; i < totalRequests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start

			res, err := l.Check(ctx, key, limit, window)
			if err != nil {
				errCh <- err
				return
			}
			if res.Allowed {
				allowed.Add(1)
			} else {
				denied.Add(1)
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("parallel check failed: %v", err)
	}

	t.Logf("parallel=%d | limit=%d | allowed=%d | denied=%d",
		totalRequests, limit, allowed.Load(), denied.Load())

	if allowed.Load() != limit || denied.Load() != totalRequests-limit {
		t.Fatalf("expected allowed=%d denied=%d, got allowed=%d denied=%d",
			limit, totalRequests-limit, allowed.Load(), denied.Load())
	}
}

func TestSlidingCounterRetryAfterWhenCurrentWindowFull(t *testing.T) {
	ctx := context.Background()
	rdb, s := sharedTestStore(t)

	window := time.Minute
	limit := int64(10)
	key := fmt.Sprintf("counter-retry-%d", time.Now().UnixNano())
	redisKey := fmt.Sprintf("ratelimit:{%s}:sliding_counter", key)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), redisKey).Err()
	})

	t0 := time.Date(2026, 12, 20, 10, 0, 10, 0, time.UTC) // elapsed=10s, reset_after_ms=50000
	l := NewSlidingCounter(s)
	currentMs := t0.UnixMilli()
	l.nowMs = func() int64 { return currentMs }

	for i := 0; i < 10; i++ {
		res, err := l.Check(ctx, key, limit, window)
		if err != nil || !res.Allowed {
			t.Fatalf("request %d failed: allowed=%v err=%v", i+1, res.Allowed, err)
		}
	}

	// 11th request must tell client to wait 56s (50s reset + 6s into next window), not 50s.
	denied, err := l.Check(ctx, key, limit, window)
	if err != nil {
		t.Fatalf("11th request failed: %v", err)
	}
	if denied.Allowed || denied.ResetAfterMs != 50_000 || denied.RetryAfterMs != 56_000 {
		t.Fatalf("expected denied reset_after_ms=50000 retry_after_ms=56000, got allowed=%v reset=%d retry=%d",
			denied.Allowed, denied.ResetAfterMs, denied.RetryAfterMs)
	}

	// 1ms before retry_after_ms: still denied.
	currentMs = t0.Add(time.Duration(denied.RetryAfterMs-1) * time.Millisecond).UnixMilli()
	res, err := l.Check(ctx, key, limit, window)
	if err != nil || res.Allowed || res.RetryAfterMs != 1 {
		t.Fatalf("expected denied retry_after_ms=1 just before retry time, got allowed=%v retry=%d err=%v",
			res.Allowed, res.RetryAfterMs, err)
	}

	// Right at retry_after_ms: allowed.
	currentMs = t0.Add(time.Duration(denied.RetryAfterMs) * time.Millisecond).UnixMilli()
	res, err = l.Check(ctx, key, limit, window)
	if err != nil || !res.Allowed {
		t.Fatalf("expected allowed at retry_after_ms, got allowed=%v err=%v", res.Allowed, err)
	}
}