package algo

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSlidingLogBoundaryBurst(t *testing.T) {
	ctx := context.Background()
	rdb, s := sharedTestStore(t)

	window := time.Minute
	limit := int64(100)
	key := fmt.Sprintf("log-burst-%d", time.Now().UnixNano())
	redisKey := fmt.Sprintf("ratelimit:{%s}:sliding_log", key)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), redisKey).Err()
	})

	t1 := time.Date(2026, 12, 20, 10, 0, 59, 0, time.UTC)
	t2 := time.Date(2026, 12, 20, 10, 1, 1, 0, time.UTC)
	t3 := time.Date(2026, 12, 20, 10, 1, 58, 999_000_000, time.UTC) // 1ms before expiry
	t4 := time.Date(2026, 12, 20, 10, 1, 59, 0, time.UTC)           // exact expiry edge

	l := NewSlidingLog(s)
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

	// Jump 2 seconds across the 10:01:00 minute boundary.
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
		if i == 0 && res.RetryAfterMs != 58_000 {
			t.Fatalf("expected retry_after_ms=58000 at %s, got %d", t2.Format(time.TimeOnly), res.RetryAfterMs)
		}
	}

	totalAllowed := allowedBefore + allowedAfter
	t.Logf("limit=%d/min | %s: %d allowed | %s: %d allowed | total=%d in %s",
		limit, t1.Format(time.TimeOnly), allowedBefore, t2.Format(time.TimeOnly), allowedAfter, totalAllowed, t2.Sub(t1))

	if allowedBefore != 100 || allowedAfter != 0 || totalAllowed != 100 {
		t.Fatalf("expected 100 + 0 = 100 allowed across boundary, got %d + %d = %d",
			allowedBefore, allowedAfter, totalAllowed)
	}

	// 1ms before oldest entries expire: still denied with 1ms retry-after.
	currentMs = t3.UnixMilli()
	res, err := l.Check(ctx, key, limit, window)
	if err != nil {
		t.Fatalf("check at t3 failed: %v", err)
	}
	if res.Allowed || res.RetryAfterMs != 1 {
		t.Fatalf("expected denied with retry_after_ms=1 at t3, got allowed=%v retry_after_ms=%d",
			res.Allowed, res.RetryAfterMs)
	}

	// Right at 10:01:59.000: old entries fall out of the window, request allowed.
	currentMs = t4.UnixMilli()
	res, err = l.Check(ctx, key, limit, window)
	if err != nil {
		t.Fatalf("check at t4 failed: %v", err)
	}
	if !res.Allowed || res.Remaining != 99 {
		t.Fatalf("expected allowed with remaining=99 at t4, got allowed=%v remaining=%d",
			res.Allowed, res.Remaining)
	}
}

func TestSlidingLogParallelRace(t *testing.T) {
	ctx := context.Background()
	rdb, s := sharedTestStore(t)

	const (
		totalRequests = 1000
		limit         = int64(100)
	)
	window := time.Minute
	key := fmt.Sprintf("log-race-%d", time.Now().UnixNano())
	redisKey := fmt.Sprintf("ratelimit:{%s}:sliding_log", key)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), redisKey).Err()
	})

	// Pin all 1,000 concurrent requests to the exact same millisecond.
	fixedNowMs := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC).UnixMilli()
	l := NewSlidingLog(s)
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

	// Release all 1,000 goroutines at once.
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