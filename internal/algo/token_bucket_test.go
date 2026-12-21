package algo

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTokenBucketBurstAndRefill(t *testing.T) {
	ctx := context.Background()
	rdb, s := sharedTestStore(t)

	window := time.Minute
	limit := int64(100) // 100 tokens per 60s = 1 token every 600ms
	key := fmt.Sprintf("bucket-refill-%d", time.Now().UnixNano())
	redisKey := fmt.Sprintf("ratelimit:{%s}:token_bucket", key)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), redisKey).Err()
	})

	t0 := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(599 * time.Millisecond) // 1ms before 1 token refills
	t2 := t0.Add(600 * time.Millisecond) // exact millisecond 1 token arrives
	t3 := t2.Add(3 * time.Second)        // 5 tokens refilled
	t4 := t3.Add(2 * time.Minute)        // well past full refill (must cap at 100)

	l := NewTokenBucket(s)
	currentMs := t0.UnixMilli()
	l.nowMs = func() int64 { return currentMs }

	// Drain the full initial burst of 100 tokens at t0.
	allowedBurst := 0
	for i := 0; i < 100; i++ {
		res, err := l.Check(ctx, key, limit, window)
		if err != nil {
			t.Fatalf("burst request %d failed: %v", i+1, err)
		}
		if res.Allowed {
			allowedBurst++
		}
		if i == 0 && (res.Remaining != 99 || res.ResetAfterMs != 600) {
			t.Fatalf("expected 1st request remaining=99 reset_after_ms=600, got remaining=%d reset_after_ms=%d",
				res.Remaining, res.ResetAfterMs)
		}
		if i == 99 && (res.Remaining != 0 || res.ResetAfterMs != 60_000) {
			t.Fatalf("expected 100th request remaining=0 reset_after_ms=60000, got remaining=%d reset_after_ms=%d",
				res.Remaining, res.ResetAfterMs)
		}
	}

	// 101st request at t0 must be denied; next token arrives in 600ms, full bucket in 60000ms.
	res, err := l.Check(ctx, key, limit, window)
	if err != nil {
		t.Fatalf("101st request at t0 failed: %v", err)
	}
	if res.Allowed || res.RetryAfterMs != 600 || res.ResetAfterMs != 60_000 {
		t.Fatalf("expected denied retry_after_ms=600 reset_after_ms=60000 at t0, got allowed=%v retry_after_ms=%d reset_after_ms=%d",
			res.Allowed, res.RetryAfterMs, res.ResetAfterMs)
	}

	// At t0+599ms: still 1ms short of a full token.
	currentMs = t1.UnixMilli()
	res, err = l.Check(ctx, key, limit, window)
	if err != nil {
		t.Fatalf("check at t1 failed: %v", err)
	}
	if res.Allowed || res.RetryAfterMs != 1 || res.ResetAfterMs != 59_401 {
		t.Fatalf("expected denied retry_after_ms=1 reset_after_ms=59401 at t1, got allowed=%v retry_after_ms=%d reset_after_ms=%d",
			res.Allowed, res.RetryAfterMs, res.ResetAfterMs)
	}

	// At t0+600ms: exact millisecond 1 token becomes available.
	currentMs = t2.UnixMilli()
	res, err = l.Check(ctx, key, limit, window)
	if err != nil {
		t.Fatalf("check at t2 failed: %v", err)
	}
	if !res.Allowed || res.Remaining != 0 || res.ResetAfterMs != 60_000 {
		t.Fatalf("expected allowed remaining=0 reset_after_ms=60000 at t2, got allowed=%v remaining=%d reset_after_ms=%d",
			res.Allowed, res.Remaining, res.ResetAfterMs)
	}

	// Wait 3s (5 tokens refilled), spend 1 -> 4 left, 96 missing -> 57600ms until full.
	currentMs = t3.UnixMilli()
	res, err = l.Check(ctx, key, limit, window)
	if err != nil {
		t.Fatalf("check at t3 failed: %v", err)
	}
	if !res.Allowed || res.Remaining != 4 || res.ResetAfterMs != 57_600 {
		t.Fatalf("expected allowed remaining=4 reset_after_ms=57600 at t3, got allowed=%v remaining=%d reset_after_ms=%d",
			res.Allowed, res.Remaining, res.ResetAfterMs)
	}

	// Jump 2 full minutes ahead: bucket must cap at 100 (not overfill to 204).
	currentMs = t4.UnixMilli()
	res, err = l.Check(ctx, key, limit, window)
	if err != nil {
		t.Fatalf("check at t4 failed: %v", err)
	}
	if !res.Allowed || res.Remaining != 99 || res.ResetAfterMs != 600 {
		t.Fatalf("expected capped refill allowed remaining=99 reset_after_ms=600 at t4, got allowed=%v remaining=%d reset_after_ms=%d",
			res.Allowed, res.Remaining, res.ResetAfterMs)
	}

	t.Logf("capacity=%d/min (1 token/600ms) | burst=%d | +599ms denied (retry=1ms) | +600ms allowed | +3s rem=4 | +2m capped rem=99",
		limit, allowedBurst)
}

func TestTokenBucketParallelRace(t *testing.T) {
	ctx := context.Background()
	rdb, s := sharedTestStore(t)

	const (
		totalRequests = 1000
		limit         = int64(100)
	)
	window := time.Minute
	key := fmt.Sprintf("bucket-race-%d", time.Now().UnixNano())
	redisKey := fmt.Sprintf("ratelimit:{%s}:token_bucket", key)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), redisKey).Err()
	})

	// Pin all 1,000 concurrent requests to the exact same millisecond.
	fixedNowMs := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC).UnixMilli()
	l := NewTokenBucket(s)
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

func TestTokenBucketBackwardClockDoesNotDoubleCredit(t *testing.T) {
	ctx := context.Background()
	rdb, s := sharedTestStore(t)

	window := time.Minute
	limit := int64(100) // 1 token every 600ms
	key := fmt.Sprintf("bucket-clock-%d", time.Now().UnixNano())
	redisKey := fmt.Sprintf("ratelimit:{%s}:token_bucket", key)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), redisKey).Err()
	})

	t0 := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	tForward := t0.Add(3 * time.Second)     // +5 tokens
	tBack := t0.Add(600 * time.Millisecond) // clock jumps backwards

	l := NewTokenBucket(s)
	currentMs := t0.UnixMilli()
	l.nowMs = func() int64 { return currentMs }

	// Drain bucket at t0.
	for i := 0; i < 100; i++ {
		if _, err := l.Check(ctx, key, limit, window); err != nil {
			t.Fatalf("drain request %d failed: %v", i+1, err)
		}
	}

	// Move to t0+3s (5 tokens refilled), spend 1 -> 4 left, ts=tForward.
	currentMs = tForward.UnixMilli()
	res, err := l.Check(ctx, key, limit, window)
	if err != nil || !res.Allowed || res.Remaining != 4 {
		t.Fatalf("forward check failed: allowed=%v remaining=%d err=%v", res.Allowed, res.Remaining, err)
	}

	// Clock steps backwards: 0 refill, spend 1 -> 3 left, ts must stay at tForward.
	currentMs = tBack.UnixMilli()
	res, err = l.Check(ctx, key, limit, window)
	if err != nil || !res.Allowed || res.Remaining != 3 {
		t.Fatalf("backward check failed: allowed=%v remaining=%d err=%v", res.Allowed, res.Remaining, err)
	}

	// Returning to tForward must NOT credit the 2.4s interval again (3 -> 2, not 6).
	currentMs = tForward.UnixMilli()
	res, err = l.Check(ctx, key, limit, window)
	if err != nil || !res.Allowed || res.Remaining != 2 {
		t.Fatalf("expected remaining=2 (no double credit), got allowed=%v remaining=%d err=%v",
			res.Allowed, res.Remaining, err)
	}
}