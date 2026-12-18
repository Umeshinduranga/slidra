package algo

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestFixedWindowBoundaryBurst(t *testing.T) {
	ctx := context.Background()

	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	if err := rdb.Ping(ctx).Err(); err != nil {
		rdb.Close()
		t.Fatalf("connect to Redis at localhost:6379 (is slidra-redis running?): %v", err)
	}

	window := time.Minute
	windowMs := window.Milliseconds()
	limit := int64(100)
	key := fmt.Sprintf("burst-user-%d", time.Now().UnixNano())

	t1 := time.Date(2026, 12, 19, 10, 0, 59, 0, time.UTC)
	t2 := time.Date(2026, 12, 19, 10, 1, 1, 0, time.UTC)

	k1 := fmt.Sprintf("ratelimit:{%s}:fixed:%d", key, (t1.UnixMilli()/windowMs)*windowMs)
	k2 := fmt.Sprintf("ratelimit:{%s}:fixed:%d", key, (t2.UnixMilli()/windowMs)*windowMs)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), k1, k2).Err()
		_ = rdb.Close()
	})

	limiter := NewFixedWindow(rdb)
	current := t1
	limiter.now = func(ctx context.Context) (time.Time, error) {
		return current, nil
	}

	allowedBefore := 0
	for i := 0; i < 100; i++ {
		res, err := limiter.Check(ctx, key, limit, window)
		if err != nil {
			t.Fatalf("request %d at %s failed: %v", i+1, t1.Format(time.TimeOnly), err)
		}
		if res.Allowed {
			allowedBefore++
		}
	}

	// Jump 2 seconds forward, just across the 10:01:00 minute boundary.
	current = t2
	allowedAfter := 0
	for i := 0; i < 100; i++ {
		res, err := limiter.Check(ctx, key, limit, window)
		if err != nil {
			t.Fatalf("request %d at %s failed: %v", i+1, t2.Format(time.TimeOnly), err)
		}
		if res.Allowed {
			allowedAfter++
		}
	}

	totalAllowed := allowedBefore + allowedAfter
	elapsed := t2.Sub(t1)
	t.Logf("limit=%d/min | %s: %d allowed | %s: %d allowed | total=%d in %s",
		limit, t1.Format(time.TimeOnly), allowedBefore, t2.Format(time.TimeOnly), allowedAfter, totalAllowed, elapsed)

	if allowedBefore != 100 || allowedAfter != 100 || totalAllowed != 200 {
		t.Fatalf("expected boundary burst of 100 + 100 = 200 allowed, got %d + %d = %d",
			allowedBefore, allowedAfter, totalAllowed)
	}
}