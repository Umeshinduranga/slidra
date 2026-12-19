package algo

import (
	"context"
	"fmt"
	"time"

	"github.com/umeshinduranga/slidra/internal/limiter"
	"github.com/umeshinduranga/slidra/internal/store"
)

// Compile-time check that FixedWindow implements limiter.Limiter.
var _ limiter.Limiter = (*FixedWindow)(nil)

// FixedWindow implements a fixed-window counter backed by Store.
// Built first to demonstrate Bug A (the boundary burst).
type FixedWindow struct {
	store store.Store
	now   func(ctx context.Context) (time.Time, error)
}

// NewFixedWindow creates a FixedWindow limiter that uses the store's clock.
func NewFixedWindow(s store.Store) *FixedWindow {
	return &FixedWindow{
		store: s,
		now:   s.Time,
	}
}

// Check evaluates one request for key against limit per window.
func (f *FixedWindow) Check(ctx context.Context, key string, limit int64, window time.Duration) (limiter.Result, error) {
	if key == "" {
		return limiter.Result{}, fmt.Errorf("key must not be empty")
	}
	if limit <= 0 {
		return limiter.Result{}, fmt.Errorf("limit must be positive")
	}
	windowMs := window.Milliseconds()
	if windowMs <= 0 {
		return limiter.Result{}, fmt.Errorf("window must be at least 1ms")
	}

	now, err := f.now(ctx)
	if err != nil {
		return limiter.Result{}, fmt.Errorf("get time: %w", err)
	}

	nowMs := now.UnixMilli()
	windowStartMs := (nowMs / windowMs) * windowMs
	resetAfterMs := (windowStartMs + windowMs) - nowMs

	// Hash tag {key} keeps all windows for one user on the same Redis shard.
	redisKey := fmt.Sprintf("ratelimit:{%s}:fixed:%d", key, windowStartMs)

	count, err := f.store.IncrWithTTL(ctx, redisKey, window+time.Second)
	if err != nil {
		return limiter.Result{}, fmt.Errorf("fixed window check: %w", err)
	}

	allowed := count <= limit
	remaining := limit - count
	retryAfterMs := int64(0)
	if !allowed {
		remaining = 0
		retryAfterMs = resetAfterMs
	}

	return limiter.Result{
		Allowed:      allowed,
		Limit:        limit,
		Remaining:    remaining,
		ResetAfterMs: resetAfterMs,
		RetryAfterMs: retryAfterMs,
	}, nil
}