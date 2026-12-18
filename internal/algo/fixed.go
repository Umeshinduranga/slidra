package algo

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Result holds the response returned for every rate-limit check.
type Result struct {
	Allowed      bool  `json:"allowed"`
	Limit        int64 `json:"limit"`
	Remaining    int64 `json:"remaining"`
	ResetAfterMs int64 `json:"reset_after_ms"`
	RetryAfterMs int64 `json:"retry_after_ms"`
}

// FixedWindow implements a fixed-window counter backed by Redis.
// Built first to demonstrate Bug A (the boundary burst).
type FixedWindow struct {
	rdb *redis.Client
	now func(ctx context.Context) (time.Time, error)
}

// NewFixedWindow creates a FixedWindow limiter that uses Redis TIME as its clock.
func NewFixedWindow(rdb *redis.Client) *FixedWindow {
	return &FixedWindow{
		rdb: rdb,
		now: func(ctx context.Context) (time.Time, error) {
			return rdb.Time(ctx).Result()
		},
	}
}

// Check evaluates one request for key against limit per window.
func (f *FixedWindow) Check(ctx context.Context, key string, limit int64, window time.Duration) (Result, error) {
	if key == "" {
		return Result{}, fmt.Errorf("key must not be empty")
	}
	if limit <= 0 {
		return Result{}, fmt.Errorf("limit must be positive")
	}
	windowMs := window.Milliseconds()
	if windowMs <= 0 {
		return Result{}, fmt.Errorf("window must be at least 1ms")
	}

	now, err := f.now(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("get time: %w", err)
	}

	nowMs := now.UnixMilli()
	windowStartMs := (nowMs / windowMs) * windowMs
	resetAfterMs := (windowStartMs + windowMs) - nowMs

	// Hash tag {key} keeps all windows for one user on the same Redis shard.
	redisKey := fmt.Sprintf("ratelimit:{%s}:fixed:%d", key, windowStartMs)

	// INCR + EXPIRE NX inside a transaction runs atomically on Redis.
	pipe := f.rdb.TxPipeline()
	incr := pipe.Incr(ctx, redisKey)
	pipe.ExpireNX(ctx, redisKey, window+time.Second)
	if _, err := pipe.Exec(ctx); err != nil {
		return Result{}, fmt.Errorf("redis fixed window exec: %w", err)
	}

	count := incr.Val()
	allowed := count <= limit
	remaining := limit - count
	retryAfterMs := int64(0)
	if !allowed {
		remaining = 0
		retryAfterMs = resetAfterMs
	}

	return Result{
		Allowed:      allowed,
		Limit:        limit,
		Remaining:    remaining,
		ResetAfterMs: resetAfterMs,
		RetryAfterMs: retryAfterMs,
	}, nil
}