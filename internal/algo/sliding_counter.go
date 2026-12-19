package algo

import (
	"context"
	"fmt"
	"time"

	"github.com/umeshinduranga/slidra/internal/limiter"
	"github.com/umeshinduranga/slidra/internal/scripts"
	"github.com/umeshinduranga/slidra/internal/store"
)

// Compile-time check that SlidingCounter implements limiter.Limiter.
var _ limiter.Limiter = (*SlidingCounter)(nil)

// SlidingCounter implements a sliding-window counter backed by an atomic Lua script.
type SlidingCounter struct {
	store store.Store
	nowMs func() int64 // nil in production so the Lua script uses Redis TIME
}

// NewSlidingCounter creates a SlidingCounter limiter that runs sliding_counter.lua via Store.
func NewSlidingCounter(s store.Store) *SlidingCounter {
	return &SlidingCounter{
		store: s,
	}
}

// Check evaluates one request for key against limit per window.
func (c *SlidingCounter) Check(ctx context.Context, key string, limit int64, window time.Duration) (limiter.Result, error) {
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

	// Hash tag {key} keeps all keys for one user on the same Redis shard.
	redisKey := fmt.Sprintf("ratelimit:{%s}:sliding_counter", key)

	var nowOverride int64
	if c.nowMs != nil {
		nowOverride = c.nowMs()
	}

	raw, err := c.store.EvalScript(
		ctx,
		"sliding_counter",
		scripts.SlidingCounter,
		[]string{redisKey},
		limit,
		windowMs,
		nowOverride,
	)
	if err != nil {
		return limiter.Result{}, fmt.Errorf("sliding counter check: %w", err)
	}

	return parseLuaResult("sliding counter", raw)
}