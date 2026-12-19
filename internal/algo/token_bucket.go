package algo

import (
	"context"
	"fmt"
	"time"

	"github.com/umeshinduranga/slidra/internal/limiter"
	"github.com/umeshinduranga/slidra/internal/scripts"
	"github.com/umeshinduranga/slidra/internal/store"
)

// Compile-time check that TokenBucket implements limiter.Limiter.
var _ limiter.Limiter = (*TokenBucket)(nil)

// TokenBucket implements a token bucket backed by an atomic Lua script.
type TokenBucket struct {
	store store.Store
	nowMs func() int64 // nil in production so the Lua script uses Redis TIME
}

// NewTokenBucket creates a TokenBucket limiter that runs token_bucket.lua via Store.
func NewTokenBucket(s store.Store) *TokenBucket {
	return &TokenBucket{
		store: s,
	}
}

// Check evaluates one request for key against a bucket of capacity limit
// that refills completely over window.
func (b *TokenBucket) Check(ctx context.Context, key string, limit int64, window time.Duration) (limiter.Result, error) {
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
	redisKey := fmt.Sprintf("ratelimit:{%s}:token_bucket", key)

	var nowOverride int64
	if b.nowMs != nil {
		nowOverride = b.nowMs()
	}

	raw, err := b.store.EvalScript(
		ctx,
		"token_bucket",
		scripts.TokenBucket,
		[]string{redisKey},
		limit,
		windowMs,
		nowOverride,
	)
	if err != nil {
		return limiter.Result{}, fmt.Errorf("token bucket check: %w", err)
	}

	return parseLuaResult("token bucket", raw)
}