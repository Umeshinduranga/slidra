package algo

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/umeshinduranga/slidra/internal/limiter"
	"github.com/umeshinduranga/slidra/internal/scripts"
	"github.com/umeshinduranga/slidra/internal/store"
)

// Compile-time check that SlidingLog implements limiter.Limiter.
var _ limiter.Limiter = (*SlidingLog)(nil)

// SlidingLog implements an exact sliding-window log backed by an atomic Lua script.
type SlidingLog struct {
	store  store.Store
	nowMs  func() int64 // nil in production so the Lua script uses Redis TIME
	prefix string       // random per-instance ID to keep sorted-set members unique across replicas
	seq    atomic.Uint64
}

// NewSlidingLog creates a SlidingLog limiter that runs sliding_log.lua via Store.
func NewSlidingLog(s store.Store) *SlidingLog {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return &SlidingLog{
		store:  s,
		prefix: hex.EncodeToString(b[:]),
	}
}

// Check evaluates one request for key against limit per window.
func (l *SlidingLog) Check(ctx context.Context, key string, limit int64, window time.Duration) (limiter.Result, error) {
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
	redisKey := fmt.Sprintf("ratelimit:{%s}:sliding_log", key)
	member := fmt.Sprintf("%s:%d", l.prefix, l.seq.Add(1))

	var nowOverride int64
	if l.nowMs != nil {
		nowOverride = l.nowMs()
	}

	raw, err := l.store.EvalScript(
		ctx,
		"sliding_log",
		scripts.SlidingLog,
		[]string{redisKey},
		limit,
		windowMs,
		member,
		nowOverride,
	)
	if err != nil {
		return limiter.Result{}, fmt.Errorf("sliding log check: %w", err)
	}

	return parseLuaResult("sliding log", raw)
}