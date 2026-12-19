package limiter

import (
	"context"
	"time"
)

// Result holds the decision returned for every rate-limit check.
type Result struct {
	Allowed      bool  `json:"allowed"`
	Limit        int64 `json:"limit"`
	Remaining    int64 `json:"remaining"`
	ResetAfterMs int64 `json:"reset_after_ms"`
	RetryAfterMs int64 `json:"retry_after_ms"`
}

// Limiter is the shared contract implemented by every rate-limiting algorithm.
type Limiter interface {
	Check(ctx context.Context, key string, limit int64, window time.Duration) (Result, error)
}