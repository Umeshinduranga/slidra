package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/umeshinduranga/slidra/internal/algo"
	"github.com/umeshinduranga/slidra/internal/config"
	"github.com/umeshinduranga/slidra/internal/limiter"
	"github.com/umeshinduranga/slidra/internal/store"
)

const (
	// FailClosedRetryAfterMs tells clients to back off briefly when a closed rule degrades.
	FailClosedRetryAfterMs int64 = 1000
)

// ErrInvalidInput is returned when a check request fails input validation.
var ErrInvalidInput = errors.New("invalid check input")

// Request describes a single rate-limit evaluation.
// Limit and Window optionally override the resolved rule's values when > 0.
type Request struct {
	Key    string
	Rule   string
	Limit  int64
	Window time.Duration
}

// Decision holds the rate-limit result plus metadata for logging, headers, and metrics.
type Decision struct {
	Result   limiter.Result
	Rule     config.Rule
	Degraded bool   // true when Redis failed/timed out and fail_mode kicked in
	FailMode string // config.FailOpen or config.FailClosed when Degraded is true
	Err      error  // underlying store error when Degraded is true
}

// Engine resolves rules, selects the configured algorithm, enforces the Redis
// timeout, and applies per-rule fail-open/fail-closed behavior.
type Engine struct {
	cfg          *config.Config
	limiters     map[string]limiter.Limiter
	redisTimeout time.Duration
}

// New creates an Engine from a validated Config and pre-built algorithm map.
// Passing limiters directly keeps unit tests fast and deterministic without Redis.
func New(cfg *config.Config, limiters map[string]limiter.Limiter) (*Engine, error) {
	if cfg == nil {
		return nil, fmt.Errorf("config must not be nil")
	}

	copied := make(map[string]limiter.Limiter, len(limiters))
	for name, l := range limiters {
		if l == nil {
			return nil, fmt.Errorf("limiter for algorithm %q must not be nil", name)
		}
		copied[name] = l
	}

	for name, r := range cfg.Rules {
		if _, ok := copied[r.Algorithm]; !ok {
			return nil, fmt.Errorf("rule %q requires unregistered algorithm %q", name, r.Algorithm)
		}
	}
	for key, r := range cfg.Overrides {
		if _, ok := copied[r.Algorithm]; !ok {
			return nil, fmt.Errorf("override %q requires unregistered algorithm %q", key, r.Algorithm)
		}
	}

	timeout := cfg.RedisTimeout
	if timeout <= 0 {
		timeout = config.DefaultRedisTimeout
	}

	return &Engine{
		cfg:          cfg,
		limiters:     copied,
		redisTimeout: timeout,
	}, nil
}

// NewWithStore builds an Engine wired with all four Redis-backed algorithms.
func NewWithStore(cfg *config.Config, s store.Store) (*Engine, error) {
	if s == nil {
		return nil, fmt.Errorf("store must not be nil")
	}

	limiters := map[string]limiter.Limiter{
		config.AlgoFixed:          algo.NewFixedWindow(s),
		config.AlgoSlidingLog:     algo.NewSlidingLog(s),
		config.AlgoSlidingCounter: algo.NewSlidingCounter(s),
		config.AlgoTokenBucket:    algo.NewTokenBucket(s),
	}

	return New(cfg, limiters)
}

// Check resolves the rule for req, runs its configured algorithm with a short
// timeout, and falls back to the rule's fail_mode if the store fails or times out.
func (e *Engine) Check(ctx context.Context, req Request) (Decision, error) {
	key := strings.TrimSpace(req.Key)
	if key == "" {
		return Decision{}, fmt.Errorf("%w: key must not be empty", ErrInvalidInput)
	}

	rule, err := e.cfg.Resolve(key, req.Rule)
	if err != nil {
		return Decision{}, err
	}

	limit := rule.Limit
	if req.Limit < 0 {
		return Decision{}, fmt.Errorf("%w: limit must be positive", ErrInvalidInput)
	}
	if req.Limit > 0 {
		limit = req.Limit
	}

	window := rule.Window
	if req.Window < 0 {
		return Decision{}, fmt.Errorf("%w: window must be positive", ErrInvalidInput)
	}
	if req.Window > 0 {
		if req.Window.Milliseconds() <= 0 {
			return Decision{}, fmt.Errorf("%w: window must be at least 1ms", ErrInvalidInput)
		}
		if req.Window > config.MaxWindow {
			return Decision{}, fmt.Errorf("%w: window must not exceed %s", ErrInvalidInput, config.MaxWindow)
		}
		window = req.Window
	}

	lim, ok := e.limiters[rule.Algorithm]
	if !ok {
		return Decision{}, fmt.Errorf("unregistered algorithm %q for rule %q", rule.Algorithm, rule.Name)
	}

	// Scope the Redis key by rule name so two rules using the same algorithm
	// (for example auth-login and checkout, both sliding_log) never share a counter.
	scopedKey := fmt.Sprintf("%s:%s", key, rule.Name)

	// Route shards using the base user key (not scopedKey) so all rules for one
	// user land on the same Redis shard.
	checkCtx, cancel := context.WithTimeout(store.WithShardKey(ctx, key), e.redisTimeout)
	defer cancel()

	res, err := lim.Check(checkCtx, scopedKey, limit, window)
	if err == nil {
		return Decision{
			Result: res,
			Rule:   rule,
		}, nil
	}

	// If the caller itself canceled the request (e.g. client disconnected),
	// propagate that instead of recording a Redis outage fallback.
	if errors.Is(ctx.Err(), context.Canceled) {
		return Decision{}, ctx.Err()
	}

	if rule.FailMode == config.FailClosed {
		return Decision{
			Result: limiter.Result{
				Allowed:      false,
				Limit:        limit,
				Remaining:    0,
				ResetAfterMs: 0,
				RetryAfterMs: FailClosedRetryAfterMs,
			},
			Rule:     rule,
			Degraded: true,
			FailMode: config.FailClosed,
			Err:      err,
		}, nil
	}

	return Decision{
		Result: limiter.Result{
			Allowed:      true,
			Limit:        limit,
			Remaining:    limit,
			ResetAfterMs: 0,
			RetryAfterMs: 0,
		},
		Rule:     rule,
		Degraded: true,
		FailMode: config.FailOpen,
		Err:      err,
	}, nil
}