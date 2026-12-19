package store

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Compile-time check that RedisStore implements Store.
var _ Store = (*RedisStore)(nil)

// RedisStore implements Store backed by a single Redis client.
type RedisStore struct {
	client  *redis.Client
	mu      sync.RWMutex
	scripts map[string]*redis.Script
}

// NewRedisStore wraps an existing go-redis client as a Store.
func NewRedisStore(client *redis.Client) *RedisStore {
	return &RedisStore{
		client:  client,
		scripts: make(map[string]*redis.Script),
	}
}

// scriptFor returns a cached *redis.Script for name, creating it on first use.
func (r *RedisStore) scriptFor(name, src string) *redis.Script {
	r.mu.RLock()
	s, ok := r.scripts[name]
	r.mu.RUnlock()
	if ok {
		return s
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok = r.scripts[name]; ok {
		return s
	}
	s = redis.NewScript(src)
	r.scripts[name] = s
	return s
}

// EvalScript executes a named Lua script atomically using EVALSHA,
// automatically reloading the script if Redis returns NOSCRIPT.
func (r *RedisStore) EvalScript(ctx context.Context, name, src string, keys []string, args ...any) (any, error) {
	s := r.scriptFor(name, src)
	res, err := s.Run(ctx, r.client, keys, args...).Result()
	if err != nil {
		return nil, fmt.Errorf("eval script %s: %w", name, err)
	}
	return res, nil
}

// IncrWithTTL atomically increments key and sets ttl only when the key is new.
func (r *RedisStore) IncrWithTTL(ctx context.Context, key string, ttl time.Duration) (int64, error) {
	pipe := r.client.TxPipeline()
	incr := pipe.Incr(ctx, key)
	pipe.ExpireNX(ctx, key, ttl)
	if _, err := pipe.Exec(ctx); err != nil {
		return 0, fmt.Errorf("redis incr with ttl: %w", err)
	}
	return incr.Val(), nil
}

// Time returns the authoritative clock time from Redis TIME.
func (r *RedisStore) Time(ctx context.Context) (time.Time, error) {
	t, err := r.client.Time(ctx).Result()
	if err != nil {
		return time.Time{}, fmt.Errorf("redis time: %w", err)
	}
	return t, nil
}

// Ping checks whether Redis is reachable.
func (r *RedisStore) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

// Close releases the underlying Redis client connections.
func (r *RedisStore) Close() error {
	return r.client.Close()
}