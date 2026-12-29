package store

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Compile-time check that ShardedStore implements Store.
var _ Store = (*ShardedStore)(nil)

type shardKeyCtxKey struct{}

// WithShardKey attaches the base routing key (for example "user:42") to ctx so
// all rules for one user always route to the same Redis shard.
func WithShardKey(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, shardKeyCtxKey{}, strings.TrimSpace(key))
}

func shardKeyFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(shardKeyCtxKey{}).(string); ok {
		return v
	}
	return ""
}

// extractHashTag returns the inner Redis Cluster hash tag "{...}" when present
// and non-empty, or the full key otherwise.
func extractHashTag(redisKey string) string {
	start := strings.IndexByte(redisKey, '{')
	if start < 0 {
		return redisKey
	}
	end := strings.IndexByte(redisKey[start+1:], '}')
	if end <= 0 {
		return redisKey
	}
	return redisKey[start+1 : start+1+end]
}

// RedisPoolConfig controls per-shard go-redis connection pool settings.
// Zero values keep go-redis defaults.
type RedisPoolConfig struct {
	PoolSize     int
	MinIdleConns int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

// ShardedStore routes Store operations across multiple Redis shards using a
// deterministic consistent-hash ring.
type ShardedStore struct {
	ring         *HashRing
	shards       map[string]Store
	orderedAddrs []string
	ordered      []Store
}

// NewShardedStore builds a ShardedStore over pre-built Store instances.
func NewShardedStore(shards map[string]Store, replicas int) (*ShardedStore, error) {
	copied := make(map[string]Store, len(shards))
	addrs := make([]string, 0, len(shards))

	for rawAddr, s := range shards {
		addr := strings.TrimSpace(rawAddr)
		if addr == "" {
			return nil, fmt.Errorf("shard address must not be empty")
		}
		if s == nil {
			return nil, fmt.Errorf("store for shard %q must not be nil", addr)
		}
		if _, dup := copied[addr]; dup {
			return nil, fmt.Errorf("duplicate shard address %q", addr)
		}
		copied[addr] = s
		addrs = append(addrs, addr)
	}

	ring, err := NewHashRing(addrs, replicas)
	if err != nil {
		return nil, err
	}

	sort.Strings(addrs)
	ordered := make([]Store, 0, len(addrs))
	for _, addr := range addrs {
		ordered = append(ordered, copied[addr])
	}

	return &ShardedStore{
		ring:         ring,
		shards:       copied,
		orderedAddrs: addrs,
		ordered:      ordered,
	}, nil
}

// NewShardedRedisStore connects one RedisStore per unique address in addrs.
func NewShardedRedisStore(addrs []string, replicas int, poolCfg RedisPoolConfig) (*ShardedStore, error) {
	ring, err := NewHashRing(addrs, replicas)
	if err != nil {
		return nil, err
	}

	shards := make(map[string]Store, len(addrs))
	for _, rawAddr := range addrs {
		addr := strings.TrimSpace(rawAddr)
		if _, exists := shards[addr]; exists {
			continue
		}

		opts := &redis.Options{Addr: addr}
		if poolCfg.PoolSize > 0 {
			opts.PoolSize = poolCfg.PoolSize
		}
		if poolCfg.MinIdleConns > 0 {
			opts.MinIdleConns = poolCfg.MinIdleConns
		}
		if poolCfg.DialTimeout > 0 {
			opts.DialTimeout = poolCfg.DialTimeout
		}
		if poolCfg.ReadTimeout > 0 {
			opts.ReadTimeout = poolCfg.ReadTimeout
		}
		if poolCfg.WriteTimeout > 0 {
			opts.WriteTimeout = poolCfg.WriteTimeout
		}
		shards[addr] = NewRedisStore(redis.NewClient(opts))
	}

	orderedAddrs := make([]string, 0, len(shards))
	for addr := range shards {
		orderedAddrs = append(orderedAddrs, addr)
	}
	sort.Strings(orderedAddrs)

	ordered := make([]Store, 0, len(orderedAddrs))
	for _, addr := range orderedAddrs {
		ordered = append(ordered, shards[addr])
	}

	return &ShardedStore{
		ring:         ring,
		shards:       shards,
		orderedAddrs: orderedAddrs,
		ordered:      ordered,
	}, nil
}

// ShardAddr returns the shard address chosen for redisKey given ctx.
func (s *ShardedStore) ShardAddr(ctx context.Context, redisKey string) string {
	addr, _ := s.pick(ctx, redisKey)
	return addr
}

func (s *ShardedStore) pick(ctx context.Context, redisKey string) (string, Store) {
	routingKey := shardKeyFromContext(ctx)
	if routingKey == "" {
		routingKey = extractHashTag(redisKey)
	}
	addr := s.ring.Get(routingKey)
	return addr, s.shards[addr]
}

// EvalScript routes a Lua script call to the target shard, rejecting cross-shard key sets.
func (s *ShardedStore) EvalScript(ctx context.Context, name, src string, keys []string, args ...any) (any, error) {
	if len(keys) == 0 {
		return nil, fmt.Errorf("sharded eval script %s: at least one key is required", name)
	}

	var (
		addr   string
		target Store
	)
	if ctxKey := shardKeyFromContext(ctx); ctxKey != "" {
		addr = s.ring.Get(ctxKey)
		target = s.shards[addr]
	} else {
		addr, target = s.pick(ctx, keys[0])
		for _, k := range keys[1:] {
			otherAddr := s.ring.Get(extractHashTag(k))
			if otherAddr != addr {
				return nil, fmt.Errorf("sharded eval script %s: cross-shard keys %q (%s) and %q (%s)", name, keys[0], addr, k, otherAddr)
			}
		}
	}

	return target.EvalScript(ctx, name, src, keys, args...)
}

// IncrWithTTL routes an atomic increment-with-TTL call to the target shard.
func (s *ShardedStore) IncrWithTTL(ctx context.Context, key string, ttl time.Duration) (int64, error) {
	_, target := s.pick(ctx, key)
	return target.IncrWithTTL(ctx, key, ttl)
}

// Time returns the authoritative clock time from Redis.
// When ctx carries a shard key (via WithShardKey), it reads from that user's
// shard so FixedWindow uses the same clock as its counter key. Otherwise it
// tries shards in order until one responds.
func (s *ShardedStore) Time(ctx context.Context) (time.Time, error) {
	if ctxKey := shardKeyFromContext(ctx); ctxKey != "" {
		addr := s.ring.Get(ctxKey)
		return s.shards[addr].Time(ctx)
	}

	var errs []error
	for i, target := range s.ordered {
		now, err := target.Time(ctx)
		if err == nil {
			return now, nil
		}
		if ctx.Err() != nil {
			return time.Time{}, ctx.Err()
		}
		errs = append(errs, fmt.Errorf("shard %s: %w", s.orderedAddrs[i], err))
	}
	return time.Time{}, errors.Join(errs...)
}

// Ping checks every shard and joins any errors so readiness reports partial outages.
func (s *ShardedStore) Ping(ctx context.Context) error {
	var errs []error
	for i, target := range s.ordered {
		if err := target.Ping(ctx); err != nil {
			errs = append(errs, fmt.Errorf("shard %s: %w", s.orderedAddrs[i], err))
		}
	}
	return errors.Join(errs...)
}

// Close closes every underlying shard client.
func (s *ShardedStore) Close() error {
	var errs []error
	for i, target := range s.ordered {
		if err := target.Close(); err != nil {
			errs = append(errs, fmt.Errorf("shard %s: %w", s.orderedAddrs[i], err))
		}
	}
	return errors.Join(errs...)
}