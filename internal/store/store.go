package store

import (
	"context"
	"time"
)

// Store defines the storage operations required by rate-limiting algorithms.
// Algorithms talk to Store instead of Redis directly, so Redis can later be
// swapped for a sharded router or an in-memory store in tests.
type Store interface {
	// EvalScript runs a named Lua script atomically against the store.
	// Redis implementations cache the script and invoke it using EVALSHA.
	EvalScript(ctx context.Context, name, src string, keys []string, args ...any) (any, error)

	// IncrWithTTL atomically increments key and sets ttl only when the key is new.
	IncrWithTTL(ctx context.Context, key string, ttl time.Duration) (int64, error)

	// Time returns the authoritative clock time from the store (Redis TIME).
	Time(ctx context.Context) (time.Time, error)

	// Ping checks whether the store is reachable.
	Ping(ctx context.Context) error

	// Close releases any underlying connections.
	Close() error
}