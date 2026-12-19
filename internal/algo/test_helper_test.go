package algo

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/umeshinduranga/slidra/internal/store"
)

var (
	testRedisOnce sync.Once
	testRedisErr  error
	testRDB       *redis.Client
	testStore     *store.RedisStore
)

func TestMain(m *testing.M) {
	code := m.Run()
	if testStore != nil {
		_ = testStore.Close()
	}
	os.Exit(code)
}

func sharedTestStore(t *testing.T) (*redis.Client, *store.RedisStore) {
	t.Helper()

	testRedisOnce.Do(func() {
		addr := os.Getenv("REDIS_ADDR")
		if addr == "" {
			addr = "localhost:6379"
		}

		rdb := redis.NewClient(&redis.Options{
			Addr: addr,
		})
		if err := rdb.Ping(context.Background()).Err(); err != nil {
			_ = rdb.Close()
			testRedisErr = fmt.Errorf("connect to Redis at %s (is slidra-redis running?): %w", addr, err)
			return
		}

		testRDB = rdb
		testStore = store.NewRedisStore(rdb)
	})

	if testRedisErr != nil {
		t.Fatal(testRedisErr)
	}
	return testRDB, testStore
}