package store

import (
	"fmt"
	"testing"
)

func TestHashRingDeterministicAcrossCopies(t *testing.T) {
	copyA, err := NewHashRing([]string{"redis-1:6379", "redis-2:6379", "redis-3:6379"}, DefaultReplicas)
	if err != nil {
		t.Fatalf("NewHashRing copyA failed: %v", err)
	}
	// Different input order simulating another limiter instance config.
	copyB, err := NewHashRing([]string{"redis-3:6379", "redis-1:6379", "redis-2:6379"}, DefaultReplicas)
	if err != nil {
		t.Fatalf("NewHashRing copyB failed: %v", err)
	}

	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("user:%d", i)
		gotA := copyA.Get(key)
		gotB := copyB.Get(key)
		if gotA != gotB {
			t.Fatalf("shard mismatch for %s: copyA=%s copyB=%s", key, gotA, gotB)
		}
	}
}

func TestHashRingDistribution(t *testing.T) {
	ring, err := NewHashRing([]string{"redis-1:6379", "redis-2:6379", "redis-3:6379"}, DefaultReplicas)
	if err != nil {
		t.Fatalf("NewHashRing failed: %v", err)
	}

	const total = 10_000
	counts := make(map[string]int, 3)
	for i := 0; i < total; i++ {
		counts[ring.Get(fmt.Sprintf("user:%d", i))]++
	}

	t.Logf("distribution across 3 shards (%d keys): %v", total, counts)
	for _, shard := range []string{"redis-1:6379", "redis-2:6379", "redis-3:6379"} {
		c := counts[shard]
		if c < 2000 || c > 4700 {
			t.Fatalf("shard %s distribution skewed: got %d of %d", shard, c, total)
		}
	}
}

func TestHashRingMinimalRemappingWhenAddingShard(t *testing.T) {
	ring3, err := NewHashRing([]string{"redis-1:6379", "redis-2:6379", "redis-3:6379"}, DefaultReplicas)
	if err != nil {
		t.Fatalf("NewHashRing(3) failed: %v", err)
	}
	ring4, err := NewHashRing([]string{"redis-1:6379", "redis-2:6379", "redis-3:6379", "redis-4:6379"}, DefaultReplicas)
	if err != nil {
		t.Fatalf("NewHashRing(4) failed: %v", err)
	}

	const total = 10_000
	moved := 0
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("user:%d", i)
		if ring3.Get(key) != ring4.Get(key) {
			moved++
		}
	}

	t.Logf("keys moved adding 4th shard: %d/%d (%.1f%%)", moved, total, float64(moved)*100/float64(total))
	// Adding a 4th shard moves ~25% with consistent hashing (vs ~75% with modulo).
	if moved == 0 || moved > 4000 {
		t.Fatalf("expected ~25%% remapped keys, got %d/%d", moved, total)
	}
}

func TestHashRingValidation(t *testing.T) {
	if _, err := NewHashRing(nil, DefaultReplicas); err == nil {
		t.Fatal("expected error for empty node list, got nil")
	}
	if _, err := NewHashRing([]string{"redis-1:6379", "   "}, DefaultReplicas); err == nil {
		t.Fatal("expected error for blank shard address, got nil")
	}
	ring, err := NewHashRing([]string{"redis-1:6379", "redis-1:6379"}, 10)
	if err != nil {
		t.Fatalf("expected duplicate addresses to deduplicate cleanly, got %v", err)
	}
	if got := ring.Get("user:1"); got != "redis-1:6379" {
		t.Fatalf("expected redis-1:6379, got %s", got)
	}
}