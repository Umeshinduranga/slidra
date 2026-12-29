package store

import (
	"fmt"
	"hash/crc32"
	"sort"
	"strconv"
	"strings"
)

// DefaultReplicas is the number of virtual nodes placed on the ring per Redis shard.
// 150 virtual nodes keeps distribution reasonably balanced across 3-4 shards.
const DefaultReplicas = 150

type ringEntry struct {
	hash uint32
	node string
}

// HashRing maps keys to shard addresses using consistent hashing with virtual nodes.
// It is immutable after construction and safe for concurrent reads without locking.
type HashRing struct {
	replicas int
	entries  []ringEntry
}

// NewHashRing builds a deterministic consistent-hash ring for nodes.
// Input order does not affect routing: every limiter copy with the same shard list
// maps a given key to the exact same node.
func NewHashRing(nodes []string, replicas int) (*HashRing, error) {
	if replicas <= 0 {
		replicas = DefaultReplicas
	}

	seen := make(map[string]struct{}, len(nodes))
	unique := make([]string, 0, len(nodes))
	for _, raw := range nodes {
		n := strings.TrimSpace(raw)
		if n == "" {
			return nil, fmt.Errorf("shard address must not be empty")
		}
		if _, dup := seen[n]; dup {
			continue
		}
		seen[n] = struct{}{}
		unique = append(unique, n)
	}

	if len(unique) == 0 {
		return nil, fmt.Errorf("at least one shard address is required")
	}

	entries := make([]ringEntry, 0, len(unique)*replicas)
	for _, node := range unique {
		for i := 0; i < replicas; i++ {
			vnode := node + "#" + strconv.Itoa(i)
			entries = append(entries, ringEntry{
				hash: crc32.ChecksumIEEE([]byte(vnode)),
				node: node,
			})
		}
	}

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].hash == entries[j].hash {
			return entries[i].node < entries[j].node
		}
		return entries[i].hash < entries[j].hash
	})

	return &HashRing{
		replicas: replicas,
		entries:  entries,
	}, nil
}

// Get returns the shard address responsible for key.
func (r *HashRing) Get(key string) string {
	h := crc32.ChecksumIEEE([]byte(key))
	idx := sort.Search(len(r.entries), func(i int) bool {
		return r.entries[i].hash >= h
	})
	if idx == len(r.entries) {
		idx = 0
	}
	return r.entries[idx].node
}