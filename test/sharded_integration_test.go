package test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/umeshinduranga/slidra/internal/store"
)

type checkPayload struct {
	Key      string `json:"key"`
	Rule     string `json:"rule,omitempty"`
	Limit    int64  `json:"limit,omitempty"`
	WindowMs int64  `json:"window_ms,omitempty"`
}

type checkReply struct {
	Allowed      bool  `json:"allowed"`
	Limit        int64 `json:"limit"`
	Remaining    int64 `json:"remaining"`
	ResetAfterMs int64 `json:"reset_after_ms"`
	RetryAfterMs int64 `json:"retry_after_ms"`
}

func requireLBURL(t *testing.T) string {
	t.Helper()
	url := strings.TrimRight(strings.TrimSpace(os.Getenv("SLIDRA_LB_URL")), "/")
	if url == "" {
		t.Skip("set SLIDRA_LB_URL (e.g. http://localhost:8080) to run sharded cluster integration tests")
	}
	return url
}

func newBenchClient() *http.Client {
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			// 64 in-flight requests (~21 per limiter copy) still hammers one hot key
			// concurrently across all 3 limiters without building a 256-deep single-shard
			// queue past the 20ms Redis timeout on a single Docker Desktop host.
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 64,
			MaxConnsPerHost:     64,
			IdleConnTimeout:     60 * time.Second,
		},
	}
}

func postCheck(ctx context.Context, client *http.Client, baseURL string, req checkPayload) (int, checkReply, http.Header, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return 0, checkReply{}, nil, err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/check", bytes.NewReader(raw))
	if err != nil {
		return 0, checkReply{}, nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(httpReq)
	if err != nil {
		return 0, checkReply{}, nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, checkReply{}, resp.Header, err
	}

	var reply checkReply
	if err := json.Unmarshal(body, &reply); err != nil {
		return resp.StatusCode, checkReply{}, resp.Header, fmt.Errorf("decode %q: %w", string(body), err)
	}
	return resp.StatusCode, reply, resp.Header, nil
}

func openShardClients(t *testing.T) ([]string, []*redis.Client) {
	t.Helper()
	ringRaw := strings.TrimSpace(os.Getenv("SLIDRA_REDIS_RING_ADDRS"))
	hostRaw := strings.TrimSpace(os.Getenv("SLIDRA_REDIS_HOST_ADDRS"))
	if ringRaw == "" || hostRaw == "" {
		t.Skip("set SLIDRA_REDIS_RING_ADDRS and SLIDRA_REDIS_HOST_ADDRS to inspect Redis shards directly")
	}

	ringAddrs := splitNonEmpty(ringRaw)
	hostAddrs := splitNonEmpty(hostRaw)
	if len(ringAddrs) != len(hostAddrs) || len(ringAddrs) == 0 {
		t.Fatalf("ring addrs (%d) and host addrs (%d) must be non-empty and equal length", len(ringAddrs), len(hostAddrs))
	}

	clients := make([]*redis.Client, 0, len(hostAddrs))
	for _, addr := range hostAddrs {
		c := redis.NewClient(&redis.Options{Addr: addr})
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := c.Ping(ctx).Err(); err != nil {
			cancel()
			_ = c.Close()
			t.Fatalf("ping shard %s failed: %v", addr, err)
		}
		cancel()
		clients = append(clients, c)
	}

	t.Cleanup(func() {
		for _, c := range clients {
			_ = c.Close()
		}
	})
	return ringAddrs, clients
}

func splitNonEmpty(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func scanKeys(ctx context.Context, c *redis.Client, pattern string) ([]string, error) {
	var (
		cursor uint64
		found  []string
	)
	for {
		keys, next, err := c.Scan(ctx, cursor, pattern, 500).Result()
		if err != nil {
			return nil, err
		}
		found = append(found, keys...)
		cursor = next
		if cursor == 0 {
			return found, nil
		}
	}
}

func TestLoadBalancerSpreadsAcrossAllCopies(t *testing.T) {
	baseURL := requireLBURL(t)
	client := newBenchClient()

	upstreams := make(map[string]int)
	for i := 0; i < 30; i++ {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/healthz", nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET /healthz %d failed: %v", i+1, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /healthz %d returned %d", i+1, resp.StatusCode)
		}
		up := resp.Header.Get("X-Slidra-Upstream")
		if up != "" {
			upstreams[up]++
		}
	}

	t.Logf("healthz upstream distribution: %v", upstreams)
	if len(upstreams) < 3 {
		t.Fatalf("expected requests across 3 limiter copies, saw %d: %v", len(upstreams), upstreams)
	}
}

func TestShardedClusterParallelRace(t *testing.T) {
	baseURL := requireLBURL(t)
	client := newBenchClient()

	rules := []struct {
		name string
		rule string
	}{
		{name: "sliding_log", rule: "auth-login"},
		{name: "token_bucket", rule: "ai-gateway"},
		{name: "sliding_counter", rule: "api-default"},
	}

	const (
		total    = 1000
		limit    = int64(100)
		windowMs = int64(600_000) // 10m keeps token_bucket refill and sliding_counter boundaries flat during the burst
	)

	for _, tc := range rules {
		t.Run(tc.name, func(t *testing.T) {
			key := fmt.Sprintf("cluster-race-%s-%d", tc.name, time.Now().UnixNano())

			var (
				allowed  atomic.Int64
				denied   atomic.Int64
				degraded atomic.Int64
				errs     atomic.Int64
				mu       sync.Mutex
				ups      = make(map[string]int)
				firstErr string
				wg       sync.WaitGroup
			)

			start := make(chan struct{})
			for i := 0; i < total; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					code, reply, headers, err := postCheck(context.Background(), client, baseURL, checkPayload{
						Key:      key,
						Rule:     tc.rule,
						Limit:    limit,
						WindowMs: windowMs,
					})
					if err != nil {
						errs.Add(1)
						mu.Lock()
						if firstErr == "" {
							firstErr = err.Error()
						}
						mu.Unlock()
						return
					}
					if headers.Get("X-Ratelimit-Degraded") != "" {
						degraded.Add(1)
					}
					if up := headers.Get("X-Slidra-Upstream"); up != "" {
						mu.Lock()
						ups[up]++
						mu.Unlock()
					}
					switch {
					case code == http.StatusOK && reply.Allowed:
						allowed.Add(1)
					case code == http.StatusTooManyRequests && !reply.Allowed:
						denied.Add(1)
					default:
						errs.Add(1)
						mu.Lock()
						if firstErr == "" {
							firstErr = fmt.Sprintf("unexpected status=%d allowed=%v", code, reply.Allowed)
						}
						mu.Unlock()
					}
				}()
			}

			close(start)
			wg.Wait()

			t.Logf("rule=%s parallel=%d limit=%d allowed=%d denied=%d degraded=%d errors=%d upstreams=%v",
				tc.rule, total, limit, allowed.Load(), denied.Load(), degraded.Load(), errs.Load(), ups)

			if errs.Load() != 0 {
				t.Fatalf("unexpected request errors (%d): first=%s", errs.Load(), firstErr)
			}
			if degraded.Load() != 0 {
				t.Fatalf("expected 0 degraded responses, got %d", degraded.Load())
			}
			if allowed.Load() != limit || denied.Load() != total-limit {
				t.Fatalf("expected allowed=%d denied=%d, got allowed=%d denied=%d",
					limit, total-limit, allowed.Load(), denied.Load())
			}
			if len(ups) < 3 {
				t.Fatalf("expected race traffic across all 3 limiter copies, got %v", ups)
			}
		})
	}
}

func TestShardedClusterRoutingAndTTLs(t *testing.T) {
	baseURL := requireLBURL(t)
	ringAddrs, shards := openShardClients(t)
	client := newBenchClient()

	ring, err := store.NewHashRing(ringAddrs, store.DefaultReplicas)
	if err != nil {
		t.Fatalf("NewHashRing: %v", err)
	}

	userKey := fmt.Sprintf("shard-pin-%d", time.Now().UnixNano())
	pattern := fmt.Sprintf("ratelimit:{%s:*", userKey)
	wantRingAddr := ring.Get(userKey)
	wantIdx := -1
	for i, a := range ringAddrs {
		if a == wantRingAddr {
			wantIdx = i
			break
		}
	}

	// Hit three different rules for the same user through the load balancer.
	for _, rule := range []string{"api-default", "auth-login", "checkout"} {
		code, reply, headers, err := postCheck(context.Background(), client, baseURL, checkPayload{
			Key:  userKey,
			Rule: rule,
		})
		if err != nil || code != http.StatusOK || !reply.Allowed || headers.Get("X-Ratelimit-Degraded") != "" {
			t.Fatalf("rule %s failed: code=%d reply=%+v degraded=%q err=%v",
				rule, code, reply, headers.Get("X-Ratelimit-Degraded"), err)
		}
	}

	ctx := context.Background()
	for i, c := range shards {
		keys, err := scanKeys(ctx, c, pattern)
		if err != nil {
			t.Fatalf("scan shard %s: %v", ringAddrs[i], err)
		}
		if i == wantIdx {
			t.Cleanup(func() {
				if len(keys) > 0 {
					_ = shards[i].Del(context.Background(), keys...).Err()
				}
			})
			if len(keys) != 3 {
				t.Fatalf("expected all 3 rule keys on %s, got %d (%v)", ringAddrs[i], len(keys), keys)
			}
			for _, k := range keys {
				ttl, err := c.PTTL(ctx, k).Result()
				if err != nil || ttl <= 0 {
					t.Fatalf("expected positive TTL on %s, got ttl=%v err=%v", k, ttl, err)
				}
			}
		} else if len(keys) != 0 {
			t.Fatalf("expected 0 keys on %s, found %v (user %s belongs on %s)", ringAddrs[i], keys, userKey, wantRingAddr)
		}
	}

	// Also verify many distinct users stay isolated and spread across all 3 shards.
	prefix := fmt.Sprintf("iso-%d", time.Now().UnixNano())
	seenShards := make(map[string]int)
	for i := 0; i < 60; i++ {
		uk := fmt.Sprintf("%s-%d", prefix, i)
		seenShards[ring.Get(uk)]++

		code1, r1, _, err := postCheck(ctx, client, baseURL, checkPayload{Key: uk, Rule: "api-default"})
		if err != nil || code1 != http.StatusOK || r1.Remaining != 99 {
			t.Fatalf("first check for %s failed: code=%d rem=%d err=%v", uk, code1, r1.Remaining, err)
		}
		code2, r2, _, err := postCheck(ctx, client, baseURL, checkPayload{Key: uk, Rule: "api-default"})
		if err != nil || code2 != http.StatusOK || r2.Remaining != 98 {
			t.Fatalf("second check for %s failed: code=%d rem=%d err=%v", uk, code2, r2.Remaining, err)
		}
	}

	t.Cleanup(func() {
		pat := fmt.Sprintf("ratelimit:{%s-*", prefix)
		for _, c := range shards {
			if keys, err := scanKeys(context.Background(), c, pat); err == nil && len(keys) > 0 {
				_ = c.Del(context.Background(), keys...).Err()
			}
		}
	})

	t.Logf("60 users mapped across shards: %v", seenShards)
	if len(seenShards) < 3 {
		t.Fatalf("expected 60 users to hit all 3 shards, got %v", seenShards)
	}
}