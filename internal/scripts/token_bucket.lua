-- Token bucket (exact for refill/burst rules, O(1) memory) using one Redis hash.
-- KEYS[1]: rate-limit key, e.g. ratelimit:{user42}:token_bucket
-- ARGV[1]: capacity (max tokens in the bucket; refills fully over window_ms)
-- ARGV[2]: window_ms (milliseconds to refill from 0 to capacity)
-- ARGV[3]: optional now_ms override for tests (0 = use Redis TIME)
--
-- Returns: { allowed (1/0), limit, remaining, reset_after_ms, retry_after_ms }

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])

-- 1. Use Redis's single clock unless a test explicitly injects a timestamp.
if not now_ms or now_ms <= 0 then
    local t = redis.call('TIME')
    now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
end

-- 2. Read stored bucket state; new buckets start full at capacity.
local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local last_ms = tonumber(data[2])

if not tokens or not last_ms then
    tokens = capacity
    last_ms = now_ms
else
    local elapsed = now_ms - last_ms
    if elapsed < 0 then
        elapsed = 0
    end
    local added = (elapsed * capacity) / window_ms
    tokens = math.min(capacity, tokens + added)
end

-- 3. Allow if at least 1 full token is available, consume it, and persist state.
if tokens + 1e-9 >= 1 then
    tokens = tokens - 1
    if tokens < 0 then
        tokens = 0
    end

    redis.call('HSET', key, 'tokens', tokens, 'ts', math.max(now_ms, last_ms))
    redis.call('PEXPIRE', key, window_ms)

    local remaining = math.floor(tokens + 1e-9)
    local missing = capacity - tokens
    local reset_after_ms = math.ceil(((missing * window_ms) / capacity) - 1e-9)
    if reset_after_ms < 0 then
        reset_after_ms = 0
    end

    return { 1, capacity, remaining, reset_after_ms, 0 }
end

-- 4. Deny without writing state; compute time until 1 token and until full bucket.
local deficit = 1 - tokens
local retry_after_ms = math.ceil(((deficit * window_ms) / capacity) - 1e-9)
if retry_after_ms < 1 then
    retry_after_ms = 1
end

local missing = capacity - tokens
local reset_after_ms = math.ceil(((missing * window_ms) / capacity) - 1e-9)
if reset_after_ms < retry_after_ms then
    reset_after_ms = retry_after_ms
end

return { 0, capacity, 0, reset_after_ms, retry_after_ms }