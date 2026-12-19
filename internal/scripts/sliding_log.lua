-- Sliding window log (exact) using a Redis sorted set.
-- KEYS[1]: rate-limit key, e.g. ratelimit:{user42}:sliding_log
-- ARGV[1]: limit (max requests allowed in the window)
-- ARGV[2]: window_ms (window length in milliseconds)
-- ARGV[3]: member (unique ID for this request)
-- ARGV[4]: optional now_ms override for tests (0 = use Redis TIME)
--
-- Returns: { allowed (1/0), limit, remaining, reset_after_ms, retry_after_ms }

local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local member = ARGV[3]
local now_ms = tonumber(ARGV[4])

-- 1. Use Redis's single clock unless a test explicitly injects a timestamp.
if not now_ms or now_ms <= 0 then
    local t = redis.call('TIME')
    now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
end

-- 2. Drop all entries outside the (now_ms - window_ms, now_ms] window.
local cutoff = now_ms - window_ms
redis.call('ZREMRANGEBYSCORE', key, '-inf', cutoff)

-- 3. Count the requests that remain inside the window.
local count = redis.call('ZCARD', key)

-- 4. Allow if still below the limit, record this request, and set TTL.
if count < limit then
    redis.call('ZADD', key, now_ms, member)
    redis.call('PEXPIRE', key, window_ms)

    local remaining = limit - count - 1
    local reset_after_ms = window_ms

    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    if oldest and #oldest >= 2 then
        local oldest_ms = tonumber(oldest[2])
        reset_after_ms = (oldest_ms + window_ms) - now_ms
        if reset_after_ms < 0 then
            reset_after_ms = 0
        end
    end

    return { 1, limit, remaining, reset_after_ms, 0 }
end

-- 5. Deny without recording the request; compute when the oldest entry expires.
local retry_after_ms = 0
local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
if oldest and #oldest >= 2 then
    local oldest_ms = tonumber(oldest[2])
    retry_after_ms = (oldest_ms + window_ms) - now_ms
    if retry_after_ms < 0 then
        retry_after_ms = 0
    end
end

return { 0, limit, 0, retry_after_ms, retry_after_ms }