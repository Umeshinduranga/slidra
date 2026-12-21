-- Sliding window counter (approximate, O(1) memory) using one Redis hash.
-- KEYS[1]: rate-limit key, e.g. ratelimit:{user42}:sliding_counter
-- ARGV[1]: limit (max requests allowed in the window)
-- ARGV[2]: window_ms (window length in milliseconds)
-- ARGV[3]: optional now_ms override for tests (0 = use Redis TIME)
--
-- Returns: { allowed (1/0), limit, remaining, reset_after_ms, retry_after_ms }

local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])

-- 1. Use Redis's single clock unless a test explicitly injects a timestamp.
if not now_ms or now_ms <= 0 then
    local t = redis.call('TIME')
    now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
end

-- 2. Find the current window bucket and how far we are into it.
local current_win = math.floor(now_ms / window_ms)
local elapsed = now_ms - (current_win * window_ms)
local reset_after_ms = window_ms - elapsed
local overlap = reset_after_ms / window_ms

-- 3. Read the stored bucket state and roll it forward if the window advanced.
local data = redis.call('HMGET', key, 'win', 'curr', 'prev')
local stored_win = tonumber(data[1])
local curr = tonumber(data[2]) or 0
local prev = tonumber(data[3]) or 0

if not stored_win or current_win > stored_win + 1 then
    prev = 0
    curr = 0
elseif current_win == stored_win + 1 then
    prev = curr
    curr = 0
end

-- 4. Estimate trailing-window usage using the weighted previous counter.
local estimated = curr + (prev * overlap)

-- 5. Allow if adding this request keeps the weighted estimate within limit.
if estimated + 1 <= limit then
    curr = curr + 1
    redis.call('HSET', key, 'win', current_win, 'curr', curr, 'prev', prev)
    -- Keep the key for 2 windows so curr can serve as prev in the next window.
    redis.call('PEXPIRE', key, window_ms * 2)

    local remaining = math.floor(limit - (estimated + 1))
    if remaining < 0 then
        remaining = 0
    end

    return { 1, limit, remaining, reset_after_ms, 0 }
end

-- 6. Deny and compute when overlap shrinks enough for the next request to fit.
local retry_after_ms = reset_after_ms
if prev > 0 and curr + 1 <= limit then
    local needed_prev_ms = ((limit - curr - 1) * window_ms) / prev
    local wait_ms = math.ceil((window_ms - needed_prev_ms) - elapsed)
    if wait_ms < 1 then
        wait_ms = 1
    elseif wait_ms > reset_after_ms then
        wait_ms = reset_after_ms
    end
    retry_after_ms = wait_ms
elseif curr >= limit then
    -- At the next boundary, curr becomes prev and still fills the limit,
    -- so wait until enough of it slides out of the trailing window.
    retry_after_ms = reset_after_ms + math.ceil((window_ms * (curr - limit + 1)) / curr)
end

return { 0, limit, 0, reset_after_ms, retry_after_ms }