package scripts

import _ "embed"

// SlidingLog implements an exact sliding-window log backed by a Redis sorted set.
//
//go:embed sliding_log.lua
var SlidingLog string

// SlidingCounter implements a sliding-window counter backed by a Redis hash.
//
//go:embed sliding_counter.lua
var SlidingCounter string

// TokenBucket implements a token bucket backed by a Redis hash.
//
//go:embed token_bucket.lua
var TokenBucket string