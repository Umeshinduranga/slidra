package algo

import (
	"fmt"

	"github.com/umeshinduranga/slidra/internal/limiter"
)

func parseLuaResult(name string, raw any) (limiter.Result, error) {
	vals, ok := raw.([]any)
	if !ok || len(vals) != 5 {
		return limiter.Result{}, fmt.Errorf("%s: unexpected script response %T", name, raw)
	}

	var nums [5]int64
	for i, v := range vals {
		n, ok := v.(int64)
		if !ok {
			return limiter.Result{}, fmt.Errorf("%s: unexpected value type %T at index %d", name, v, i)
		}
		nums[i] = n
	}

	return limiter.Result{
		Allowed:      nums[0] == 1,
		Limit:        nums[1],
		Remaining:    nums[2],
		ResetAfterMs: nums[3],
		RetryAfterMs: nums[4],
	}, nil
}