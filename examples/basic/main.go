// Command basic shows the bare RateLimiter API without any HTTP involved:
// allow requests up to the limit, see a rejection with RetryAfter, then
// watch the quota recover once the oldest hit ages out of the window.
package main

import (
	"fmt"
	"time"

	"github.com/kosmera/ratelimit"
)

func main() {
	// 3 requests per 2 seconds, per key. A short window keeps this example
	// fast to run; in a real service you'd use something like
	// ratelimit.NewRateLimiter(100, time.Minute).
	limiter := ratelimit.NewRateLimiter(3, 2*time.Second)

	const key = "client-42"

	// First 3 requests are allowed.
	for i := 1; i <= 3; i++ {
		d := limiter.Allow(key)
		fmt.Printf("request %d: allowed=%v remaining=%d\n", i, d.Allowed, d.Remaining)
	}

	// The 4th request within the same window is rejected.
	d := limiter.Allow(key)
	fmt.Printf("request 4: allowed=%v remaining=%d retry_after=%v\n",
		d.Allowed, d.Remaining, d.RetryAfter)

	// Wait for the window to pass and the oldest hit to expire.
	fmt.Println("waiting for the window to clear...")
	time.Sleep(d.RetryAfter + 50*time.Millisecond)

	d = limiter.Allow(key)
	fmt.Printf("request 5 (after wait): allowed=%v remaining=%d\n", d.Allowed, d.Remaining)

	// Different keys get independent quotas.
	other := limiter.Allow("client-99")
	fmt.Printf("different key, same instant: allowed=%v remaining=%d\n", other.Allowed, other.Remaining)
}
