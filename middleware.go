package ratelimit

import (
	"math"
	"net"
	"net/http"
	"strconv"
)

// ClientIPKey is a key function for Middleware that keys requests by the
// host part of r.RemoteAddr, the TCP peer address. Behind a reverse proxy
// this is the proxy's address, so all clients share one key; supply your own
// key function in that case.
func ClientIPKey(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}

	return host
}

// Middleware returns HTTP middleware that rate-limits requests using limiter,
// keyed by keyFn. Every response carries X-RateLimit-Limit,
// X-RateLimit-Remaining and X-RateLimit-Reset (Unix seconds, rounded up). Rejected
// requests get 429 Too Many Requests, a Retry-After header in whole seconds
// (at least 1), and the JSON body {"error":"rate limit exceeded"}, and the
// wrapped handler is not called.
//
// Each distinct key returned by keyFn is tracked for at least one window, so
// keyFn should only return values the client cannot vary freely: an
// authenticated identity, or an IP address you trust. Keying on a raw,
// client-supplied header lets a client both bypass the limit and grow the
// limiter's memory without bound.
func Middleware(limiter *RateLimiter, keyFn func(*http.Request) string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			d := limiter.Allow(keyFn(r))

			h := w.Header()
			h.Set("X-RateLimit-Limit", strconv.Itoa(d.Limit))
			h.Set("X-RateLimit-Remaining", strconv.Itoa(d.Remaining))
			// Round up so a client that waits until this second is not early.
			reset := d.ResetAt.Unix()
			if d.ResetAt.Nanosecond() > 0 {
				reset++
			}
			h.Set("X-RateLimit-Reset", strconv.FormatInt(reset, 10))

			if !d.Allowed {
				secs := max(1, int(math.Ceil(d.RetryAfter.Seconds())))
				h.Set("Retry-After", strconv.Itoa(secs))
				h.Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":"rate limit exceeded"}`))
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
