# ratelimit

A small, dependency-free, in-process rate limiter for Go, built around an
exact sliding-window log. One `RateLimiter` tracks request counts per key
(IP, API token, user ID — whatever you pass in) and exposes an `Allow`
call plus a ready-to-use `net/http` middleware.

```go
import "github.com/kosmera/ratelimit"

limiter := ratelimit.NewRateLimiter(100, time.Minute) // 100 req/min per key

d := limiter.Allow("client-ip-or-api-key")
if !d.Allowed {
    // d.RetryAfter tells the caller how long to wait
}
```

## Install

```sh
go get github.com/kosmera/ratelimit
```

Requires Go 1.22 or later. No dependencies outside the standard library.

## Why a sliding window log

A fixed window (e.g. "100 requests per calendar minute") lets a client send
100 requests at 11:00:59 and another 100 at 11:01:00 — 200 requests in two
seconds. A weighted sliding-window *counter* fixes the burst but only
approximates the true rate, because it assumes requests are spread evenly
across the previous window, which rarely holds.

This library takes a more direct approach instead: each key keeps a slice
of the timestamps of its own *allowed* requests, oldest first. On every
`Allow` call, a binary search (`sort.Search`, O(log n)) finds how many
leading hits have fallen outside `now - window`, and those are dropped
with one `copy` (linear in the number of hits that survive); the request
is then allowed only if what's left is below `limit`. There's
no approximation — a request that happened 59 seconds ago inside a 1-minute
window counts exactly as much as one that happened 1 second ago, and it
drops out of the count the instant it crosses the window boundary, one hit
at a time rather than in a whole-window step.

The cost of being exact is memory: a hot key can hold up to `limit`
timestamps (`time.Time` is 24 bytes) instead of two integers. For most
per-client limits (tens to low thousands of requests per window) that's
still a small, bounded amount of memory per key.

## Design notes

- **Sharded by key.** Keys are hashed with `hash/maphash` into one of 32
  shards, each guarded by its own `sync.Mutex`. Unrelated keys rarely
  contend with each other, and each shard struct is padded to a cache line
  (64 bytes, or 128 on arm64, ppc64, ppc64le and s390x) to avoid false sharing between
  shards that live next to each other in the backing array.
- **No background goroutines.** There's no sweeper or ticker. Every call to
  `Allow` opportunistically samples up to 16 keys in its own shard's map and
  evicts any that haven't been touched (allowed or rejected) since before
  the start of the current window. Go maps never shrink on delete, so once
  a shard falls below a quarter of its peak size its map is rebuilt at the
  live size. Without that, a shard drained after a burst of a million keys
  measured ~4 ms per `Allow`; with it, the cost returns to the normal few
  hundred nanoseconds.
- **Only allowed requests are recorded.** A rejected request doesn't grow
  the log, so a client that is already at its limit can't make the problem
  worse by hammering the limiter.
- **Thread-safe.** `RateLimiter` and the `Middleware` it powers are safe
  for concurrent use from multiple goroutines.

## API

```go
func NewRateLimiter(limit int, window time.Duration) *RateLimiter
func (l *RateLimiter) Allow(key string) Decision

type Decision struct {
    Allowed    bool
    Limit      int
    Remaining  int
    RetryAfter time.Duration // only meaningful when Allowed is false
    ResetAt    time.Time     // when the oldest counted hit falls out of the window
}

func ClientIPKey(r *http.Request) string // key function using r.RemoteAddr
func Middleware(limiter *RateLimiter, keyFn func(*http.Request) string) func(http.Handler) http.Handler
```

`NewRateLimiter` panics if `limit` is less than 1 or `window` is not
positive, the same way `time.NewTicker` rejects a non-positive interval.
Both are configuration errors that would otherwise make the limiter reject
everything or enforce nothing.

The middleware sets `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and
`X-RateLimit-Reset` (Unix seconds, rounded up) on every response, and
`Retry-After` (whole seconds, rounded up) plus a `429` JSON body
(`{"error":"rate limit exceeded"}`) when a request is rejected.

### Choosing a key

Every distinct key is tracked for at least one window, so memory grows with
the number of distinct keys seen per window. The key function must not let
a client mint keys at will:

- **Never key on a raw client-supplied value** such as an unvalidated
  `X-API-Key` header. A client sending a new value per request would both
  dodge the limit and grow the limiter's memory without bound. Validate the
  credential first and key on the identity it maps to.
- **`ClientIPKey` uses `r.RemoteAddr`**, the TCP peer address. Behind a
  reverse proxy or load balancer, that is the proxy's address for every
  client. Take the client IP from a header your proxy sets instead, and only
  from the entry it added: proxies usually *append* to `X-Forwarded-For`,
  so the left-most value is whatever the client sent.
- **IPv6 clients often control a whole /64**, so keying on the full address
  lets them rotate through fresh keys. Consider keying IPv6 clients by
  prefix.

[`examples/custom-key`](examples/custom-key) shows a validated API key with
an IP fallback. The limiter also does nothing about slow clients holding
connections open, so set `http.Server` timeouts as the examples do.

## Scaling beyond one process

This limiter is in-process and per-instance: two replicas of your service
each enforce the limit independently, so the effective limit a client sees
is `limit * number of replicas`. For a shared, cluster-wide limit, the same
rolling-window math (trim-by-cutoff, compare against `limit`) can be
reimplemented as a Redis Lua script keyed on the client, so the check-and-
increment stays atomic across replicas.

## Examples

See [`examples/`](examples) for runnable programs: basic usage, the HTTP
middleware, and a custom per-request key function.

## Benchmarks

```sh
go test -bench=. -benchmem -run=^$ ./...
```

Measured on an Apple M1 (`go test -bench=. -benchmem -run=^$ ./...`):

```
goos: darwin
goarch: arm64
pkg: github.com/kosmera/ratelimit
cpu: Apple M1
BenchmarkAllow_SingleKey-8               3189973   355.6 ns/op    132 B/op   0 allocs/op
BenchmarkAllow_MultiKey_WithEviction-8    692928  2027 ns/op     1841 B/op   2 allocs/op
BenchmarkAllow_Parallel_SingleKey-8      1413513   839.2 ns/op    121 B/op   0 allocs/op
BenchmarkAllow_Parallel_MultiKey-8       2807764   454.4 ns/op     68 B/op   0 allocs/op
BenchmarkAllow_SteadyState_AuthLimit-8   5651408   185.4 ns/op      0 B/op   0 allocs/op
```

`BenchmarkAllow_SteadyState_AuthLimit` is the representative number for a
long-running, realistic key: limit 10, 1-minute window, one request every
7 (simulated) seconds — old hits keep expiring as new ones arrive, so the
hit slice stays at a steady size and the call is allocation-free.

`BenchmarkAllow_MultiKey_WithEviction` is the worst case for memory churn:
10,000 keys each go idle for two full windows between visits, so they are
continually evicted and re-created. Its 2 allocs/op are the new map entry
and the new key's hit slice (pre-sized to `min(limit, 64)` timestamps).

The remaining three benchmarks use a limit of 1,000,000,000 on the real
clock, within a 1-minute window, so `Allow` never rejects and no hit ever
expires. Every call appends to the hit slice, so their non-zero `B/op` is
the amortized cost of that slice growing via `append`, not steady-state
allocation. They measure raw call cost and lock contention.
Numbers will vary by hardware and by how full the per-key hit slice is;
re-run the benchmarks on your own target hardware before relying on them.

## Testing

```sh
go test ./...
go test -race ./...
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[MIT](LICENSE)
