// Command custom-key shows two ways to key the limiter on something other
// than the bare TCP peer address:
//
//   - a validated API key taken from a request header, falling back to the
//     client IP for anonymous requests;
//   - per-route limiters, so a cheap endpoint and an expensive one don't
//     share the same budget.
//
// Try it (in one terminal):
//
//	go run ./examples/custom-key
//
// and in another:
//
//	curl -i http://localhost:8080/public                          # keyed by IP
//	curl -i -H 'X-API-Key: demo-key-1' http://localhost:8080/public # keyed by API key
package main

import (
	"log"
	"net/http"
	"time"

	"github.com/kosmera/ratelimit"
)

// knownAPIKeys stands in for your real key store (a database, a secrets
// service, ...). Map each valid key to a stable client ID.
var knownAPIKeys = map[string]string{
	"demo-key-1": "client-1",
	"demo-key-2": "client-2",
}

// apiKeyOrIP keys requests carrying a known API key by the client it
// belongs to, and everything else (anonymous or unknown keys) by IP.
//
// Two rules make this safe to copy:
//
//   - Only validated identities become keys. The limiter tracks every
//     distinct key for at least one window, so keying on the raw header
//     would let a client send a new value per request: it would dodge the
//     limit and grow the limiter's memory without bound. Here an unknown
//     key is simply treated as anonymous.
//   - The IP fallback uses r.RemoteAddr via ClientIPKey. Behind a reverse
//     proxy that is the proxy's address for every client. If so, take the
//     client IP from a header your proxy sets, and only from the entry your
//     proxy added: proxies usually append to X-Forwarded-For, so its
//     left-most value is whatever the client sent and can be forged. Count
//     your trusted hops from the right, or use a header the proxy
//     overwrites.
func apiKeyOrIP(r *http.Request) string {
	if clientID, ok := knownAPIKeys[r.Header.Get("X-API-Key")]; ok {
		return "client:" + clientID
	}
	return "ip:" + ratelimit.ClientIPKey(r)
}

func main() {
	// A generous limit for general traffic...
	publicLimiter := ratelimit.NewRateLimiter(10, time.Minute)
	// ...and a tighter one for an expensive endpoint, independent of the
	// public limiter above. Each ratelimit.RateLimiter tracks its own set
	// of keys, so the same client is counted separately per route.
	expensiveLimiter := ratelimit.NewRateLimiter(2, time.Minute)

	mux := http.NewServeMux()
	mux.Handle("/public", ratelimit.Middleware(publicLimiter, apiKeyOrIP)(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("ok\n"))
		}),
	))
	mux.Handle("/expensive", ratelimit.Middleware(expensiveLimiter, apiKeyOrIP)(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("did something expensive\n"))
		}),
	))

	// The rate limiter counts requests; it does nothing about slow clients
	// holding connections open. Server timeouts cover that.
	srv := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Printf("listening on %s (/public: 10/min, /expensive: 2/min, keyed by API key or IP)", srv.Addr)
	log.Fatal(srv.ListenAndServe())
}
