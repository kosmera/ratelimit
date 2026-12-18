// Command prometheus-metrics shows ratelimit.Middleware protecting a route
// alongside a Prometheus /metrics endpoint (via the optional ratelimit/prometheus
// subpackage) reporting how the limiter is actually behaving — how many
// requests it's allowing and rejecting, how many keys it's tracking, and
// the usual Go process metrics (goroutines, memory, GC) alongside them.
//
// Try it (in one terminal):
//
//	go run ./examples/prometheus-metrics
//
// and in another:
//
//	for i in $(seq 1 7); do curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8080/hello; done
//	curl http://localhost:8080/metrics | grep ^ratelimit_
package main

import (
	"log"
	"net/http"
	"time"

	"github.com/kosmera/ratelimit"
	ratelimitprometheus "github.com/kosmera/ratelimit/prometheus"
)

func main() {
	limiter := ratelimit.NewRateLimiter(5, 10*time.Second)

	// Only the application routes go through Middleware. /metrics is
	// mounted on the outer mux, outside it, on purpose: Middleware and
	// the Collector both read the same limiter, so if a scrape also had
	// to pass through Middleware it would count toward (and could itself
	// be rejected by) the very quota it's reporting on. Keep the two
	// separate the way this does, whatever your router.
	app := http.NewServeMux()
	app.HandleFunc("/hello", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("hello\n"))
	})

	top := http.NewServeMux()
	top.Handle("/", ratelimit.Middleware(limiter, ratelimit.ClientIPKey)(app))
	// "public" is this limiter's label on every metric Handler reports —
	// see examples/custom-key for why you'd register more than one
	// limiter (and so more than one label) in a real app.
	top.Handle("/metrics", ratelimitprometheus.Handler(limiter, "public"))

	// /metrics isn't rate-limited above, and this example doesn't
	// restrict who can reach it either. In a real deployment, keep it off
	// the public internet — bind it to a private address, put it behind
	// your own auth, or at least don't route it through your public
	// ingress — rather than relying on the request limiter to protect it.
	srv := &http.Server{
		Addr:              ":8080",
		Handler:           top,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Printf("listening on %s (5 requests / 10s per client IP on /hello, metrics at /metrics)", srv.Addr)
	log.Fatal(srv.ListenAndServe())
}
