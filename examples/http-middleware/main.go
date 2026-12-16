// Command http-middleware wires ratelimit.Middleware into a plain net/http
// server, limiting each client IP to 5 requests per 10 seconds.
//
// Try it (in one terminal):
//
//	go run ./examples/http-middleware
//
// and in another:
//
//	for i in $(seq 1 7); do curl -i http://localhost:8080/hello; echo; done
package main

import (
	"log"
	"net/http"
	"time"

	"github.com/kosmera/ratelimit"
)

func main() {
	limiter := ratelimit.NewRateLimiter(5, 10*time.Second)

	mux := http.NewServeMux()
	mux.HandleFunc("/hello", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("hello\n"))
	})

	// ratelimit.ClientIPKey keys on r.RemoteAddr (the TCP peer address).
	// Behind a reverse proxy that will be the proxy's address for every
	// client — see examples/custom-key for an example of a different,
	// custom key function.
	handler := ratelimit.Middleware(limiter, ratelimit.ClientIPKey)(mux)

	// The rate limiter counts requests; it does nothing about slow clients
	// holding connections open. Server timeouts cover that.
	srv := &http.Server{
		Addr:              ":8080",
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Printf("listening on %s (5 requests / 10s per client IP)", srv.Addr)
	log.Fatal(srv.ListenAndServe())
}
