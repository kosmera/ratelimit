package ratelimitprometheus

import (
	"net/http"
	"time"

	"github.com/kosmera/ratelimit"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Handler returns a ready-to-mount http.Handler for a /metrics endpoint: it
// serves limiter's Collector plus the standard Go runtime and process
// collectors (goroutines, memory, GC pauses, CPU, open file descriptors),
// so a plain
//
//	mux.Handle("/metrics", ratelimitprometheus.Handler(limiter, "public"))
//
// gives both the limiter's own counts and basic process health.
//
// At most 4 scrapes run at once (extra ones get 503 Service Unavailable) and
// each times out after 10 seconds, so a flood of requests to /metrics (if it
// is ever exposed by mistake) is turned away instead of piling up behind the
// collectors' own locks. Each scrape costs one Stats call (a brief lock of each shard in
// turn) plus the Go and process collectors; neither stops the world.
//
// Handler builds its own private prometheus.Registry rather than using the
// global default registerer, so calling it more than once (for several
// limiters, say) never panics on a duplicate registration, and it never
// picks up metrics some unrelated package registered globally. If you
// already run your own registry and want this limiter's numbers folded into
// it instead, register NewCollector(limiter, name) there directly and skip
// Handler.
func Handler(limiter *ratelimit.RateLimiter, name string) http.Handler {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		NewCollector(limiter, name),
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		MaxRequestsInFlight: 4,
		Timeout:             10 * time.Second,
	})
}
