package ratelimitprometheus

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kosmera/ratelimit"
)

// BenchmarkHandler_Scrape measures the cost of one /metrics scrape:
// limiter.Stats() plus the Go runtime and process collectors, rendered in
// the Prometheus text format.
func BenchmarkHandler_Scrape(b *testing.B) {
	limiter := ratelimit.NewRateLimiter(100, time.Minute)
	for i := 0; i < 4096; i++ {
		limiter.Allow(fmt.Sprintf("client-%d", i))
	}
	h := Handler(limiter, "bench")
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	}
}

// BenchmarkAllow_Parallel_WhileScraping measures whether serving /metrics
// slows down concurrent Allow calls. The "scrape-every-1ms" case scrapes
// about 15,000 times more often than a typical 15s Prometheus interval, as a
// deliberate worst case; compare it with "no-scrape" from the same run.
func BenchmarkAllow_Parallel_WhileScraping(b *testing.B) {
	for _, tc := range []struct {
		name     string
		interval time.Duration // 0 = never scrape
	}{
		{"no-scrape", 0},
		{"scrape-every-1ms", time.Millisecond},
	} {
		b.Run(tc.name, func(b *testing.B) {
			limiter := ratelimit.NewRateLimiter(1_000_000_000, time.Minute)
			h := Handler(limiter, "bench")

			const keySpace = 4096
			keys := make([]string, keySpace)
			for i := range keys {
				keys[i] = fmt.Sprintf("client-%d", i)
			}

			stop := make(chan struct{})
			var wg sync.WaitGroup
			var scrapes atomic.Int64
			if tc.interval > 0 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					t := time.NewTicker(tc.interval)
					defer t.Stop()
					for {
						select {
						case <-stop:
							return
						case <-t.C:
							rec := httptest.NewRecorder()
							h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
							_, _ = io.Copy(io.Discard, rec.Body)
							scrapes.Add(1)
						}
					}
				}()
			}

			// Each goroutine walks the keys from its own starting point, so
			// key selection itself adds no shared write to the measurement.
			var start atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := start.Add(keySpace / 8)
				for pb.Next() {
					limiter.Allow(keys[i%keySpace])
					i++
				}
			})
			b.StopTimer()
			close(stop)
			wg.Wait()
			if tc.interval > 0 {
				b.ReportMetric(float64(scrapes.Load()), "scrapes")
			}
		})
	}
}
