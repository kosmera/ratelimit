// Package ratelimitprometheus is an optional Prometheus integration for
// github.com/kosmera/ratelimit. It is a separate package, with its own
// dependency on github.com/prometheus/client_golang, so importing the core
// ratelimit package never pulls Prometheus in: only code that imports this
// package does.
//
// The package name is ratelimitprometheus, not prometheus, so it never
// collides with github.com/prometheus/client_golang/prometheus when both
// are imported in the same file.
package ratelimitprometheus

import (
	"github.com/kosmera/ratelimit"
	"github.com/prometheus/client_golang/prometheus"
)

// Collector adapts a *ratelimit.RateLimiter's Stats into Prometheus metrics,
// collected on demand at scrape time (it holds no state of its own and adds
// no per-request cost). Register it with prometheus.Registry.MustRegister,
// or use Handler for a ready-made HTTP handler.
//
// Every metric carries a constant "limiter" label set to the name given to
// NewCollector, so multiple limiters (for example a lenient one for most
// routes and a strict one for an expensive route) can be registered into
// the same registry and told apart. There is deliberately no per-key label:
// see ratelimit.Stats for why.
type Collector struct {
	limiter *ratelimit.RateLimiter

	allowedTotal  *prometheus.Desc
	rejectedTotal *prometheus.Desc
	evictedTotal  *prometheus.Desc
	trackedKeys   *prometheus.Desc
}

// NewCollector returns a Collector for limiter. name identifies this limiter
// in the "limiter" label of every metric it reports; use a short, stable,
// low-cardinality value such as "public-api" or "login", not anything
// derived from a request.
//
// name must be unique among the Collectors registered in one registry: two
// Collectors with the same name describe identical metrics, so the registry
// rejects the second (prometheus.MustRegister panics with "duplicate metrics
// collector registration attempted").
//
// It panics if limiter is nil. A nil limiter would otherwise register fine
// and then crash the whole process at the first scrape, since the registry
// collects on its own goroutines, outside net/http's per-request recovery.
func NewCollector(limiter *ratelimit.RateLimiter, name string) *Collector {
	if limiter == nil {
		panic("ratelimitprometheus: NewCollector called with a nil limiter")
	}
	constLabels := prometheus.Labels{"limiter": name}
	return &Collector{
		limiter: limiter,
		allowedTotal: prometheus.NewDesc(
			"ratelimit_allowed_total",
			"Total number of requests allowed by the rate limiter.",
			nil, constLabels,
		),
		rejectedTotal: prometheus.NewDesc(
			"ratelimit_rejected_total",
			"Total number of requests rejected by the rate limiter.",
			nil, constLabels,
		),
		evictedTotal: prometheus.NewDesc(
			"ratelimit_evicted_keys_total",
			"Total number of keys removed from memory for having gone idle.",
			nil, constLabels,
		),
		trackedKeys: prometheus.NewDesc(
			"ratelimit_tracked_keys",
			"Current number of keys held in memory by the rate limiter.",
			nil, constLabels,
		),
	}
}

// Describe implements prometheus.Collector.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.allowedTotal
	ch <- c.rejectedTotal
	ch <- c.evictedTotal
	ch <- c.trackedKeys
}

// Collect implements prometheus.Collector. It calls limiter.Stats() once per
// scrape and translates the snapshot into metric values.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	stats := c.limiter.Stats()

	ch <- prometheus.MustNewConstMetric(c.allowedTotal, prometheus.CounterValue, float64(stats.AllowedTotal))
	ch <- prometheus.MustNewConstMetric(c.rejectedTotal, prometheus.CounterValue, float64(stats.RejectedTotal))
	ch <- prometheus.MustNewConstMetric(c.evictedTotal, prometheus.CounterValue, float64(stats.EvictedTotal))
	ch <- prometheus.MustNewConstMetric(c.trackedKeys, prometheus.GaugeValue, float64(stats.TrackedKeys))
}
