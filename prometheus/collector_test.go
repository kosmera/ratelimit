package ratelimitprometheus

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kosmera/ratelimit"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func scrape(t *testing.T, h http.Handler) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 from /metrics, got %d", rec.Code)
	}
	body, err := io.ReadAll(rec.Body)
	if err != nil {
		t.Fatalf("reading response body: %v", err)
	}
	return string(body)
}

func TestHandler_ReportsLimiterCounts(t *testing.T) {
	limiter := ratelimit.NewRateLimiter(2, time.Minute)
	limiter.Allow("client-a") // allowed
	limiter.Allow("client-a") // allowed
	limiter.Allow("client-a") // rejected

	body := scrape(t, Handler(limiter, "test"))

	for _, want := range []string{
		`# TYPE ratelimit_allowed_total counter`,
		`ratelimit_allowed_total{limiter="test"} 2`,
		`ratelimit_rejected_total{limiter="test"} 1`,
		`ratelimit_evicted_keys_total{limiter="test"} 0`,
		`# TYPE ratelimit_tracked_keys gauge`,
		`ratelimit_tracked_keys{limiter="test"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("expected /metrics output to contain %q, got:\n%s", want, body)
		}
	}

	// The standard Go runtime collector should also be present.
	if !strings.Contains(body, "go_goroutines") {
		t.Error("expected /metrics output to include the standard Go collector (go_goroutines)")
	}
}

func TestHandler_DistinguishesLimitersByLabel(t *testing.T) {
	public := ratelimit.NewRateLimiter(10, time.Minute)
	expensive := ratelimit.NewRateLimiter(2, time.Minute)
	public.Allow("x")
	expensive.Allow("x")
	expensive.Allow("x")
	expensive.Allow("x") // rejected

	reg := prometheus.NewRegistry()
	reg.MustRegister(NewCollector(public, "public"), NewCollector(expensive, "expensive"))
	body := scrape(t, promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))

	for _, want := range []string{
		`ratelimit_allowed_total{limiter="public"} 1`,
		`ratelimit_allowed_total{limiter="expensive"} 2`,
		`ratelimit_rejected_total{limiter="expensive"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("expected /metrics output to contain %q, got:\n%s", want, body)
		}
	}
}

func TestNewCollector_DuplicateNameIsRejected(t *testing.T) {
	a := ratelimit.NewRateLimiter(1, time.Minute)
	b := ratelimit.NewRateLimiter(1, time.Minute)

	reg := prometheus.NewRegistry()
	if err := reg.Register(NewCollector(a, "public")); err != nil {
		t.Fatalf("first registration failed: %v", err)
	}
	// As documented on NewCollector: the same name twice in one registry is
	// refused rather than silently merged or overwritten.
	if err := reg.Register(NewCollector(b, "public")); err == nil {
		t.Fatal("expected registering a second Collector with the same name to fail")
	}
}

func TestNewCollector_NilLimiterPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected NewCollector(nil, ...) to panic")
		}
	}()
	NewCollector(nil, "x")
}
