package ratelimit

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newTestLimiter creates a limiter with a controllable fake clock.
func newTestLimiter(limit int, window time.Duration) (*RateLimiter, *time.Time) {
	fakeNow := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	l := NewRateLimiter(limit, window)
	l.now = func() time.Time { return fakeNow }
	return l, &fakeNow
}

func TestRateLimiter_BasicLimitAndReset(t *testing.T) {
	l, now := newTestLimiter(3, time.Minute)

	// 3 requests in first window should succeed
	for i := 0; i < 3; i++ {
		d := l.Allow("client-a")
		if !d.Allowed {
			t.Fatalf("request %d should be allowed", i+1)
		}
		if d.Remaining != 2-i {
			t.Fatalf("expected remaining %d, got %d", 2-i, d.Remaining)
		}
	}

	// 4th request in same window should be blocked
	d := l.Allow("client-a")
	if d.Allowed {
		t.Fatal("4th request should be rejected")
	}
	if d.Remaining != 0 {
		t.Fatalf("expected remaining 0, got %d", d.Remaining)
	}
	if d.RetryAfter != time.Minute {
		t.Fatalf("expected RetryAfter 1m, got %v", d.RetryAfter)
	}

	// Jump ahead 2 full windows -> every recorded hit has expired
	*now = now.Add(2 * time.Minute)
	d = l.Allow("client-a")
	if !d.Allowed || d.Remaining != 2 {
		t.Fatalf("expected fresh window after 2m, got allowed=%v remaining=%d", d.Allowed, d.Remaining)
	}
}

// TestRateLimiter_ExactSlidingWindow checks that the exact log never lets
// quota leak back early: attempts count at full weight until they are a full
// window old, then expire one by one.
func TestRateLimiter_ExactSlidingWindow(t *testing.T) {
	t.Run("no early leak", func(t *testing.T) {
		l, now := newTestLimiter(5, 10*time.Minute)

		// 5 attempts at 12:00 exhaust the quota.
		for i := 0; i < 5; i++ {
			if !l.Allow("client-a").Allowed {
				t.Fatalf("setup attempt %d failed", i+1)
			}
		}

		// 9 minutes later a weighted counter would already allow ~4 more
		// (previous window weight 0.1). The exact log still counts all 5.
		*now = now.Add(9 * time.Minute)
		d := l.Allow("client-a")
		if d.Allowed {
			t.Fatal("attempt inside the rolling window should be rejected")
		}
		if d.RetryAfter != time.Minute {
			t.Fatalf("expected RetryAfter 1m (oldest hit expires at 12:10), got %v", d.RetryAfter)
		}

		// Once the attempts are a full window old, the quota is back.
		*now = now.Add(time.Minute + time.Second)
		if d := l.Allow("client-a"); !d.Allowed || d.Remaining != 4 {
			t.Fatalf("expected fresh quota after window, got %+v", d)
		}
	})

	t.Run("attempts expire individually", func(t *testing.T) {
		l, now := newTestLimiter(3, time.Minute)

		// Attempts at 12:00:00, 12:00:20 and 12:00:40.
		for i := 0; i < 3; i++ {
			if !l.Allow("client-a").Allowed {
				t.Fatalf("setup attempt %d failed", i+1)
			}
			*now = now.Add(20 * time.Second)
		}

		// At 12:01:01 only the first attempt has expired: exactly one
		// slot frees up, not the whole quota.
		*now = now.Add(time.Second)
		if d := l.Allow("client-a"); !d.Allowed || d.Remaining != 0 {
			t.Fatalf("expected exactly one freed slot, got %+v", d)
		}
		d := l.Allow("client-a")
		if d.Allowed {
			t.Fatal("second attempt should wait for the 12:00:20 hit to expire")
		}
		if d.RetryAfter != 19*time.Second {
			t.Fatalf("expected RetryAfter 19s, got %v", d.RetryAfter)
		}
	})
}

func TestNewRateLimiter_RejectsInvalidConfig(t *testing.T) {
	cases := []struct {
		name   string
		limit  int
		window time.Duration
	}{
		{"zero limit", 0, time.Minute},
		{"negative limit", -1, time.Minute},
		{"zero window", 1, 0},
		{"negative window", 1, -time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatalf("NewRateLimiter(%d, %v) should panic", tc.limit, tc.window)
				}
			}()
			NewRateLimiter(tc.limit, tc.window)
		})
	}

	// The smallest valid configuration still works.
	l, _ := newTestLimiter(1, time.Nanosecond)
	if !l.Allow("k").Allowed {
		t.Fatal("limit 1 should allow the first request")
	}
}

func TestRateLimiter_ClientIsolation(t *testing.T) {
	l, _ := newTestLimiter(1, time.Minute)

	if !l.Allow("alice").Allowed {
		t.Fatal("alice first request should pass")
	}
	if l.Allow("alice").Allowed {
		t.Fatal("alice second request should fail")
	}
	if !l.Allow("bob").Allowed {
		t.Fatal("bob should have an independent bucket")
	}
}

func TestRateLimiter_SampledEviction(t *testing.T) {
	l, now := newTestLimiter(5, time.Minute)

	// Collapse to 1 shard so sampled eviction is 100% deterministic across random maphash seeds
	l.shards = []shard{{keys: make(map[string]*entry)}}
	l.shardMask = 0

	for i := 0; i < 10; i++ {
		l.Allow(fmt.Sprintf("stale-%d", i))
	}

	*now = now.Add(40 * time.Second)
	l.Allow("active-client")

	*now = now.Add(30 * time.Second)

	// One Allow() call inspects up to defaultEvictSampleSize (16) entries -> checks all 11 keys
	l.Allow("trigger-client")

	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("stale-%d", i)
		if l.hasKey(key) {
			t.Fatalf("expected %s to be evicted", key)
		}
	}
	if !l.hasKey("active-client") {
		t.Fatal("expected active-client to be retained")
	}
}

func TestRateLimiter_EvictionRespectsSampleCap(t *testing.T) {
	l, now := newTestLimiter(5, time.Minute)
	l.evictSampleSize = 4

	// Collapse to a single shard in this test so all 20 keys sit in one bucket
	// and a single Allow() call is guaranteed to sample from them.
	l.shards = []shard{{keys: make(map[string]*entry)}}
	l.shardMask = 0

	for i := 0; i < 20; i++ {
		l.Allow(fmt.Sprintf("stale-%d", i))
	}

	// Expire all 20 entries
	*now = now.Add(2 * time.Minute)

	// One Allow() checks at most 4 keys and adds 1 new key ("probe"),
	// leaving at least 17 keys (16 unvisited stale + 1 probe).
	l.Allow("probe")

	if got := l.totalKeys(); got < 17 {
		t.Fatalf("expected at least 17 keys remaining after capped sample of 4, got %d", got)
	}
}

// TestRateLimiter_ShardShrinksAfterFlood guards against a drained shard
// keeping its flood-sized map: Go maps never shrink, and sampling a huge,
// nearly empty map makes every Allow on that shard slow.
func TestRateLimiter_ShardShrinksAfterFlood(t *testing.T) {
	l, now := newTestLimiter(5, time.Minute)
	l.shards = []shard{{keys: make(map[string]*entry)}}
	l.shardMask = 0

	const flood = 8 * shrinkMinPeak
	for i := 0; i < flood; i++ {
		l.Allow(fmt.Sprintf("flood-%d", i))
	}
	if got := l.shards[0].peak; got != flood {
		t.Fatalf("expected peak %d after flood, got %d", flood, got)
	}

	// Let every flood key go stale, then keep one client active until
	// sampling has drained the shard.
	*now = now.Add(2 * time.Minute)
	for i := 0; i < flood && l.totalKeys() > 1; i++ {
		l.Allow("active-client")
	}
	if got := l.totalKeys(); got != 1 {
		t.Fatalf("expected only active-client left, got %d keys", got)
	}

	// The map must have been rebuilt at least once on the way down.
	if got := l.shards[0].peak; got >= flood/4 {
		t.Fatalf("expected shard map rebuilt (peak < %d), got peak %d", flood/4, got)
	}
	if !l.hasKey("active-client") {
		t.Fatal("rebuild lost a live key")
	}
	// active-client spent its 5 slots during the drain; the rebuild must
	// carry those hits over rather than hand it a fresh quota.
	if d := l.Allow("active-client"); d.Allowed {
		t.Fatalf("live key's hits should survive the rebuild, got %+v", d)
	}
}

func TestMiddleware_ResetHeaderRoundsUp(t *testing.T) {
	l, now := newTestLimiter(1, time.Minute)
	*now = now.Add(300 * time.Millisecond) // 12:00:00.3, so ResetAt is 12:01:00.3

	handler := Middleware(l, ClientIPKey)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	want := strconv.FormatInt(now.Add(time.Minute).Truncate(time.Second).Unix()+1, 10)
	if got := rec.Header().Get("X-RateLimit-Reset"); got != want {
		t.Fatalf("expected X-RateLimit-Reset %s (rounded up), got %s", want, got)
	}
}

func TestMiddleware_HeadersAndStatus(t *testing.T) {
	l, _ := newTestLimiter(2, time.Minute)

	handler := Middleware(l, ClientIPKey)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	for i := 1; i <= 3; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/data", nil)
		req.RemoteAddr = "192.0.2.10:12345"
		rec := httptest.NewRecorder()

		handler.ServeHTTP(rec, req)

		if i <= 2 {
			if rec.Code != http.StatusOK {
				t.Fatalf("req %d: expected 200, got %d", i, rec.Code)
			}
			if rec.Header().Get("X-RateLimit-Limit") != "2" {
				t.Fatalf("missing X-RateLimit-Limit header")
			}
		} else {
			if rec.Code != http.StatusTooManyRequests {
				t.Fatalf("req %d: expected 429, got %d", i, rec.Code)
			}
			if rec.Header().Get("Retry-After") == "" {
				t.Fatal("expected Retry-After header on 429 response")
			}
		}
	}
}

func TestRateLimiter_ConcurrentAccess(t *testing.T) {
	l := NewRateLimiter(50, time.Minute)

	var allowedCount atomic.Int32
	var wg sync.WaitGroup

	// Fire 200 concurrent requests across multiple keys and a shared key
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if l.Allow("shared-key").Allowed {
				allowedCount.Add(1)
			}
			l.Allow(fmt.Sprintf("ephemeral-%d", id%20))
		}(i)
	}

	wg.Wait()

	if got := allowedCount.Load(); got != 50 {
		t.Fatalf("expected exactly 50 allowed requests under concurrency, got %d", got)
	}
}

func TestRateLimiter_Stats(t *testing.T) {
	l, now := newTestLimiter(2, time.Minute)
	// One shard so sampled eviction below is deterministic, as in
	// TestRateLimiter_SampledEviction.
	l.shards = []shard{{keys: make(map[string]*entry)}}
	l.shardMask = 0

	if got := l.Stats(); got != (Stats{}) {
		t.Fatalf("expected zero Stats on a fresh limiter, got %+v", got)
	}

	// 2 allowed, 1 rejected, on one key.
	l.Allow("client-a")
	l.Allow("client-a")
	l.Allow("client-a")

	// A second key, allowed once, contributes to the same cumulative totals.
	l.Allow("client-b")

	if got := l.Stats(); got.AllowedTotal != 3 || got.RejectedTotal != 1 || got.TrackedKeys != 2 {
		t.Fatalf("expected allowed=3 rejected=1 keys=2, got %+v", got)
	}

	for i := 0; i < 10; i++ {
		l.Allow(fmt.Sprintf("stale-%d", i))
	}
	*now = now.Add(2 * time.Minute)
	// One Allow() call samples up to evictSampleSize (16) keys, so this
	// single call evicts all 12 stale keys (client-a, client-b and the 10
	// above) and adds its own.
	l.Allow("trigger")

	got := l.Stats()
	if got.EvictedTotal != 12 {
		t.Fatalf("expected 12 evicted keys, got %d (%+v)", got.EvictedTotal, got)
	}
	if got.TrackedKeys != 1 {
		t.Fatalf("expected 1 tracked key after eviction, got %d (%+v)", got.TrackedKeys, got)
	}
	// Cumulative counters keep counting the requests of evicted keys.
	if got.AllowedTotal != 3+10+1 || got.RejectedTotal != 1 {
		t.Fatalf("expected allowed=14 rejected=1 after eviction, got %+v", got)
	}
}

// TestRateLimiter_Stats_SurvivesShardRebuild checks that the per-shard
// counters are not lost when evictSample rebuilds a drained shard's map.
func TestRateLimiter_Stats_SurvivesShardRebuild(t *testing.T) {
	l, now := newTestLimiter(1, time.Minute)
	l.shards = []shard{{keys: make(map[string]*entry)}}
	l.shardMask = 0

	const flood = 4 * shrinkMinPeak
	for i := 0; i < flood; i++ {
		l.Allow(fmt.Sprintf("flood-%d", i))
	}
	*now = now.Add(2 * time.Minute)
	for i := 0; i < flood && l.totalKeys() > 1; i++ {
		l.Allow("active")
	}
	if l.shards[0].peak >= flood/4 {
		t.Fatalf("test setup: expected the shard map to have been rebuilt, peak %d", l.shards[0].peak)
	}

	got := l.Stats()
	// flood allowed + 1 allowed for "active", the rest of its calls rejected.
	if got.AllowedTotal != flood+1 {
		t.Fatalf("expected allowed=%d after rebuild, got %+v", flood+1, got)
	}
	if got.EvictedTotal != flood {
		t.Fatalf("expected evicted=%d after rebuild, got %+v", flood, got)
	}
}

func TestRateLimiter_Stats_ConcurrentAccess(t *testing.T) {
	l := NewRateLimiter(1_000_000, time.Minute)

	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			l.Allow(fmt.Sprintf("client-%d", id))
			_ = l.Stats() // concurrent readers must not race with Allow
		}(i)
	}
	wg.Wait()

	if got := l.Stats(); got.AllowedTotal != 200 || got.TrackedKeys != 200 {
		t.Fatalf("expected allowed=200 keys=200, got %+v", got)
	}
}
