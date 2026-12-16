package ratelimit

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// BenchmarkAllow_SingleKey measures raw throughput on one hot key without contention.
func BenchmarkAllow_SingleKey(b *testing.B) {
	l := NewRateLimiter(1_000_000_000, time.Minute)
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		l.Allow("client-1")
	}
}

// BenchmarkAllow_MultiKey_WithEviction measures steady-state map churn and
// sampled eviction: keys go idle for longer than the window between visits,
// so they are continually evicted and re-created.
func BenchmarkAllow_MultiKey_WithEviction(b *testing.B) {
	fakeNow := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	const window = time.Minute
	l := NewRateLimiter(100, window)
	l.now = func() time.Time { return fakeNow }

	// Pre-generate keys outside the timed loop so fmt.Sprintf doesn't skew allocs/op
	const keySpace = 10_000
	keys := make([]string, keySpace)
	for i := 0; i < keySpace; i++ {
		keys[i] = fmt.Sprintf("client-%d", i)
	}

	// Each key is revisited every keySpace ops. Advancing the clock by this
	// step per op makes that gap two windows, so at any moment about half the
	// tracked keys are stale and eligible for eviction.
	const step = 2 * window / keySpace

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		fakeNow = fakeNow.Add(step)
		l.Allow(keys[i%keySpace])
	}
	b.StopTimer()

	// About half the keys were touched within the last window; sampling
	// should keep the stale half mostly evicted (steady state is ~5,350).
	// Without eviction all keySpace keys would stay resident.
	if b.N > 2*keySpace {
		if got, limit := l.totalKeys(), keySpace*6/10; got >= limit {
			b.Fatalf("eviction falling behind: %d keys tracked, want < %d", got, limit)
		}
	}
}

// BenchmarkAllow_Parallel_SingleKey measures worst-case mutex contention (all goroutines hitting 1 key).
func BenchmarkAllow_Parallel_SingleKey(b *testing.B) {
	l := NewRateLimiter(1_000_000_000, time.Minute)
	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			l.Allow("hot-key")
		}
	})
}

// BenchmarkAllow_Parallel_MultiKey measures realistic concurrent traffic across many clients.
func BenchmarkAllow_Parallel_MultiKey(b *testing.B) {
	l := NewRateLimiter(1_000_000_000, time.Minute)

	const keySpace = 4096
	keys := make([]string, keySpace)
	for i := 0; i < keySpace; i++ {
		keys[i] = fmt.Sprintf("client-%d", i)
	}

	var counter atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			idx := counter.Add(1) % keySpace
			l.Allow(keys[idx])
		}
	})
}

func BenchmarkAllow_SteadyState_AuthLimit(b *testing.B) {
	fakeNow := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	l := NewRateLimiter(10, time.Minute)
	l.now = func() time.Time { return fakeNow }

	// Warm up: allocates the map entry and 10-element slice before timing starts
	l.Allow("client-1")

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		// Advance 7s per request so old timestamps continuously expire and new ones are accepted
		fakeNow = fakeNow.Add(7 * time.Second)
		l.Allow("client-1")
	}
}
