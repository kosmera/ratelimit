// Package ratelimit provides an in-process, per-key rate limiter based on an
// exact sliding-window log, plus net/http middleware built on top of it.
//
// Each key (a client IP, API key, user ID, ...) may make at most limit
// allowed requests in any rolling window of the configured duration. A
// RateLimiter is safe for concurrent use by multiple goroutines and runs no
// background goroutines: idle keys are evicted lazily during calls to Allow.
//
// Memory grows with the number of distinct keys seen within a window, so
// the key function must not let a client mint unlimited keys (for example
// an unvalidated header value). See Middleware.
package ratelimit

import (
	"hash/maphash"
	"maps"
	"sort"
	"sync"
	"time"
	"unsafe"
)

const (
	evictSampleSize   = 16
	defaultShardCount = 32 // Power of 2 for fast bitmasking (& shardMask)

	// shrinkMinPeak is the smallest peak key count at which a shard's map is
	// worth rebuilding once it has become mostly empty (see evictSample).
	shrinkMinPeak = 128
)

// Decision is the result of a single call to RateLimiter.Allow.
type Decision struct {
	// Allowed reports whether the request is within the limit. Allowed
	// requests are recorded against the key; rejected ones are not.
	Allowed bool
	// Limit is the maximum number of requests allowed per window.
	Limit int
	// Remaining is how many more requests the key may make right now.
	Remaining int
	// RetryAfter is how long the caller should wait before the next request
	// can be allowed. It is zero when Allowed is true.
	RetryAfter time.Duration
	// ResetAt is when the oldest request still counted against the key
	// leaves the window, freeing one slot.
	ResetAt time.Time
}

type entry struct {
	hits     []time.Time // allowed attempts, oldest first, len <= limit
	lastSeen time.Time
}

type shard struct {
	mu   sync.Mutex
	keys map[string]*entry
	// peak is the largest len(keys) since keys was allocated. Go maps never
	// release buckets on delete, so evictSample compares against it to spot
	// a map that has become mostly empty and rebuild it.
	peak int
	_    [cacheLinePadSize - (unsafe.Sizeof(sync.Mutex{}) + unsafe.Sizeof(map[string]*entry(nil)) + unsafe.Sizeof(int(0)))]byte
}

// RateLimiter limits how many requests each key may make in a rolling
// window. Create one with NewRateLimiter; the zero value is not usable.
type RateLimiter struct {
	shards          []shard
	shardMask       uint64
	seed            maphash.Seed
	limit           int
	window          time.Duration
	evictSampleSize int
	now             func() time.Time
}

// NewRateLimiter returns a RateLimiter that allows each key at most limit
// requests in any rolling window of the given duration.
//
// It panics if limit is less than 1 or window is not positive, since either
// would make the limiter reject everything or enforce nothing.
func NewRateLimiter(limit int, window time.Duration) *RateLimiter {
	if limit < 1 {
		panic("ratelimit: NewRateLimiter called with limit < 1")
	}
	if window <= 0 {
		panic("ratelimit: NewRateLimiter called with non-positive window")
	}

	shards := make([]shard, defaultShardCount)
	for i := range shards {
		shards[i].keys = make(map[string]*entry)
	}

	return &RateLimiter{
		shards:          shards,
		shardMask:       defaultShardCount - 1,
		seed:            maphash.MakeSeed(),
		limit:           limit,
		window:          window,
		evictSampleSize: evictSampleSize,
		now:             time.Now,
	}
}

// hasKey checks whether key exists in its assigned shard (thread-safe).
func (l *RateLimiter) hasKey(key string) bool {
	s := l.getShard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.keys[key]
	return ok
}

// totalKeys returns the total number of tracked keys across all shards (thread-safe).
func (l *RateLimiter) totalKeys() int {
	total := 0
	for i := range l.shards {
		l.shards[i].mu.Lock()
		total += len(l.shards[i].keys)
		l.shards[i].mu.Unlock()
	}
	return total
}

// getShard picks a shard by hashing key with hash/maphash (seeded per
// limiter, no allocation) and masking the result to the shard count.
func (l *RateLimiter) getShard(key string) *shard {
	h := maphash.String(l.seed, key)
	return &l.shards[h&l.shardMask]
}

// Allow reports whether a request for key is within the limit, and records
// it if so. Each call also inspects a small, fixed number of other keys in
// the same shard and evicts any that have been idle for a full window.
func (l *RateLimiter) Allow(key string) Decision {
	s := l.getShard(key)
	s.mu.Lock()
	defer s.mu.Unlock()

	now := l.now()
	l.evictSample(s, now)

	e, ok := s.keys[key]
	if !ok {
		e = &entry{
			hits: make([]time.Time, 0, min(l.limit, 64)),
		}
		s.keys[key] = e
		s.peak = max(s.peak, len(s.keys))
	}
	e.lastSeen = now

	cutoff := now.Add(-l.window)
	// O(log N) binary search instead of O(N) scan
	idx := sort.Search(len(e.hits), func(i int) bool {
		return e.hits[i].After(cutoff)
	})
	if idx > 0 {
		// Drop the expired prefix by shifting the live hits down to index 0
		// rather than reslicing, so the backing array is reused in place
		// and its start never drifts forward.
		copy(e.hits, e.hits[idx:])
		e.hits = e.hits[:len(e.hits)-idx]
	}

	if len(e.hits) >= l.limit {
		resetAt := e.hits[0].Add(l.window)
		return Decision{
			Allowed:    false,
			Limit:      l.limit,
			Remaining:  0,
			RetryAfter: resetAt.Sub(now),
			ResetAt:    resetAt,
		}
	}

	e.hits = append(e.hits, now)
	return Decision{
		Allowed:   true,
		Limit:     l.limit,
		Remaining: l.limit - len(e.hits),
		ResetAt:   e.hits[0].Add(l.window),
	}
}

// evictSample inspects at most l.evictSampleSize keys of s and deletes those
// not seen for a full window. Caller must hold s.mu.
//
// Ranging over a Go map also walks its empty buckets, and maps never shrink
// on delete, so after a burst of distinct keys drains away a plain sample
// would get slower the emptier the map became. To keep the per-call cost
// proportional to the live keys, the map is rebuilt at its live size once it
// drops below a quarter of its peak. The rebuild walks the old map once, a
// one-off cost per drain, and lets its buckets be garbage-collected.
func (l *RateLimiter) evictSample(s *shard, now time.Time) {
	cutoff := now.Add(-l.window)
	checked := 0
	for k, e := range s.keys {
		if e.lastSeen.Before(cutoff) {
			delete(s.keys, k)
		}
		checked++
		if checked >= l.evictSampleSize {
			break
		}
	}

	if s.peak >= shrinkMinPeak && len(s.keys) < s.peak/4 {
		fresh := make(map[string]*entry, len(s.keys))
		maps.Copy(fresh, s.keys)
		s.keys = fresh
		s.peak = len(fresh)
	}
}
