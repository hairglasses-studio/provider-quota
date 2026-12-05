package providerquota

import (
	"slices"
	"sync"
	"time"
)

// SlidingWindow tracks observed call timestamps per provider so that
// providers without HTTP rate-limit headers (Codex CLI, Gemini CLI,
// llama.cpp, vLLM) still produce a usable headroom estimate.
//
// The headroom is computed as 1.0 - (calls_in_window / max_per_window).
// Older entries are aged out lazily on every Record / Headroom call so we
// never grow without bound; entries older than `window` are discarded.
//
// SlidingWindow is safe for concurrent use.
type SlidingWindow struct {
	mu     sync.Mutex
	window time.Duration
	limits map[string]int
	calls  map[string][]time.Time

	now func() time.Time // injectable for tests
}

// NewSlidingWindow constructs a SlidingWindow with the given retention
// window. limits maps providerName -> maxCallsPerWindow. Providers absent
// from the map use defaultMax.
//
// If window <= 0 a five-minute default is applied (enough to absorb
// short-lived bursts while still expiring stale data quickly).
func NewSlidingWindow(window time.Duration, limits map[string]int) *SlidingWindow {
	if window <= 0 {
		window = 5 * time.Minute
	}
	cp := make(map[string]int, len(limits))
	for k, v := range limits {
		if v > 0 {
			cp[k] = v
		}
	}
	return &SlidingWindow{
		window: window,
		limits: cp,
		calls:  make(map[string][]time.Time),
		now:    time.Now,
	}
}

// Record adds a single observed-call timestamp for the named provider.
// Call this from the session manager after a successful Launch (header-less
// providers only — Anthropic uses AnthropicHeadroom from response headers).
func (s *SlidingWindow) Record(provider string, ts time.Time) {
	if provider == "" || ts.IsZero() {
		return
	}
	s.mu.Lock()
	calls := s.calls[provider]
	if len(calls) > 0 && ts.Before(calls[len(calls)-1]) {
		i, _ := slices.BinarySearchFunc(calls, ts, time.Time.Compare)
		s.calls[provider] = slices.Insert(calls, i, ts)
	} else {
		s.calls[provider] = append(calls, ts)
	}
	s.ageLocked(provider, ts)
	s.mu.Unlock()
}

// Headroom returns the current remaining-headroom fraction in [0.0, 1.0]
// for the named provider. Returns noSignal (-1.0) when the provider has no
// configured limit AND no recorded calls (caller should treat as "no info").
//
// The default per-window limit when a provider is absent from the limits
// map is 60 — a conservative figure that keeps us from accidentally
// reporting 0 headroom for an unconfigured CLI.
func (s *SlidingWindow) Headroom(provider string) float64 {
	if provider == "" {
		return noSignal
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	limit, ok := s.limits[provider]
	if !ok {
		limit = 60
	}
	now := s.now()
	s.ageLocked(provider, now)
	calls := len(s.calls[provider])
	if calls == 0 && !ok {
		// No configured limit and no observed traffic: we genuinely have
		// no signal to report.
		return noSignal
	}
	if limit <= 0 {
		return 1.0
	}
	used := float64(calls) / float64(limit)
	return clamp01(1.0 - used)
}

// SetLimit updates (or installs) the per-window limit for a provider. Used
// by config reload.
func (s *SlidingWindow) SetLimit(provider string, limit int) {
	if provider == "" {
		return
	}
	s.mu.Lock()
	if limit <= 0 {
		delete(s.limits, provider)
	} else {
		s.limits[provider] = limit
	}
	s.mu.Unlock()
}

// Reset clears all recorded calls for the named provider (test helper).
func (s *SlidingWindow) Reset(provider string) {
	s.mu.Lock()
	delete(s.calls, provider)
	s.mu.Unlock()
}

// ageLocked drops any timestamps older than (now - window). Called with
// s.mu held.
func (s *SlidingWindow) ageLocked(provider string, now time.Time) {
	cutoff := now.Add(-s.window)
	calls := s.calls[provider]
	// Most appends arrive in order, so a simple linear advance from the
	// front is O(k) where k is the number of expired entries — typically 0.
	idx := 0
	for idx < len(calls) && calls[idx].Before(cutoff) {
		idx++
	}
	if idx > 0 {
		// Compact in place to release the prefix without retaining the
		// underlying backing array beyond a doubling factor.
		remaining := len(calls) - idx
		if remaining == 0 {
			delete(s.calls, provider)
			return
		}
		copy(calls, calls[idx:])
		s.calls[provider] = calls[:remaining]
	}
}
