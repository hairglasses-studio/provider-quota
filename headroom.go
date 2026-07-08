package providerquota

import (
	"net/http"
	"sync"
	"time"
)

// Source identifies which signal produced a particular Headroom snapshot. It
// is included in every RateLimitHeadroom event and exposed via Snapshot so
// dashboards can distinguish reliable header signals from sliding-window
// estimates.
type Source string

const (
	SourceHeader        Source = "header"
	SourceSlidingWindow Source = "sliding-window"
	SourceUnknown       Source = "unknown"
)

// Snapshot is the per-provider headroom reading captured on the last poll
// tick. RemainingPct is in [0.0, 1.0]; ObservedAt is the wall-clock time the
// reading was taken.
type Snapshot struct {
	Provider     string    `json:"provider"`
	RemainingPct float64   `json:"remaining_pct"`
	Source       Source    `json:"source"`
	ObservedAt   time.Time `json:"observed_at"`
}

// HeadroomStore caches the most recent Snapshot per provider behind an
// RWMutex so reads from the loop scheduler hot path are cheap. Only the
// Poller writes to it; everyone else reads via Headroom() / SnapshotFor().
type HeadroomStore struct {
	mu        sync.RWMutex
	snapshots map[string]Snapshot
}

// NewHeadroomStore returns an empty HeadroomStore.
func NewHeadroomStore() *HeadroomStore {
	return &HeadroomStore{snapshots: make(map[string]Snapshot)}
}

// Set records a fresh snapshot, overwriting any prior reading for the same
// provider. snapshots with RemainingPct == noSignal (-1.0) are dropped so
// "no info" never displaces a previously good reading.
func (h *HeadroomStore) Set(s Snapshot) {
	if s.Provider == "" || s.RemainingPct == noSignal {
		return
	}
	if s.Source == "" {
		s.Source = SourceUnknown
	}
	if s.ObservedAt.IsZero() {
		s.ObservedAt = time.Now()
	}
	h.mu.Lock()
	h.snapshots[s.Provider] = s
	h.mu.Unlock()
}

// Headroom returns the most recent remaining-headroom fraction for the
// provider, or noSignal if no snapshot has been recorded yet.
func (h *HeadroomStore) Headroom(provider string) float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	s, ok := h.snapshots[provider]
	if !ok {
		return noSignal
	}
	return s.RemainingPct
}

// SnapshotFor returns the full snapshot record for a provider, with
// ok=false when no snapshot has been recorded.
func (h *HeadroomStore) SnapshotFor(provider string) (Snapshot, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	s, ok := h.snapshots[provider]
	return s, ok
}

// All returns a copy of every recorded snapshot. Useful for the
// /runtime/quota dashboard endpoint.
func (h *HeadroomStore) All() []Snapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]Snapshot, 0, len(h.snapshots))
	for _, s := range h.snapshots {
		out = append(out, s)
	}
	return out
}

// Provider abstracts a single provider whose headroom the poller should
// query each tick. Implementations either:
//
//   - Return a *http.Response (or pre-extracted http.Header) that is fed
//     through AnthropicHeadroom; OR
//   - Return only a name so the poller falls back to the sliding window.
//
// The poller calls FetchHeadroom(ctx); the implementation may itself be
// header-based, sliding-window-based, or both.
type Provider interface {
	// Name is the stable identifier used in Snapshot.Provider, the
	// RateLimitHeadroom event payload, and SlidingWindow keys.
	Name() string

	// FetchHeadroom returns the current snapshot or noSignal if the
	// provider had nothing useful to report this tick. Implementations
	// SHOULD respect ctx cancellation but MUST NOT block forever.
	FetchHeadroom() (Snapshot, error)
}

// HeaderProvider builds a Provider whose tick reads the most recent HTTP
// response headers captured by the session manager (or other producer)
// for an HTTP-backed provider like Anthropic. It is a thin convenience
// wrapper around AnthropicHeadroom that callers wire up by setting
// LatestHeaders to a function returning the freshest http.Header captured
// since the last tick.
type HeaderProvider struct {
	ProviderName  string
	LatestHeaders func() http.Header
	// Parser allows callers to swap in OpenAI-style parsing while keeping
	// the rest of the wiring identical. Nil means AnthropicHeadroom.
	Parser func(http.Header) float64
}

// Name returns the provider name.
func (p *HeaderProvider) Name() string { return p.ProviderName }

// FetchHeadroom invokes LatestHeaders and runs it through the configured
// parser. A nil LatestHeaders or empty header set yields noSignal so the
// store keeps any prior reading.
func (p *HeaderProvider) FetchHeadroom() (Snapshot, error) {
	if p == nil || p.LatestHeaders == nil {
		return Snapshot{Provider: p.Name(), RemainingPct: noSignal, Source: SourceHeader, ObservedAt: time.Now()}, nil
	}
	h := p.LatestHeaders()
	parser := p.Parser
	if parser == nil {
		parser = AnthropicHeadroom
	}
	return Snapshot{
		Provider:     p.ProviderName,
		RemainingPct: parser(h),
		Source:       SourceHeader,
		ObservedAt:   time.Now(),
	}, nil
}

// SlidingWindowProvider wraps a SlidingWindow as a Provider so the poller
// can publish events for header-less CLIs (Codex, Gemini, llama.cpp).
type SlidingWindowProvider struct {
	ProviderName string
	Window       *SlidingWindow
}

// Name returns the provider name.
func (p *SlidingWindowProvider) Name() string { return p.ProviderName }

// FetchHeadroom queries the underlying window.
func (p *SlidingWindowProvider) FetchHeadroom() (Snapshot, error) {
	if p == nil || p.Window == nil {
		return Snapshot{Provider: p.Name(), RemainingPct: noSignal, Source: SourceSlidingWindow, ObservedAt: time.Now()}, nil
	}
	return Snapshot{
		Provider:     p.ProviderName,
		RemainingPct: p.Window.Headroom(p.ProviderName),
		Source:       SourceSlidingWindow,
		ObservedAt:   time.Now(),
	}, nil
}
