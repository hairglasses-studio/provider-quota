package providerquota

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// DefaultPollInterval is the cadence the Poller runs at when the caller
// does not override it — roughly one tick every 30 seconds per provider.
const DefaultPollInterval = 30 * time.Second

// Poller drives per-provider quota observation on a fixed interval. Each
// tick fans out to every registered Provider, records the result in the
// shared HeadroomStore, and (if a Bus is configured) publishes a
// RateLimitHeadroom event so downstream consumers (an adaptive concurrency
// limiter, a /quota status endpoint) react without polling the package
// directly.
//
// A Poller is safe to start once. Calling Start a second time without an
// intervening Stop returns ErrAlreadyRunning.
type Poller struct {
	interval  time.Duration
	providers []Provider
	bus       *Bus
	store     *HeadroomStore

	mu      sync.Mutex
	cancel  context.CancelFunc
	doneCh  chan struct{}
	running bool

	// Test seam — overridden in poller_test.go to deterministically advance
	// time without having to wait for a real ticker.
	now func() time.Time
}

// ErrAlreadyRunning is returned by Start when the poller is already active.
var ErrAlreadyRunning = errors.New("providerquota: poller already running")

// Config bundles the poller knobs so callers do not have to remember the
// ordering of positional args.
type Config struct {
	Interval  time.Duration
	Providers []Provider
	Bus       *Bus           // optional — nil means no event fan-out, store-only
	Store     *HeadroomStore // optional — created if nil
}

// New constructs a Poller. A nil Bus is permitted (the poller still
// records snapshots to the store) so unit tests — or callers who only
// want the cached HeadroomStore — can exercise the loop without wiring up
// an event bus.
func New(cfg Config) *Poller {
	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultPollInterval
	}
	store := cfg.Store
	if store == nil {
		store = NewHeadroomStore()
	}
	return &Poller{
		interval:  interval,
		providers: append([]Provider(nil), cfg.Providers...),
		bus:       cfg.Bus,
		store:     store,
		now:       time.Now,
	}
}

// Store exposes the underlying HeadroomStore so callers can wire it into
// their own scheduler or a status dashboard.
func (p *Poller) Store() *HeadroomStore { return p.store }

// Headroom is a convenience proxy onto the store.
func (p *Poller) Headroom(provider string) float64 {
	return p.store.Headroom(provider)
}

// Start launches the poll loop in a goroutine. The loop runs until ctx is
// cancelled or Stop() is called. Start returns immediately; the goroutine
// stops asynchronously on cancellation.
//
// Each tick:
//
//  1. Fires an immediate poll (so callers see a value before the first
//     interval elapses).
//  2. Iterates Providers, recording each Snapshot in the store and
//     publishing a RateLimitHeadroom event for it.
//  3. Sleeps until the next interval boundary.
func (p *Poller) Start(ctx context.Context) error {
	p.mu.Lock()
	if p.running {
		p.mu.Unlock()
		return ErrAlreadyRunning
	}
	loopCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	p.cancel = cancel
	p.doneCh = done
	p.running = true
	p.mu.Unlock()

	// Capture done locally so Stop()'s nil-out of p.doneCh cannot race
	// with the goroutine's close.
	go p.run(loopCtx, done)
	return nil
}

// Stop cancels the poll loop and blocks until the goroutine exits. Safe to
// call multiple times; subsequent calls are no-ops.
func (p *Poller) Stop() {
	p.mu.Lock()
	if !p.running {
		p.mu.Unlock()
		return
	}
	cancel := p.cancel
	done := p.doneCh
	p.running = false
	p.cancel = nil
	p.doneCh = nil
	p.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

// Running reports whether the poll loop is active.
func (p *Poller) Running() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.running
}

// PollOnce runs a single poll cycle synchronously (used by tests and by
// callers that want an on-demand refresh).
func (p *Poller) PollOnce(ctx context.Context) {
	for _, prov := range p.providers {
		if err := ctx.Err(); err != nil {
			return
		}
		snap, err := prov.FetchHeadroom()
		if err != nil {
			slog.Warn("providerquota: fetch failed",
				"provider", prov.Name(), "err", err)
			continue
		}
		if snap.Provider == "" {
			snap.Provider = prov.Name()
		}
		if snap.ObservedAt.IsZero() {
			snap.ObservedAt = p.now()
		}
		// Skip "no signal" readings entirely — they would otherwise emit
		// noisy events with -1.0 payloads.
		if snap.RemainingPct == noSignal {
			continue
		}
		p.store.Set(snap)
		p.publish(ctx, snap)
	}
}

// run is the goroutine body launched by Start. The done channel is passed
// in (rather than read from p.doneCh) so Stop() can safely nil-out the
// field after triggering cancellation.
func (p *Poller) run(ctx context.Context, done chan struct{}) {
	defer close(done)

	// Immediate first tick so a caller never sees an empty store during
	// the initial interval.
	p.PollOnce(ctx)

	t := time.NewTicker(p.interval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			p.PollOnce(ctx)
		}
	}
}

// publish emits a RateLimitHeadroom event onto the configured bus. A nil
// bus is tolerated (no-op).
func (p *Poller) publish(ctx context.Context, s Snapshot) {
	if p.bus == nil {
		return
	}
	ev := Event{
		Type:      RateLimitHeadroom,
		Timestamp: s.ObservedAt,
		Provider:  s.Provider,
		Data: map[string]any{
			"provider":      s.Provider,
			"remaining_pct": s.RemainingPct,
			"source":        string(s.Source),
			"observed_at":   s.ObservedAt.UTC().Format(time.RFC3339Nano),
		},
	}
	if err := p.bus.PublishCtx(ctx, ev); err != nil {
		slog.Debug("providerquota: publish failed",
			"provider", s.Provider, "err", err)
	}
}
