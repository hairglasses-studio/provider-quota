package providerquota

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAnthropicHeaders_BothLimits_PicksLower(t *testing.T) {
	h := http.Header{}
	// Requests: 50% remaining.
	h.Set("anthropic-ratelimit-requests-remaining", "50")
	h.Set("anthropic-ratelimit-requests-limit", "100")
	// Tokens: 10% remaining (the more-constrained signal).
	h.Set("anthropic-ratelimit-tokens-remaining", "1000")
	h.Set("anthropic-ratelimit-tokens-limit", "10000")

	got := AnthropicHeadroom(h)
	if got < 0.099 || got > 0.101 {
		t.Fatalf("expected ~0.10 (token-side most constrained), got %v", got)
	}
}

func TestAnthropicHeaders_RequestsMostConstrained(t *testing.T) {
	h := http.Header{}
	h.Set("anthropic-ratelimit-requests-remaining", "5")
	h.Set("anthropic-ratelimit-requests-limit", "100")
	h.Set("anthropic-ratelimit-tokens-remaining", "9000")
	h.Set("anthropic-ratelimit-tokens-limit", "10000")

	got := AnthropicHeadroom(h)
	if got < 0.049 || got > 0.051 {
		t.Fatalf("expected ~0.05 (requests-side most constrained), got %v", got)
	}
}

func TestAnthropicHeaders_MissingHeaders_ReturnsNoSignal(t *testing.T) {
	h := http.Header{}
	got := AnthropicHeadroom(h)
	if got != noSignal {
		t.Fatalf("expected noSignal (-1.0), got %v", got)
	}

	if got := AnthropicHeadroom(nil); got != noSignal {
		t.Fatalf("nil header should return noSignal, got %v", got)
	}
}

func TestAnthropicHeaders_OpenAIFallback(t *testing.T) {
	h := http.Header{}
	h.Set("x-ratelimit-remaining-requests", "30")
	h.Set("x-ratelimit-limit-requests", "60")
	got := AnthropicHeadroom(h)
	if got < 0.499 || got > 0.501 {
		t.Fatalf("expected ~0.5 from OpenAI-style fallback, got %v", got)
	}
}

func TestAnthropicHeaders_LimitMissing_FallsBackToHealthy(t *testing.T) {
	// Some providers emit only -remaining without -limit. We should report
	// 1.0 ("looks healthy") rather than crashing or returning noSignal —
	// the sliding window supplies the real answer in that case.
	h := http.Header{}
	h.Set("anthropic-ratelimit-requests-remaining", "42")
	got := AnthropicHeadroom(h)
	if got != 1.0 {
		t.Fatalf("expected 1.0 fallback when -limit absent, got %v", got)
	}
}

func TestSlidingWindow_RecordAndHeadroom(t *testing.T) {
	w := NewSlidingWindow(time.Minute, map[string]int{"codex": 10})
	now := time.Now()
	w.now = func() time.Time { return now }

	// Record 3 calls; with limit=10 we expect headroom = 1 - 3/10 = 0.7.
	for i := 0; i < 3; i++ {
		w.Record("codex", now.Add(time.Duration(i)*time.Second))
	}
	got := w.Headroom("codex")
	if got < 0.699 || got > 0.701 {
		t.Fatalf("expected ~0.7 headroom, got %v", got)
	}

	// Saturate the window: 12 calls vs limit=10 should clamp at 0.0, not
	// go negative.
	for i := 0; i < 9; i++ {
		w.Record("codex", now)
	}
	if got := w.Headroom("codex"); got != 0.0 {
		t.Fatalf("expected 0.0 (clamped), got %v", got)
	}
}

func TestSlidingWindow_AgesOutOldEntries(t *testing.T) {
	w := NewSlidingWindow(60*time.Second, map[string]int{"gemini": 10})
	t0 := time.Unix(1_700_000_000, 0)
	w.now = func() time.Time { return t0 }

	// 5 calls at t0 — headroom = 0.5.
	for i := 0; i < 5; i++ {
		w.Record("gemini", t0)
	}
	if got := w.Headroom("gemini"); got < 0.499 || got > 0.501 {
		t.Fatalf("setup: expected ~0.5, got %v", got)
	}

	// Jump 2 minutes ahead — all entries should age out.
	w.now = func() time.Time { return t0.Add(2 * time.Minute) }
	if got := w.Headroom("gemini"); got != 1.0 {
		t.Fatalf("expected 1.0 after entries aged out, got %v", got)
	}
}

func TestSlidingWindow_OutOfOrderExpiry(t *testing.T) {
	w := NewSlidingWindow(time.Minute, map[string]int{"worker": 4})
	now := time.Unix(120, 0)
	w.now = func() time.Time { return now }
	w.Record("worker", now)
	w.Record("worker", now.Add(-time.Minute))
	w.Record("worker", now.Add(-2*time.Minute))
	if got := w.Headroom("worker"); got != 0.5 {
		t.Fatalf("expected two calls at or after the cutoff, got headroom %v", got)
	}
	now = now.Add(time.Second)
	if got := w.Headroom("worker"); got != 0.75 {
		t.Fatalf("expected only the newest call to remain, got headroom %v", got)
	}
}

func TestSlidingWindow_NoSignalForUnknownProvider(t *testing.T) {
	w := NewSlidingWindow(time.Minute, nil)
	if got := w.Headroom("never-recorded"); got != noSignal {
		t.Fatalf("expected noSignal for never-seen provider, got %v", got)
	}
}

// fakeProvider is a Provider implementation that returns a canned snapshot
// and counts calls.
type fakeProvider struct {
	name  string
	snap  Snapshot
	calls atomic.Int64
}

func (f *fakeProvider) Name() string { return f.name }
func (f *fakeProvider) FetchHeadroom() (Snapshot, error) {
	f.calls.Add(1)
	s := f.snap
	if s.Provider == "" {
		s.Provider = f.name
	}
	if s.ObservedAt.IsZero() {
		s.ObservedAt = time.Now()
	}
	return s, nil
}

func TestPoller_Start_PublishesEvent(t *testing.T) {
	bus := NewBus(64)
	prov := &fakeProvider{
		name: "claude",
		snap: Snapshot{Provider: "claude", RemainingPct: 0.42, Source: SourceHeader},
	}
	p := New(Config{
		Interval:  10 * time.Millisecond,
		Providers: []Provider{prov},
		Bus:       bus,
	})

	sub := bus.SubscribeFiltered("test-sub", RateLimitHeadroom)
	defer bus.Unsubscribe("test-sub")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer p.Stop()

	select {
	case ev := <-sub:
		if ev.Type != RateLimitHeadroom {
			t.Fatalf("wrong event type: %v", ev.Type)
		}
		if ev.Provider != "claude" {
			t.Fatalf("expected provider=claude, got %q", ev.Provider)
		}
		got, ok := ev.Data["remaining_pct"].(float64)
		if !ok || got < 0.41 || got > 0.43 {
			t.Fatalf("expected remaining_pct ~0.42, got %v (ok=%v)", ev.Data["remaining_pct"], ok)
		}
		if src, _ := ev.Data["source"].(string); src != string(SourceHeader) {
			t.Fatalf("expected source=header, got %q", src)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("no RateLimitHeadroom event received within 2s")
	}

	if got := p.Headroom("claude"); got < 0.41 || got > 0.43 {
		t.Fatalf("store.Headroom mismatch: %v", got)
	}
}

func TestPoller_Start_TwiceReturnsError(t *testing.T) {
	p := New(Config{
		Interval:  time.Hour,
		Providers: []Provider{&fakeProvider{name: "x", snap: Snapshot{Provider: "x", RemainingPct: 1.0}}},
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	defer p.Stop()
	if err := p.Start(ctx); err == nil {
		t.Fatalf("expected ErrAlreadyRunning, got nil")
	}
}

func TestPoller_Stop_TerminatesGoroutine(t *testing.T) {
	prov := &fakeProvider{
		name: "gemini",
		snap: Snapshot{Provider: "gemini", RemainingPct: 0.9, Source: SourceSlidingWindow},
	}
	p := New(Config{
		Interval:  5 * time.Millisecond,
		Providers: []Provider{prov},
	})

	ctx := context.Background()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Wait until at least two ticks fired so we know the goroutine is live.
	deadline := time.Now().Add(time.Second)
	for prov.calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if prov.calls.Load() < 2 {
		t.Fatalf("expected ≥2 ticks before deadline, got %d", prov.calls.Load())
	}

	if !p.Running() {
		t.Fatalf("Running() should be true while loop is active")
	}

	stopDone := make(chan struct{})
	go func() {
		p.Stop()
		close(stopDone)
	}()
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("Stop did not return within 2s")
	}
	if p.Running() {
		t.Fatalf("Running() should be false after Stop")
	}

	// Confirm no further ticks land after Stop.
	post := prov.calls.Load()
	time.Sleep(30 * time.Millisecond)
	if got := prov.calls.Load(); got != post {
		t.Fatalf("calls grew after Stop: was %d, now %d", post, got)
	}
}

func TestPoller_NoSignalSnapshot_NotPublished(t *testing.T) {
	bus := NewBus(8)
	sub := bus.SubscribeFiltered("nosig", RateLimitHeadroom)
	defer bus.Unsubscribe("nosig")

	prov := &fakeProvider{
		name: "vllm",
		snap: Snapshot{Provider: "vllm", RemainingPct: noSignal, Source: SourceHeader},
	}
	p := New(Config{Providers: []Provider{prov}, Bus: bus})

	ctx := context.Background()
	p.PollOnce(ctx)

	select {
	case ev := <-sub:
		t.Fatalf("noSignal snapshot should not publish, got %+v", ev)
	case <-time.After(50 * time.Millisecond):
	}
	if _, ok := p.Store().SnapshotFor("vllm"); ok {
		t.Fatalf("noSignal snapshot should not enter the store")
	}
}

func TestPoller_Stop_BeforeStartIsNoop(t *testing.T) {
	p := New(Config{Providers: nil})
	// Should not panic or block.
	done := make(chan struct{})
	go func() { p.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("Stop on un-started poller blocked")
	}
}

func TestHeaderProvider_Wires(t *testing.T) {
	headers := http.Header{}
	headers.Set("anthropic-ratelimit-requests-remaining", "30")
	headers.Set("anthropic-ratelimit-requests-limit", "60")

	hp := &HeaderProvider{
		ProviderName:  "claude",
		LatestHeaders: func() http.Header { return headers },
	}
	snap, err := hp.FetchHeadroom()
	if err != nil {
		t.Fatalf("FetchHeadroom: %v", err)
	}
	if snap.RemainingPct < 0.499 || snap.RemainingPct > 0.501 {
		t.Fatalf("expected ~0.5, got %v", snap.RemainingPct)
	}
	if snap.Source != SourceHeader {
		t.Fatalf("expected SourceHeader, got %q", snap.Source)
	}
}

func TestSlidingWindowProvider_Wires(t *testing.T) {
	w := NewSlidingWindow(time.Minute, map[string]int{"codex": 4})
	now := time.Now()
	w.now = func() time.Time { return now }
	w.Record("codex", now)
	w.Record("codex", now)

	swp := &SlidingWindowProvider{ProviderName: "codex", Window: w}
	snap, err := swp.FetchHeadroom()
	if err != nil {
		t.Fatalf("FetchHeadroom: %v", err)
	}
	if snap.RemainingPct < 0.499 || snap.RemainingPct > 0.501 {
		t.Fatalf("expected ~0.5, got %v", snap.RemainingPct)
	}
	if snap.Source != SourceSlidingWindow {
		t.Fatalf("expected SourceSlidingWindow, got %q", snap.Source)
	}
}

// Sanity check: concurrent Set / Headroom does not race under -race.
func TestHeadroomStore_Concurrent(t *testing.T) {
	store := NewHeadroomStore()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				store.Set(Snapshot{Provider: "p", RemainingPct: 0.5, Source: SourceHeader})
				_ = store.Headroom("p")
				_ = store.All()
			}
		}()
	}
	wg.Wait()
}

// TestBus_PublishFansOutAndDropsSlowSubscribers exercises the bundled Bus
// directly: multiple subscribers, type filtering, and the "never block the
// publisher" guarantee.
func TestBus_PublishFansOutAndDropsSlowSubscribers(t *testing.T) {
	b := NewBus(1)
	all := b.Subscribe("all")
	filtered := b.SubscribeFiltered("filtered", RateLimitHeadroom)
	defer b.Unsubscribe("all")
	defer b.Unsubscribe("filtered")

	ctx := context.Background()
	other := Event{Type: EventType("other.thing")}
	if err := b.PublishCtx(ctx, other); err != nil {
		t.Fatalf("PublishCtx: %v", err)
	}

	select {
	case ev := <-all:
		if ev.Type != other.Type {
			t.Fatalf("unfiltered subscriber got wrong event: %+v", ev)
		}
	default:
		t.Fatalf("unfiltered subscriber should have received the event")
	}
	select {
	case ev := <-filtered:
		t.Fatalf("filtered subscriber should not receive non-matching type, got %+v", ev)
	default:
	}

	// Fill the filtered subscriber's 1-slot buffer, then publish again —
	// PublishCtx must not block even though the buffer is full.
	rl := Event{Type: RateLimitHeadroom, Provider: "p1"}
	if err := b.PublishCtx(ctx, rl); err != nil {
		t.Fatalf("PublishCtx: %v", err)
	}
	rl2 := Event{Type: RateLimitHeadroom, Provider: "p2"}
	done := make(chan struct{})
	go func() {
		_ = b.PublishCtx(ctx, rl2)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("PublishCtx blocked on a full subscriber buffer")
	}
}
