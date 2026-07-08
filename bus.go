package providerquota

import (
	"context"
	"sync"
	"time"
)

// EventType identifies the category of an Event published on a Bus.
//
// This package only ever publishes one kind of event (RateLimitHeadroom),
// but the type is exported and shaped like a typical pub/sub payload so a
// caller who already runs a real message bus (NATS, an in-process
// dispatcher, whatever) can trivially re-emit these onto it instead of
// using the bundled Bus.
type EventType string

// RateLimitHeadroom is the only event type this package emits: published
// once per Provider on every poll tick that produces a usable (i.e. not
// noSignal) Snapshot.
const RateLimitHeadroom EventType = "rate_limit.headroom"

// Event is the payload delivered to Bus subscribers.
type Event struct {
	Type      EventType
	Timestamp time.Time
	Provider  string
	Data      map[string]any
}

// Bus is a minimal in-process, channel-based publish/subscribe fan-out used
// by Poller to broadcast RateLimitHeadroom events to whoever is listening —
// a scheduler, a dashboard handler, a log sink, a test.
//
// It is deliberately small: no persistence, no history/replay, no
// distributed transport. Poller only needs "publish one event, fan it out
// to N live subscribers, and never block the poll loop on a slow one." If
// you need more than that, wrap your own event system in something that
// exposes a PublishCtx(ctx, Event) error method with the same shape and
// pass that in place of *Bus — Poller's Config.Bus field just needs
// something you can construct with NewBus, or you can fork this file.
type Bus struct {
	mu         sync.RWMutex
	subs       map[string]subscription
	bufferSize int
}

type subscription struct {
	ch    chan Event
	types map[EventType]struct{} // empty/nil means "all types"
}

// NewBus constructs an empty Bus. bufferSize sizes each subscriber's
// channel; a subscriber that falls more than bufferSize events behind will
// silently miss the oldest ones rather than stalling the publisher. A
// non-positive bufferSize defaults to 16.
func NewBus(bufferSize int) *Bus {
	if bufferSize <= 0 {
		bufferSize = 16
	}
	return &Bus{subs: make(map[string]subscription), bufferSize: bufferSize}
}

// SubscribeFiltered registers a subscriber under id that only receives
// events whose Type is in types (or every event, if types is empty).
// Re-subscribing with an id already in use replaces the prior subscription
// (the old channel is closed).
func (b *Bus) SubscribeFiltered(id string, types ...EventType) <-chan Event {
	set := make(map[EventType]struct{}, len(types))
	for _, t := range types {
		set[t] = struct{}{}
	}
	ch := make(chan Event, b.bufferSize)

	b.mu.Lock()
	if old, ok := b.subs[id]; ok {
		close(old.ch)
	}
	b.subs[id] = subscription{ch: ch, types: set}
	b.mu.Unlock()

	return ch
}

// Subscribe registers a subscriber under id that receives every event.
func (b *Bus) Subscribe(id string) <-chan Event {
	return b.SubscribeFiltered(id)
}

// Unsubscribe removes and closes the subscriber's channel. Safe to call on
// an id that was never subscribed (no-op).
func (b *Bus) Unsubscribe(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if sub, ok := b.subs[id]; ok {
		close(sub.ch)
		delete(b.subs, id)
	}
}

// PublishCtx fans ev out to every subscriber whose filter matches (or who
// filtered on no types at all). It never blocks the publisher: a
// subscriber whose buffer is currently full simply misses this event
// rather than stalling Poller's poll loop.
//
// Returns ctx.Err() if ctx is already done when called; otherwise always
// nil, since there is no I/O here that can fail.
func (b *Bus) PublishCtx(ctx context.Context, ev Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, sub := range b.subs {
		if len(sub.types) > 0 {
			if _, ok := sub.types[ev.Type]; !ok {
				continue
			}
		}
		select {
		case sub.ch <- ev:
		default:
			// Slow subscriber; drop rather than block the publisher.
		}
	}
	return nil
}
