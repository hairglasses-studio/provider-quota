package providerquota

import (
	"net/http"
	"testing"
)

func TestOpenAIHeadroom(t *testing.T) {
	t.Parallel()
	h := http.Header{}
	h.Set("x-ratelimit-remaining-requests", "50")
	h.Set("x-ratelimit-limit-requests", "100")
	got := OpenAIHeadroom(h)
	if got < 0.49 || got > 0.51 {
		t.Fatalf("OpenAIHeadroom = %v, want ~0.5", got)
	}

	// Token budget scarcer than request budget governs.
	h.Set("x-ratelimit-remaining-tokens", "10")
	h.Set("x-ratelimit-limit-tokens", "100")
	if got := OpenAIHeadroom(h); got > 0.11 {
		t.Fatalf("OpenAIHeadroom should reflect scarcer token budget ~0.1, got %v", got)
	}

	if got := OpenAIHeadroom(http.Header{}); got != noSignal {
		t.Fatalf("no headers should yield noSignal, got %v", got)
	}
}

func TestGoogleHeadroom(t *testing.T) {
	t.Parallel()

	// x-goog-quota-* pair.
	h := http.Header{}
	h.Set("x-goog-quota-remaining", "25")
	h.Set("x-goog-quota-limit", "100")
	if got := GoogleHeadroom(h); got < 0.24 || got > 0.26 {
		t.Fatalf("GoogleHeadroom = %v, want ~0.25", got)
	}

	// Fallback to x-ratelimit-remaining.
	h2 := http.Header{}
	h2.Set("x-ratelimit-remaining", "8")
	h2.Set("x-ratelimit-limit", "10")
	if got := GoogleHeadroom(h2); got < 0.79 || got > 0.81 {
		t.Fatalf("GoogleHeadroom fallback = %v, want ~0.8", got)
	}

	// Retry-After means zero headroom.
	h3 := http.Header{}
	h3.Set("retry-after", "30")
	if got := GoogleHeadroom(h3); got != 0.0 {
		t.Fatalf("Retry-After should yield 0 headroom, got %v", got)
	}

	// Nothing → noSignal.
	if got := GoogleHeadroom(http.Header{}); got != noSignal {
		t.Fatalf("no headers should yield noSignal, got %v", got)
	}
}
