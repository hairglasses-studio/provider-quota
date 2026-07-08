// Command basic is a runnable demo of providerquota: it fakes an HTTP
// response carrying Anthropic-style rate-limit headers, feeds it through a
// HeaderProvider, runs a Poller against it, and prints the RateLimitHeadroom
// events as they arrive — the same shape a real caller would wire up after
// every live API round trip.
package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	providerquota "github.com/hairglasses-studio/provider-quota"
)

func main() {
	// In a real integration, latestHeaders would be updated after every
	// HTTP response from the provider (e.g. in your SDK's response
	// middleware). Here we simulate a client that's used 90% of its
	// request budget and 60% of its token budget.
	headers := http.Header{}
	headers.Set("anthropic-ratelimit-requests-remaining", "10")
	headers.Set("anthropic-ratelimit-requests-limit", "100")
	headers.Set("anthropic-ratelimit-tokens-remaining", "40000")
	headers.Set("anthropic-ratelimit-tokens-limit", "100000")

	anthropic := &providerquota.HeaderProvider{
		ProviderName:  "anthropic",
		LatestHeaders: func() http.Header { return headers },
		// Parser defaults to providerquota.AnthropicHeadroom when nil.
	}

	// A header-less local server (e.g. an OpenAI-compatible proxy in front
	// of a self-hosted model) falls back to an observed-call sliding
	// window instead of parsed headers.
	window := providerquota.NewSlidingWindow(time.Minute, map[string]int{"local-vllm": 60})
	window.Record("local-vllm", time.Now())
	window.Record("local-vllm", time.Now())
	localVLLM := &providerquota.SlidingWindowProvider{ProviderName: "local-vllm", Window: window}

	bus := providerquota.NewBus(32)
	sub := bus.SubscribeFiltered("demo", providerquota.RateLimitHeadroom)

	poller := providerquota.New(providerquota.Config{
		Interval:  200 * time.Millisecond,
		Providers: []providerquota.Provider{anthropic, localVLLM},
		Bus:       bus,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()

	if err := poller.Start(ctx); err != nil {
		panic(err)
	}
	defer poller.Stop()

	for {
		select {
		case ev := <-sub:
			fmt.Printf("[%s] provider=%-10s remaining_pct=%.2f source=%s\n",
				ev.Timestamp.Format(time.RFC3339), ev.Provider,
				ev.Data["remaining_pct"], ev.Data["source"])
		case <-ctx.Done():
			// Print the final cached snapshot from the store too, to show
			// the two different read paths (event stream vs. store poll).
			fmt.Println("---")
			for _, s := range poller.Store().All() {
				fmt.Printf("store snapshot: provider=%-10s remaining_pct=%.2f source=%s\n",
					s.Provider, s.RemainingPct, s.Source)
			}
			return
		}
	}
}
