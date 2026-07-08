// Package providerquota tracks per-provider LLM API rate-limit headroom and
// emits RateLimitHeadroom events so a downstream scheduler (an adaptive
// concurrency limiter, a request router, a status dashboard, ...) can react
// to actual provider state instead of static, guessed-at cascade/backoff
// assumptions.
//
// The package supports two signal sources:
//
//  1. HTTP rate-limit response headers. Anthropic
//     (anthropic-ratelimit-*), OpenAI (x-ratelimit-*), and Google/Gemini
//     (x-goog-quota-*, with an x-ratelimit-* and Retry-After fallback) are
//     built in; each returns a normalized [0,1] "fraction remaining" ratio
//     from an http.Header.
//
//  2. An observed-call sliding window (see SlidingWindow) for providers or
//     local servers that do not surface rate-limit headers at all — plain
//     OpenAI-compatible proxies, llama.cpp, vLLM, Ollama, etc.
//
// Forensic motivation: when an API key saturates its rate-limit window, a
// caller that fans work out across multiple keys or providers should know
// about it *before* the next request fails with a 429, not after. Parsing
// the headers every provider already sends back is strictly cheaper (and
// more accurate) than tracking your own token-bucket guess of someone
// else's limits.
//
// Typical wiring: after every HTTP round trip, hand the response headers to
// a HeaderProvider (or call AnthropicHeadroom/OpenAIHeadroom/GoogleHeadroom
// directly); run a Poller on a ~30s interval to snapshot headroom into a
// HeadroomStore and optionally fan a RateLimitHeadroom Event out over a Bus.
// See the examples/basic directory for a runnable end-to-end demo.
package providerquota
