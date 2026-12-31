# provider-quota

> **Maintenance has ended.** The source and documentation remain available for existing Go imports and reference. No further releases or fixes are planned.

[![ci](https://github.com/hairglasses-studio/provider-quota/actions/workflows/ci.yml/badge.svg)](https://github.com/hairglasses-studio/provider-quota/actions/workflows/ci.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/hairglasses-studio/provider-quota.svg)](https://pkg.go.dev/github.com/hairglasses-studio/provider-quota) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Parse LLM API rate-limit headers into a normalized `[0, 1]` "headroom"
signal, with a sliding-window fallback for providers that don't send any.

```go
remaining := providerquota.AnthropicHeadroom(resp.Header) // e.g. 0.10
```

## Why this exists

Anthropic, OpenAI, and Google/Gemini all echo how much of your rate limit
you have left on *every response* — as headers, not as a separate quota
endpoint you have to poll:

- Anthropic: `anthropic-ratelimit-requests-remaining` /
  `-requests-limit` / `-tokens-remaining` / `-tokens-limit`
- OpenAI: `x-ratelimit-remaining-requests` / `-limit-requests` /
  `-remaining-tokens` / `-limit-tokens`
- Google/Gemini: `x-goog-quota-remaining` / `-limit` (some endpoints fall
  back to OpenAI-style headers, or just send `Retry-After` on a 429)

Most callers either ignore this entirely (and find out they're throttled
only when a request 429s) or hand-roll a token-bucket guess of the
provider's real limit. Both are worse than just reading the header the
provider already sent you. This package does the reading: it normalizes
each provider's header dialect into one comparable `float64` in `[0, 1]`
("fraction of budget remaining"), taking the *more constrained* of the
request-count and token-count budgets, since either one exhausting first
means the next call fails.

For providers or local servers that don't send rate-limit headers at all
(a bare OpenAI-compatible proxy, llama.cpp, vLLM, Ollama), `SlidingWindow`
tracks your own observed call timestamps and estimates headroom the same
way, so a scheduler can treat every provider — real API or local server —
through one `Provider` interface.

A `Poller` ties it together: it fans out to every registered `Provider` on
an interval, caches the latest reading per provider in a `HeadroomStore`,
and (optionally) publishes a `RateLimitHeadroom` event on a small bundled
`Bus` so a scheduler, a `/quota` status endpoint, or a log sink can react
without polling the store directly.

This is the kind of thing you'd wire into:

- A multi-key or multi-provider router that wants to shed load onto a
  less-saturated key/provider *before* the saturated one starts 429ing.
- An adaptive-concurrency limiter that backs off proactively as headroom
  drops instead of reactively after a request fails.
- A dashboard or CLI status line showing "how much Anthropic/OpenAI quota
  do I have left right now," across every key you're juggling.

## Install

```sh
go get github.com/hairglasses-studio/provider-quota
```

## Usage

Direct header parsing — no polling, no state, just a function call after
each HTTP round trip:

```go
resp, err := httpClient.Do(req)
// ...
remaining := providerquota.AnthropicHeadroom(resp.Header) // -1 (noSignal) if absent
if remaining >= 0 && remaining < 0.1 {
    log.Printf("anthropic headroom low: %.0f%%", remaining*100)
}
```

Or run a `Poller` that fans readings out as events (see `examples/basic`
for the full runnable version):

```go
anthropic := &providerquota.HeaderProvider{
    ProviderName:  "anthropic",
    LatestHeaders: func() http.Header { return latestAnthropicHeaders() },
}

bus := providerquota.NewBus(32)
sub := bus.SubscribeFiltered("scheduler", providerquota.RateLimitHeadroom)

poller := providerquota.New(providerquota.Config{
    Interval:  30 * time.Second,
    Providers: []providerquota.Provider{anthropic},
    Bus:       bus,
})
poller.Start(ctx)
defer poller.Stop()

for ev := range sub {
    fmt.Println(ev.Provider, ev.Data["remaining_pct"])
}

// Or just read the cache directly, no event loop required:
poller.Headroom("anthropic")
```

Run the demo:

```sh
go run ./examples/basic
```

## API surface

| Symbol | Purpose |
|---|---|
| `AnthropicHeadroom(http.Header) float64` | Parse Anthropic `anthropic-ratelimit-*` headers (falls back to OpenAI-style headers if absent). |
| `OpenAIHeadroom(http.Header) float64` | Parse OpenAI `x-ratelimit-*` headers. |
| `GoogleHeadroom(http.Header) float64` | Parse Google/Gemini `x-goog-quota-*` headers (falls back to `x-ratelimit-*`, then `Retry-After`). |
| `SlidingWindow` | Observed-call fallback for header-less providers. |
| `HeadroomStore` | Thread-safe cache of the latest `Snapshot` per provider. |
| `Provider` / `HeaderProvider` / `SlidingWindowProvider` | Pluggable per-provider readers a `Poller` fans out to. |
| `Poller` | Runs `Provider`s on an interval, updates the `HeadroomStore`, optionally publishes to a `Bus`. |
| `Bus` / `Event` / `RateLimitHeadroom` | Minimal in-process pub/sub for fanning out readings; swap in your own event system if you need more (persistence, cross-process transport). |

All returned ratios are in `[0.0, 1.0]`, except the sentinel `-1.0`
("no signal was present in this response — don't treat it as 0%
headroom"), which packages under this repo's tests refer to internally as
`noSignal`.

## Status

No tagged releases yet. The API may change before v1.0.

## Related

Part of a set of small Go packages for running fleets of coding agents:

- [mcp-gateway](https://github.com/hairglasses-studio/mcp-gateway): JSON-RPC reverse proxy for MCP servers
- [hook-runner](https://github.com/hairglasses-studio/hook-runner): governed hook execution for agent tool use
- [agent-patterns](https://github.com/hairglasses-studio/agent-patterns): multi-agent coordination primitives
- [durable-recovery](https://github.com/hairglasses-studio/durable-recovery): crash recovery and resume for agent sessions
- [leasequeue](https://github.com/hairglasses-studio/leasequeue): crash-safe work leases with fencing tokens
- [worktree-isolate](https://github.com/hairglasses-studio/worktree-isolate): git worktrees for parallel agents
- [agentloop](https://github.com/hairglasses-studio/agentloop): guarded control loop with budget enforcement
- [agent-consensus](https://github.com/hairglasses-studio/agent-consensus): quorum before an agent acts
- [provider-shim](https://github.com/hairglasses-studio/provider-shim): one interface over the Claude, Codex and Gemini CLIs
- [browserctl](https://github.com/hairglasses-studio/browserctl): Chrome DevTools Protocol reliability facade
- [syspressure](https://github.com/hairglasses-studio/syspressure): system pressure classifier

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report security issues as described in [SECURITY.md](SECURITY.md).

## License

MIT — see [LICENSE](LICENSE).
