package providerquota

// openai_headers.go — dedicated OpenAI quota-header parser (AFH-34). OpenAI
// (and Codex's OpenAI-backed endpoints) emit x-ratelimit-* headers. This exposes
// a public per-provider entry point for the headroom store / router, mirroring
// the Anthropic parser.

import "net/http"

// OpenAIHeadroom parses OpenAI x-ratelimit-* response headers into a remaining
// fraction in [0,1] (min of request- and token-budget remaining), or noSignal
// (-1) when no quota headers are present. The min of the two budgets is used so
// whichever is scarcer governs.
func OpenAIHeadroom(h http.Header) float64 {
	return openAIHeadroom(h)
}
