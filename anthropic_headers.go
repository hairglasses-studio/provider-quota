package providerquota

import (
	"net/http"
	"strconv"
	"strings"
)

// noSignal is returned by header parsers when no recognised rate-limit header
// is present. Callers MUST treat this as "skip this update" rather than as
// "0% headroom" — absence of a signal is not exhaustion.
const noSignal = -1.0

// AnthropicHeadroom returns the more-constrained of the requests- and
// tokens-remaining ratios advertised by Anthropic's anthropic-ratelimit-*
// headers. Values are in [0.0, 1.0]; noSignal (-1.0) is returned when none of
// the headers we know about are present.
//
// We deliberately return the *minimum* of the two ratios so that a request
// budget that is nearly exhausted is not masked by a still-healthy token
// budget (or vice versa).
//
// Recognised headers:
//
//	anthropic-ratelimit-requests-remaining
//	anthropic-ratelimit-requests-limit
//	anthropic-ratelimit-tokens-remaining
//	anthropic-ratelimit-tokens-limit
//
// Anthropic does not always echo a *-limit header (early SDK versions
// omitted it). When only -remaining is present we fall back to a
// best-effort guess of remaining/MAX(remaining, 1) which biases toward
// "looks healthy" — caller should treat that branch as a hint, not truth.
func AnthropicHeadroom(h http.Header) float64 {
	if h == nil {
		return noSignal
	}

	reqRem, reqRemOK := readPositiveInt(h, "anthropic-ratelimit-requests-remaining")
	reqLim, reqLimOK := readPositiveInt(h, "anthropic-ratelimit-requests-limit")
	tokRem, tokRemOK := readPositiveInt(h, "anthropic-ratelimit-tokens-remaining")
	tokLim, tokLimOK := readPositiveInt(h, "anthropic-ratelimit-tokens-limit")

	if !reqRemOK && !tokRemOK {
		// Try OpenAI-style fallbacks before giving up.
		return openAIHeadroom(h)
	}

	ratios := make([]float64, 0, 2)
	if reqRemOK {
		ratios = append(ratios, ratio(reqRem, reqLim, reqLimOK))
	}
	if tokRemOK {
		ratios = append(ratios, ratio(tokRem, tokLim, tokLimOK))
	}

	min := ratios[0]
	for _, r := range ratios[1:] {
		if r < min {
			min = r
		}
	}
	return clamp01(min)
}

// openAIHeadroom is the secondary fallback for non-Anthropic providers that
// happen to use OpenAI-style x-ratelimit-* headers (e.g. some OpenAI-compatible
// gateways).
func openAIHeadroom(h http.Header) float64 {
	reqRem, reqRemOK := readPositiveInt(h, "x-ratelimit-remaining-requests")
	if !reqRemOK {
		// Some endpoints emit just "x-ratelimit-remaining".
		reqRem, reqRemOK = readPositiveInt(h, "x-ratelimit-remaining")
	}
	if !reqRemOK {
		return noSignal
	}
	reqLim, reqLimOK := readPositiveInt(h, "x-ratelimit-limit-requests")
	if !reqLimOK {
		reqLim, reqLimOK = readPositiveInt(h, "x-ratelimit-limit")
	}

	tokRem, tokRemOK := readPositiveInt(h, "x-ratelimit-remaining-tokens")
	tokLim, tokLimOK := readPositiveInt(h, "x-ratelimit-limit-tokens")

	min := ratio(reqRem, reqLim, reqLimOK)
	if tokRemOK {
		t := ratio(tokRem, tokLim, tokLimOK)
		if t < min {
			min = t
		}
	}
	return clamp01(min)
}

// ratio is remaining/limit when limit is known, falling back to a neutral
// "looks healthy" 1.0 when only remaining is observable. Caller uses the
// boolean to decide whether the result is trustworthy.
func ratio(remaining, limit int, limitKnown bool) float64 {
	if !limitKnown || limit <= 0 {
		// Without a limit we cannot compute a real ratio; report a neutral
		// "looks healthy" 1.0 so a single-headed signal does not falsely
		// throttle the caller. The sliding-window fallback supplies the
		// real answer in that case.
		return 1.0
	}
	return float64(remaining) / float64(limit)
}

// readPositiveInt extracts a non-negative integer from a header, tolerating
// surrounding whitespace and the rare "12.0" decimal form some gateways emit.
// Returns (value, true) when parsable, (0, false) when missing/invalid.
func readPositiveInt(h http.Header, key string) (int, bool) {
	raw := strings.TrimSpace(h.Get(key))
	if raw == "" {
		return 0, false
	}
	// Strip a trailing decimal portion like "12.0" before parsing.
	if dot := strings.IndexByte(raw, '.'); dot >= 0 {
		raw = raw[:dot]
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}
