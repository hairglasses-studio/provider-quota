package providerquota

// google_headers.go — Google/Gemini quota-header parser (AFH-34). Google APIs
// vary in how they report quota: some emit x-goog-quota-* or x-ratelimit-*
// headers; a throttled response carries Retry-After. This normalizes those into
// a remaining fraction in [0,1] for the headroom store / router.

import (
	"net/http"
	"strings"
)

// GoogleHeadroom parses Google/Gemini quota signals into a remaining fraction in
// [0,1], or noSignal (-1) when none are present. A Retry-After header (set on a
// 429) is treated as zero headroom right now.
func GoogleHeadroom(h http.Header) float64 {
	rem, remOK := readPositiveInt(h, "x-goog-quota-remaining")
	if !remOK {
		rem, remOK = readPositiveInt(h, "x-ratelimit-remaining-requests")
	}
	if !remOK {
		rem, remOK = readPositiveInt(h, "x-ratelimit-remaining")
	}
	if remOK {
		lim, limOK := readPositiveInt(h, "x-goog-quota-limit")
		if !limOK {
			lim, limOK = readPositiveInt(h, "x-ratelimit-limit-requests")
		}
		if !limOK {
			lim, limOK = readPositiveInt(h, "x-ratelimit-limit")
		}
		return clamp01(ratio(rem, lim, limOK))
	}
	// No remaining-count headers; a Retry-After means we are being throttled.
	if strings.TrimSpace(h.Get("retry-after")) != "" {
		return 0.0
	}
	return noSignal
}
