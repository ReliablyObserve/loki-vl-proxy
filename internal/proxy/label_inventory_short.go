package proxy

import (
	"context"
	"net/http"
	"net/url"
	"time"
)

const shortLabelKeyVersion = "@short-labels-v1"

// A moving tenant lookback or a shorter length limit cannot authorize
// a full discovery hour. Keep exact answers in a separate namespace,
// including background refreshes and peers with different overrides.
func (p *Proxy) labelDiscoveryScope(orgID string, start, end int64, now time.Time) string {
	limits := p.queryLimitsFor(orgID)
	if end <= now.Add(-labelIngesterWindow).UnixNano() || start > now.UnixNano() ||
		limits.MaxQueryLookback > 0 || limits.MaxQueryLength > 0 && limits.MaxQueryLength < streamLabelNamesWindow {
		return "@short-labels-exact-v1"
	}
	return shortLabelKeyVersion
}

// A sub-hour inventory listing consists entirely of fine pieces. A single
// cached hour could supply all its names, yet a cold read saw only the pieces.
func shortLabelWindow(start, end string) (int64, int64, bool) {
	a, b, ok := parseLokiTimeRangeToUnixNano(start, end)
	return a, b, ok && a >= metadataInventoryMinStartNs && b > a && b-a >= int64(metadataInventoryMinWindow) && b-a < int64(time.Hour)
}

// The exact start and inclusive end decide whether a UTC day contributes.
// Keep those bounds at both response-cache layers, even at midnight.
func (p *Proxy) shortLabelRequestScope(endpoint, orgID string, r *http.Request) string {
	if endpoint != "labels" || r == nil || !p.metadataInventoryEnabled() {
		return ""
	}
	return p.shortLabelCacheScope(orgID, lokiLabelStartToVL(r.FormValue("start")), lokiLabelEndToVL(r.FormValue("end")))
}

func (p *Proxy) shortLabelCacheScope(orgID, start, end string) string {
	a, b, ok := shortLabelWindow(start, end)
	if !ok {
		return ""
	}
	return p.labelDiscoveryScope(orgID, a, b, time.Now())
}

// shortLabelNames lists the preceding stream discovery window through
// the requested end, but only on UTC days with stream labels in the actual
// request. A cached enclosing hour cannot prove activity. Keep the two
// reads disjoint so a refresh reuses every sealed piece of either interval.
// The discovery cache itself is not suitable: it omits translated names,
// lacks the credential scope and uses a different end.
func (p *Proxy) shortLabelNames(ctx context.Context, path string, params url.Values, now time.Time, start, end int64) ([]vlValueHits, error) {
	read := func(a, b int64) ([]vlValueHits, error) {
		return p.fetchListingWindow(ctx, path, withTimeRange(params, a, b), now, false)
	}
	if p.labelDiscoveryScope(getOrgID(ctx), start, end, now) != shortLabelKeyVersion {
		return read(start, end)
	}
	// The supplied VL end is exclusive, one millisecond beyond the
	// requested Loki end. Preserve its alignment for the earlier edge.
	recent := end - int64(time.Millisecond+streamLabelNamesWindow)
	const day = int64(24 * time.Hour)
	var parts [][]vlValueHits
	for lo := start; lo < end; {
		midnight := lo - lo%day
		hi := min64(end, midnight+day)
		a := max64(recent, midnight)
		// Prefer a complete five-minute bucket across the start over
		// reading up to five separate one-minute pieces. First look
		// for activity inside the requested interval after that boundary.
		// Leave room for one full bucket on both sides so small moves
		// keep both intervals eligible for incremental reads.
		const minSide = int64(metadataInventoryMinWindow + metadataInventoryFineBucket)
		split := lo
		if lo-a >= minSide && hi-lo >= minSide {
			split = ceilToStep(lo, int64(metadataInventoryFineBucket))
		}
		exact, err := read(split, hi)
		if err != nil {
			return nil, err
		}
		if len(exact) == 0 && split > lo {
			// A sparse stream may exist only at the very start. Check
			// that slice alone before including any earlier names.
			exact, err = read(lo, split)
			if err != nil {
				return nil, err
			}
			split = lo
		}
		if len(exact) > 0 {
			parts = append(parts, exact)
			if a < split {
				before, err := read(a, split)
				if err != nil {
					return nil, err
				}
				parts = append(parts, before)
			}
		}
		lo = hi
	}
	return p.mergeInventoryListing(ctx, path, parts)
}
