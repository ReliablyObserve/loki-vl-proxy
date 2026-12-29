package proxy

import (
	"net/http"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// windowBoundsResponseVersion fences the query_range answers of a log query
// cached before 2026-12-24 (registry semantics/query-range-window-last-nanosecond):
// a range read in windows lost the rows at each interior window's last
// nanosecond then. The window cache itself needs no fence: each of its entries
// holds the rows of [start, end) of the bounds in its key, and interior windows
// now name other bounds. A settled answer may be kept up to 168h
// (-cache-answer-settled-ttl-query-range), on disk and on peers, under a key
// that did not change, so the answer keys of the requests that could hold such
// a row do.
const windowBoundsResponseVersion = "@window-bounds-v1:"

// windowBoundsResponseKeyVersion is the fence of a query_range request whose
// query is a log query (a plan with a log selector at its root) over a range
// that is not empty: any such range may be split into windows
// (-query-range-split-interval). Metric queries and every other request keep
// their keys.
func windowBoundsResponseKeyVersion(r *http.Request, query string) string {
	if r == nil {
		return ""
	}
	startNs, endNs, ok := parseLokiTimeRangeToUnixNano(r.FormValue("start"), r.FormValue("end"))
	if !ok || endNs <= startNs {
		return ""
	}
	plan := resolvedPlan(query)
	if plan == nil {
		return ""
	}
	if _, logQuery := plan.Root.(*queryplan.LogSelect); !logQuery {
		return ""
	}
	return windowBoundsResponseVersion
}

// windowBoundsSiteFence is windowBoundsResponseKeyVersion at the query_range
// answer sites (the compat edge and the handler's cache), "" at the others.
func windowBoundsSiteFence(r *http.Request, query string, site responseKeySite) string {
	if site != responseKeyCompatQueryRange && site != responseKeyInnerQueryRange {
		return ""
	}
	return windowBoundsResponseKeyVersion(r, query)
}

// Keep the two adjacent log fences in one constant. A plain range read
// can return it directly, without allocating a builder for two versions.
func logRangeAnswerFence(r *http.Request, query string, site responseKeySite) string {
	cutoff := logCutoffFence(query, site)
	bounds := windowBoundsSiteFence(r, query, site)
	if cutoff != "" && bounds != "" {
		return logCutoffVersion + windowBoundsResponseVersion
	}
	return cutoff + bounds
}
