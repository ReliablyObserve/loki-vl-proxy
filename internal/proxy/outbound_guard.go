package proxy

import (
	"net/url"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// guardOutboundQuery is the last step of every request that carries a LogsQL query to VictoriaLogs: the hot backend's
// GET and POST (vlGetInner, vlPostHTTP, so every endpoint, probe and coalesced or cached fetch), the live tail and
// the cold tier (ColdGet, coldRequest). It runs logsql.GuardReservedFieldCase on the query arg: a filter on a field
// named _time, _stream or _stream_id in another letter case is rewritten to the copy-pipe form VictoriaLogs reads
// back from its own print, so no query the proxy sends makes VictoriaLogs' clone of it fail and the process restart
// (VictoriaMetrics/VictoriaLogs#1942). Any other query, the common case, is passed on as it is: params itself,
// with no copy and no allocation. TestEveryBackendSenderGuardsItsQuery holds every sender to it.
//
// With exactRegexps (a VictoriaLogs release before v1.56.0: the capability gate vl.regexp_re2_exact off) it also runs
// logsql.GuardRegexpExact, which writes every regexp filter of a shape that release's matcher reads unlike RE2 (Loki's
// engine) in a form it matches exactly. The translation already writes them so under the gate (Caps.ExactRegexps,
// the lowering and exactTranslation), so every key is built from the text sent; this is the backstop for a text
// written elsewhere, and it also guards each extra_filters value (a delete's tombstone filter). The hot backend and
// the live tail pass the gate; the cold tier, whose engine release the proxy
// does not know, passes false: it gets the translation's text, written exact while the hot gate is off (the exact
// forms keep the rows RE2 keeps on every release), and otherwise as written.
func guardOutboundQuery(params url.Values, exactRegexps bool) url.Values {
	query := params.Get("query")
	guarded := logsql.GuardReservedFieldCase(query)
	var extras []string
	if exactRegexps {
		guarded = logsql.GuardRegexpExact(guarded)
		extras = exactExtraFilters(params["extra_filters"])
	}
	if guarded == query && extras == nil {
		return params
	}
	out := make(url.Values, len(params))
	for k, v := range params {
		out[k] = v
	}
	if guarded != query {
		out["query"] = []string{guarded}
	}
	if extras != nil {
		out["extra_filters"] = extras
	}
	return out
}

// exactExtraFilters is filters (the extra_filters a read carries: a delete's tombstones, which a replica without
// the gate, or a disk or peer entry, may have written with an inexact regexp) with each regexp filter in the exact
// form, or nil when none changes.
func exactExtraFilters(filters []string) []string {
	var out []string
	for i, f := range filters {
		g := logsql.GuardRegexpExact(f)
		if g == f {
			continue
		}
		if out == nil {
			out = append([]string(nil), filters...)
		}
		out[i] = g
	}
	return out
}
