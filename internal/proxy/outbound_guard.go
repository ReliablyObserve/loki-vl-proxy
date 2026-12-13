package proxy

import (
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"slices"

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
// the live tail use the recipient profile; the cold tier, whose engine release the proxy
// does not know, requires the legacy guard. Translation already uses a profile safe for every configured
// recipient before any cache key is built. This boundary also guards replayed texts and tombstone filters.
func guardOutboundQuery(params url.Values, exactRegexps bool) url.Values {
	query := params.Get("query")
	guarded := logsql.GuardReservedFieldCase(query)
	regexpGuard := logsql.GuardRegexpNewlines
	if exactRegexps {
		regexpGuard = logsql.GuardRegexpExact
	}
	guarded = regexpGuard(guarded)
	extras := exactExtraFilters(params["extra_filters"], exactRegexps)
	if len(guarded) > vlDefaultMaxQueryLen {
		if rest, extra := logsql.SplitRegexpFilter(guarded, vlDefaultMaxQueryLen); extra != "" {
			guarded = rest
			if extras == nil {
				extras = slices.Clone(params["extra_filters"])
			}
			extras = append(extras, extra)
		}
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

// Normalize before joining an in-flight read. A caller's key may have been built from a pre-guard query;
// only those changed reads need an additional identity, leaving ordinary coalescing keys untouched.
func (p *Proxy) guardCoalescedQuery(key string, params url.Values) (string, url.Values) {
	guarded := guardOutboundQuery(params, p.exactRegexps())
	if guarded.Get("query") == params.Get("query") && slices.Equal(guarded["extra_filters"], params["extra_filters"]) {
		return key, guarded
	}
	sum := sha256.Sum256([]byte(guarded.Encode()))
	return key + ":outbound:" + hex.EncodeToString(sum[:]), guarded
}

// exactExtraFilters is filters (the extra_filters a read carries: a delete's tombstones, which a replica without
// the gate, or a disk or peer entry, may have written with an inexact regexp) with each regexp filter in the exact
// form, or nil when none changes.
func exactExtraFilters(filters []string, legacy bool) []string {
	var out []string
	for i, f := range filters {
		g := logsql.GuardRegexpExtraFilter(f, legacy)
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
