package proxy

import (
	"net/http"
	"strings"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

const regexpExactResponseVersion = "@regexp-re2-exact-v2:"

// regexpExactResponseKeyVersion fences the answers of a query whose VictoriaLogs text the outbound guard
// (vl.regexp_re2_exact) now writes in an exact form, so answers cached before kept or dropped lines Loki does not:
//
//   - a regexp line filter (|~, !~ and their `or` alternatives) of a shape logsql.ExactRegexp rewrites;
//   - a pattern line filter with two captures or more, which lowers to such a regexp ((?s)a .+b .+);
//   - a selector regexp on a name VictoriaLogs reserves (_time, _stream, _stream_id in any case), which the proxy
//     sends as a stream filter.
//
// It is read by every Loki-facing key built from the LogQL query: the response keys (responseKeyFences), the canonical
// read keys (readKeyRegexpExactFence), detected_fields, detected_labels and the patterns autodetect key; a key
// builder that reads none is listed with why (TestRegexpExactKeyBuildersReadTheFence). The VictoriaLogs-facing keys
// (stats extents, VictoriaLogs answers, verdicts) are built from the LogsQL text, which the translation writes in the
// exact form under the gate (Caps.ExactRegexps), so they differ from the inexact text's by themselves.
//
// A custom label mapping may target a reserved stream field, so the legacy fast-path pattern classes are
// fenced even under ordinary raw label names. Reserved mappings additionally fence their routing namespace
// for newline-sensitive stream matchers. The tree is the memoised one the handler reads (sharedLogQLExpr),
// so every spelling of operators and strings is seen; a whole
// text screen (logsql.MayHoldInexactRegexpLogQL, no allocation) turns away the queries that cannot hold one.
func regexpExactResponseKeyVersion(query string) string {
	pattern := strings.Contains(query, "|>") || strings.Contains(query, "!>")
	if !pattern && (strings.IndexByte(query, '~') < 0 || !logsql.MayHoldInexactRegexpLogQL(query)) {
		return ""
	}
	expr, ok := sharedLogQLExpr(fenceVariablesResolved(query))
	if !ok || !exprHoldsInexactRegexp(expr) {
		return ""
	}
	return regexpExactResponseVersion
}

// exprHoldsInexactRegexp is whether the tree holds a construct regexpExactResponseKeyVersion fences.
func exprHoldsInexactRegexp(expr logqlpkg.Expr) bool {
	switch n := expr.(type) {
	case *logqlpkg.LogQuery:
		if n.Selector != nil {
			for _, m := range n.Selector.Matchers {
				if m.Op == logqlpkg.MatchRe || m.Op == logqlpkg.MatchNotRe {
					// A field mapping can name a reserved stream field even when the client's label
					// has an ordinary name. Fence that legacy pattern class independently of the mapping.
					if logsql.RegexpHasLegacyFastPath(m.Value, true) {
						return true
					}
					if regexpReservedField(m.Name) {
						if _, ok := logsql.ExactRegexp(m.Value, true); ok {
							return true
						}
					}
				}
			}
		}
		for _, stage := range n.Pipeline {
			if s, ok := stage.(*logqlpkg.LineFilterStage); ok && lineFilterInexact(s) {
				return true
			}
			if s, ok := stage.(*logqlpkg.LabelFilterStage); ok && labelFilterLegacyRegexp(s.Expr) {
				return true
			}
		}
		return false
	case *logqlpkg.RangeAggregation:
		return exprHoldsInexactRegexp(n.Inner)
	case *logqlpkg.VectorAggregation:
		return exprHoldsInexactRegexp(n.Inner)
	case *logqlpkg.BinOpExpr:
		return exprHoldsInexactRegexp(n.Left) || exprHoldsInexactRegexp(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Inner != nil && exprHoldsInexactRegexp(n.Inner)
	}
	return false
}

func labelFilterLegacyRegexp(e *logqlpkg.LabelFilterExpr) bool {
	if e == nil {
		return false
	}
	if e.Kind == logqlpkg.LabelFilterValueString && (e.Cmp == "=~" || e.Cmp == "!~") {
		if logsql.RegexpHasLegacyFastPath(e.Value, true) {
			return true
		}
		if regexpReservedField(e.Name) {
			_, changed := logsql.ExactRegexp(e.Value, true)
			return changed
		}
	}
	return labelFilterLegacyRegexp(e.Left) || labelFilterLegacyRegexp(e.Right)
}

// lineFilterInexact is whether a line filter, or one of its `or` alternatives, is a regexp ExactRegexp rewrites or a
// pattern with two captures or more.
func lineFilterInexact(s *logqlpkg.LineFilterStage) bool {
	values := append([]logqlpkg.LineFilterAlt{{Value: s.Value, IP: s.IP}}, s.Or...)
	for _, a := range values {
		if a.IP {
			continue
		}
		switch s.Op {
		case logqlpkg.LineFilterContainsPat, logqlpkg.LineFilterExcludePat:
			if strings.Count(a.Value, "<") >= 2 {
				return true
			}
		case logqlpkg.LineFilterMatchRe, logqlpkg.LineFilterExcludeRe:
			if _, ok := logsql.ExactRegexp(a.Value, false); ok {
				return true
			}
		}
	}
	return false
}

// readKeyRegexpExactFence is regexpExactResponseKeyVersion of a read request's query parameter: the fence of the
// canonical read keys (detected_field_values and the other reads keyed by their parameters), empty for a request
// without such a query, whose key is then the one it was.
func readKeyRegexpExactFence(r *http.Request) string {
	if r == nil {
		return ""
	}
	if r.Method == http.MethodPost {
		// Match the handler and readCacheRequestParams: a POST body takes precedence over the URL,
		// including an empty value and the valid fields of a partially malformed form.
		_ = r.ParseForm()
		return regexpExactResponseKeyVersion(r.Form.Get("query"))
	}
	raw := r.URL.RawQuery
	if rawMayHoldFenceMark(raw) {
		q := r.URL.Query().Get("query")
		if q == "" && r.Form != nil {
			q = r.Form.Get("query")
		}
		return regexpExactResponseKeyVersion(q)
	}
	// The URL's query holds no ~ and no > (raw or percent-encoded), so it fences nothing: it is not parsed. A form
	// is read when the URL has no query of its own.
	if r.Form == nil || rawHasQueryParam(raw) {
		return ""
	}
	return regexpExactResponseKeyVersion(r.Form.Get("query"))
}

// rawMayHoldFenceMark is whether a raw URL query may spell a ~ or a > (the marks regexpExactResponseKeyVersion needs
// before it reads a query): raw, or percent-encoded in either case.
func rawMayHoldFenceMark(raw string) bool {
	if strings.IndexByte(raw, '~') >= 0 || strings.IndexByte(raw, '>') >= 0 {
		return true
	}
	for i := strings.IndexByte(raw, '%'); i >= 0 && i+2 < len(raw); {
		if h := raw[i+1 : i+3]; strings.EqualFold(h, "7e") || strings.EqualFold(h, "3e") {
			return true
		}
		n := strings.IndexByte(raw[i+1:], '%')
		if n < 0 {
			break
		}
		i += 1 + n
	}
	return false
}

// rawHasQueryParam is whether a raw URL query has a non-empty query parameter spelled query=.
func rawHasQueryParam(raw string) bool {
	for raw != "" {
		var kv string
		kv, raw, _ = strings.Cut(raw, "&")
		if v, ok := strings.CutPrefix(kv, "query="); ok && v != "" {
			return true
		}
	}
	return false
}
