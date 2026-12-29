package main

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Options are the parts of a request the comparison needs beyond the facets.
type Options struct {
	Tolerance float64
	Subset    bool
	// Limit is the request's line limit (Loki's 100 when the log query names none, 0 for other requests) and
	// Forward its direction: an answer that hits the limit is compared up to the timestamp both sides hold whole.
	Limit   int
	Forward bool
	// Patterns marks a /patterns answer, whose first and last sample buckets cover part of the window.
	Patterns bool
	// Rank is the query's outermost topk or bottomk, for the ranked_values facet.
	Rank *RankSpec
	// MaskErrorSeries (compare.values.mask_error_series) masks the series labels of a pipeline error's text before
	// the error compares: Loki names a sample series of its own choosing, another one on the same request, so the
	// text compares exactly except the labels inside `for series: '{...}'`.
	MaskErrorSeries bool
}

// OptionsOf reads the comparison options of a probe's resolved request.
func OptionsOf(p Probe, query map[string][]string) Options {
	o := Options{Tolerance: tolerance(p), Subset: p.Mode == "subset"}
	o.MaskErrorSeries, _ = p.Values["mask_error_series"].(bool)
	get := func(k string) string {
		if v := query[k]; len(v) > 0 {
			return v[0]
		}
		return ""
	}
	switch p.Path {
	case "/loki/api/v1/query_range", "/loki/api/v1/query":
		o.Rank = RankOf(get("query"))
		o.Limit = 100
		if n, err := strconv.Atoi(get("limit")); err == nil && n > 0 {
			o.Limit = n
		}
		o.Forward = get("direction") == "forward"
	case "/loki/api/v1/patterns":
		o.Patterns = true
	}
	return o
}

// tsLess orders two timestamps written as integers (nanoseconds as strings, seconds as numbers).
func tsLess(a, b any) bool {
	x, y := tsText(a), tsText(b)
	if len(x) != len(y) {
		return len(x) < len(y)
	}
	return x < y
}

func tsText(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	}
	return canonical(v)
}

func entry(v any) (ts any, line string, ok bool) {
	e, isList := v.([]any)
	if !isList || len(e) < 2 {
		return nil, "", false
	}
	line, _ = e[1].(string)
	return e[0], line, true
}

// sortStreams orders every stream's entries as Loki defines their equality: by timestamp, ties by line. The
// order Loki returns lines of one timestamp in carries no meaning.
func (p parsed) sortStreams() {
	for _, item := range p.result() {
		m, _ := item.(map[string]any)
		values, _ := m["values"].([]any)
		if m["stream"] == nil || len(values) < 2 {
			continue
		}
		sort.SliceStable(values, func(i, j int) bool {
			ti, li, _ := entry(values[i])
			tj, lj, _ := entry(values[j])
			if tsLess(ti, tj) {
				return true
			}
			if tsLess(tj, ti) {
				return false
			}
			return li < lj
		})
	}
}

// streamEntries counts a log answer's entries and finds its edge timestamp: the oldest for a backward query,
// the newest for a forward one, where the line limit cut the answer.
func (p parsed) streamEntries(forward bool) (int, any) {
	n := 0
	var edge any
	for _, item := range p.result() {
		if field(item, "stream") == nil {
			continue
		}
		values, _ := field(item, "values").([]any)
		for _, v := range values {
			ts, _, ok := entry(v)
			if !ok {
				continue
			}
			n++
			if edge == nil || (forward && tsLess(edge, ts)) || (!forward && tsLess(ts, edge)) {
				edge = ts
			}
		}
	}
	return n, edge
}

// keepEntries drops every entry at or beyond the cut, and the streams it leaves empty.
func (p parsed) keepEntries(keep func(ts any) bool) {
	data, _ := field(p.doc, "data").(map[string]any)
	result, _ := data["result"].([]any)
	if data == nil || result == nil {
		return
	}
	kept := result[:0]
	for _, item := range result {
		m, _ := item.(map[string]any)
		values, isList := m["values"].([]any)
		if m["stream"] == nil || !isList {
			kept = append(kept, item)
			continue
		}
		var in []any
		for _, v := range values {
			if ts, _, ok := entry(v); ok && keep(ts) {
				in = append(in, v)
			}
		}
		if len(in) > 0 {
			m["values"] = in
			kept = append(kept, m)
		}
	}
	data["result"] = kept
}

// limitCounts are the line counts of two log answers when exactly one of them reached the line limit: that
// answer is cut at the limit and the other is not, so the answers are compared whole and the counts are
// reported with the difference.
type limitCounts struct {
	loki, proxy, limit int
}

// text says a side's count against the limit.
func (c limitCounts) text(n int) string {
	if n >= c.limit {
		return fmt.Sprintf("%d lines (at the limit %d)", n, c.limit)
	}
	return fmt.Sprintf("%d lines (under the limit %d)", n, c.limit)
}

// trimLimitEdge compares two log answers that both reached the line limit up to the timestamp both hold whole:
// lines of the timestamp the limit cut at may be any of that timestamp's lines. When only one side reached the
// limit the other answer is complete (or short), so nothing is cut: the extra lines the limit-reaching side holds
// are a difference in the count of lines, not an edge to trim, and the counts are returned to be reported.
func trimLimitEdge(l, p parsed, o Options) *limitCounts {
	if o.Limit <= 0 {
		return nil
	}
	nl, el := l.streamEntries(o.Forward)
	np, ep := p.streamEntries(o.Forward)
	if (nl >= o.Limit) != (np >= o.Limit) {
		return &limitCounts{loki: nl, proxy: np, limit: o.Limit}
	}
	if nl < o.Limit || el == nil || ep == nil {
		return nil
	}
	// Backward answers are cut at their oldest timestamp, forward ones at their newest: keep what lies on the
	// near side of the more restrictive of the two cuts.
	cut := el
	if o.Forward == tsLess(ep, el) {
		cut = ep
	}
	keep := func(ts any) bool {
		if o.Forward {
			return tsLess(ts, cut)
		}
		return tsLess(cut, ts)
	}
	l.keepEntries(keep)
	p.keepEntries(keep)
	return nil
}

// withLimitCounts puts the line counts in front of the entry and data differences of an answer pair where one side
// reached the limit and the other did not.
func withLimitCounts(diffs []Difference, c *limitCounts) []Difference {
	if c == nil {
		return diffs
	}
	for i, d := range diffs {
		if d.Facet == facetEntries || d.Facet == facetData {
			diffs[i].Loki = c.text(c.loki) + ": " + d.Loki
			diffs[i].Proxy = c.text(c.proxy) + ": " + d.Proxy
		}
	}
	return diffs
}

// bucketsOf are the sample buckets of a patterns answer, in order.
func (p parsed) bucketsOf() []any {
	seen := map[string]any{}
	list, _ := field(p.doc, "data").([]any)
	for _, item := range list {
		samples, _ := field(item, "samples").([]any)
		for _, s := range samples {
			if pair, _ := s.([]any); len(pair) == 2 {
				seen[tsText(pair[0])] = pair[0]
			}
		}
	}
	out := make([]any, 0, len(seen))
	for _, ts := range seen {
		out = append(out, ts)
	}
	sort.Slice(out, func(i, j int) bool { return tsLess(out[i], out[j]) })
	return out
}

// patternRange is the open range of buckets both sides are compared over: without the first and last bucket either
// side holds (they cover part of the window), and from where Loki has mined on, which may be later than the proxy,
// whose patterns need no ingester that saw the lines. A proxy that starts more than a bucket after Loki, or where one
// side ends more than a bucket before the other, lacks data: that is not cut away.
func patternRange(l, p parsed) (low, high any) {
	bl, bp := l.bucketsOf(), p.bucketsOf()
	if len(bl) == 0 || len(bp) == 0 {
		return nil, nil
	}
	low, high = bl[0], bl[len(bl)-1]
	if fp := bp[0]; tsLess(low, fp) && len(bl) > 1 && !tsLess(bl[1], fp) {
		low = fp
	}
	lp := bp[len(bp)-1]
	switch {
	case tsLess(lp, high) && len(bl) > 1 && !tsLess(lp, bl[len(bl)-2]):
		high = lp
	case tsLess(high, lp) && len(bp) > 1 && tsLess(high, bp[len(bp)-2]):
		high = lp
	}
	return low, high
}

// cutStart is Loki's first mined bucket when the proxy's patterns start more than a bucket before it (the answers are
// compared from there on), else nil.
func cutStart(l, p parsed) any {
	bl, bp := l.bucketsOf(), p.bucketsOf()
	if len(bl) == 0 || len(bp) < 2 || !tsLess(bp[1], bl[0]) {
		return nil
	}
	return bl[0]
}

// patternCut says from when a patterns answer is compared, when that is later than the proxy's first bucket, and
// which of the proxy's patterns are left out for the cut (cutBelowMinLines).
func patternCut(loki, proxy Answer) string {
	l, p := parse(loki), parse(proxy)
	at := cutStart(l, p)
	if at == nil {
		return ""
	}
	out := fmt.Sprintf("patterns are compared after %s, Loki's first mined bucket; the proxy's start at %s and its earlier samples are not compared",
		tsText(at), tsText(p.bucketsOf()[0]))
	if left := cutBelowMinLines(l, p); len(left) > 0 {
		names := make([]string, 0, len(left))
		for _, c := range left {
			names = append(names, fmt.Sprintf("%s (%g of %g lines)", c.key, c.after, c.total))
		}
		out += fmt.Sprintf("; the proxy's patterns of at least %d lines with fewer from that bucket on, which Loki by the same rule "+
			"could not answer from the lines it mined, are not compared: %s", patternMinLines, strings.Join(names, ", "))
	}
	return out
}

// patternMinLines is the fewest lines a pattern holds in the range for Loki to answer it: Loki's observed behaviour (a
// pattern of 29 lines in the range is left out, one of 30 answered), the rule both sides' answers follow.
const patternMinLines = 30

// patternKey is a pattern of an answer without its samples: the pattern and its level.
func patternKey(item any) string {
	m, _ := item.(map[string]any)
	key := map[string]any{}
	for k, v := range m {
		if k != "samples" {
			key[k] = v
		}
	}
	return canonical(key)
}

// cutPattern is a pattern of the proxy's that the cut takes below the 30-line rule: its key (patternKey), its lines at
// or after Loki's first mined bucket and its lines in all.
type cutPattern struct {
	key          string
	after, total float64
}

// cutBelowMinLines are the proxy's patterns that Loki does not answer and that the cut takes
// below the 30-line rule: the proxy answers them with at least patternMinLines lines, fewer of which lie at or after
// Loki's first mined bucket. Loki mined no line before that bucket, so by the same rule it could not answer them. A
// pattern under the rule in all is the proxy's own difference and stays; Loki's patterns are never touched.
func cutBelowMinLines(l, p parsed) []cutPattern {
	at := cutStart(l, p)
	if at == nil {
		return nil
	}
	lokis := map[string]bool{}
	lokiList, _ := field(l.doc, "data").([]any)
	for _, item := range lokiList {
		lokis[patternKey(item)] = true
	}
	var out []cutPattern
	list, _ := field(p.doc, "data").([]any)
	for _, item := range list {
		key := patternKey(item)
		if lokis[key] {
			continue
		}
		total, after := 0.0, 0.0
		samples, _ := field(item, "samples").([]any)
		for _, s := range samples {
			if pair, _ := s.([]any); len(pair) == 2 {
				n, _ := number(pair[1])
				total += n
				if !tsLess(pair[0], at) {
					after += n
				}
			}
		}
		if total >= patternMinLines && after < patternMinLines {
			out = append(out, cutPattern{key: key, after: after, total: total})
		}
	}
	return out
}

// dropPatterns removes the patterns cutBelowMinLines named from an answer.
func (p parsed) dropPatterns(named []cutPattern) {
	if len(named) == 0 {
		return
	}
	drop := map[string]bool{}
	for _, c := range named {
		drop[c.key] = true
	}
	data, _ := p.doc.(map[string]any)
	list, _ := data["data"].([]any)
	var kept []any
	for _, item := range list {
		if !drop[patternKey(item)] {
			kept = append(kept, item)
		}
	}
	if data != nil && list != nil {
		data["data"] = kept
	}
}

// byTotal reports whether a patterns answer lists its patterns by their total, highest first, as Loki does.
func (p parsed) byTotal() bool {
	last := math.Inf(1)
	list, _ := field(p.doc, "data").([]any)
	for _, item := range list {
		total := 0.0
		samples, _ := field(item, "samples").([]any)
		for _, s := range samples {
			if pair, _ := s.([]any); len(pair) == 2 {
				n, _ := number(pair[1])
				total += n
			}
		}
		if total > last {
			return false
		}
		last = total
	}
	return true
}

// sortPatterns orders the patterns of an answer by their text: for answers whose own order was proven (byTotal).
func (p parsed) sortPatterns() {
	if data, _ := p.doc.(map[string]any); data != nil {
		if _, ok := data["data"].([]any); ok {
			data["data"] = sortedSet(data["data"])
		}
	}
}

// trimPatternEdges keeps the samples of both sides inside patternRange, and drops the patterns with none.
func trimPatternEdges(l, p parsed) {
	low, high := patternRange(l, p)
	if low == nil {
		return
	}
	for _, side := range []parsed{l, p} {
		data, _ := side.doc.(map[string]any)
		list, _ := data["data"].([]any)
		var kept []any
		for _, item := range list {
			m, _ := item.(map[string]any)
			samples, _ := m["samples"].([]any)
			var in []any
			for _, s := range samples {
				if pair, _ := s.([]any); len(pair) == 2 && tsLess(low, pair[0]) && tsLess(pair[0], high) {
					in = append(in, s)
				}
			}
			if len(in) > 0 {
				m["samples"] = in
				kept = append(kept, m)
			}
		}
		if data != nil && list != nil {
			data["data"] = kept
		}
	}
}

// CompareWith compares two answers on the facets with the request's options: entries in Loki's order of
// equality, a limit-cut answer up to the timestamp both sides hold whole, patterns without their edge buckets.
func CompareWith(facets []string, loki, proxy Answer, o Options) []Difference {
	l, p := parse(loki), parse(proxy)
	if o.MaskErrorSeries {
		l.maskErrorSeries()
		p.maskErrorSeries()
	}
	l.sortStreams()
	p.sortStreams()
	counts := trimLimitEdge(l, p, o)
	if o.Patterns {
		// Each side lists its patterns by their total, and patterns of one total in no fixed order (Loki changes it
		// between two reads). Once both orders are proven to be by total, the patterns compare as a set.
		ordered := l.byTotal() && p.byTotal()
		below := cutBelowMinLines(l, p)
		trimPatternEdges(l, p)
		p.dropPatterns(below)
		if ordered {
			l.sortPatterns()
			p.sortPatterns()
		}
	}
	var ranked bool
	rest := make([]string, 0, len(facets))
	for _, f := range facets {
		if f == facetRanked {
			ranked = true
			continue
		}
		rest = append(rest, f)
	}
	out := compareParsed(rest, l, p, loki.Status, proxy.Status, o.Tolerance, o.Subset)
	out = withLimitCounts(out, counts)
	if !ranked {
		return out
	}
	if o.Rank == nil {
		// Not a topk or bottomk answer: nothing is tied, so the values compare as they are.
		return append(out, compareParsed([]string{facetValues}, l, p, loki.Status, proxy.Status, o.Tolerance, o.Subset)...)
	}
	if msg := RankedDifference(loki, proxy, o.Rank); msg != "" {
		out = append(out, Difference{Facet: facetRanked, Loki: "the ranked values of every step and the series above the cutoff", Proxy: clip(msg)})
	}
	return out
}

// pipelineSeries is the series labels of a pipeline error: `pipeline error: 'SampleExtractionErr' for series:
// '{...}'.` The labels may hold quotes and braces; they end at the first quote that closes the brace and is
// followed by the sentence's end.
var pipelineSeries = regexp.MustCompile(`(?s)(for series: ')\{.*?\}('\.?(?:\n|$))`)

// maskPipelineSeries replaces the series labels of every pipeline error in text.
func maskPipelineSeries(text string) string {
	return pipelineSeries.ReplaceAllString(text, "${1}{...}${2}")
}

// maskErrorSeries masks the series labels in the answer's error text, whether it is plain text or the error
// field of a JSON answer.
func (p *parsed) maskErrorSeries() {
	p.text = maskPipelineSeries(p.text)
	if m, ok := p.doc.(map[string]any); ok {
		for _, k := range []string{"error", "message"} {
			if s, ok := m[k].(string); ok {
				m[k] = maskPipelineSeries(s)
			}
		}
	}
}
