package proxy

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The line read of the logfmt series identity (lower.LogfmtIdentityLineStats): one stats read per bucket grid groups
// the rows by stream, stored level, stored detected_level and line, and each group is named once with Loki's logfmt
// reader (logfmtIdentityRowLabels), as the screened route names the rows it reads again. Where the selection stores no
// other field (rootStoredFieldsHeld) those four are everything a row's series depends on, so every group is named as
// Loki names its rows, with no unpack and no screen in VictoriaLogs. Groups that name one series are summed, the series
// limit is held on the merged series, and a group whose line names __error__ answers Loki's pipeline error.
//
// The read costs a group per distinct line of a bucket. Before it, a bounded count of the distinct groups of the span
// the stats extent cache does not hold (lower.LogfmtIdentityLineBound), added to the distinct groups it holds in the
// window, proves the assembled read holds at most the series limit of them (an upper bound: a group in both counts
// twice); a window with more (lines that differ while naming fewer series, such as text without pairs), a request
// without a series limit, or a bound that could not be read is answered by the screened read instead.

// logfmtIdentityLineOp names the line read's decisions in the internal operation metrics.
const logfmtIdentityLineOp = "logfmt_identity_line_read"

// logfmtIdentityHeld is a span (from, to] whose stored fields the listings proved held (rootStoredFieldsHeld); the
// zero value holds none.
type logfmtIdentityHeld struct{ from, to time.Time }

// covers reports whether the span (from, to] lies within the proved one.
func (h logfmtIdentityHeld) covers(from, to time.Time) bool {
	return !h.to.IsZero() && !from.Before(h.from) && !to.After(h.to)
}

// logfmtIdentitySpan is the span (from, to] of a read's window its stats extent cache does not hold; read is false
// for a window it holds whole (logfmtIdentityUncovered).
type logfmtIdentitySpan struct {
	from, to time.Time
	read     bool
}

// smaller reports whether s leaves less of the window to read than o.
func (s logfmtIdentitySpan) smaller(o logfmtIdentitySpan) bool {
	switch {
	case !o.read:
		return false
	case !s.read:
		return true
	}
	return s.to.Sub(s.from) < o.to.Sub(o.from)
}

// fetchLogfmtIdentityLines answers the window (fetchStart, fetchEnd] with the line read. done is false when the
// screened read answers it instead, with the span the listings already proved (the screened read does not list it
// again); ok is false (with done) for a window the route does not answer. A window the screened read's extent cache
// holds more of than the line read's (screened, its span still to read) stays with the screened read, so a window
// the bound once sent there is not listed and bounded again on every request.
func (p *Proxy) fetchLogfmtIdentityLines(ctx context.Context, plan *queryplan.Plan, spec bareParserMetricCompatSpec, fetchStart, fetchEnd time.Time, bucket time.Duration, bytesFunc bool, screened logfmtIdentitySpan) (series map[string]manualSeriesSamples, ok, done bool, held logfmtIdentityHeld, err error) {
	limit := p.resolvedMaxStatsQuerySeries(ctx)
	if limit <= 0 {
		p.recordLogfmtIdentityLine("unbounded", time.Time{})
		return nil, false, false, held, nil
	}
	selector, err := p.logfmtIdentitySelector(ctx, plan)
	if err != nil {
		return nil, false, false, held, nil
	}
	params := url.Values{}
	params.Set("query", logfmtIdentityLineText(selector, lower.LogfmtIdentityLineStats()...))
	setSlidingStatsRangeParams(params, fetchStart, fetchEnd, bucket)
	// As the screened read: the listings and the bound read only what the stats extent cache does not hold.
	from, to, read, heldGroups := p.logfmtIdentityUncoveredGroups(ctx, params, fetchStart, fetchEnd)
	if read && screened.smaller(logfmtIdentitySpan{from, to, read}) {
		p.recordLogfmtIdentityLine("screened_held", time.Time{})
		return nil, false, false, held, nil
	}
	// The groups the extent cache holds in the window count against the limit with the uncovered span's: tails each
	// within it cannot grow the assembled read past it. A window held whole was bounded when its buckets were read, by
	// windows of their own: held past the limit together, it is the screened read's.
	if heldGroups > limit {
		p.recordLogfmtIdentityLine("screened", time.Time{})
		return nil, false, false, held, nil
	}
	if read {
		// The listings and the bound read at once: neither needs the other's answer, and a bound read for a window the
		// listings turn away is a count that stops at the limit.
		started := time.Now()
		budget := limit - heldGroups
		type bound struct{ within, known bool }
		bounded := make(chan bound, 1)
		go func() {
			within, known := p.logfmtIdentityLinesWithin(ctx, logfmtIdentityLineText(selector, lower.LogfmtIdentityLineBound(budget)...), from, to, budget)
			bounded <- bound{within, known}
		}()
		stored := p.rootStoredFieldsHeld(ctx, params.Get("query"), from, to, "")
		b := <-bounded
		if !stored {
			return nil, false, true, held, nil
		}
		held = logfmtIdentityHeld{from, to}
		within, known := b.within, b.known
		switch {
		case !known:
			p.recordLogfmtIdentityLine("bound_failed", started)
			return nil, false, false, held, nil
		case !within:
			p.recordLogfmtIdentityLine("screened", started)
			return nil, false, false, held, nil
		}
		p.recordLogfmtIdentityLine("line", started)
	}
	resp, err := p.vlPost(ctx, "/select/logsql/stats_query_range", params)
	if err != nil {
		return nil, true, true, held, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, true, true, held, p.redactedBackendStatusError("stats_query_range", resp.StatusCode, body)
	}
	const maxBytes = 64 << 20
	body, err := readBodyLimited(resp.Body, maxBytes)
	if err != nil {
		return nil, true, true, held, err
	}
	v, err := fj.ParseBytes(body)
	if err != nil {
		return nil, true, true, held, fmt.Errorf("parse stats_query_range: %w", err)
	}
	if status := string(v.GetStringBytes("status")); status != "success" {
		return nil, true, true, held, fmt.Errorf("stats_query_range non-success status: %s", status)
	}
	namer := p.newRootNamer(ctx, nil, spec)
	defer namer.close()
	series, err = logfmtIdentityLineSeries(ctx, namer, p.newLogRowLevels(), v.GetArray("data", "result"), fetchStart, bucket, bytesFunc, limit)
	if err != nil {
		return nil, true, true, held, err
	}
	series, err = capBucketSeriesForRequest(ctx, series, limit)
	return series, true, true, held, err
}

// logfmtIdentityLineSeries names the groups of a line read and sums the buckets of the groups that name one series:
// a group's sample is its rows, or for a bytes function its rows times its line's bytes (the group's lines are one
// line). Every group a line names without __error__ is named first, with the series limit held on each new series; a
// group whose line names __error__ then answers Loki's pipeline error, the earliest such group's series named in it.
func logfmtIdentityLineSeries(ctx context.Context, namer *rootNamer, rowLevels logRowLevels, results []*fj.Value, fetchStart time.Time, bucket time.Duration, bytesFunc bool, limit int) (map[string]manualSeriesSamples, error) {
	series := make(map[string]manualSeriesSamples)
	var errored map[string]string
	erroredAt := int64(math.MaxInt64)
	for _, res := range results {
		entry, line := logfmtIdentityLineEntry(res.GetObject("metric"))
		labels := namer.logfmtIdentityRowLabels(entry, &rowLevels)
		values := res.GetArray("values")
		if labels[errorLabel] != "" {
			if at := firstBucketOf(values, fetchStart, bucket); at < erroredAt || at == erroredAt && canonicalLabelsKey(labels) < canonicalLabelsKey(errored) {
				errored, erroredAt = labels, at
			}
			continue
		}
		key := canonicalLabelsKey(labels)
		s, seen := series[key]
		if !seen {
			if err := seriesLimitCollecting(ctx, len(series), limit); err != nil {
				return nil, err
			}
			s.Metric = labels
		}
		for _, pair := range values {
			arr := pair.GetArray()
			if len(arr) < 2 {
				continue
			}
			ts, tsOK := snapSlidingBucketTimestamp(arr[0], fetchStart, bucket)
			rows, valErr := strconv.ParseFloat(string(arr[1].GetStringBytes()), 64)
			if !tsOK || valErr != nil || math.IsNaN(rows) || math.IsInf(rows, 0) || rows <= 0 {
				continue
			}
			value := rows
			if bytesFunc {
				value = rows * float64(len(line))
				s.PresentBuckets = append(s.PresentBuckets, ts)
			}
			s.Samples = append(s.Samples, rangeMetricSample{ts: ts, value: value})
		}
		series[key] = s
	}
	if errored != nil {
		return nil, lokiPipelineError(errored)
	}
	for key, s := range series {
		sort.Slice(s.Samples, func(i, j int) bool { return s.Samples[i].ts < s.Samples[j].ts })
		s.Samples = mergeEqualBucketSamples(s.Samples)
		s.PresentBuckets = uniqueSortedBuckets(s.PresentBuckets)
		series[key] = s
	}
	return series, nil
}

// logfmtIdentityLineEntry is a line read group's row as the exact reader reads one (logfmtIdentityRowLabels): its
// stream, stored level fields and line, each as encoding/json decodes the exact read's rows (vlJSONText), and the
// line's bytes as stored. VictoriaLogs stores a byte that is not UTF-8 as it came (a line pushed other than through
// JSON) and writes it into its JSON answers unchanged: the exact read's decoder reads it as U+FFFD, its length (the
// bytes of sum_len and of Loki) is the stored byte's.
func logfmtIdentityLineEntry(metric *fj.Object) (map[string]interface{}, []byte) {
	entry := make(map[string]interface{}, len(lower.LogfmtIdentityLineFields))
	var line []byte
	if metric == nil {
		return entry, nil
	}
	metric.Visit(func(k []byte, v *fj.Value) {
		switch name := string(k); name {
		case "_stream", "level", detectedLevelLabel, "_msg":
			raw := v.GetStringBytes()
			entry[name] = vlJSONText(raw)
			if name == "_msg" {
				line = raw
			}
		}
	})
	return entry, line
}

// vlJSONText is a string VictoriaLogs wrote into a JSON answer as encoding/json reads it: a byte that is not UTF-8 is
// U+FFFD, one for each such byte.
func vlJSONText(b []byte) string {
	if utf8.Valid(b) {
		return string(b)
	}
	var s strings.Builder
	s.Grow(len(b) + 8)
	for len(b) > 0 {
		r, n := utf8.DecodeRune(b)
		if r == utf8.RuneError && n == 1 {
			s.WriteRune(utf8.RuneError)
		} else {
			s.Write(b[:n])
		}
		b = b[n:]
	}
	return s.String()
}

// firstBucketOf is the earliest bucket of a group's values with rows, math.MaxInt64 for none.
func firstBucketOf(values []*fj.Value, fetchStart time.Time, bucket time.Duration) int64 {
	first := int64(math.MaxInt64)
	for _, pair := range values {
		if arr := pair.GetArray(); len(arr) >= 2 {
			if ts, ok := snapSlidingBucketTimestamp(arr[0], fetchStart, bucket); ok && ts < first {
				first = ts
			}
		}
	}
	return first
}

// uniqueSortedBuckets is buckets sorted, each once.
func uniqueSortedBuckets(buckets []int64) []int64 {
	if len(buckets) < 2 {
		return buckets
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i] < buckets[j] })
	out := buckets[:1]
	for _, b := range buckets[1:] {
		if b != out[len(out)-1] {
			out = append(out, b)
		}
	}
	return out
}

// logfmtIdentityLinesWithin reports whether the window (from, to] holds at most budget distinct groups of the line
// read, counted with the bounded count text (lower.LogfmtIdentityLineBound) as the bare root's series count is read
// (rateCounterStatsRow: the window's start is read too, which can only count more); known is false when the count
// could not be read.
func (p *Proxy) logfmtIdentityLinesWithin(ctx context.Context, text string, from, to time.Time, budget int) (within, known bool) {
	row, ok := p.rateCounterStatsRow(ctx, text, from, to)
	if !ok {
		return false, false
	}
	n, err := strconv.ParseInt(row[lower.LogfmtIdentityLineBoundAlias], 10, 64)
	if err != nil {
		return false, false
	}
	return n <= int64(budget), true
}

// recordLogfmtIdentityLine counts a decision of the line read: line, screened (more distinct lines than the budget),
// bound_failed, unbounded (no series limit).
func (p *Proxy) recordLogfmtIdentityLine(outcome string, started time.Time) {
	if p.metrics == nil {
		return
	}
	var took time.Duration
	if !started.IsZero() {
		took = time.Since(started)
	}
	p.metrics.RecordInternalOperation(logfmtIdentityLineOp, outcome, took)
}
