package proxy

import (
	"bufio"
	"bytes"
	"context"
	stdjson "encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// The logfmt series identity route: a log range function at the root over one bare `| logfmt`
// (lower.RootLogfmtIdentity) answers Loki's series, the stream, the stored detected_level and every key the parser
// extracts from each line.
//
// One stats read per bucket grid, with VictoriaLogs' detected_level chain ahead, groups the rows by the canonical value
// of their series (lower.LogfmtIdentityKeyPipes) and by the dirty-row screen's mark (lower.LogfmtIdentityDirty). A
// clean group is named from its canonical value (logfmtIdentityMetric). The rows the screen marks, and the rows of a
// group whose value the proxy marks (logfmtIdentityGroupDirty) or that the chain left without a level, are read again
// and named with Loki's logfmt reader (logfmtIdentityRowLabels), one sample each; the read is bounded by
// -manual-range-metric-row-limit. A line whose key names __error__ answers Loki's pipeline error. Clean and read rows
// that name one series are summed, and the series limit is held on the merged series.
//
// A selection whose rows carry other stored fields (structured metadata the canonical value does not hold), or no
// bucket grid, goes on to the routes after it.

// logfmtIdentityDirtyGroupFilterBytes packs the marked canonical values into the filters of the exact reads: one read
// names values of about this many bytes (VictoriaLogs refuses a query past -search.maxQueryLen, 16384 bytes by default,
// and the read's own text holds the level chain and the screen); the others go to further reads.
const logfmtIdentityDirtyGroupFilterBytes = 6 << 10

// tryLogfmtIdentityBuckets answers a range query the identity route serves and reports whether it wrote the answer.
func (p *Proxy) tryLogfmtIdentityBuckets(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64) bool {
	return p.serveLogfmtIdentity(w, r, start, originalQuery, spec, startNanos, endNanos, stepNanos, false)
}

// tryLogfmtIdentityInstant is tryLogfmtIdentityBuckets for an instant query at evalNanos: the one window
// (evalNanos-range, evalNanos], read as a single bucket, answered as a vector.
func (p *Proxy) tryLogfmtIdentityInstant(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, evalNanos int64) bool {
	return p.serveLogfmtIdentity(w, r, start, originalQuery, spec, evalNanos, evalNanos, int64(spec.rangeWindow), true)
}

func (p *Proxy) serveLogfmtIdentity(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64, instant bool) bool {
	// The request's own query too: a query the handler rewrote to one bare `| logfmt` (a working parser chosen for
	// the window, a stage that changes nothing) keeps the checks of the query it was.
	plan := p.logfmtIdentityPlan(originalQuery)
	if plan == nil || p.logfmtIdentityPlan(r.FormValue("query")) == nil {
		return false
	}
	ctx := r.Context()
	endpoint := "query_range"
	if instant {
		endpoint = "query"
	}
	series, ok, err := p.fetchLogfmtIdentityBuckets(ctx, plan, spec, startNanos, endNanos, stepNanos)
	if !ok {
		return false
	}
	var status int
	switch {
	case err != nil:
		status = p.fail(w, r, err)
	case instant:
		status = p.writeHitsInstantVector(w, spec.funcName, series, time.Unix(0, endNanos), spec.rangeWindow)
	default:
		status = p.writeHitsRangeMetricMatrix(w, spec.funcName, series, time.Unix(0, startNanos), time.Unix(0, endNanos), time.Duration(stepNanos), spec.rangeWindow)
	}
	elapsed := time.Since(start)
	p.recordRangeRequest(ctx, endpoint, unwrapRecordedStatus(ctx, status), elapsed)
	p.queryTracker.Record(endpoint, originalQuery, elapsed, status != http.StatusOK)
	return true
}

// logfmtIdentityPlan is the plan of a query the identity route answers (lower.RootLogfmtIdentity), with the typed
// lowering on and the Loki-compatible profile; nil for any other.
func (p *Proxy) logfmtIdentityPlan(query string) *queryplan.Plan {
	if !p.queryPlanLowering || !p.lokiCompatibleProfile() {
		return nil
	}
	if plan := resolvedPlan(query); lower.RootLogfmtIdentity(plan) {
		return plan
	}
	return nil
}

// logfmtIdentityBase is the text of the identity's read up to the canonical value: the stream selector as the
// lowering writes it (lower.LogfmtIdentitySelector), VictoriaLogs' detected_level chain, which gives a row without a
// stored level the one Loki's ingest gives it (as every route that groups by detected_level reads it), the screen and
// the canonical value, then more. keepStream keeps the row's stream for the exact read.
func (p *Proxy) logfmtIdentityBase(ctx context.Context, plan *queryplan.Plan, keepStream bool, more ...logsql.Pipe) (string, error) {
	lt := p.labelsFor(ctx)
	p.configMu.RLock()
	labelFn := translate.WithStreamLabels(lt.ToVL, nil)
	streamFields := p.streamFieldsMap
	p.configMu.RUnlock()
	prof := lt.withAliases(p.loweringProfile(labelFn, streamFields, p.logsqlCapabilities(), false))
	prof.ServiceNameStreamLabelOnly = p.serviceNameStreamLabelOnly
	selector, err := lower.LogfmtIdentitySelector(plan, prof)
	if err != nil {
		return "", err
	}
	return logfmtIdentityText(selector, keepStream, more...), nil
}

// logfmtIdentityText is the read's text after selector (logfmtIdentityBase).
func logfmtIdentityText(selector logsql.FilterExpr, keepStream bool, more ...logsql.Pipe) string {
	var b strings.Builder
	b.WriteString(logsql.Query{Filter: selector}.String())
	b.WriteByte(' ')
	b.WriteString(fullLevelChain())
	pipes := lower.LogfmtIdentityScreenPipes()
	if keepStream {
		pipes = append(pipes, logsql.PipeCopy{Pairs: [][2]string{{"_stream", lower.LogfmtIdentityStreamField}}})
	}
	pipes = append(pipes, lower.LogfmtIdentityKeyPipes()...)
	for _, pipe := range append(pipes, more...) {
		b.WriteByte(' ')
		b.WriteString(pipe.String())
	}
	return b.String()
}

// fetchLogfmtIdentityBuckets reads the buckets of every series of the identity: the samples carry their bucket's left
// edge, as fetchBareParserStatsBuckets' do. ok is false for a window the route does not answer.
func (p *Proxy) fetchLogfmtIdentityBuckets(ctx context.Context, plan *queryplan.Plan, spec bareParserMetricCompatSpec, evalStart, evalEnd, stepNs int64) (map[string]manualSeriesSamples, bool, error) {
	bucket, ok := slidingStatsBucket(time.Duration(stepNs), spec.rangeWindow)
	if !ok {
		return nil, false, nil
	}
	bytesFunc := spec.funcName == "bytes_over_time" || spec.funcName == "bytes_rate"
	statsText, err := p.logfmtIdentityBase(ctx, plan, false, lower.LogfmtIdentityStats(bytesFunc))
	if err != nil {
		return nil, false, nil
	}
	fetchStart := time.Unix(0, evalStart).Add(-spec.rangeWindow)
	fetchEnd := time.Unix(0, evalEnd)
	if !p.rootStoredFieldsHeld(ctx, statsText, fetchStart, fetchEnd, "") {
		return nil, false, nil
	}
	params := url.Values{}
	params.Set("query", statsText)
	setSlidingStatsRangeParams(params, fetchStart, fetchEnd, bucket)
	resp, err := p.vlPost(ctx, "/select/logsql/stats_query_range", params)
	if err != nil {
		return nil, true, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, true, p.redactedBackendStatusError("stats_query_range", resp.StatusCode, body)
	}
	const maxBytes = 64 << 20
	body, err := readBodyLimited(resp.Body, maxBytes)
	if err != nil {
		return nil, true, err
	}
	v, err := fj.ParseBytes(body)
	if err != nil {
		return nil, true, fmt.Errorf("parse stats_query_range: %w", err)
	}
	if status := string(v.GetStringBytes("status")); status != "success" {
		return nil, true, fmt.Errorf("stats_query_range non-success status: %s", status)
	}
	namer := p.newRootNamer(ctx, nil, spec)
	defer namer.close()
	series := make(map[string]manualSeriesSamples)
	dirtyGroups := map[string]bool{}
	anyDirty := false
	limit := p.resolvedMaxStatsQuerySeries(ctx)
	for _, res := range v.GetArray("data", "result") {
		metricObj := res.GetObject("metric")
		sid := string(metricObj.Get(dynamicSeriesHashLabel).GetStringBytes())
		if string(metricObj.Get(lower.LogfmtIdentityDirtyField).GetStringBytes()) == "1" {
			anyDirty = true
			continue
		}
		metric, clean := namer.logfmtIdentityGroupMetric(sid)
		if !clean {
			dirtyGroups[sid], anyDirty = true, true
			continue
		}
		key := canonicalLabelsKey(metric)
		entry, seen := series[key]
		if !seen {
			if err := seriesLimitCollecting(ctx, len(series), limit); err != nil {
				return nil, true, err
			}
			entry.Metric = metric
		}
		values := res.GetArray("values")
		if bytesFunc && string(metricObj.Get("__name__").GetStringBytes()) == "__sample_count" {
			addPresentBuckets(&entry, values, fetchStart, bucket)
			series[key] = entry
			continue
		}
		for _, pair := range values {
			arr := pair.GetArray()
			if len(arr) < 2 {
				continue
			}
			ts, tsOK := snapSlidingBucketTimestamp(arr[0], fetchStart, bucket)
			val, valErr := strconv.ParseFloat(string(arr[1].GetStringBytes()), 64)
			if !tsOK || valErr != nil || math.IsNaN(val) || math.IsInf(val, 0) {
				continue
			}
			entry.Samples = append(entry.Samples, rangeMetricSample{ts: ts, value: val})
		}
		series[key] = entry
	}
	if anyDirty {
		if err := p.readLogfmtIdentityRows(ctx, namer, plan, dirtyGroups, fetchStart, fetchEnd, bucket, bytesFunc, series, limit); err != nil {
			return nil, true, err
		}
	}
	for key, entry := range series {
		sort.Slice(entry.Samples, func(i, j int) bool { return entry.Samples[i].ts < entry.Samples[j].ts })
		entry.Samples = mergeEqualBucketSamples(entry.Samples)
		series[key] = entry
	}
	series, err = capBucketSeriesForRequest(ctx, series, limit)
	return series, true, err
}

// mergeEqualBucketSamples sums the samples of one bucket (sorted samples): groups that name one series, and read rows.
func mergeEqualBucketSamples(samples []rangeMetricSample) []rangeMetricSample {
	out := samples[:0]
	for _, s := range samples {
		if n := len(out); n > 0 && out[n-1].ts == s.ts {
			out[n-1].value += s.value
			continue
		}
		out = append(out, s)
	}
	return out
}

// logfmtIdentityGroupMetric names a clean group, ok false for a group whose rows are read again: a value the proxy
// marks (logfmtIdentityGroupDirty), or one the detected_level chain left without a level.
func (n *rootNamer) logfmtIdentityGroupMetric(value string) (map[string]string, bool) {
	if logfmtIdentityGroupDirty(value) {
		return nil, false
	}
	if parseStreamLabelsUncached(value)[detectedLevelLabel] == "" {
		return nil, false
	}
	return n.logfmtIdentityMetric(value), true
}

// readLogfmtIdentityRows reads the rows the screen or the group marks and adds each to the series Loki's logfmt reader
// names it with: one sample (its line's bytes for a bytes function) in the bucket that holds it.
func (p *Proxy) readLogfmtIdentityRows(ctx context.Context, namer *rootNamer, plan *queryplan.Plan, dirtyGroups map[string]bool, from, to time.Time, bucket time.Duration, bytesFunc bool, series map[string]manualSeriesSamples, limit int) error {
	rowLimit, err := p.manualMetricRowBudget()
	if err != nil {
		return err
	}
	values := make([]string, 0, len(dirtyGroups))
	for v := range dirtyGroups {
		values = append(values, v)
	}
	sort.Strings(values)
	r := &logfmtIdentityRowRead{namer: namer, rowLevels: p.newLogRowLevels(), from: from, to: to, bucket: bucket, bytesFunc: bytesFunc,
		series: series, limit: limit, rowLimit: rowLimit}
	// The rows the screen marks with the first batch of marked groups, then the other groups a batch per read
	// (logfmtIdentityDirtyGroupFilterBytes). The row bound counts every read's rows.
	marked := logsql.FilterExpr(logsql.FieldFilter{Field: lower.LogfmtIdentityDirtyField, Op: logsql.FieldOpExact, Value: "1"})
	for first := true; first || len(values) > 0; first = false {
		n, size := 0, 0
		for n < len(values) && (n == 0 || size+len(values[n]) <= logfmtIdentityDirtyGroupFilterBytes) {
			size += len(values[n])
			n++
		}
		batch := values[:n]
		values = values[n:]
		var any logsql.AnyOf
		if first {
			any = append(any, marked)
		}
		for _, v := range batch {
			any = append(any, logsql.FieldFilter{Field: dynamicSeriesHashLabel, Op: logsql.FieldOpExact, Value: v})
		}
		filter := logsql.FilterExpr(any)
		if len(any) == 1 {
			filter = any[0]
		}
		if err := p.readLogfmtIdentityBatch(ctx, plan, filter, r); err != nil {
			return err
		}
	}
	r.dedupePresence()
	return nil
}

// logfmtIdentityRowRead is the state of the exact read across its batches.
type logfmtIdentityRowRead struct {
	namer           *rootNamer
	rowLevels       logRowLevels
	from, to        time.Time
	bucket          time.Duration
	bytesFunc       bool
	series          map[string]manualSeriesSamples
	limit, rowLimit int
	rows            int
}

// readLogfmtIdentityBatch reads the rows filter keeps and adds each to its series.
func (p *Proxy) readLogfmtIdentityBatch(ctx context.Context, plan *queryplan.Plan, filter logsql.FilterExpr, r *logfmtIdentityRowRead) error {
	text, err := p.logfmtIdentityBase(ctx, plan, true, lower.LogfmtIdentityRowPipes(filter, r.rowLimit-r.rows+1)...)
	if err != nil {
		return err
	}
	params := url.Values{}
	params.Set("query", text)
	params.Set("start", r.from.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	params.Set("end", r.to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return p.redactedBackendStatusError("", resp.StatusCode, body)
	}
	limited := &io.LimitedReader{R: resp.Body, N: int64(p.limits().BufferedBackendBodyBytes) + 1}
	scanner := bufio.NewScanner(limited)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	namer, rowLevels, series, limit, rowLimit, bytesFunc := r.namer, &r.rowLevels, r.series, r.limit, r.rowLimit, r.bytesFunc
	anchor, size := r.from.UnixNano(), int64(r.bucket)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		r.rows++
		if r.rows > rowLimit {
			return manualRowLimitError(rowLimit)
		}
		var entry map[string]interface{}
		if err := stdjson.Unmarshal(line, &entry); err != nil {
			continue
		}
		tsNanos, ok := parseFlexibleUnixNanos(asString(entry["_time"]))
		if !ok {
			continue
		}
		msg, _ := entry["_msg"].(string)
		labels := namer.logfmtIdentityRowLabels(entry, rowLevels)
		if labels[errorLabel] != "" {
			return lokiPipelineError(labels)
		}
		key := canonicalLabelsKey(labels)
		s, seen := series[key]
		if !seen {
			if err := seriesLimitCollecting(ctx, len(series), limit); err != nil {
				return err
			}
			s.Metric = labels
		}
		// The bucket (L, L+size] that holds the row.
		k := (tsNanos - anchor - 1) / size
		if tsNanos-anchor-1 < 0 && (tsNanos-anchor-1)%size != 0 {
			k--
		}
		edge := anchor + k*size
		value := 1.0
		if bytesFunc {
			value = float64(len(msg))
			s.PresentBuckets = append(s.PresentBuckets, edge)
		}
		s.Samples = append(s.Samples, rangeMetricSample{ts: edge, value: value})
		series[key] = s
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if limited.N <= 0 {
		return errBodyTooLarge
	}
	return nil
}

// dedupePresence leaves each series one present mark per bucket.
func (r *logfmtIdentityRowRead) dedupePresence() {
	for key, s := range r.series {
		if len(s.PresentBuckets) < 2 {
			continue
		}
		sort.Slice(s.PresentBuckets, func(i, j int) bool { return s.PresentBuckets[i] < s.PresentBuckets[j] })
		out := s.PresentBuckets[:1]
		for _, b := range s.PresentBuckets[1:] {
			if b != out[len(out)-1] {
				out = append(out, b)
			}
		}
		s.PresentBuckets = out
		r.series[key] = s
	}
}
