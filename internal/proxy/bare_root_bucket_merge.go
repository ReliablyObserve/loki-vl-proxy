package proxy

import (
	"context"
	stdjson "encoding/json"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// The bucket merge of a range function at the root of a query over an unwrapped label after a json or logfmt
// parser (first, last, avg, stddev and stdvar over time: lower.RootDynamicUnwrapIdentity).
//
// Loki's series of such a query are the stream, its level fields and every key the parser extracts, less the
// unwrapped one, so a line with a key of its own (a request id) is a series of its own. VictoriaLogs' stats group by
// named fields only, so the lowering (lower Profile RootIdentity) writes the canonical value of those fields into
// __lvp_sid (VictoriaLogs' set_stream_fields: the fields sorted by name, the empty ones left out) and the stats group
// by it. The value is not hashed: each series is an answer of its own, and its labels are read back from the value.
//
// A bucket then keeps the function's partial aggregate per series (unwrapBucketAgg: the row first and last pick, the
// sum and count of avg, the mean, count and deviation of stddev and stdvar), and the windows of Loki's evaluation
// (t-range, t] are merged from the buckets as every other unwrap function merges them (buildHitsRangeMetricMatrix).
// No raw row crosses the backend, so the read is bounded by the series the query has, not by the lines of the range.
//
// The read answers only what the raw evaluator would answer byte for byte; every other shape (a range shorter than
// the step, no bucket grid, a stored field the canonical value does not carry, two values that name one Loki series,
// a failed or oversized read) goes on to the raw evaluator as before.

// rootIdentityKey marks a translation that writes the root dynamic identity (lower Profile RootIdentity).
type rootIdentityKey struct{}

// rootIdentityFrom reports a context marked with rootIdentityKey.
func rootIdentityFrom(ctx context.Context) bool {
	marked, _ := ctx.Value(rootIdentityKey{}).(bool)
	return marked
}

// bareRootMergeFunc is the window evaluator's function of a bare range function the bucket merge serves, "" for any
// other.
func bareRootMergeFunc(funcName string) string {
	switch funcName {
	case "first_over_time":
		return "first"
	case "last_over_time":
		return "last"
	case "avg_over_time":
		return "avg"
	case "stddev_over_time":
		return "stddev"
	case "stdvar_over_time":
		return "stdvar"
	}
	return ""
}

// rootIdentityBase is the query the bucket stats read, from the lowered text of a root identity: the text up to and
// with its unwrap gate, which the stats pipes of collectRangeMetricHits follow. ok is false for a text that is not the
// lowering's root identity (the string translator's, say).
func rootIdentityBase(text string) (string, bool) {
	op, err := translator.DecodePhysical(text)
	if err != nil {
		return "", false
	}
	// stdvar_over_time is the deviation raised to the power of 2 by the proxy: its text is a binary operation around
	// the query, which the bucket stats do not read.
	if b, ok := op.(physical.Binary); ok {
		op = b.L
	}
	_, base, field, conv, _, ok := unwrapCountingRewrite(physical.Encode(op), func(string, string) (bool, bool) { return true, true })
	if !ok || !strings.Contains(base, rootSeriesPipe) {
		return "", false
	}
	return base + translator.UnwrapGateFor(field, conv), true
}

// rootSeriesPipe is the pipe that names a series by its canonical value, written before the unwrap gate.
var rootSeriesPipe = logsql.PipeRename{Pairs: [][2]string{{"_stream", dynamicSeriesHashLabel}}}.String()

// bareRootQuery is the query text the plan of a bare range metric is read from: the original text, with a Grafana
// template range (`[$__auto]`) written as the duration the request resolved it to.
func bareRootQuery(originalQuery string, spec bareParserMetricCompatSpec) string {
	query := originalQuery
	if expr := strings.TrimSpace(spec.rangeWindowExpr); expr != "" && spec.rangeWindow > 0 {
		if _, err := time.ParseDuration(expr); err != nil {
			query = strings.Replace(query, "["+expr+"]", "["+formatLokiDuration(spec.rangeWindow)+"]", 1)
		}
	}
	return dynamicQuery(query)
}

// tryBareRootBucketMerge answers a bare range function over a parser from the buckets of its series, and reports
// whether it wrote the answer. false, with nothing written, sends the request on to the raw evaluator.
func (p *Proxy) tryBareRootBucketMerge(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64) bool {
	return p.serveBareRootBucketMerge(w, r, start, originalQuery, spec, startNanos, endNanos, stepNanos, false)
}

// tryBareRootBucketMergeInstant is tryBareRootBucketMerge for an instant query at evalNanos: the one window
// (evalNanos-range, evalNanos], read as a single bucket, answered as a vector.
func (p *Proxy) tryBareRootBucketMergeInstant(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, evalNanos int64) bool {
	return p.serveBareRootBucketMerge(w, r, start, originalQuery, spec, evalNanos, evalNanos, int64(spec.rangeWindow), true)
}

func (p *Proxy) serveBareRootBucketMerge(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64, instant bool) bool {
	manualFunc := bareRootMergeFunc(spec.funcName)
	if manualFunc == "" || spec.unwrapField == "" || !p.queryPlanLowering || !p.lokiCompatibleProfile() {
		// The differential holds the Loki-compatible profile (label style and metadata mode); any other labels the
		// series as its own settings say, which only the raw evaluator reads.
		return false
	}
	step, window := time.Duration(stepNanos), spec.rangeWindow
	if window < step {
		return p.rootVerdict(rootWindowShort) // the windows are disjoint: the raw evaluator reads the lines of each window only
	}
	bucket, ok := slidingStatsBucket(step, window)
	if !ok {
		return p.rootVerdict(rootWindowShort)
	}
	startT, endT := time.Unix(0, startNanos), time.Unix(0, endNanos)
	if requestBoundsFrom(r.Context()).Check(limitspec.LokiPointsPerSeries, readGridBuckets(startT, endT, window, bucket)) != nil {
		// More buckets than Loki's 11,000 points: the evaluators read raw rows past it (range_metric_compat.go).
		return p.rootVerdict(rootWindowShort)
	}
	query := bareRootQuery(originalQuery, spec)
	plan := resolvedPlan(query)
	if plan == nil || !lower.RootDynamicUnwrapIdentity(plan) {
		return p.rootVerdict(rootNotRoot)
	}
	exposure := p.bareParserMetricExposure(originalQuery, spec.baseQuery)
	if !plainParserExposure(exposure) {
		// A profile that hides or renames labels by the line reads each row: the canonical value does not carry it.
		return p.rootVerdict(rootExposure)
	}
	ctx := context.WithValue(r.Context(), rootIdentityKey{}, true)
	text, err := p.translateQueryOpts(ctx, logqlpkg.CanonicalizeLogRanges(query), false)
	if err != nil {
		return p.rootVerdict(rootNotRoot)
	}
	base, ok := rootIdentityBase(text)
	if !ok {
		return p.rootVerdict(rootNotRoot)
	}
	statsAggFunc := unwrapBucketAgg(manualFunc)
	fetchStart := startT.Add(-window)
	// The probes go first: a request they send to the raw evaluator has paid for no stats read.
	if verdict := p.rootProbe(ctx, base, fetchStart, endT, spec.unwrapField, readGridBuckets(startT, endT, window, bucket)+1, statsAggFunc); verdict != "" {
		return p.rootVerdict(verdict)
	}
	noteReadGrid(ctx, "root-buckets", step, window, bucket, readGridBuckets(startT, endT, window, bucket))
	markQueryStepsRoute(ctx, "root-buckets")
	noteReadRoute(ctx, "root-buckets")
	read, err := p.collectRangeMetricHits(ctx, base, []string{dynamicSeriesHashLabel}, []string{dynamicSeriesHashLabel}, false, statsAggFunc, fetchStart, endT, bucket)
	// A read over the series limit, a body over the ceiling or a failed call all end in the raw evaluator: it answers
	// the request in the ways of its mode (the partial answer of a Drilldown request, Loki's first-met series), so its
	// status and text stay the ones main answers.
	if err != nil {
		p.log.Debug("root bucket merge: the stats read failed, the raw evaluator answers", "error", err)
		return p.rootVerdict(rootReadFailed)
	}
	series, ok := p.rootSeriesLabels(ctx, read, exposure, spec)
	if !ok {
		return p.rootVerdict(rootLabelsUnproven)
	}
	endpoint := "query_range"
	var status int
	if instant {
		endpoint = "query"
		status = p.writeHitsInstantVector(w, manualFunc, series, endT, window)
	} else {
		status = p.writeHitsRangeMetricMatrix(w, manualFunc, series, startT, endT, step, window)
	}
	elapsed := time.Since(start)
	p.recordRangeRequest(ctx, endpoint, unwrapRecordedStatus(ctx, status), elapsed)
	p.queryTracker.Record(endpoint, originalQuery, elapsed, status != http.StatusOK)
	p.recordLoweringShadow(shadowFlipped, rootServed)
	return true
}

// The verdicts of the bucket merge, counted in loki_vl_proxy_lowering_shadow_total: rootServed is a request it
// answered, the others why the raw evaluator did (result not_lowered).
const (
	rootServed         = "RangeAgg root identity"
	rootWindowShort    = "RangeAgg root window"
	rootNotRoot        = "RangeAgg root plan"
	rootExposure       = "RangeAgg root exposure"
	rootReadFailed     = "RangeAgg root read"
	rootTooLarge       = "RangeAgg root size"
	rootLabelsUnproven = "RangeAgg root labels"
)

// rootVerdict counts a request the bucket merge leaves to the raw evaluator and answers false for the caller.
func (p *Proxy) rootVerdict(construct string) bool {
	p.recordLoweringShadow(shadowNotLowered, construct)
	return false
}

// rootIdentityPrefix is the prefix the identity's second unpack writes the parsed labels under (lower dynamicPrefix).
const rootIdentityPrefix = "__lvp_p_"

// rootStoredFields are the fields of a row the canonical value of a root identity carries by name or that no label is
// made of: the proxy's own and VictoriaLogs' (_time, _msg, _stream, _stream_id), and the level fields the identity
// packs. Any other stored field of the selected rows is a label of the raw evaluator's series that the canonical value
// does not hold.
var rootStoredFields = map[string]bool{"_time": true, "_msg": true, "_stream": true, "_stream_id": true, "level": true, detectedLevelLabel: true}

// rootSeriesLabels turns the series the bucket stats read, named by the canonical value of their labels, into the
// series of the answer, named by their Loki labels exactly as the raw evaluator names them (stream labels, the level
// fields, the parsed labels under addBareParserMetricFields). ok is false when that cannot be proved: two values that
// name one series, or a stored field of the selected rows the canonical value does not hold.
func (p *Proxy) rootSeriesLabels(ctx context.Context, read map[string]manualSeriesSamples, exposure *lineFieldExposure, spec bareParserMetricCompatSpec) (map[string]manualSeriesSamples, bool) {
	lt := p.labelsFor(ctx)
	captureLabels := logqlpkg.ParserCaptureLabels(spec.baseQuery)
	streamLabelCache := make(map[string]map[string]string, 16)
	streamDescriptorCache := make(map[string]cachedLogQueryStreamDescriptor, 16)
	exposureCache := make(map[string][]metadataFieldExposure, 16)
	smBuf := metadataMapPool.Get().(map[string]string)
	pfBuf := metadataMapPool.Get().(map[string]string)
	defer func() {
		clear(smBuf)
		clear(pfBuf)
		metadataMapPool.Put(smBuf)
		metadataMapPool.Put(pfBuf)
	}()
	out := make(map[string]manualSeriesSamples, len(read))
	for _, entry := range read {
		fields := parseStreamLabelsUncached(entry.Metric[dynamicSeriesHashLabel])
		rawStream := fields["_stream"]
		row := make(map[string]interface{}, len(fields))
		row["_stream"] = rawStream
		if v := fields["level"]; v != "" {
			row["level"] = v
		}
		for name, value := range fields {
			if key, ok := strings.CutPrefix(name, rootIdentityPrefix); ok && value != "" {
				row[key] = value
			}
		}
		desc := p.logQueryStreamDescriptor(lt, rawStream, fields["level"], streamLabelCache, streamDescriptorCache)
		metric := cloneStringMap(desc.translatedLabels)
		if metric[detectedLevelLabel] == "" {
			if v := fields[detectedLevelLabel]; v != "" {
				metric[detectedLevelLabel] = v
			}
		}
		p.addBareParserMetricFields(metric, row, desc, spec.unwrapField, exposure, captureLabels, true, exposureCache, smBuf, pfBuf)
		key := canonicalLabelsKey(metric)
		if _, dup := out[key]; dup {
			return nil, false
		}
		entry.Metric = metric
		out[key] = entry
	}
	return out, true
}

// rootStoredFieldsHeld reports whether every field VictoriaLogs stores for the selected rows is one the canonical value
// of the series holds: a stream label, a level field, or one of VictoriaLogs' own. A row's other stored fields (the
// structured metadata of its entry) are labels of the raw evaluator's series; the canonical value does not carry them.
func (p *Proxy) rootStoredFieldsHeld(ctx context.Context, base string, from, to time.Time, unwrapField string) bool {
	held, _, _ := p.rootStoredFields(ctx, base, from, to, unwrapField)
	return held
}

// rootStoredFields is rootStoredFieldsHeld that also returns the rows the selection holds (the most hits of a field,
// which bounds the distinct series), 0 when unknown. The two listings are read at once.
func (p *Proxy) rootStoredFields(ctx context.Context, base string, from, to time.Time, unwrapField string) (held bool, rows int64, known bool) {
	head := base
	if at := translator.FirstTopLevelPipe(base); at >= 0 {
		head = base[:at]
	}
	params := url.Values{}
	params.Set("query", strings.TrimSpace(head))
	params.Set("start", from.UTC().Format(time.RFC3339Nano))
	params.Set("end", to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	type streamsRead struct {
		names []string
		err   error
	}
	streamsCh := make(chan streamsRead, 1)
	go func() {
		names, err := p.fetchStreamFieldNamesCached(ctx, params)
		streamsCh <- streamsRead{names, err}
	}()
	body, err := p.vlGetCoalesced(ctx, p.nativeCoalescerKey("root_stored_fields", ctx, params), "/select/logsql/field_names", params)
	streams := <-streamsCh
	if err != nil || streams.err != nil {
		return false, 0, false // a failed listing proves nothing
	}
	var names vlFieldNamesResponse
	if stdjson.Unmarshal(body, &names) != nil {
		return false, 0, false
	}
	streamNames := make(map[string]bool, len(streams.names))
	for _, name := range streams.names {
		streamNames[name] = true
	}
	toVL := p.labelsFor(ctx).ToVL(unwrapField)
	for _, item := range names.Values {
		name := item.Value
		rows = max(rows, item.Hits)
		if rootStoredFields[name] || streamNames[name] {
			if name == toVL {
				return false, 0, true
			}
			continue
		}
		return false, 0, true
	}
	return true, rows, true
}

// rootProbeVerdict is what the probes of a window found when they sent it to the raw evaluator: the stored fields the
// canonical value cannot hold, or the distinct series whose stats answer cannot fit the read. Only these are kept: the
// raw evaluator is the exact answer for both, so a stale entry costs a faster answer at most, where a kept "proceed"
// could hide a stored field that appeared since.
type rootProbeVerdict struct {
	Labels bool  `json:"labels,omitempty"`
	Series int64 `json:"series,omitempty"`
}

// rootProbeTTL is how long a verdict is kept; rootProbeRound the grid the window ends are rounded to, so the refreshes
// of one panel meet the entry.
const (
	rootProbeTTL   = time.Minute
	rootProbeRound = 5 * time.Minute
)

// rootProbeKey is the cache key of a window's verdict: the tenant and auth scope of the metadata listings, the selector
// and pipeline, the unwrapped label, the stats limit and the window rounded to rootProbeRound.
func (p *Proxy) rootProbeKey(ctx context.Context, base string, from, to time.Time, unwrapField string) string {
	params := url.Values{}
	params.Set("query", base)
	params.Set("start", from.Truncate(rootProbeRound).UTC().Format(time.RFC3339))
	params.Set("end", to.Truncate(rootProbeRound).UTC().Format(time.RFC3339))
	params.Set("field", unwrapField)
	params.Set("limit", strconv.FormatInt(maxStatsBucketResponseBytes, 10))
	return p.metadataFieldNamesCacheKey(ctx, "rootv:", params)
}

// rootProbe is the verdict string of the probes ("" = the stats read may go on): the cached verdict of the window, or
// the stored fields of the rows, then the size of the stats answer.
func (p *Proxy) rootProbe(ctx context.Context, base string, from, to time.Time, unwrapField string, buckets int64, statsAggFunc string) string {
	key := p.rootProbeKey(ctx, base, from, to, unwrapField)
	funcs, funcsOK := statsFunctions(statsAggFunc)
	if cached, ok := p.cacheGet(ctx, p.streamFieldNamesCache, key); ok {
		var v rootProbeVerdict
		if stdjson.Unmarshal(cached, &v) == nil {
			if v.Labels {
				return rootLabelsUnproven
			}
			if funcsOK && !rootAnswerFits(v.Series, buckets, len(funcs)) {
				return rootTooLarge
			}
		}
	}
	held, rows, known := p.rootStoredFields(ctx, base, from, to, unwrapField)
	if !held {
		if known {
			p.storeRootVerdict(key, rootProbeVerdict{Labels: true})
		}
		return rootLabelsUnproven
	}
	if !funcsOK || rootAnswerFits(rows, buckets, len(funcs)) {
		return "" // even one series per row fits
	}
	series, ok := p.rootSeriesCountOf(ctx, base, from, to)
	if !ok || rootAnswerFits(series, buckets, len(funcs)) {
		return ""
	}
	p.storeRootVerdict(key, rootProbeVerdict{Series: series})
	return rootTooLarge
}

func (p *Proxy) storeRootVerdict(key string, v rootProbeVerdict) {
	if encoded, err := stdjson.Marshal(v); err == nil {
		p.streamFieldNamesCache.SetWithTTL(key, encoded, rootProbeTTL)
	}
}

// lowerRootIdentity is the text of a range function at the root whose series are the dynamic identity of a parser,
// with the canonical series value in the place of the stream and each line (lower Profile RootIdentity); false for any
// other query, which the caller then reads as the string translator does.
func (p *Proxy) lowerRootIdentity(canon string, prof lower.Profile) (text string, ok bool) {
	defer func() {
		if r := recover(); r != nil {
			// The panic value can hold query text, so it is not logged: the raw evaluator answers instead.
			text, ok = "", false
		}
	}()
	plan := resolvedPlan(canon)
	if plan == nil || !lower.RootDynamicUnwrapIdentity(plan) {
		return "", false
	}
	op, err := lower.PlanQuery(canon, plan, prof)
	if err != nil {
		return "", false
	}
	return physical.Encode(op), true
}

// plainParserExposure is whether the profile's reading of the pipeline (nil when the profile reads none) adds nothing
// to the canonical value of a full json or logfmt parser: no extraction list, regexp, label_format, label filter
// (but the error filter), keep or placeholder line, which each hide, rename or add a label by the line.
func plainParserExposure(e *lineFieldExposure) bool {
	if e == nil {
		return true
	}
	return (e.jsonAll || e.logfmtAll) && !e.unpack && !e.placeholderLine && len(e.extractions) == 0 &&
		len(e.regexps) == 0 && len(e.labelFormats) == 0 && e.kept == nil && onlyErrorFilters(e.filters)
}

// onlyErrorFilters is whether every label filter of the pipeline is on __error__ (the error filter of an unwrap, which
// the lowering writes into the query itself): any other filter is a label of the line the raw evaluator replays.
func onlyErrorFilters(filters []lineFieldFilter) bool {
	for _, f := range filters {
		if f.name != "__error__" {
			return false
		}
	}
	return true
}

// writeHitsInstantVector writes the instant answer of the buckets of series: the matrix of the one evaluation at t
// (buildHitsRangeMetricMatrix) as the vector Loki answers an instant query with.
func (p *Proxy) writeHitsInstantVector(w http.ResponseWriter, manualFunc string, series map[string]manualSeriesSamples, t time.Time, window time.Duration) int {
	body, err := buildHitsRangeMetricMatrix(manualFunc, series, t, t, window, window, p.limits().BufferedBackendBodyBytes)
	if err != nil {
		return p.writeErr(w, context.Background(), err)
	}
	var matrix struct {
		Data struct {
			Result []struct {
				Metric stdjson.RawMessage   `json:"metric"`
				Values []stdjson.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := stdjson.Unmarshal(body, &matrix); err != nil {
		return p.writeErr(w, context.Background(), err)
	}
	out := make([]map[string]interface{}, 0, len(matrix.Data.Result))
	for _, item := range matrix.Data.Result {
		if len(item.Values) == 0 {
			continue
		}
		out = append(out, map[string]interface{}{"metric": item.Metric, "value": item.Values[0]})
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(marshalManualMetricResponse("vector", out)) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; proxy returns pre-built JSON
	return http.StatusOK
}

// rootIdentityCacheKey is the cache key of a translation and whether it is the text of a range function at the root
// over a parser, with the canonical series value in place of the stream and each line (bare_root_bucket_merge.go),
// kept apart from every other text of the query. other is whether another series identity was asked for.
func rootIdentityCacheKey(ctx context.Context, other bool, cacheKey string) (string, bool) {
	if other || !rootIdentityFrom(ctx) {
		return cacheKey, false
	}
	return "\x00root-identity\x00" + cacheKey, true
}

// rootSeriesCount counts the distinct series of the canonical value.
var rootSeriesCount = logsql.PipeStats{Funcs: []logsql.StatsFuncAlias{{Func: logsql.CountUniqHash{Field: dynamicSeriesHashLabel}, Alias: "u"}}}

// rootStatsBytesPerPoint is what one point of a stats_query_range answer takes (a measured 11 bytes on dense answers of
// 54,000 series); the estimate rounds up so that a read it lets through fits: a read over the body limit is paid in
// full (the limit is read, then the raw evaluator starts), which cost the 1h D11 shape most of a second.
const rootStatsBytesPerPoint = 12

// rootAnswerFits tells whether the stats answer of series x buckets x results points fits the stats read's body limit:
// VictoriaLogs answers every series at every bucket, whatever the lines. A count of 0 is unknown and fits.
func rootAnswerFits(series, buckets int64, results int) bool {
	ceiling := maxStatsBucketResponseBytes // the size this estimate guards; the read itself answers over it
	return series*buckets*int64(results)*rootStatsBytesPerPoint <= ceiling
}

// rootSeriesCountOf counts the distinct series of the canonical value in the window with one small query, the work a
// stats read would otherwise pay up to the limit before the raw evaluator answers. A count that cannot be read is no
// verdict: the read goes on and falls back by itself.
func (p *Proxy) rootSeriesCountOf(ctx context.Context, base string, from, to time.Time) (int64, bool) {
	row, ok := p.rateCounterStatsRow(ctx, base+" "+rootSeriesCount.String(), from, to)
	if !ok {
		return 0, false
	}
	series, err := strconv.ParseInt(row["u"], 10, 64)
	if err != nil {
		return 0, false
	}
	return series, true
}
