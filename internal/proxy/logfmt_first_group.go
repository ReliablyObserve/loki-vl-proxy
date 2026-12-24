package proxy

import (
	"net/http"
	"strings"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// firstGroupCount only accepts an entire window of simple assignments. Missing
// captures and stream collisions leave the whole result to the identity reader.
func (p *Proxy) firstGroupCount(r *http.Request, expr logqlpkg.Expr, instant bool, selector logsql.FilterExpr) *bufferedResponseWriter {
	ctx := r.Context()
	agg, ok := expr.(*logqlpkg.VectorAggregation)
	if instant || !ok || agg.Op != logqlpkg.VectorSum || agg.Grouping == nil || agg.Grouping.Without || len(agg.Grouping.Labels) != 1 || requestKeepsPartialSeries(ctx) {
		return nil
	}
	ra, ok := agg.Inner.(*logqlpkg.RangeAggregation)
	if !ok || ra.Op != logqlpkg.RangeCountOverTime || ra.Offset != "" || ra.Grouping != nil {
		return nil
	}
	label := agg.Grouping.Labels[0]
	// Only a label with a separator can collapse a dotted spelling.
	if !firstGroupLabel(label) {
		return nil
	}
	pipes := lower.LogfmtFirstGroupPipes(label)
	if pipes == nil || p.labelsFor(ctx).ToVL(label) != label {
		return nil
	}
	start, end, step, err := orderedJSONMetricTimes(r, true)
	if err != nil || !firstGroupGrid(start, end, step, ra.RangeDuration) {
		return nil
	}
	key := p.firstGroupCacheKey(r, agg)
	if key != "" {
		if data, remaining, age, ok := p.cacheGetWithAge(ctx, p.cache, key); ok {
			if !p.shouldBypassStaleEntry("query_range", queryRangeResponseCacheTTL, remaining, age, r) {
				p.metrics.RecordCacheHit()
				return firstGroupResponse(data)
			}
			p.noteFreshnessBypass("query_range", key)
		}
		p.metrics.RecordCacheMiss()
	}
	query := logfmtIdentityLineText(selector, pipes...)
	// A previous rejection only skips a speculative read. A new success
	// still needs every group from the current window.
	if p.flagScreenSawCandidates(ctx, query) {
		return nil
	}
	answer := p.readFirstGroupCount(r, agg.Grouping, query, start, end, step, ra.RangeDuration)
	if answer == nil && ctx.Err() == nil {
		p.rememberFlagScreenCandidates(ctx, query)
	}
	if key != "" && answer != nil && answer.code == http.StatusOK && ctx.Err() == nil {
		p.setLocalReadCacheWithTTL(key, answer.body, queryRangeResponseCacheTTL)
	}
	return answer
}

func (p *Proxy) readFirstGroupCount(r *http.Request, grouping *logqlpkg.Grouping, query string, start, end time.Time, step, window time.Duration) *bufferedResponseWriter {
	// This route precedes the normal extent-cache hook. Reuse only settled
	// stats buckets and validate captures and limits over the assembled grid.
	ctx := r.Context()
	// Never publish a partial final bucket under a whole-bucket key.
	useBuckets := p.queryRangeExtentCache && p.cache != nil && p.queryRangeExtentCacheTTL > 0 && end.Sub(start)%step == 0
	if useBuckets {
		ctx = p.withStatsExtentCache(r).Context()
	}
	fields := []string{lower.LogfmtFirstStream, lower.LogfmtFirstCapture}
	series, _, err := p.collectRangeMetricBuckets(ctx, query, fields, fields, false, "count() as c", start.Add(-window), end, step, "", useBuckets)
	if err != nil || len(series) == 0 {
		return nil
	}
	label := grouping.Labels[0]
	namer := p.newRootNamer(ctx, nil, bareParserMetricCompatSpec{})
	defer namer.close()
	for _, s := range series {
		stream, val := s.Metric[lower.LogfmtFirstStream], s.Metric[lower.LogfmtFirstCapture]
		if stream == "" || val == "" || len(s.Metric) != 2 {
			return nil
		}
		desc := p.logQueryStreamDescriptor(namer.lt, stream, "", namer.streamLabelCache, namer.streamDescriptorCache)
		if _, exists := desc.translatedLabels[label]; exists {
			return nil
		}
		s.Metric[label] = val
	}
	plan := orderedJSONMetricPlan{grouping: grouping}
	merged := plan.mergeGroups(series)
	dropSeriesWithoutPoints(merged, start, end, step, window)
	if _, err := capSeriesForRequest(ctx, merged, p.resolvedMaxStatsQuerySeries(ctx)); err != nil {
		return nil
	}
	body, err := buildHitsRangeMetricMatrix("count_over_time", merged, start, end, step, window, p.limits().BufferedBackendBodyBytes)
	if err != nil {
		return nil
	}
	return firstGroupResponse(body)
}

func firstGroupResponse(body []byte) *bufferedResponseWriter {
	return &bufferedResponseWriter{code: http.StatusOK, header: http.Header{"Content-Type": {"application/json"}}, body: body}
}

func firstGroupLabel(label string) bool {
	return strings.Contains(label, "_") && !strings.HasSuffix(label, "_extracted") && label != "service_name" && label != "detected_level" && label[0] != '_'
}

// A bare parser with hints ignores unrelated fields, including __error__.
// Folding the unhinted operand first can lose the grouped dotted key.
func hintedGroupCount(tp *templatePipelinePlan, ra *logqlpkg.RangeAggregation) bool {
	return len(tp.parserHints) == 1 && len(tp.aggs) == 1 && ra.Op == logqlpkg.RangeCountOverTime && firstGroupLabel(tp.parserHints[0])
}

// Only cache the complete top-level matrix. Never confuse the untransformed
// operand of a wrapper with the caller's answer, or a speculative miss with
// a verified capture. Retain the normal range key, scope and freshness policy.
func (p *Proxy) firstGroupCacheKey(r *http.Request, agg *logqlpkg.VectorAggregation) string {
	ctx := r.Context()
	if p.cache == nil || p.streamResponse || compatCacheIsActive(ctx) || queryStepsRunFor(r) != nil || outerSeriesFolded(ctx) || requestKeepsPartialSeries(ctx) {
		return ""
	}
	for _, name := range []string{"start", "end"} {
		if _, ok := parseLokiTimeToUnixNano(r.FormValue(name)); !ok {
			return ""
		}
	}
	q := r.FormValue("query")
	root, ok := sharedLogQLExpr(q)
	if !ok || root != agg || queryCallsNow(q) {
		return ""
	}
	return p.queryRangeCacheKey(r, q) + ":first-logfmt-group-v1"
}

// Avoid introducing a heavy stats grid or fetching more lookback buckets
// than evaluation points for a short request.
func firstGroupGrid(start, end time.Time, step, window time.Duration) bool {
	if step <= 0 || window < step || window%step != 0 || start.After(end) {
		return false
	}
	points := end.Sub(start) / step
	if window/step > 1+points || heavyBucketCount(points+window/step) {
		return false
	}
	_, ok := slidingStatsBucket(step, window)
	return ok
}
