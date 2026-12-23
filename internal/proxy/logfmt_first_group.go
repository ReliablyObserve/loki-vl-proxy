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
	if err != nil || step <= 0 || ra.RangeDuration < step || ra.RangeDuration%step != 0 || start.After(end) {
		return nil
	}
	// Do not introduce a heavy grid for a short request with a long lookback.
	if windowSteps := ra.RangeDuration / step; windowSteps > 1+end.Sub(start)/step {
		return nil
	}
	if _, ok := slidingStatsBucket(step, ra.RangeDuration); !ok || end.Sub(start)/step+ra.RangeDuration/step > heavyQueryBucketThreshold {
		return nil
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
	return answer
}

func (p *Proxy) readFirstGroupCount(r *http.Request, grouping *logqlpkg.Grouping, query string, start, end time.Time, step, window time.Duration) *bufferedResponseWriter {
	ctx := r.Context()
	fields := []string{lower.LogfmtFirstStream, lower.LogfmtFirstCapture}
	series, err := p.collectRangeMetricHits(ctx, query, fields, fields, false, "count() as c", start.Add(-window), end, step)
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
