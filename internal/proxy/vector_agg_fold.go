package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// seriesAggregationChain returns the vector aggregations over a range
// aggregation, innermost first, when one of them is count, min, max or avg:
// they read one value per Loki series, so the translated query keeps the series
// identity in its first stats pipe, and the manual range evaluator, which reads
// only that first pipe, answers every series unreduced. A `without` anywhere is
// folded by the without marker; the other operators are not series-level.
func seriesAggregationChain(query string) ([]*logqlpkg.VectorAggregation, bool) {
	// The shared parse of the query: the levels are read, never changed.
	expr, ok := sharedLogQLExpr(stripOuterLabelReplace(strings.TrimSpace(query)))
	if !ok {
		return nil, false
	}
	var chain []*logqlpkg.VectorAggregation
	seriesLevel := false
	for {
		agg, ok := expr.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		switch agg.Op {
		case logqlpkg.VectorSum:
		case logqlpkg.VectorCount, logqlpkg.VectorMin, logqlpkg.VectorMax, logqlpkg.VectorAvg:
			seriesLevel = true
		default:
			return nil, false
		}
		chain = append([]*logqlpkg.VectorAggregation{agg}, chain...)
		expr = agg.Inner
	}
	ra, ok := expr.(*logqlpkg.RangeAggregation)
	if !ok || ra.Grouping != nil {
		return nil, false
	}
	// first and last over time read a value per series, so a sum over them adds
	// the series up after their windows, as the other operators read them.
	seriesLevel = seriesLevel || len(chain) > 0 && (ra.Op == logqlpkg.RangeFirstOverTime || ra.Op == logqlpkg.RangeLastOverTime)
	// A `without` the translator did not strip is folded by the without marker.
	// One over a level that names its labels is a static `by` in a nested
	// query's translation, which this fold answers on a sliding window.
	for i, agg := range chain {
		if agg.Grouping != nil && agg.Grouping.Without && (i == 0 || len(chain) < 2) {
			return nil, false
		}
	}
	return chain, seriesLevel || len(chain) > 1
}

// vectorAggFoldKey marks a request whose vector aggregations
// foldVectorAggregations folds: its series keep the labels a parser extracts and
// the aggregation groups by (`count by (route)` over `| logfmt route`), which
// the fold reads (withParsedGroupLabels).
type vectorAggFoldKey struct{}

// keepsParsedGroupLabels reports whether the series of the request carry the
// labels a parser extracts that the stats group by: the proxy folds a `without`
// (withoutFoldKey) or the vector aggregations (vectorAggFoldKey) afterwards.
func keepsParsedGroupLabels(ctx context.Context) bool {
	without, _ := ctx.Value(withoutFoldKey{}).(bool)
	vector, _ := ctx.Value(vectorAggFoldKey{}).(bool)
	return without || vector
}

// foldVectorAggregations runs a manual range metric evaluator and applies the
// vector aggregations of the query to the series it returns, per step, the way
// Loki does (each series of the input falls into the group its labels name,
// `by` keeping the listed labels, none keeping none, and the group takes the
// count, minimum, maximum or mean of the series' values). Loki counts max_query_series on that
// answer, not on the series the range aggregation yields. Any other query is
// left to foldUngroupedSum.
func foldVectorAggregations(p *Proxy, w http.ResponseWriter, r *http.Request, query string, serve func(http.ResponseWriter, *http.Request) bool) bool {
	chain, ok := seriesAggregationChain(query)
	if !ok && p.identityWindows(r.Context(), query) {
		// An extraction list's series are told apart by their listed labels too, a parser's by their series hash: a
		// sum folds them after their windows like the other operators (listedIdentityChain).
		chain, ok = listedIdentityChain(query)
	}
	if !ok {
		return foldUngroupedSum(w, r, query, serve)
	}
	buf := &bufferedResponseWriter{}
	ctx := context.WithValue(context.WithValue(r.Context(), foldedSumKey{}, true), vectorAggFoldKey{}, true)
	levels := make([]foldLevel, len(chain))
	for i, agg := range chain {
		levels[i] = foldLevelOf(agg)
	}
	ctx, built := withMatrixFold(ctx, levels)
	// The answer the builder folds can pass the buffered bound where Loki answers it (a group per parsed label at a
	// point a second over hours): it streams through the capture to w once its series limit is decided, as
	// capSeriesToLimit decides it below (Loki's error for a plain client; Logs Drilldown's cap and warning keep it
	// buffered). Any other answer is read back and folded here, as before.
	limit := p.resolvedMaxStatsQuerySeries(r.Context())
	built.streamCheck = func(series int) error {
		if limit <= 0 || series <= limit {
			return nil
		}
		if err := seriesLimitReached(r.Context(), limit); err != nil {
			return err
		}
		return errFoldStaysBuffered
	}
	capture := &foldStreamCapture{buffered: buf, parent: w}
	served := serve(capture, r.WithContext(ctx))
	if capture.streamed {
		// The folded answer went to the client: nothing is left to write.
		return true
	}
	if !served {
		return false
	}
	body, code := buf.body, buf.code
	if code == 0 || code == http.StatusOK {
		if built.folded {
			// The bucket matrix builder folded each series as it built it.
		} else if folded, ok := foldLevels(body, levels...); ok {
			body = folded
		} else {
			for _, agg := range chain {
				body = foldByGrouping(body, agg)
			}
		}
		capped, err := capSeriesToLimit(r.Context(), body, limit)
		if err != nil {
			p.writeErr(w, r.Context(), err)
			return true
		}
		body = capped
	}
	copyHeaders(w.Header(), buf.Header())
	if code != 0 {
		w.WriteHeader(code)
	}
	_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- the evaluator's own JSON, Content-Type copied above
	return true
}

// foldByGrouping applies one vector aggregation to a matrix or vector body:
// series that share the labels the grouping keeps become one, valued by the
// aggregation's operator. A grouping of no labels keeps none.
func foldByGrouping(body []byte, agg *logqlpkg.VectorAggregation) []byte {
	exclude := []string{withoutAllLabels}
	if agg.Grouping != nil && agg.Grouping.Without {
		exclude = agg.Grouping.Labels
	} else if agg.Grouping != nil && len(agg.Grouping.Labels) > 0 {
		keep := make(map[string]bool, len(agg.Grouping.Labels))
		for _, label := range agg.Grouping.Labels {
			keep[label] = true
		}
		exclude = exclude[:0]
		for _, name := range metricLabelNames(body) {
			if !keep[name] {
				exclude = append(exclude, name)
			}
		}
	}
	return applyWithoutGrouping(body, exclude, string(agg.Op), agg.Grouping != nil && agg.Grouping.Without)
}

// metricLabelNames returns the label names the series of a matrix or vector body
// carry.
func metricLabelNames(body []byte) []string {
	var resp struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
			} `json:"result"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &resp) != nil {
		return nil
	}
	seen := map[string]struct{}{}
	var names []string
	for _, series := range resp.Data.Result {
		for name := range series.Metric {
			if _, ok := seen[name]; !ok {
				seen[name] = struct{}{}
				names = append(names, name)
			}
		}
	}
	return names
}

// innermostByLabels returns the `by` labels of the innermost level of a vector
// aggregation over another one (sum, avg, min, max or count over a range
// aggregation). The first stats pipe of its translation groups by those labels,
// then by the series identity, and the labels are matched to the pipe's by list
// in order: the outermost level's labels are the answer's, which the fold of the
// levels above computes (foldVectorAggregations).
func innermostByLabels(logql string) ([]string, bool) {
	if !translator.HasNestedVectorKeywords(logql) {
		return nil, false
	}
	chain, ok := seriesAggregationChain(logql)
	if !ok || len(chain) < 2 || chain[0].Grouping == nil {
		return nil, false
	}
	// A copy: the levels belong to the shared parse, and the caller keeps the labels.
	return slices.Clone(chain[0].Grouping.Labels), true
}
