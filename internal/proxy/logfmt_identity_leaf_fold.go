package proxy

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// The range function under a without aggregation is asked through the handlers (askIdentityLeaf), which wrote it as
// JSON for the aggregation to decode, fold and encode again. An identityLeafFold in the leaf's request hands the
// identity route's series to the matrix fold (matrix_fold_sink.go) instead: the route folds the first aggregation as
// it builds the matrix, and the leaf's own answer is encoded only for the settled steps that keep it
// (queryStepsRun.lazyBody), off the request path.

type identityLeafFoldKey struct{}

// identityLeafFoldOff writes the leaf as JSON, for the tests that compare the two.
var identityLeafFoldOff atomic.Bool

// identityLeafFold is the fold one leaf request carries. It is used once: each leaf asked has its own.
type identityLeafFold struct {
	agg *logqlpkg.VectorAggregation
	// outer are the folds of the aggregations above agg, innermost first, while each is a sum, count, min, max or avg:
	// a leaf past the line ceiling folds them after agg as its answer is built (nestedFoldLevels).
	outer []foldLevel
	// divide, when not 0, divides every folded value (a sum over rate counts and divides once, countingLeaf).
	divide float64
	// body is the folded answer, set when folded: the leaf's writer is given no body then.
	body   []byte
	folded bool
	// streams: the leaf of a without aggregation past the line ceiling (serveLogfmtIdentityWithout): its line read is
	// named as it arrives (a sum's series folded into its groups at once, logfmtIdentityLineCollector.prefold), and the
	// answer is built where the query's answer is written (pending), so that it may stream.
	streams bool
	pending identityLeafFoldBuild
	// prefolded: the leaf's line read folded a sum's series as it named them (logfmtIdentityLineCollector.prefold),
	// so its series are the answer's: never the leaf's own answer, never kept as the leaf's steps.
	prefolded bool
	// hoursKey is the query's answer key without its range (queryStepsBaseKey) for a leaf that streams: its prefolded
	// buckets are kept per split under it (logfmt_identity_fold_hours.go).
	hoursKey string
	// hoursRead: the line read kept or read the buckets under hoursKey (identityFoldHoursFor), so a moved window reads
	// past them; a grid with gaps (step past the range) keeps none and its steps are reused as any other answer's.
	hoursRead bool
	// runs: the prefolded groups were written as sorted runs (logfmt_identity_fold_runs.go), which the answer merges.
	runs *identityFoldRuns
}

// identityLeafFoldBuild builds a folded answer, streamed through stream when it is not nil and the answer passes the
// buffered bound, the series limit held by check on the answer's series before any of it is written (matrixFold.streamCheck).
type identityLeafFoldBuild func(stream *answerStream, check func(series int) error) ([]byte, error)

// identityLeafFoldFor returns the fold of tp's first aggregation for a leaf of r, nil where the leaf is written as
// JSON: an instant query, a first aggregation that is not a without (a sum by is screened for unterminated quotes and
// keeps that route's order of reads) or does not read its series one by one (topk, sort, stddev), a multi-tenant
// request (each tenant's answer is merged first) and Logs Drilldown (its partial answers are cut after the leaf).
func identityLeafFoldFor(r *http.Request, tp *templatePipelinePlan, instant bool, perSecond float64) *identityLeafFold {
	if instant || identityLeafFoldOff.Load() || multiTenantRequest(r) || isGrafanaDrilldownRequest(r) ||
		len(tp.aggs) == 0 || tp.aggs[0].Grouping == nil || !tp.aggs[0].Grouping.Without {
		return nil
	}
	if !foldsAsLevel(tp.aggs[0]) {
		return nil
	}
	fold := &identityLeafFold{agg: tp.aggs[0], divide: perSecond}
	for _, agg := range tp.aggs[1:] {
		if !foldsAsLevel(agg) {
			break
		}
		fold.outer = append(fold.outer, foldLevelOf(agg))
	}
	return fold
}

// foldsAsLevel reports a vector aggregation the matrix fold applies as a level: a sum, count, min, max or avg.
func foldsAsLevel(agg *logqlpkg.VectorAggregation) bool {
	switch agg.Op {
	case logqlpkg.VectorSum, logqlpkg.VectorCount, logqlpkg.VectorMin, logqlpkg.VectorMax, logqlpkg.VectorAvg:
		return true
	}
	return false
}

// nestedFoldLevels are the levels a leaf past the line ceiling folds its series with: its own aggregation's, then the
// ones above it (identityLeafFold.outer), as Loki folds each level over the series of the level below it.
func (f *identityLeafFold) nestedFoldLevels() []foldLevel {
	return append([]foldLevel{foldLevelOf(f.agg)}, f.outer...)
}

func withIdentityLeafFold(r *http.Request, fold *identityLeafFold) *http.Request {
	if fold == nil {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), identityLeafFoldKey{}, fold))
}

func identityLeafFoldOf(ctx context.Context) *identityLeafFold {
	fold, _ := ctx.Value(identityLeafFoldKey{}).(*identityLeafFold)
	return fold
}

// identityLeafPointBytes is above what one point of a count, a rate or a byte count adds to an encoded matrix.
const identityLeafPointBytes = 64

// identityLeafFits reports whether the leaf's matrix is within maxBytes for certain. Past it, or when that cannot be
// told without encoding, the leaf is written as JSON and held to the bound as before.
func identityLeafFits(series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration, maxBytes int) bool {
	if step <= 0 || end.Before(start) {
		return false
	}
	steps := int(end.Sub(start)/step) + 1
	perSample := int(window/step) + 2
	room := maxBytes
	for _, entry := range series {
		if entry.MetricKey || entry.OrderKey || entry.Folded {
			return false
		}
		points := steps
		if len(entry.Samples) < steps/perSample+1 {
			points = min(steps, len(entry.Samples)*perSample)
		}
		room -= hitsSeriesLabelBytes(entry.Metric) + points*identityLeafPointBytes
		if room < 0 {
			return false
		}
	}
	return true
}

// serveFoldedIdentityLeaf folds the leaf's series into fold instead of writing them, and reports whether it did.
func (p *Proxy) serveFoldedIdentityLeaf(w http.ResponseWriter, r *http.Request, fold *identityLeafFold, manualFunc string, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration) bool {
	run := queryStepsRunFor(r)
	// A missing range of the leaf's settled steps is merged with stored steps, so it stays JSON.
	if fold == nil || fold.folded || run != nil && run.inner {
		return false
	}
	maxBytes := p.limits().BufferedBackendBodyBytes
	if fold.prefolded {
		// The series are the sum's groups: the answer is their matrix, each window's summed counts or bytes divided once
		// by the range for a rate (the range function's own division, countingLeaf).
		fn := manualFunc
		if fold.divide != 0 {
			fn = map[string]string{"count_over_time": "rate", "bytes_over_time": "bytes_rate"}[manualFunc]
		}
		if fn == "" {
			return false
		}
		runs := fold.runs
		levels := fold.nestedFoldLevels()
		fold.pending = func(stream *answerStream, check func(series int) error) ([]byte, error) {
			if len(levels) > 1 {
				// The levels above the sum fold its groups again: the series limit is held on the answer's series. Its own
				// level leaves each group as it is (one series a group, a sum of one), so the groups are folded into the
				// next level as they are written, only the labels the sum drops dropped first: what the fold holds is
				// that level's groups, not a copy of each of the sum's (a group per line under a sum without).
				nested := &matrixFold{levels: levels[1:], drops: &levels[0], streamCheck: check}
				if runs != nil {
					return writeIdentityFoldRunsFolded(fn, runs, start, end, step, window, maxBytes, nested, stream)
				}
				return buildHitsRangeMetricMatrixStreamed(fn, series, start, end, step, window, maxBytes, nested, stream, context.Background())
			}
			if runs != nil {
				return writeIdentityFoldRuns(fn, runs, start, end, step, window, maxBytes, stream, check)
			}
			if err := check(len(series)); err != nil {
				return nil, err
			}
			return buildHitsRangeMetricMatrixStreamed(fn, series, start, end, step, window, maxBytes, nil, stream, context.Background())
		}
		fold.folded = true
		if run != nil {
			run.lazyBody = func() []byte { return nil } // the sum's groups are not the leaf's answer: nothing is kept
		}
		p.recordLogfmtIdentityLine("leaf_prefolded", time.Time{})
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		return true
	}
	if !identityLeafFits(series, start, end, step, window, maxBytes) {
		if !fold.streams {
			p.recordLogfmtIdentityLine("leaf_fold_past_bound", time.Time{})
			return false
		}
		// The leaf's matrix is never written: its series are folded where the answer is written, level by level, the
		// series limit held on the answer's series.
		levels := fold.nestedFoldLevels()
		fold.pending = func(stream *answerStream, check func(series int) error) ([]byte, error) {
			return buildHitsRangeMetricMatrixStreamed(manualFunc, series, start, end, step, window, maxBytes,
				&matrixFold{levels: levels, divide: fold.divide, streamCheck: check}, stream, context.Background())
		}
		fold.folded = true
		if run != nil {
			run.lazyBody = func() []byte { return nil } // past the bound the leaf's steps are not kept
		}
		p.recordLogfmtIdentityLine("leaf_fold_streamed", time.Time{})
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		return true
	}
	began := time.Now()
	body, err := buildHitsRangeMetricMatrixStreamed(manualFunc, series, start, end, step, window, maxBytes,
		&matrixFold{levels: []foldLevel{foldLevelOf(fold.agg)}, divide: fold.divide}, nil, context.Background())
	if err != nil {
		return false
	}
	fold.body, fold.folded = body, true
	p.recordLogfmtIdentityLine("leaf_folded", began)
	if run != nil {
		run.lazyBody = func() []byte {
			leaf, err := buildHitsRangeMetricMatrixStreamed(manualFunc, series, start, end, step, window, maxBytes, nil, nil, context.Background())
			if err != nil {
				return nil
			}
			return leaf
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	return true
}

// aggregateFoldedLeaf is aggregateCountedLeaf over a leaf whose first aggregation, and the division, the identity
// route applied (identityLeafFold): what aggregateIdentityLeaf does after it, and the aggregations above it.
func aggregateFoldedLeaf(body []byte, tp *templatePipelinePlan, isRange bool, perSecond float64) []byte {
	first := tp.aggs[0]
	keepsEmpty := templateKeepsEmpty(tp.stages)
	if keepsEmpty && first.Op == logqlpkg.VectorSum && first.Grouping != nil && first.Grouping.Without {
		body = sortSeriesByLabels(dropEmptySeriesLabels(body), false)
	}
	if len(tp.aggs) == 1 {
		return body
	}
	if perSecond != 0 {
		rest := *tp
		rest.aggs = tp.aggs[1:]
		return aggregateIdentityLeaf(body, &rest, isRange)
	}
	for _, agg := range tp.aggs[1:] {
		body = applyTemplateAggregation(body, agg, isRange)
	}
	return body
}
