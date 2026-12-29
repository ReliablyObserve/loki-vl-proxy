package proxy

import (
	"net/http"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// validateQueryTree is the validation of a query the cache in cachedQueryValidation holds: the parser and its
// semantic pass, then Loki's checks on the typed tree (queryplan.Validate), then the pipeline build, in Loki's
// order. It returns the parsed expression (nil for the bare wildcard or on a rejection) and Loki's error text, or
// "", and whether the text is one of the tree's checks (the query passed the parser and its semantic pass).
func validateQueryTree(query string) (logqlpkg.Expr, string, bool) {
	expr, msg, phase := validateQueryPhases(query)
	if phase == phaseBuild {
		expr = nil
	}
	return expr, msg, phase == phaseTree
}

// validateQueryPhases is validateQueryTree with the phase of the rejection: tree is set for one of the query plan's
// tree checks, build for a pipeline stage Loki refuses to build (its last check before it runs the query, which
// the query routes answer after the request's limits and the instant query type). With phaseBuild the parsed
// expression is returned beside the error, for the routes to read its type; it is no valid query.
func validateQueryPhases(query string) (expr logqlpkg.Expr, msg string, phase queryPhase) {
	expr, msg, phase, _ = validateQueryPhasesWithin(query, nil)
	return expr, msg, phase
}

// validateQueryPhasesWithin is validateQueryPhases that stops when budget (nil: none) is exhausted, and says so: the
// query is then neither accepted nor rejected. The parser (and every parser it makes for a call it reads again), its
// passes over the tree and the walk of the tree checks ask the budget as they go (logql.ValidateLogQLPhasesWithin,
// queryplan.ValidateWithin); the parse reads to its end whatever the budget says, so a syntax error is Loki's answer,
// and a trip answers only a query that parses.
func validateQueryPhasesWithin(query string, budget queryplan.Budget) (expr logqlpkg.Expr, msg string, phase queryPhase, exhausted bool) {
	expr, msg, build, exhausted := logqlpkg.ValidateLogQLPhasesWithin(query, budget)
	if exhausted {
		return nil, "", phaseNone, true
	}
	if msg != "" || expr == nil {
		return expr, msg, phaseParse, false
	}
	if rejection := queryplan.ValidateWithin(expr, budget); rejection != nil {
		if rejection.Exhausted {
			return nil, "", phaseNone, true
		}
		return nil, treeRejection(rejection).Text(), phaseTree, false
	}
	if build != "" {
		return expr, build, phaseBuild, false
	}
	return expr, "", phaseNone, false
}

// queryPhase is the phase of Loki's checks a query validation rejected a query in.
type queryPhase uint8

const (
	phaseNone queryPhase = iota
	// phaseParse: the parser, its actions, the lexer and the parser's semantic pass.
	phaseParse
	// phaseTree: the query plan's checks over the typed tree.
	phaseTree
	// phaseBuild: a pipeline stage Loki refuses to build.
	phaseBuild
)

// treeRejection is the client error of a tree check's rejection: Loki's parse error without a position.
func treeRejection(r *queryplan.Rejection) *lokierr.Error { return lokierr.Parse(0, 0, r.Detail) }

// validateMatchersQuery is Loki's check of the query parameter of the routes that read only a stream selector
// (/labels, /label/<name>/values, /detected_labels, /index/stats, /index/volume(_range), /patterns). Loki
// validates the whole expression before it requires a selector, so a query the tree checks reject is answered
// with that rejection, not with `only label matchers are supported` (as Loki answers
// `invalid parameter (must be greater than 0) topk(0` there). A query the whole validation accepts is decided by
// its shape, from the same cached validation: a selector passes, anything else is not a selector. A query it
// rejects keeps the selector routes' own order (logql.ValidateMatchersQuery): Loki reports a pipeline that does
// not build after the selector rule there.
func validateMatchersQuery(query string) string {
	v := cachedQueryValidation(query)
	switch {
	case v.tree:
		return v.msg
	case v.msg == "" && v.selector:
		return ""
	case v.msg == "" && (v.sample || v.logQuery):
		return lokierr.OnlyLabelMatchers().Text()
	}
	return logqlpkg.ValidateMatchersQuery(query)
}

// validateLogSelectorQuery is Loki's check of the query parameter of /detected_fields and
// /detected_field/<name>/values: the whole expression is validated (the parser, its semantic pass and the tree
// checks), then a metric expression is refused with `only log selector is supported`.
func validateLogSelectorQuery(query string) string {
	v := cachedQueryValidation(query)
	if v.msg != "" || !v.sample {
		return v.msg
	}
	return lokierr.OnlyLogSelector().Text()
}

// emptyWhateverTheData reports a metric query Loki answers with no series whatever the data: a range aggregation
// over a zero range (`[0s]`), absent_over_time aside, selects no sample in any window, and so has no series; so has
// every expression of it that keeps only the series of its operands (a vector aggregation, label_replace, an
// arithmetic or comparison operation or `and` with such an operand, `or` of two of them, `unless` with one on the
// left). Loki's engine answers these with an empty matrix or vector (test/oracle/loki engine,
// TestZeroRangeAnswersLikeLoki); absent_over_time over a zero range answers 1 at every step.
func emptyWhateverTheData(expr logqlpkg.Expr) bool {
	switch e := expr.(type) {
	case *logqlpkg.RangeAggregation:
		return e.Op != logqlpkg.RangeAbsentOverTime && isZeroDuration(e.Range)
	case *logqlpkg.VectorAggregation:
		return emptyWhateverTheData(e.Inner)
	case *logqlpkg.OpaqueMetricExpr:
		return e.Func == "label_replace" && e.Inner != nil && emptyWhateverTheData(e.Inner)
	case *logqlpkg.BinOpExpr:
		left, right := emptyWhateverTheData(e.Left), emptyWhateverTheData(e.Right)
		switch e.Op {
		case "or":
			return left && right
		case "unless":
			return left
		}
		return left || right
	}
	return false
}

// dataFreeAnswer is the answer Loki gives a metric query whatever the data, if it gives one.
type dataFreeAnswer uint8

const (
	noDataFreeAnswer dataFreeAnswer = iota
	// emptyResult: no series (emptyWhateverTheData).
	emptyResult
	// absentAtEveryStep: one series valued 1 at every step (absentEveryStep).
	absentAtEveryStep
	// rootVector: a single unlabelled series with a constant value.
	rootVector
	rootScalar
	wrappedVector
	missingConstantSelector
	literalEvaluationFailure
)

func typedVectorValue(expr logqlpkg.Expr) (float64, bool) {
	if o, ok := expr.(*logqlpkg.OpaqueMetricExpr); ok && o.Typed && o.Func == "vector" {
		return o.Value, true
	}
	return 0, false
}

// dataFreeAnswerOf is the data-free answer of a metric expression.
func dataFreeAnswerOf(expr logqlpkg.Expr) dataFreeAnswer {
	if kind := constantSeriesKind(expr); kind != noDataFreeAnswer {
		return kind
	}
	switch {
	case emptyWhateverTheData(expr):
		return emptyResult
	case absentEveryStep(expr):
		return absentAtEveryStep
	}
	return noDataFreeAnswer
}

// answerEmptyResult handles queries whose answers are independent of stored data.
func (p *Proxy) answerEmptyResult(w http.ResponseWriter, r *http.Request, endpoint, query string, start time.Time) bool {
	switch kind := cachedQueryValidation(query).answer; kind {
	case noDataFreeAnswer:
		return false
	case literalEvaluationFailure:
		status := p.writeErr(w, correlationOnly(r.Context()), lokierr.LiteralEvaluation())
		p.metrics.RecordRequest(endpoint, status, time.Since(start))
		return true
	case missingConstantSelector:
		p.writeErr(w, correlationOnly(r.Context()), lokierr.Parse(0, 0, logqlpkg.EmptyCompatibleMatchersDetail))
		p.metrics.RecordRequest(endpoint, http.StatusBadRequest, time.Since(start))
		return true
	case rootVector, rootScalar, wrappedVector:
		return p.answerConstantSeries(w, r, endpoint, query, start, kind)
	case absentAtEveryStep:
		return p.answerAbsentEveryStep(w, r, endpoint, query, start)
	}
	p.writeJSON(w, emptyLimitedResponse(endpoint, query))
	p.metrics.RecordRequest(endpoint, http.StatusOK, time.Since(start))
	return true
}

// Use the bounded constant operand evaluator on the request grid.
func (p *Proxy) answerConstantRange(w http.ResponseWriter, r *http.Request, query string, start time.Time, labels map[string]string, value float64) bool {
	lo, hi, valid := lokiRangeBounds(r, start)
	if !valid || hi.Before(lo) {
		return false
	}
	r = withLokiRangeBounds(r, start)
	if r.FormValue("step") == "" {
		seconds := max(1, hi.Sub(lo)/time.Second/250)
		r = withLokiStep(r, int64(seconds)*1000)
		// The middleware had no explicit step to align.
		if p.alignQueriesWithStep {
			if aligned, ok := alignQueryRangeToStep(r, start); ok {
				r = aligned
			}
		}
	} else if _, ok := parsePositiveStepDuration(r.FormValue("step")); !ok {
		return false
	}
	body, err := constantSeriesResponse(r, value, "matrix", labels)
	status := http.StatusOK
	if err != nil {
		status = p.writeErr(w, r.Context(), err)
	} else {
		w.Header().Set("Content-Type", lokiJSONUTF8)
		_, _ = w.Write(body)
		p.queryTracker.Record("query_range", query, time.Since(start), false)
	}
	p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
	return true
}
