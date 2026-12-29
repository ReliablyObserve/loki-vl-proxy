package proxy

import (
	"net/http"
	"regexp"
	"strings"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// constantSeriesKind walks only wrappers that preserve a single vector.
// A scalar alone has a value, but its immediate consumer can reject it.
func constantSeriesKind(expr logqlpkg.Expr) dataFreeAnswer {
	if _, ok := expr.(*logqlpkg.LiteralExpr); ok {
		return rootScalar
	}
	kind := rootVector
	for {
		switch e := expr.(type) {
		case *logqlpkg.BinOpExpr:
			// Only literal arithmetic, or a single vector with a scalar
			// under an aggregation. Joins and comparisons stay on the binary path.
			if e.VectorMatching != nil || e.ReturnBool || !singletonArithmetic(e.Op) {
				return noDataFreeAnswer
			}
			_, l := e.Left.(*logqlpkg.LiteralExpr)
			_, r := e.Right.(*logqlpkg.LiteralExpr)
			if kind == rootVector && l && r {
				return rootScalar
			}
			_, lv := typedVectorValue(e.Left)
			_, rv := typedVectorValue(e.Right)
			if kind == wrappedVector && (l && rv || r && lv) {
				return wrappedVector
			}
			return noDataFreeAnswer
		case *logqlpkg.VectorAggregation:
			if !keepsSingleton(e) {
				return noDataFreeAnswer
			}
			if _, scalar := binaryScalarValue(e.Inner, 0); scalar {
				switch e.Op {
				case logqlpkg.VectorSum, logqlpkg.VectorCount, logqlpkg.VectorAvg:
					return missingConstantSelector
				default:
					return literalEvaluationFailure
				}
			}
			expr = e.Inner
		case *logqlpkg.OpaqueMetricExpr:
			if _, ok := typedVectorValue(e); ok {
				return kind
			}
			if !e.Typed || e.Func != "label_replace" || len(e.Args) != 4 {
				return noDataFreeAnswer
			}
			if _, scalar := binaryScalarValue(e.Inner, 0); scalar {
				return literalEvaluationFailure
			}
			expr = e.Inner
		default:
			return noDataFreeAnswer
		}
		kind = wrappedVector
	}
}

func singletonArithmetic(op string) bool {
	return op == "+" || op == "-" || op == "*"
}

func keepsSingleton(e *logqlpkg.VectorAggregation) bool {
	switch e.Op {
	case logqlpkg.VectorSum, logqlpkg.VectorAvg, logqlpkg.VectorMin, logqlpkg.VectorMax, logqlpkg.VectorCount, logqlpkg.VectorStddev, logqlpkg.VectorStdvar, logqlpkg.VectorSort, logqlpkg.VectorSortDesc:
		return true
	case logqlpkg.VectorTopK, logqlpkg.VectorBottomK:
		return e.Param >= 1
	}
	return false
}

// A cache hit skips the handler. Check the validated shape only for a
// possible literal and keep the raw log selector path out of the parser.
func cachedConstantKind(query string) dataFreeAnswer {
	text := strings.TrimSpace(query)
	if text == "" || text[0] == '{' {
		return noDataFreeAnswer
	}
	if !strings.ContainsRune("0123456789.+-(#", rune(text[0])) && !containsFold(text, "vector") {
		return noDataFreeAnswer
	}
	switch a := cachedQueryValidation(query).answer; a {
	case rootVector, rootScalar, wrappedVector:
		return a
	}
	return noDataFreeAnswer
}

// Bound intermediate label values as well as the final encoded answer.
// A nested replacement can repeat a captured label many times before
// the encoder sees it, even when the outer aggregation discards it.
type singletonFold struct {
	remaining int
	exceeded  bool
}

func (f *singletonFold) series(node queryplan.Node) (map[string]string, float64, bool) {
	switch n := node.(type) {
	case *queryplan.Scalar:
		return map[string]string{}, n.V, true
	case *queryplan.VectorLit:
		return map[string]string{}, n.V, true
	case *queryplan.BinOp:
		if n.Bool || n.Match != nil || !singletonArithmetic(n.Op) {
			return nil, 0, false
		}
		_, l, okL := f.series(n.L)
		_, r, okR := f.series(n.R)
		if !okL || !okR {
			return nil, 0, false
		}
		v, ok := binarySampleValue(l, r, n.Op, false)
		return map[string]string{}, v, ok
	case *queryplan.Rank:
		// A sort or a positive rank preserves the one input and all labels.
		return f.series(n.In)
	case *queryplan.VectorAgg:
		labels, value, ok := f.series(n.In)
		if !ok {
			return nil, 0, false
		}
		agg := logqlpkg.VectorAggregation{Op: n.Op, Grouping: n.By}
		kept, v, none := foldSingleton(&agg, labels, value, 0, 1)
		return kept, v, !none
	case *queryplan.LabelReplace:
		labels, value, ok := f.series(n.In)
		if !ok {
			return nil, 0, false
		}
		re, err := regexp.Compile("^(?:" + n.Regex + ")$")
		if err != nil {
			return nil, 0, false
		}
		src := labels[n.Src]
		idx := re.FindStringSubmatchIndex(src)
		if idx == nil {
			return labels, value, true
		}
		res, fits := expandLabel(re, n.Replacement, src, idx, f.remaining)
		if !fits {
			f.exceeded = true
			return nil, 0, false
		}
		f.remaining -= len(res)
		return withReplacementValue(labels, n.Dst, res), value, true
	}
	return nil, 0, false
}

// A local constant never reaches the first backend call's budget check.
// Charge its plan and fold on the same request, including validation work
// already done before a memo hit. Leave the backend check open on fallback.
func (p *Proxy) planConstantSeries(r *http.Request, query string, limit int) (map[string]string, float64, bool, error) {
	seg := p.beginPlan(r.Context(), p.limits())
	defer seg.end(true)
	plan := resolvedPlan(query)
	if plan == nil {
		return nil, 0, false, nil
	}
	fold := singletonFold{remaining: limit}
	labels, value, ok := fold.series(plan.Root)
	if fold.exceeded {
		return nil, 0, false, binaryOutputLabelsExceeded(r.Context())
	}
	if ok && seg.Exhausted() {
		return nil, 0, false, p.planTrip(r.Context(), "constant series", seg)
	}
	return labels, value, ok, nil
}

func (p *Proxy) answerConstantSeries(w http.ResponseWriter, r *http.Request, endpoint, query string, start time.Time, kind dataFreeAnswer) bool {
	// A literal in a binary expression is a scalar operand. Only a
	// top-level range request expands a number into a matrix.
	if kind == rootScalar && endpoint == "query_range" {
		if state, _ := r.Context().Value(binaryEvaluationKey{}).(binaryEvaluationState); state.depth > 0 {
			return false
		}
	}
	limit := executionLimitsFrom(r.Context()).BufferedBackendBodyBytes
	labels, value, ok, foldErr := p.planConstantSeries(r, query, limit)
	if foldErr != nil {
		status := p.writeErr(w, r.Context(), foldErr)
		p.metrics.RecordRequest(endpoint, status, time.Since(start))
		return true
	}
	if !ok {
		return false
	}
	if endpoint == "query_range" {
		return p.answerConstantRange(w, r, query, start, labels, value)
	}
	var body []byte
	var err error
	if kind == rootScalar {
		body, ok = evaluateConstantInstantQuery(query, r.FormValue("time"))
		if !ok {
			return false
		}
	} else {
		ctx := binaryEvaluationContext(r.Context())
		if err = checkBinaryOutputSample(ctx); err == nil {
			points := []metricPoint{{ts: constantInstantSeconds(r.FormValue("time")), v: value}}
			body, err = encodeBinarySeriesContext(ctx, map[string]*binaryMatchedSeries{"{}": {labels: labels, points: points}}, "vector", executionLimitsFrom(ctx).BufferedBackendBodyBytes)
		}
	}
	status := http.StatusOK
	if err != nil {
		status = p.writeErr(w, r.Context(), err)
	} else {
		w.Header().Set("Content-Type", lokiJSONUTF8)
		_, _ = w.Write(body)
		p.queryTracker.Record(endpoint, query, time.Since(start), false)
	}
	p.metrics.RecordRequest(endpoint, status, time.Since(start))
	return true
}

// expandLabel lets regexp interpret every capture, including names,
// braces and escaped dollars. If the upper bound exceeds the budget,
// expand one reference at a time so a single template cannot allocate
// the product of its length and its input size.
func expandLabel(re *regexp.Regexp, template, src string, idx []int, remaining int) ([]byte, bool) {
	if len(template) <= remaining && (len(src) == 0 || strings.Count(template, "$") <= (remaining-len(template))/len(src)) {
		return re.ExpandString(nil, template, src, idx), true
	}
	var out []byte
	for len(template) > 0 {
		start := 0
		if strings.HasPrefix(template, "$$") {
			start = 2
		} else if template[0] == '$' {
			start = 1
		}
		end := len(template)
		if i := strings.IndexByte(template[start:], '$'); i >= 0 {
			end = start + i
		}
		out = re.ExpandString(out, template[:end], src, idx)
		if len(out) > remaining {
			return nil, false
		}
		template = template[end:]
	}
	return out, true
}
