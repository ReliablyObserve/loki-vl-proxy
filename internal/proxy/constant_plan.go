package proxy

import (
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// A constant query (lower.Constant: numbers, vector(n), binary operations of them and label_replace calls around
// one that answers a vector) reads no log data. The handlers answer it from its plan's operators, evaluated once,
// at every evaluation time of the request, and send nothing to VictoriaLogs (semantics/constant-query-from-plan).

// constantValue is the value of a constant operator: a number, or a vector of at most one sample (every operand of a
// constant query has the same, empty, label set until a label_replace call at the root writes labels).
type constantValue struct {
	v      float64
	vector bool
	// empty is a vector with no sample: a comparison that kept nothing, or a set operation that dropped its sample.
	empty  bool
	labels map[string]string
}

// constantPlanOp is the operator tree of a constant query, read from the query's resolved plan, or nil for any other
// query. A query with a stream selector is not planned here: every query that reads log data has one. A
// label_replace argument may hold a brace, so such a query is planned.
func constantPlanOp(query string) physical.Op {
	if strings.IndexByte(query, '{') >= 0 && !strings.Contains(query, "label_replace") {
		return nil
	}
	p := resolvedPlan(query)
	if p == nil {
		return nil
	}
	op, ok, err := lower.ConstantPlan(p.Root)
	if !ok || err != nil {
		return nil
	}
	return op
}

// ServesConstantQuery reports a query the handlers answer from its plan's operators (serveConstantQuery), with no
// VictoriaLogs request: the corpus shadow holds such a row to those operators.
func ServesConstantQuery(query string) bool {
	op := constantPlanOp(strings.TrimSpace(query))
	if op == nil {
		return false
	}
	_, ok := evalConstant(op)
	return ok
}

// evalConstant evaluates a constant operator tree as Loki does: arithmetic on the values (a zero divisor of / and %
// gives NaN, binarySampleValue), a comparison with the bool modifier or of two numbers gives 0 or 1, one without it
// keeps the vector operand's sample when it holds, and the set operators keep or drop a vector's sample by the other operand's
// presence (the label sets are equal, so every vector matching pairs the two samples). ok is false for an operator
// the evaluator does not know.
func evalConstant(op physical.Op) (constantValue, bool) {
	switch o := op.(type) {
	case physical.ScalarOp:
		return constantValue{v: o.V}, true
	case physical.VectorOp:
		return constantValue{v: o.V, vector: true}, true
	case physical.LabelMap:
		in, ok := evalConstant(o.In)
		if !ok || !in.vector {
			return constantValue{}, false
		}
		labels := map[string]string{}
		for _, spec := range o.Replace {
			re, err := regexp.Compile("^(?:" + spec.Regex + ")$")
			if err != nil {
				return constantValue{}, false
			}
			labels = replaceLabel(labels, re, spec)
		}
		in.labels = labels
		return in, true
	case physical.Binary:
		l, lok := evalConstant(o.L)
		r, rok := evalConstant(o.R)
		if !lok || !rok {
			return constantValue{}, false
		}
		return evalConstantBinary(o.Op, o.Bool, l, r)
	}
	return constantValue{}, false
}

func evalConstantBinary(op string, returnBool bool, l, r constantValue) (constantValue, bool) {
	switch op {
	case "and":
		l.empty = l.empty || r.empty
		return l, l.vector && r.vector
	case "or":
		if l.empty {
			return r, l.vector && r.vector
		}
		return l, l.vector && r.vector
	case "unless":
		l.empty = l.empty || !r.empty
		return l, l.vector && r.vector
	}
	out := constantValue{vector: l.vector || r.vector}
	if l.empty || r.empty {
		out.empty = true
		return out, true
	}
	// A comparison of two numbers answers 0 or 1 with or without the bool modifier, as Loki does (its recorded
	// answers in binary_operator_values).
	value, keep := binarySampleValue(l.v, r.v, op, returnBool || !out.vector)
	if isComparisonOp(op) && !returnBool && !l.vector && r.vector {
		// A comparison of a number with a vector keeps the vector's sample, whichever side it is on.
		value = r.v
	}
	out.v, out.empty = value, !keep
	return out, true
}

// errInvalidConstantRange is a range the handler did not check: it checks every range before it plans a query.
var errInvalidConstantRange = errors.New("invalid constant evaluation range")

// serveConstantQuery answers a constant query from its plan (constantPlanOp) and reports whether it did: a scalar
// answers a scalar on query and a series with no labels on query_range; a vector answers its sample, if it has one,
// at every evaluation time. Nothing is sent to VictoriaLogs.
func (p *Proxy) serveConstantQuery(w http.ResponseWriter, r *http.Request, endpoint, query string, start time.Time) bool {
	op := constantPlanOp(query)
	if op == nil {
		return false
	}
	value, ok := evalConstant(op)
	if !ok {
		return false
	}
	// The planning budget is checked as before a VictoriaLogs call: a constant query sends none, and a request that
	// spent its planning time (a long query's validation) answers the same 400 as any other query.
	var body []byte
	err := p.planBudgetBeforeBackend(r.Context())
	if err == nil {
		body, err = constantResponse(r, value, endpoint == "query")
	}
	status := http.StatusOK
	if err != nil {
		status = p.fail(w, r, err)
	} else {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}
	elapsed := time.Since(start)
	if endpoint == "query" {
		p.metrics.RecordRequest(endpoint, status, elapsed)
	} else {
		p.recordRangeRequest(r.Context(), endpoint, status, elapsed)
	}
	if err == nil {
		p.queryTracker.Record(endpoint, query, elapsed, false)
	}
	return true
}

// constantResponse is Loki's answer for a constant value over the request's evaluation times: one for query (now
// when the request has no time), every step from start to end for query_range. A scalar on query is stamped in integer
// milliseconds (constantInstantMillis); the samples of a vector or a matrix in seconds. The evaluation times count
// against the request's metric evaluation points and the samples against -binary-metric-max-output-samples, through
// the limit resolver; every sample has the same value, so the answer is written as bytes, with no value per sample.
func constantResponse(r *http.Request, value constantValue, instant bool) ([]byte, error) {
	encoded := strconv.FormatFloat(value.v, 'f', -1, 64)
	if instant && !value.vector {
		return json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "scalar", "result": []any{constantInstantMillis(r.FormValue("time")), encoded}}})
	}
	ctx := r.Context()
	bounds := requestBoundsFrom(ctx)
	resultType, start, step, n := "vector", parseInstantVectorTime(r.FormValue("time")), int64(0), int64(1)
	if !instant {
		resultType = "matrix"
		var startOK, endOK, stepOK bool
		var end int64
		var d time.Duration
		start, startOK = parseLokiTimeToUnixNano(r.FormValue("start"))
		end, endOK = parseLokiTimeToUnixNano(r.FormValue("end"))
		d, stepOK = parsePositiveStepDuration(r.FormValue("step"))
		if !startOK || !endOK || !stepOK || end < start {
			return nil, errInvalidConstantRange
		}
		step, n = int64(d), stepCount(start, end, int64(d))
		if err := bounds.Check(limitspec.MetricEvalPoints, n); err != nil {
			return nil, err
		}
	}
	if value.empty {
		n = 0
	}
	if err := bounds.Check(limitspec.BinaryOutputSamples, n); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	labels := value.labels
	if labels == nil {
		labels = map[string]string{}
	}
	metric, err := json.Marshal(labels)
	if err != nil {
		return nil, err
	}
	// The answer is bounded by construction: at most n samples of `[<time>,"<value>"],` (a time in seconds with
	// milliseconds is at most 24 bytes, a value at most 24), and the labels the query's own label_replace calls write.
	// The capacity hint is capped (constantAnswerPrealloc): a longer answer grows by append.
	size := constantAnswerPrealloc
	if m, per := len(metric), int64(len(encoded)+30); m < constantAnswerPrealloc && per < constantAnswerPrealloc &&
		n <= constantAnswerPrealloc/per {
		if want := int64(64+m) + n*per; want < constantAnswerPrealloc {
			size = int(want)
		}
	}
	buf := make([]byte, 0, size)
	buf = append(append(append(buf, `{"status":"success","data":{"resultType":"`...), resultType...), `","result":[`...)
	if n > 0 {
		buf = append(append(buf, `{"metric":`...), metric...)
		if instant {
			buf = appendConstantSample(append(buf, `,"value":`...), start, encoded)
		} else {
			buf = append(buf, `,"values":[`...)
			for i := int64(0); i < n; i++ {
				if i > 0 {
					buf = append(buf, ',')
				}
				buf = appendConstantSample(buf, start+i*step, encoded)
			}
			buf = append(buf, ']')
		}
		buf = append(buf, '}')
	}
	return append(buf, "]}}"...), nil
}

// constantAnswerPrealloc is the most a constant answer's buffer reserves before it is written (1 MiB).
const constantAnswerPrealloc = 1 << 20

// appendConstantSample appends the sample `[<time>,"<value>"]`: the time in seconds with milliseconds, as
// encoding/json writes it (lokiSampleSeconds).
func appendConstantSample(buf []byte, ns int64, encoded string) []byte {
	buf = strconv.AppendFloat(append(buf, '['), lokiSampleSeconds(ns), 'f', -1, 64)
	return append(append(append(buf, `,"`...), encoded...), `"]`...)
}
