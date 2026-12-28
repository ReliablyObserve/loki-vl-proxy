package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// binarySample is one sample of an operand at one evaluation. of is the series it belongs to: what an evaluation needs
// of its labels is worked out once per series, not once per step.
type binarySample struct {
	labels map[string]string
	value  float64
	of     *binaryOperandSeries
}

// binaryOperandSeries is one series of an operand's answer.
type binaryOperandSeries struct {
	Metric map[string]string `json:"metric"`
	Value  []any             `json:"value"`
	Values binaryPoints      `json:"values"`

	match *binaryMatchKey  // its match key in the join running (binaryJoin.matchOf)
	out   *binaryJoinedOut // the output series of its last match, with the series it matched
	with  *binaryOperandSeries
}

// points are the series' samples: a matrix's values, a vector's value.
func (s *binaryOperandSeries) points() binaryPoints {
	if len(s.Value) == 2 {
		return append(s.Values, binaryPointOf(s.Value))
	}
	return s.Values
}

// binaryPoint is one sample of an operand. fault says why it is none: the join answers it where it reads the sample.
type binaryPoint struct {
	metricPoint
	fault binaryPointFault
}

type binaryPointFault uint8

const (
	binaryPointNotPair binaryPointFault = iota + 1
	binaryPointNoTimestamp
)

func binaryPointOf(point []any) binaryPoint {
	if len(point) != 2 {
		return binaryPoint{fault: binaryPointNotPair}
	}
	ts, ok := point[0].(float64)
	if !ok {
		return binaryPoint{fault: binaryPointNoTimestamp}
	}
	return binaryPoint{metricPoint: metricPoint{ts: ts, v: parsePointValue(point[1])}}
}

// binaryPoints reads the samples of a matrix series without a slice and two boxed values per sample.
type binaryPoints []binaryPoint

// UnmarshalJSON reads `[[seconds,"value"],...]`, the form of every answer; any other form is read generically.
func (p *binaryPoints) UnmarshalJSON(data []byte) error {
	if points, ok := scanBinaryPoints(data); ok {
		*p = points
		return nil
	}
	var generic [][]any
	if err := json.Unmarshal(data, &generic); err != nil {
		return err
	}
	*p = make(binaryPoints, len(generic))
	for i, point := range generic {
		(*p)[i] = binaryPointOf(point)
	}
	return nil
}

func scanBinaryPoints(data []byte) (binaryPoints, bool) {
	if len(data) < 2 || data[0] != '[' || data[len(data)-1] != ']' {
		return nil, false
	}
	rest := data[1 : len(data)-1]
	points := make(binaryPoints, 0, bytes.Count(rest, []byte{'['}))
	for len(rest) > 0 {
		if len(points) > 0 {
			if rest[0] != ',' {
				return nil, false
			}
			rest = rest[1:]
		}
		comma, end := bytes.IndexByte(rest, ','), bytes.IndexByte(rest, ']')
		if len(rest) == 0 || rest[0] != '[' || comma < 0 || end < comma+3 || rest[comma+1] != '"' || rest[end-1] != '"' {
			return nil, false
		}
		text := rest[comma+2 : end-1]
		if bytes.IndexByte(text, '\\') >= 0 || bytes.IndexByte(text, '"') >= 0 {
			return nil, false
		}
		ts, err := strconv.ParseFloat(string(rest[1:comma]), 64)
		if err != nil {
			return nil, false
		}
		v, _ := strconv.ParseFloat(string(text), 64) // as parsePointValue reads it
		points = append(points, binaryPoint{metricPoint: metricPoint{ts: ts, v: v}})
		rest = rest[end+1:]
	}
	return points, true
}

func decodeBinaryOperand(body []byte) ([]*binaryOperandSeries, error) {
	var response struct {
		Data struct {
			Result []*binaryOperandSeries `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, err
	}
	series := response.Data.Result
	for i := range series {
		if series[i] == nil { // a null element, which a struct element reads as an empty series
			series[i] = &binaryOperandSeries{}
		}
	}
	return series, nil
}

// contextPoll reads ctx.Err at the first call and then every contextPollEvery-th: a request's context is a long chain
// that each read walks, and a loop over samples does less work per sample than that walk costs.
type contextPoll struct {
	ctx context.Context
	n   uint
}

const contextPollEvery = 256

func (c *contextPoll) err() error {
	c.n++
	if c.n%contextPollEvery != 1 {
		return nil
	}
	return c.ctx.Err()
}

func binarySamplesByTime(ctx context.Context, body []byte) (map[float64][]binarySample, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	series, err := decodeBinaryOperand(body)
	if err != nil {
		return nil, err
	}
	return binarySamplesOf(ctx, series)
}

func binarySamplesOf(ctx context.Context, operand []*binaryOperandSeries) (map[float64][]binarySample, error) {
	result := make(map[float64][]binarySample)
	count, limit := int64(0), requestBoundsFrom(ctx).Value(limitspec.BinaryOperandSamples)
	poll := contextPoll{ctx: ctx}
	for _, series := range operand {
		for _, point := range series.points() {
			if err := poll.err(); err != nil {
				return nil, err
			}
			switch point.fault {
			case binaryPointNotPair:
				return nil, fmt.Errorf("invalid binary operand sample")
			case binaryPointNoTimestamp:
				return nil, fmt.Errorf("invalid binary operand timestamp")
			}
			count++
			if count > limit {
				return nil, limitExceeded(limitspec.BinaryOperandSamples, limit, count)
			}
			result[point.ts] = append(result[point.ts], binarySample{series.Metric, point.v, series})
		}
	}
	return result, nil
}

func binaryMatchingLabels(labels map[string]string, vm *physical.Matching) map[string]string {
	selected := make(map[string]string, len(labels))
	if vm != nil && (vm.MatchOn || len(vm.On) > 0) {
		for _, name := range vm.On {
			if v := labels[name]; v != "" {
				selected[name] = v
			}
		}
		return selected
	}
	for name, value := range labels {
		if value != "" {
			selected[name] = value
		}
	}
	if vm != nil {
		for _, name := range vm.Ignoring {
			delete(selected, strings.TrimSpace(name))
		}
	}
	return selected
}

func binaryLabelKey(labels map[string]string) string {
	b, _ := json.Marshal(labels)
	return string(b)
}

func binaryResultLabels(many, one map[string]string, vm *physical.Matching) map[string]string {
	if vm == nil {
		// Loki writes the result without the empty labels an operand holds (a label a template wrote empty,
		// semantics/template-empty-label-grouping), as it does under on and ignoring.
		return binaryMatchingLabels(many, nil)
	}
	grouped := vm.GroupSide != "" || len(vm.GroupLeft) > 0 || len(vm.GroupRight) > 0
	if !grouped {
		return binaryMatchingLabels(many, vm)
	}
	result := make(map[string]string, len(many))
	for k, v := range many {
		result[k] = v
	}
	include := vm.GroupLeft
	if vm.GroupSide == "group_right" || len(vm.GroupRight) > 0 {
		include = vm.GroupRight
	}
	for _, name := range include {
		if v := one[name]; v != "" {
			result[name] = v
		} else {
			delete(result, name)
		}
	}
	return result
}

func binarySampleValue(a, b float64, op string, returnBool bool) (float64, bool) {
	switch op {
	case "+":
		return a + b, true
	case "-":
		return a - b, true
	case "*":
		return a * b, true
	// Loki guards a zero right operand of / and % with NaN, whatever the left
	// operand is (registry semantics/binary-division-by-zero-nan), where
	// IEEE division gives +Inf or -Inf.
	case "/":
		if b == 0 {
			return math.NaN(), true
		}
		return a / b, true
	case "%":
		if b == 0 {
			return math.NaN(), true
		}
		return math.Mod(a, b), true
	case "^":
		return math.Pow(a, b), true
	}
	match := false
	switch op {
	case "==":
		match = a == b
	case "!=":
		match = a != b
	case ">":
		match = a > b
	case "<":
		match = a < b
	case ">=":
		match = a >= b
	case "<=":
		match = a <= b
	}
	if returnBool {
		if match {
			return 1, true
		}
		return 0, true
	}
	return a, match
}

// binaryMatchedSeries is a series of an answer the proxy evaluates. points are its samples; texts, the samples of an
// answer read back whose values keep the text they were read with (the level rename of an operand, binary_logql.go).
type binaryMatchedSeries struct {
	labels map[string]string
	points []metricPoint
	texts  [][]any
}

func matchBinaryMetricResults(left, right []byte, op, resultType string, vm *physical.Matching, returnBool bool) ([]byte, error) {
	return matchBinaryMetricResultsContext(context.Background(), left, right, op, resultType, vm, returnBool)
}

func matchBinaryMetricResultsContext(ctx context.Context, left, right []byte, op, resultType string, vm *physical.Matching, returnBool bool) ([]byte, error) {
	ctx = binaryEvaluationContext(ctx)
	for _, body := range [][]byte{left, right} {
		if err := checkBinaryDecodeBudget(ctx, body); err != nil {
			return nil, err
		}
	}
	// Loki joins one evaluation at a time and stops at the first that fails:
	// the cardinality failure is raised where it falls, not before an
	// earlier evaluation's own error.
	// An operand that does not decode has no series to check; its error is raised where its samples are read.
	leftSeries, leftErr := decodeBinaryOperand(left)
	rightSeries, rightErr := decodeBinaryOperand(right)
	cardinalityTS, cardinalityErr := validateBinaryVectorCardinality(ctx, leftSeries, rightSeries, op, vm)
	if _, rejected := cardinalityErr.(vectorMatchError); cardinalityErr != nil && !rejected {
		return nil, cardinalityErr
	}
	if leftErr != nil {
		return nil, leftErr
	}
	lhs, err := binarySamplesOf(ctx, leftSeries)
	if err != nil {
		return nil, err
	}
	if rightErr != nil {
		return nil, rightErr
	}
	rhs, err := binarySamplesOf(ctx, rightSeries)
	if err != nil {
		return nil, err
	}
	axis := make([]float64, 0, len(lhs)+len(rhs))
	seen := make(map[float64]bool)
	for ts := range lhs {
		axis = append(axis, ts)
		seen[ts] = true
	}
	for ts := range rhs {
		if !seen[ts] {
			axis = append(axis, ts)
		}
	}
	sort.Float64s(axis)
	join := &binaryJoin{ctx: ctx, poll: contextPoll{ctx: ctx}, budget: binaryOutputBudget(ctx), op: op, vm: vm, returnBool: returnBool,
		keys: map[string]*binaryMatchKey{}, outs: map[string]*binaryJoinedOut{}, series: map[string]*binaryMatchedSeries{}}
	for _, ts := range axis {
		if err := join.poll.err(); err != nil {
			return nil, err
		}
		if cardinalityErr != nil && ts == cardinalityTS {
			return nil, cardinalityErr
		}
		if err := join.evaluate(ts, lhs[ts], rhs[ts]); err != nil {
			return nil, err
		}
	}
	return encodeBinarySeriesContext(ctx, join.series, resultType, executionLimitsFrom(ctx).BufferedBackendBodyBytes)
}

func matchBinaryScalarContext(ctx context.Context, body []byte, scalar float64, scalarLeft bool, op, resultType string, returnBool bool) ([]byte, error) {
	ctx = binaryEvaluationContext(ctx)
	if err := checkBinaryDecodeBudget(ctx, body); err != nil {
		return nil, err
	}
	points, err := binarySamplesByTime(ctx, body)
	if err != nil {
		return nil, err
	}
	axis := make([]float64, 0, len(points))
	for ts := range points {
		axis = append(axis, ts)
	}
	sort.Float64s(axis)
	join := &binaryJoin{ctx: ctx, poll: contextPoll{ctx: ctx}, budget: binaryOutputBudget(ctx),
		outs: map[string]*binaryJoinedOut{}, series: map[string]*binaryMatchedSeries{}}
	for _, ts := range axis {
		for _, sample := range points[ts] {
			if err := join.poll.err(); err != nil {
				return nil, err
			}
			a, b := sample.value, scalar
			if scalarLeft {
				a, b = b, a
			}
			value, keep := binarySampleValue(a, b, op, returnBool)
			if !keep {
				continue
			}
			if err := join.budget.takeOutputSample(); err != nil {
				return nil, err
			}
			// Filtered vector/scalar comparisons retain the vector value,
			// including when the scalar is syntactically on the left.
			if !returnBool && (op == "==" || op == "!=" || op == ">" || op == "<" || op == ">=" || op == "<=") {
				value = sample.value
			}
			out := join.outOf(sample.of, nil)
			if err := join.open(out); err != nil {
				return nil, err
			}
			out.series.points = append(out.series.points, metricPoint{ts: ts, v: value})
		}
	}
	return encodeBinarySeriesContext(ctx, join.series, resultType, executionLimitsFrom(ctx).BufferedBackendBodyBytes)
}

// binaryJoin matches the evaluations of one binary expression, oldest first. Match keys and output series are found
// once per series (or matched pair) and carry the evaluation that last used them, so an evaluation compares marks
// where it would build a key per sample and a set per step.
type binaryJoin struct {
	ctx        context.Context
	poll       contextPoll
	budget     *binaryExecutionBudget
	op         string
	vm         *physical.Matching
	returnBool bool
	step       int // the evaluation running, from 1

	keys   map[string]*binaryMatchKey
	outs   map[string]*binaryJoinedOut
	series map[string]*binaryMatchedSeries // the answer
}

// binaryMatchKey is one value of the matching labels. left and right are the evaluations that last held it on that
// side, and one the right side's sample of that evaluation (its last, as a map keeps it).
type binaryMatchKey struct {
	left, right int
	one         binarySample
}

// binaryJoinedOut is one output label set. matched is the evaluation that last produced it; series is nil until a
// sample of it is kept.
type binaryJoinedOut struct {
	key     string
	labels  map[string]string
	matched int
	series  *binaryMatchedSeries
}

func (j *binaryJoin) matchOf(s *binaryOperandSeries) *binaryMatchKey {
	if s.match == nil {
		key := binaryLabelKey(binaryMatchingLabels(s.Metric, j.vm))
		if j.keys[key] == nil {
			j.keys[key] = &binaryMatchKey{}
		}
		s.match = j.keys[key]
	}
	return s.match
}

// outOf is the output series of many joined with one, or of many alone (one nil: a set operation, a scalar).
func (j *binaryJoin) outOf(many, one *binaryOperandSeries) *binaryJoinedOut {
	if many.out != nil && many.with == one {
		return many.out
	}
	labels := many.Metric
	if one != nil {
		labels = binaryResultLabels(many.Metric, one.Metric, j.vm)
	}
	key := binaryLabelKey(labels)
	if j.outs[key] == nil {
		j.outs[key] = &binaryJoinedOut{key: key, labels: labels}
	}
	many.out, many.with = j.outs[key], one
	return many.out
}

// open adds out to the answer; its labels are encoded once per series, so they are charged once.
func (j *binaryJoin) open(out *binaryJoinedOut) error {
	if out.series != nil {
		return nil
	}
	if err := checkBinaryOutputLabels(j.ctx, out.labels); err != nil {
		return err
	}
	out.series = &binaryMatchedSeries{labels: out.labels}
	j.series[out.key] = out.series
	return nil
}

func (j *binaryJoin) emit(ts, value float64, out *binaryJoinedOut) error {
	if err := j.budget.takeOutputSample(); err != nil {
		return err
	}
	if err := j.open(out); err != nil {
		return err
	}
	s := out.series
	if n := len(s.points); n > 0 && s.points[n-1].ts == ts {
		return vectorMatchError("multiple matches for labels: grouping labels must ensure unique matches")
	}
	s.points = append(s.points, metricPoint{ts: ts, v: value})
	return nil
}

func (j *binaryJoin) evaluate(ts float64, lhs, rhs []binarySample) error {
	j.step++
	if j.op == "and" || j.op == "or" || j.op == "unless" {
		return j.evaluateSet(ts, lhs, rhs)
	}
	swap := j.vm != nil && (j.vm.GroupSide == "group_right" || len(j.vm.GroupRight) > 0)
	if swap {
		lhs, rhs = rhs, lhs
	}
	for _, sample := range rhs {
		if err := j.poll.err(); err != nil {
			return err
		}
		key := j.matchOf(sample.of)
		key.right, key.one = j.step, sample
	}
	for _, sample := range lhs {
		if err := j.poll.err(); err != nil {
			return err
		}
		key := j.matchOf(sample.of)
		if key.right != j.step {
			continue
		}
		match := key.one
		out := j.outOf(sample.of, match.of)
		if out.matched == j.step {
			return vectorMatchError("multiple matches for labels: grouping labels must ensure unique matches")
		}
		out.matched = j.step
		a, b := sample.value, match.value
		if swap {
			a, b = b, a
		}
		value, keep := binarySampleValue(a, b, j.op, j.returnBool)
		if !keep {
			continue
		}
		if err := j.emit(ts, value, out); err != nil {
			return err
		}
	}
	return nil
}

func (j *binaryJoin) evaluateSet(ts float64, lhs, rhs []binarySample) error {
	for _, sample := range rhs {
		if err := j.poll.err(); err != nil {
			return err
		}
		j.matchOf(sample.of).right = j.step
	}
	for _, sample := range lhs {
		if err := j.poll.err(); err != nil {
			return err
		}
		key := j.matchOf(sample.of)
		key.left = j.step
		if held := key.right == j.step; j.op == "or" || held == (j.op == "and") {
			if err := j.emit(ts, sample.value, j.outOf(sample.of, nil)); err != nil {
				return err
			}
		}
	}
	if j.op != "or" {
		return nil
	}
	for _, sample := range rhs {
		if err := j.poll.err(); err != nil {
			return err
		}
		if j.matchOf(sample.of).left != j.step {
			if err := j.emit(ts, sample.value, j.outOf(sample.of, nil)); err != nil {
				return err
			}
		}
	}
	return nil
}
