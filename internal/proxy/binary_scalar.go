package proxy

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// binaryScalarValue is the value of a scalar expression: literals and
// arithmetic of them, which Loki folds into one literal.
func binaryScalarValue(expr logqlpkg.Expr, depth int) (float64, bool) {
	value, isVector, ok := binaryConstantValue(expr, depth)
	return value, ok && !isVector
}

// binaryConstantValue folds an expression of literals and vector(n) into its
// value, and says whether any operand was a vector(n), making the result a
// one-sample vector with no labels instead of a scalar. A division by zero is
// NaN, as in Loki (registry semantics/binary-division-by-zero-nan). A comparison with a
// vector operand needs the bool modifier and the generic binary path.
func binaryConstantValue(expr logqlpkg.Expr, depth int) (value float64, isVector, ok bool) {
	if depth >= 64 {
		return 0, false, false
	}
	switch e := expr.(type) {
	case *logqlpkg.LiteralExpr:
		return e.Value, false, true
	case *logqlpkg.OpaqueMetricExpr:
		if matches := vectorLiteralRE.FindStringSubmatch(e.Raw); len(matches) == 2 {
			if value, err := strconv.ParseFloat(strings.TrimSpace(matches[1]), 64); err == nil {
				return value, true, true
			}
		}
	case *logqlpkg.BinOpExpr:
		if e.VectorMatching != nil || e.Op == "and" || e.Op == "or" || e.Op == "unless" {
			return 0, false, false
		}
		left, leftVector, leftOK := binaryConstantValue(e.Left, depth+1)
		right, rightVector, rightOK := binaryConstantValue(e.Right, depth+1)
		if !leftOK || !rightOK || ((leftVector || rightVector) && isComparisonOp(e.Op)) {
			return 0, false, false
		}
		if e.Op == "/" && right == 0 {
			return math.NaN(), leftVector || rightVector, true
		}
		value, _ := binarySampleValue(left, right, e.Op, true)
		return value, leftVector || rightVector, true
	}
	return 0, false, false
}

func isComparisonOp(op string) bool {
	switch op {
	case "==", "!=", ">", "<", ">=", "<=":
		return true
	}
	return false
}

func binaryConstantVectorResponse(r *http.Request, value float64, resultType string) ([]byte, error) {
	if resultType == "matrix" {
		return binaryConstantResponse(r, value, resultType)
	}
	ts, ok := parseLokiTimeToUnixNano(r.FormValue("time"))
	if !ok {
		return nil, fmt.Errorf("invalid vector evaluation time")
	}
	ctx := binaryEvaluationContext(r.Context())
	if err := checkBinaryOutputSample(ctx); err != nil {
		return nil, err
	}
	points := []metricPoint{{ts: lokiSampleSeconds(ts), v: value}}
	return encodeBinarySeriesContext(ctx, map[string]*binaryMatchedSeries{"{}": {labels: map[string]string{}, points: points}}, "vector", executionLimitsFrom(ctx).BufferedBackendBodyBytes)
}

func binaryConstantResponse(r *http.Request, value float64, resultType string) ([]byte, error) {
	return constantSeriesResponse(r, value, resultType, map[string]string{})
}
func constantSeriesResponse(r *http.Request, value float64, resultType string, labels map[string]string) ([]byte, error) {
	encoded := strconv.FormatFloat(value, 'f', -1, 64)
	if resultType != "matrix" {
		ts, ok := parseLokiTimeToUnixNano(r.FormValue("time"))
		if !ok {
			return nil, fmt.Errorf("invalid scalar evaluation time")
		}
		// Loki's frontend marshalScalar passes the millisecond timestamp to
		// model.TimeFromUnix (seconds), so a scalar is stamped in integer
		// milliseconds, unlike the vector and matrix samples.
		return json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "scalar", "result": []any{ts / int64(time.Millisecond), encoded}}})
	}
	start, startOK := parseLokiTimeToUnixNano(r.FormValue("start"))
	end, endOK := parseLokiTimeToUnixNano(r.FormValue("end"))
	step, stepOK := parsePositiveStepDuration(r.FormValue("step"))
	evaluations := stepCount(start, end, int64(step))
	if !startOK || !endOK || !stepOK || end < start {
		return nil, fmt.Errorf("invalid or excessive scalar evaluation range")
	}
	if err := requestBoundsFrom(r.Context()).Check(limitspec.MetricEvalPoints, evaluations); err != nil {
		return nil, err
	}
	ctx := binaryEvaluationContext(r.Context())
	budget := binaryOutputBudget(ctx)
	if int(evaluations) > budget.outputSamples {
		return nil, binaryOutputSamplesExceeded(budget, int(evaluations))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The range is known in full. Charge it before encoding as for materialized points.
	budget.outputSamples -= int(evaluations)
	grid := constantMatrix{start: start, step: int64(step), count: int(evaluations), value: encoded}
	stream, _ := ctx.Value(binaryAnswerStreamKey{}).(*answerStream)
	series := map[string]*binaryMatchedSeries{"{}": {labels: labels}}
	body, err := encodeBinarySeriesBody(ctx, series, "matrix", executionLimitsFrom(ctx).BufferedBackendBodyBytes, stream, &grid)
	return body, heldWholeError(ctx, err, evaluations)
}
