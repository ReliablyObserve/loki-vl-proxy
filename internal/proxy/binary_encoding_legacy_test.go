package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
)

// The binary answer encoder as it was before samples were held as numbers (a point a []any of a timestamp and its
// value's text): the reference the encoder's tests and fuzz target compare the bytes and errors of the encoder with.

// legacyBinarySeries is a series as the encoder held it before.
type legacyBinarySeries struct {
	labels map[string]string
	points [][]any
}

type legacyBinaryJSONEncoder struct {
	w          *binaryOperandResponse
	samples    int
	maxSamples int // -binary-metric-max-output-samples
}

func (e *legacyBinaryJSONEncoder) raw(text string) { _, _ = e.w.Write([]byte(text)) }
func (e *legacyBinaryJSONEncoder) quoted(value string) {
	if e.w.err != nil {
		return
	}
	size, err := binaryJSONStringSize(e.w.ctx, value)
	if err != nil {
		e.w.err = err
		return
	}
	if size > e.w.budget.bytes {
		e.w.err = newBinaryBudgetError(flagBinaryMetricMaxOperandBytes)
		return
	}
	if size > e.w.limit-e.w.body.Len() {
		e.w.err = newBufferLimitError(flagBackendMaxBufferedResponseBytes, int64(e.w.limit)+1, int64(e.w.limit), causeBinaryEncoded)
		return
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		e.w.err = err
		return
	}
	_, _ = e.w.Write(encoded)
}

func (e *legacyBinaryJSONEncoder) metric(labels map[string]string) {
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	e.raw("{")
	for i, key := range keys {
		if e.w.err != nil {
			return
		}
		if i > 0 {
			e.raw(",")
		}
		e.quoted(key)
		e.raw(":")
		e.quoted(labels[key])
	}
	e.raw("}")
}

func (e *legacyBinaryJSONEncoder) point(point []any) {
	if e.w.err != nil {
		return
	}
	if len(point) != 2 {
		e.w.err = fmt.Errorf("invalid or excessive binary output samples")
		return
	}
	if e.samples >= e.maxSamples {
		e.w.err = limitExceeded(limitspec.BinaryOutputSamples, int64(e.maxSamples), int64(e.samples)+1)
		return
	}
	e.samples++
	// Only numeric timestamps are encoded; arbitrary objects cannot allocate
	// an unbounded temporary JSON document here.
	switch point[0].(type) {
	case float64, int, int64:
	default:
		e.w.err = fmt.Errorf("invalid binary output timestamp")
		return
	}
	stamp, err := json.Marshal(point[0])
	if err != nil {
		e.w.err = err
		return
	}
	value, ok := point[1].(string)
	if !ok {
		e.w.err = fmt.Errorf("invalid binary output value")
		return
	}
	e.raw("[")
	_, _ = e.w.Write(stamp)
	e.raw(",")
	e.quoted(value)
	e.raw("]")
}

func legacyEncodeBinarySeries(ctx context.Context, series map[string]*legacyBinarySeries, resultType string, limit int) ([]byte, error) {
	ctx = binaryEvaluationContext(ctx)
	state := ctx.Value(binaryEvaluationKey{}).(binaryEvaluationState)
	w := &binaryOperandResponse{header: make(http.Header), ctx: ctx, budget: state.budget, limit: limit}
	e := legacyBinaryJSONEncoder{w: w, maxSamples: executionLimitsFrom(ctx).BinaryOutputSamples}
	keys := make([]string, 0, len(series))
	for key := range series {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	e.raw(`{"status":"success","data":{"resultType":`)
	e.quoted(resultType)
	e.raw(`,"result":[`)
	for i, key := range keys {
		if w.err != nil {
			return nil, w.err
		}
		if i > 0 {
			e.raw(",")
		}
		s := series[key]
		e.raw(`{"metric":`)
		e.metric(s.labels)
		if resultType == "matrix" {
			e.raw(`,"values":[`)
			for j, point := range s.points {
				if w.err != nil {
					return nil, w.err
				}
				if j > 0 {
					e.raw(",")
				}
				e.point(point)
			}
			e.raw("]")
		} else {
			if len(s.points) == 0 {
				return nil, fmt.Errorf("missing binary output sample")
			}
			e.raw(`,"value":`)
			e.point(s.points[0])
		}
		e.raw("}")
	}
	e.raw("]}}")
	if w.err != nil {
		return nil, w.err
	}
	return w.body.Bytes(), nil
}
