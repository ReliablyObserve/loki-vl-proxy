package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// Compute encoding/json's quoted size without allocating its escaped copy. Cancellation is checked every 4 KiB of a
// long string only: a label or a point costs no walk down the request's context chain (its callers check once a
// series).
func binaryJSONStringSize(ctx context.Context, value string) (int, error) {
	size := 2
	for i := 0; i < len(value); {
		if i > 0 && i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
		}
		c := value[i]
		if c < utf8.RuneSelf {
			switch c {
			case '"', '\\', '\b', '\f', '\n', '\r', '\t':
				size += 2
			case '<', '>', '&':
				size += 6
			default:
				if c < 0x20 {
					size += 6
				} else {
					size++
				}
			}
			i++
			continue
		}
		r, n := utf8.DecodeRuneInString(value[i:])
		if r == utf8.RuneError && n == 1 {
			// Go 1.27 encoding/json emits the UTF-8 replacement character.
			size += 3
		} else if r == '\u2028' || r == '\u2029' {
			size += 6
		} else {
			size += n
		}
		i += n
	}
	return size, nil
}

// Intermediate label expansion and final JSON labels share the same
// request-scoped byte ceiling and the same typed refusal.
func binaryOutputLabelsExceeded(ctx context.Context) error {
	limit := int64(executionLimitsFrom(ctx).BufferedBackendBodyBytes)
	return newBufferLimitError(flagBackendMaxBufferedResponseBytes, limit+1, limit, causeBinaryOutputLabels)
}

func checkBinaryOutputLabels(ctx context.Context, labels map[string]string) error {
	state := ctx.Value(binaryEvaluationKey{}).(binaryEvaluationState)
	for key, value := range labels {
		for _, text := range []string{key, value} {
			size, err := binaryJSONStringSize(ctx, text)
			if err != nil {
				return err
			}
			if size > state.budget.outputLabels {
				return binaryOutputLabelsExceeded(ctx)
			}
			state.budget.outputLabels -= size
		}
	}
	return ctx.Err()
}

// metricPoint is one sample of an answer the proxy evaluates: its timestamp in seconds, the number the answer writes,
// and its value. 16 bytes a sample; the text of both is written only when the answer is (appendMetricPoint).
type metricPoint struct {
	ts float64
	v  float64
}

// appendMetricPoint writes p as Loki writes a sample: `[ts,"v"]`, the timestamp as encoding/json writes a float64
// (appendJSONFloat) and the value as strconv.FormatFloat(v, 'f', -1, 64) in quotes ("NaN", "+Inf" and "-Inf"
// included; the text holds no character JSON escapes).
func appendMetricPoint(dst []byte, p metricPoint) ([]byte, error) {
	dst = append(dst, '[')
	dst, err := appendJSONFloat(dst, p.ts)
	if err != nil {
		return dst, err
	}
	dst = append(dst, ',', '"')
	dst = strconv.AppendFloat(dst, p.v, 'f', -1, 64)
	return append(dst, '"', ']'), nil
}

// appendJSONFloat writes f as encoding/json writes a float64: the shortest text that reads back as f, in 'f' form, in
// 'e' form below 1e-6 and from 1e21 on (with a one-digit negative exponent written without its leading zero), and
// encoding/json's error for NaN and the infinities.
func appendJSONFloat(dst []byte, f float64) ([]byte, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		_, err := json.Marshal(f)
		return dst, err
	}
	format := byte('f')
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	dst = strconv.AppendFloat(dst, f, format, -1, 64)
	if format == 'e' {
		if n := len(dst); n >= 4 && dst[n-4] == 'e' && dst[n-3] == '-' && dst[n-2] == '0' {
			dst[n-2] = dst[n-1]
			dst = dst[:n-1]
		}
	}
	return dst, nil
}

type binaryJSONEncoder struct {
	w *binaryOperandResponse
	// ctx is the request's: the encoder checks it once a series (encodeBinarySeries), not on every write.
	ctx     context.Context
	scratch []byte
}

func (e *binaryJSONEncoder) raw(text string) { _, _ = e.w.Write([]byte(text)) }
func (e *binaryJSONEncoder) quoted(value string) {
	if e.w.err != nil {
		return
	}
	size, err := binaryJSONStringSize(e.ctx, value)
	if err != nil {
		e.w.err = err
		return
	}
	if size > e.w.budget.bytes {
		e.w.err = newBinaryBudgetError(flagBinaryMetricMaxOperandBytes)
		return
	}
	if size > e.w.limit-e.w.body.Len() {
		e.w.err = binaryEncodedTooLarge(e.w.limit)
		return
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		e.w.err = err
		return
	}
	_, _ = e.w.Write(encoded)
}

func (e *binaryJSONEncoder) metric(labels map[string]string) {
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

func (e *binaryJSONEncoder) point(point metricPoint) {
	if e.w.err != nil {
		return
	}
	var err error
	if e.scratch, err = appendMetricPoint(e.scratch[:0], point); err != nil {
		e.w.err = err
		return
	}
	e.writePoint()
}

func (e *binaryJSONEncoder) writePoint() {
	if n := len(e.scratch); n <= e.w.limit-e.w.body.Len() && (e.w.budget == nil || n <= e.w.budget.bytes) {
		_, _ = e.w.Write(e.scratch)
		return
	}
	// The sample passes a bound: written a part at a time, so the part that passes it answers (the value's text
	// is a quoted string, checked as one).
	stamp := e.scratch[1:bytes.IndexByte(e.scratch, ',')]
	value := string(e.scratch[len(stamp)+3 : len(e.scratch)-2])
	e.raw("[")
	_, _ = e.w.Write(stamp)
	e.raw(",")
	e.quoted(value)
	e.raw("]")
}

// textPoint writes a sample read back from an answer (binaryMatchedSeries.texts): a numeric timestamp and the text
// of its value, as it was read.
func (e *binaryJSONEncoder) textPoint(point []any) {
	if e.w.err != nil {
		return
	}
	if len(point) != 2 {
		e.w.err = fmt.Errorf("invalid or excessive binary output samples")
		return
	}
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

// samples is the count of samples s holds.
func (s *binaryMatchedSeries) samples() int { return len(s.points) + len(s.texts) }

// binaryMatrixEnvelope is how a streamed binary matrix answer closes: the encoder writes its opening with the first
// series (the bytes of the buffered answer, key order included).
var binaryMatrixEnvelope = answerEnvelope{close: "]}}"}

func encodeBinarySeriesContext(ctx context.Context, series map[string]*binaryMatchedSeries, resultType string, limit int) ([]byte, error) {
	stream, _ := ctx.Value(binaryAnswerStreamKey{}).(*answerStream)
	return encodeBinarySeries(ctx, series, resultType, limit, stream)
}

// binaryAnswerStreamKey carries the stream of a binary expression's own answer (Proxy.binaryAnswer) to its one
// encoding, the last step of the match.
type binaryAnswerStreamKey struct{}

// encodeBinarySeries encodes series as a Loki answer of resultType within limit bytes. With a stream (a matrix answer
// written to the request's root writer, answer_stream.go), an answer past limit streams instead: the series encoded so
// far are written and every further series is written as it is encoded (nil body then). Every check of the answer
// (its samples against -binary-metric-max-output-samples among them) is made before its first byte goes out; what
// can fail after is the write itself or the request's end. A streamed series' points are dropped once encoded.
func encodeBinarySeries(ctx context.Context, series map[string]*binaryMatchedSeries, resultType string, limit int, stream *answerStream) ([]byte, error) {
	samples := int64(0)
	for _, s := range series {
		samples += int64(s.samples())
	}
	body, err := encodeBinarySeriesBody(ctx, series, resultType, limit, stream, nil)
	return body, heldWholeError(ctx, err, samples)
}

// heldWholeError is err, the answer of an encoding of samples samples, unless err is the buffered bound's
// (-backend-max-buffered-response-bytes: an answer that cannot stream, held whole) and the samples pass
// -binary-metric-max-operand-samples, the samples an answer held whole may hold: then that bound's 400. An answer that
// streams is held to -binary-metric-max-output-samples alone; one held whole answered the samples 400 from 1,000,000
// samples before it streamed, and keeps answering it rather than the buffered bound's 500.
func heldWholeError(ctx context.Context, err error, samples int64) error {
	if typed, ok := lokierr.As(err); ok && ctx != nil {
		if flag, _, _ := typed.Limit(); flag == flagBackendMaxBufferedResponseBytes {
			if held := requestBoundsFrom(ctx).Check(limitspec.BinaryOperandSamples, samples); held != nil {
				return held
			}
		}
	}
	return err
}

// A constantMatrix supplies the samples of a single series without allocating
// a point slice. Timestamps on this grid have millisecond precision just as
// in the materialized matrix, and the formatted value is the same at every step.
type constantMatrix struct {
	start, step int64
	count       int
	value       string
}

func (g *constantMatrix) write(e *binaryJSONEncoder) error {
	for i := range g.count {
		if e.w.err != nil {
			return e.w.err
		}
		if err := e.ctx.Err(); err != nil {
			return err
		}
		if i > 0 {
			e.raw(",")
		}
		e.scratch = appendLokiSampleTime(append(e.scratch[:0], '['), g.start+int64(i)*g.step)
		e.scratch = append(e.scratch, ',', '"')
		e.scratch = append(e.scratch, g.value...)
		e.scratch = append(e.scratch, '"', ']')
		e.writePoint()
	}
	return e.w.err
}

// encodeBinarySeriesBody is encodeBinarySeries before heldWholeError.
func encodeBinarySeriesBody(ctx context.Context, series map[string]*binaryMatchedSeries, resultType string, limit int, stream *answerStream, grid *constantMatrix) ([]byte, error) {
	ctx = binaryEvaluationContext(ctx)
	state := ctx.Value(binaryEvaluationKey{}).(binaryEvaluationState)
	if resultType != "matrix" {
		stream = nil
	}
	// No ctx on the writer: a write would walk the request's context chain; the series loop checks it once a series.
	w := &binaryOperandResponse{header: make(http.Header), budget: state.budget, limit: limit}
	threshold := limit
	if stream != nil {
		// A root answer is never read back: it charges no operand budget, and it is held up to the stream's threshold.
		threshold = stream.threshold(limit)
		w.budget, w.limit = &binaryExecutionBudget{bytes: math.MaxInt}, math.MaxInt
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e := binaryJSONEncoder{w: w, ctx: ctx}
	keys := make([]string, 0, len(series))
	samples := 0
	for key, s := range series {
		keys = append(keys, key)
		if resultType == "matrix" {
			samples += s.samples()
		} else if s.samples() > 0 {
			samples++ // a vector writes a series' first sample
		}
	}
	if grid != nil {
		samples = grid.count
	}
	if err := requestBoundsFrom(ctx).Check(limitspec.BinaryOutputSamples, int64(samples)); err != nil {
		return nil, err
	}
	if grid != nil {
		// Cap the initial reservation for large, streamed and tightly bounded answers.
		hint := 96 + min(samples, 4096)*(16+len(grid.value))
		w.body.Grow(max(0, min(min(hint, 64<<10), min(w.limit, w.budget.bytes))))
	}
	sort.Strings(keys)
	e.raw(`{"status":"success","data":{"resultType":`)
	e.quoted(resultType)
	e.raw(`,"result":[`)
	for i, key := range keys {
		if w.err != nil {
			return nil, w.err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if i > 0 && (stream == nil || !stream.started) {
			e.raw(",")
		}
		s := series[key]
		if err := writeBinarySeries(&e, w, s, resultType, grid); err != nil {
			return nil, err
		}
		if w.err != nil || stream == nil {
			continue
		}
		s.points, s.texts = nil, nil
		if err := streamBinarySeries(stream, w, i, threshold, limit); err != nil {
			return nil, err
		}
	}
	if stream != nil && stream.started {
		if w.err != nil {
			return nil, w.err
		}
		return nil, nil
	}
	e.raw("]}}")
	if w.err != nil {
		return nil, w.err
	}
	if w.body.Len() > limit {
		// Held past the bound with a stream that did not start (its threshold is a test's): the buffered answer.
		return nil, binaryEncodedTooLarge(limit)
	}
	return w.body.Bytes(), nil
}

// writeBinarySeries writes one series of an answer of resultType: its metric, then every sample of a matrix or the
// first sample of a vector. A write error stops it at the next sample.
func writeBinarySeries(e *binaryJSONEncoder, w *binaryOperandResponse, s *binaryMatchedSeries, resultType string, grid *constantMatrix) error {
	e.raw(`{"metric":`)
	e.metric(s.labels)
	if resultType != "matrix" {
		switch {
		case len(s.points) > 0:
			e.raw(`,"value":`)
			e.point(s.points[0])
		case len(s.texts) > 0:
			e.raw(`,"value":`)
			e.textPoint(s.texts[0])
		default:
			return fmt.Errorf("missing binary output sample")
		}
		e.raw("}")
		return nil
	}
	e.raw(`,"values":[`)
	if grid != nil {
		if err := grid.write(e); err != nil {
			return err
		}
	}
	for j, point := range s.points {
		if w.err != nil {
			return w.err
		}
		if j > 0 {
			e.raw(",")
		}
		e.point(point)
	}
	for j, point := range s.texts {
		if w.err != nil {
			return w.err
		}
		if j > 0 || len(s.points) > 0 {
			e.raw(",")
		}
		e.textPoint(point)
	}
	e.raw("]}")
	return nil
}

// binaryEncodedTooLarge is the answer to an encoded binary answer past limit bytes (-backend-max-buffered-response-bytes).
func binaryEncodedTooLarge(limit int) error {
	return newBufferLimitError(flagBackendMaxBufferedResponseBytes, int64(limit)+1, int64(limit), causeBinaryEncoded)
}

// streamBinarySeries passes the series encoded last (the i-th) to the stream: once the answer held passes threshold
// the stream begins with every series so far, and after that each series is written as it is encoded. An answer that
// cannot stream (no lifetime for its write) is answered as the buffered answer over limit.
func streamBinarySeries(stream *answerStream, w *binaryOperandResponse, i, threshold, limit int) error {
	if stream.started {
		err := stream.addEncoded(w.body.Bytes())
		w.body.Reset()
		return err
	}
	if w.body.Len() <= threshold {
		return nil
	}
	stream.envelope = &binaryMatrixEnvelope
	if err := stream.beginEncoded(w.body.Bytes(), i+1); err != nil {
		if errors.Is(err, errAnswerStreamUnbounded) {
			return newStreamedAnswerUnbounded(int64(limit))
		}
		return err
	}
	// The held answer is written: its buffer goes, and the next series start a small one.
	w.body = bytes.Buffer{}
	return nil
}
