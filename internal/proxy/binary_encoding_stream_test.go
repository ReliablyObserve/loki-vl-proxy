package proxy

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// The encoder holds a sample as two float64 (metricPoint) and writes its text when the answer is written. These tests
// hold it to the encoder it replaced (binary_encoding_legacy_test.go, a sample a []any of its timestamp and the value's
// 'f' -1 text): the same bytes and the same errors for any timestamp, value, labels and limit, buffered or streamed.

// legacySeriesOf is series as the encoder before held it: every point's value as its 'f' -1 text.
func legacySeriesOf(series map[string]*binaryMatchedSeries) map[string]*legacyBinarySeries {
	out := make(map[string]*legacyBinarySeries, len(series))
	for key, s := range series {
		l := &legacyBinarySeries{labels: s.labels}
		for _, p := range s.points {
			l.points = append(l.points, []any{p.ts, strconv.FormatFloat(p.v, 'f', -1, 64)})
		}
		l.points = append(l.points, s.texts...)
		out[key] = l
	}
	return out
}

// metricPointFloats are the timestamps and values the tables write: Loki's specials, signed zeros, subnormals, the
// edges of encoding/json's 'e' form (1e-6, 1e21), integers past 2^53, the shortest-text boundaries of float64, and
// millisecond, sub-second, negative and far-future timestamps.
var metricPointFloats = []float64{
	0, math.Copysign(0, -1), 1, -1, 0.1, 0.2 + 0.1, 1.5, -2.25, 100.125, 42, 1e6, 1e7,
	math.NaN(), math.Inf(1), math.Inf(-1),
	math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64, 2.2250738585072014e-308, 2.225073858507201e-308,
	1e-7, 9.99999e-7, 1e-6, 1.0000000000000002e-6, 9.999999999999999e-7, -1e-6, -9.99999e-7,
	1e20, 9.99999999999999e20, 1e21, 1.0000000000000001e21, -1e21, 123456789012345678901234567890.0,
	math.MaxFloat64, -math.MaxFloat64, math.MaxInt64, math.MinInt64,
	1 << 53, 1<<53 + 2, 1<<53 + 1, 9007199254740993, 18014398509481985, 1e15 + 0.3, 1e16, 123456789.987654321,
	5e-324, 4.9406564584124654e-324, 1.7976931348623157e308, 0.000001, 0.0000001,
	1733000000, 1733000000.001, 1733000000.123, 1733000000.999, 1733000000.5, 1800000000.0001, 1800000000.000001,
	1e9 + 0.001, 253402300799.999, 4102444800, 32503680000.123, -1.001, -62135596800, -1733000000.25,
	1.0 / 3, 2.0 / 3, 0.30000000000000004, 1e23, 8.41e21, 5e-7, 7e-10,
}

// TestAppendJSONFloatMatchesEncodingJSON: a timestamp's text is encoding/json's for a float64, and NaN and the
// infinities answer its error.
//
// conformance: semantics/metric-answer-samples-loki-maximum
func TestAppendJSONFloatMatchesEncodingJSON(t *testing.T) {
	for _, f := range metricPointFloats {
		want, wantErr := json.Marshal(f)
		got, err := appendJSONFloat([]byte("x"), f)
		if (err == nil) != (wantErr == nil) || err != nil && err.Error() != wantErr.Error() {
			t.Fatalf("%v: error %v, want %v", f, err, wantErr)
		}
		if err == nil && string(got) != "x"+string(want) {
			t.Fatalf("%v: %s, want %s", f, got[1:], want)
		}
	}
}

// legacyPointText is a sample as the encoder before wrote it: encoding/json's timestamp and the value's 'f' -1 text
// as a JSON string.
func legacyPointText(ts, v float64) (string, error) {
	stamp, err := json.Marshal(ts)
	if err != nil {
		return "", err
	}
	value, _ := json.Marshal(strconv.FormatFloat(v, 'f', -1, 64))
	return "[" + string(stamp) + "," + string(value) + "]", nil
}

// TestMetricPointMatchesLegacyText: every timestamp and value of the table writes the sample the encoder before wrote.
//
// conformance: semantics/metric-answer-samples-loki-maximum
func TestMetricPointMatchesLegacyText(t *testing.T) {
	for _, ts := range metricPointFloats {
		for _, v := range metricPointFloats {
			want, wantErr := legacyPointText(ts, v)
			got, err := appendMetricPoint(nil, metricPoint{ts: ts, v: v})
			if (err == nil) != (wantErr == nil) || err == nil && string(got) != want {
				t.Fatalf("[%v,%v]: %s %v, want %s %v", ts, v, got, err, want, wantErr)
			}
		}
	}
	// Loki's text of the specials.
	for v, want := range map[float64]string{math.NaN(): `"NaN"`, math.Inf(1): `"+Inf"`, math.Inf(-1): `"-Inf"`, math.Copysign(0, -1): `"-0"`} {
		got, _ := appendMetricPoint(nil, metricPoint{ts: 1, v: v})
		if !strings.HasSuffix(string(got), ","+want+"]") {
			t.Fatalf("%v: %s, want the value %s", v, got, want)
		}
	}
}

// FuzzMetricPointMatchesLegacy: any timestamp and value (any bits) write the bytes and errors the encoder before
// wrote.
func FuzzMetricPointMatchesLegacy(f *testing.F) {
	for _, ts := range metricPointFloats {
		f.Add(math.Float64bits(ts), math.Float64bits(1.5))
		f.Add(math.Float64bits(1733000000.123), math.Float64bits(ts))
	}
	f.Fuzz(func(t *testing.T, tsBits, vBits uint64) {
		ts, v := math.Float64frombits(tsBits), math.Float64frombits(vBits)
		want, wantErr := legacyPointText(ts, v)
		got, err := appendMetricPoint(nil, metricPoint{ts: ts, v: v})
		if (err == nil) != (wantErr == nil) || err != nil && err.Error() != wantErr.Error() || err == nil && string(got) != want {
			t.Fatalf("[%v,%v]: %s %v, want %s %v", ts, v, got, err, want, wantErr)
		}
	})
}

// fuzzSeries reads series from data: a series count, then per series its labels (names and values of any bytes:
// unicode, quotes, control characters, invalid UTF-8) and points (timestamps and values of any bits), and now and
// then samples read back with their own value text.
func fuzzSeries(data []byte) map[string]*binaryMatchedSeries {
	next := func(n int) []byte {
		if n > len(data) {
			n = len(data)
		}
		out := data[:n]
		data = data[n:]
		return out
	}
	byteOf := func() int {
		if b := next(1); len(b) == 1 {
			return int(b[0])
		}
		return 0
	}
	floatOf := func() float64 {
		b := next(8)
		var buf [8]byte
		copy(buf[:], b)
		return math.Float64frombits(binary.LittleEndian.Uint64(buf[:]))
	}
	series := map[string]*binaryMatchedSeries{}
	count := byteOf() % 6
	for i := 0; i < count && len(data) > 0; i++ {
		s := &binaryMatchedSeries{labels: map[string]string{}}
		for l := byteOf() % 4; l > 0; l-- {
			s.labels[string(next(byteOf()%12))] = string(next(byteOf() % 16))
		}
		for n := byteOf() % 8; n > 0; n-- {
			s.points = append(s.points, metricPoint{ts: floatOf(), v: floatOf()})
		}
		if byteOf()%5 == 0 {
			s.texts = append(s.texts, []any{floatOf(), string(next(byteOf() % 10))})
		}
		series[strconv.Itoa(i)+string(next(byteOf()%4))] = s
	}
	return series
}

// encodersAgree encodes series with both encoders at limit and reports a difference in bytes or error.
func encodersAgree(t *testing.T, series map[string]*binaryMatchedSeries, resultType string, limit int) []byte {
	t.Helper()
	want, wantErr := legacyEncodeBinarySeries(context.Background(), legacySeriesOf(series), resultType, limit)
	got, err := encodeBinarySeriesContext(context.Background(), series, resultType, limit)
	if (err == nil) != (wantErr == nil) || err != nil && err.Error() != wantErr.Error() || string(got) != string(want) {
		t.Fatalf("%s at %d bytes: %q %v, want %q %v", resultType, limit, got, err, want, wantErr)
	}
	return got
}

// FuzzBinaryEncoderMatchesLegacy: any series (labels of any bytes, points of any bits, samples read back) encode to
// the bytes and errors of the encoder before, as a matrix and as a vector, with room for the answer, at its exact size
// and one byte under it.
func FuzzBinaryEncoderMatchesLegacy(f *testing.F) {
	f.Add([]byte{3, 2, 3, 'a', 'p', 'p', 4, 'x', '"', '\n', 0xff, 2})
	f.Add([]byte("\x05\x03\x04<>&\x07\xe2\x80\xa8é\x02\x01\x00\x00\x00\x00\x00\x00\xf8\x7f"))
	f.Add([]byte{1, 1, 2, '\\', 0, 3, 'a', 'b', 'c', 1, 0, 0, 0, 0, 0, 0, 0xf0, 0x7f, 0, 0, 0, 0, 0, 0, 0xf0, 0xff, 0, 4, 'N', 'a', 'N', '1'})
	f.Fuzz(func(t *testing.T, data []byte) {
		for _, resultType := range []string{"matrix", "vector"} {
			body := encodersAgree(t, fuzzSeries(data), resultType, 1<<20)
			if len(body) > 0 {
				encodersAgree(t, fuzzSeries(data), resultType, len(body))
				encodersAgree(t, fuzzSeries(data), resultType, len(body)-1)
			}
		}
	})
}

// TestBinaryEncoderMatchesLegacy: the fuzz target's seeds and a table of series of every kind encode as before.
//
// conformance: semantics/metric-answer-samples-loki-maximum
func TestBinaryEncoderMatchesLegacy(t *testing.T) {
	labels := []map[string]string{{}, {"app": "a"}, {"escaped": "<>&\n\x01  \xffé", "q": `"\`}, {"__name__": "x", "": "empty name"}}
	for i, l := range labels {
		var points []metricPoint
		for j, v := range metricPointFloats {
			points = append(points, metricPoint{ts: 1733000000 + float64(j)/1000, v: v})
		}
		for _, resultType := range []string{"matrix", "vector"} {
			series := map[string]*binaryMatchedSeries{"s": {labels: l, points: points}, "t": {labels: map[string]string{"i": strconv.Itoa(i)},
				texts: [][]any{{float64(1733000001.5), "1.50"}, {int64(7), "1e3"}, {"bad", "1"}}}}
			body := encodersAgree(t, series, resultType, 1<<20)
			encodersAgree(t, series, resultType, len(body))
			encodersAgree(t, series, resultType, len(body)-1)
		}
	}
	// Errors the encoder answered: a timestamp encoding/json refuses, a vector series without a sample, a value read
	// back that is not text.
	for _, series := range []map[string]*binaryMatchedSeries{
		{"a": {labels: map[string]string{}, points: []metricPoint{{ts: math.NaN(), v: 1}}}},
		{"a": {labels: map[string]string{}}},
		{"a": {labels: map[string]string{}, texts: [][]any{{float64(1), 2.5}}}},
	} {
		for _, resultType := range []string{"matrix", "vector"} {
			encodersAgree(t, series, resultType, 1<<20)
		}
	}
}

// metricStreamSeries is n series of a few points each, with labels of every kind of text.
func metricStreamSeries(n int) map[string]*binaryMatchedSeries {
	series := map[string]*binaryMatchedSeries{}
	for i := 0; i < n; i++ {
		var points []metricPoint
		for j := 0; j < 5; j++ {
			points = append(points, metricPoint{ts: 1733000000 + float64(i*60+j)/4, v: metricPointFloats[(i+j)%len(metricPointFloats)]})
		}
		series[strconv.Itoa(i)] = &binaryMatchedSeries{labels: map[string]string{"app": "a", "trace_id": "t" + strconv.Itoa(i), "line": "é\"\n<" + strconv.Itoa(i%7)}, points: points}
	}
	return series
}

// An answer past the buffered bound, written to a request that may stream, streams the bytes the buffered encoder
// before wrote with room for every byte (its key order included); one that fits is written whole; a limit the answer
// is over is answered before the first byte (Loki's 400, never a 200 with a broken body); a write that fails and a
// client that goes away after the first byte cut the body off.
//
// conformance: semantics/metric-answer-samples-loki-maximum
func TestBinaryEncoderStreamsLegacyBytes(t *testing.T) {
	want, err := legacyEncodeBinarySeries(context.Background(), legacySeriesOf(metricStreamSeries(3000)), "matrix", math.MaxInt)
	if err != nil {
		t.Fatal(err)
	}
	p := answerStreamProxy(t, true, 64<<10, Config{})
	build := func(series map[string]*binaryMatchedSeries) func(*answerStream) ([]byte, error) {
		return func(stream *answerStream) ([]byte, error) {
			return encodeBinarySeries(context.Background(), series, "matrix", 64<<10, stream)
		}
	}
	t.Run("streamed", func(t *testing.T) {
		rec := httptest.NewRecorder()
		ctx, w, finish := answerStreamRequest(p, &deadlineWriter{ResponseRecorder: rec}, nil)
		before := answerStreamsStarted.Load()
		status, err := p.writeEvaluatedAnswer(ctx, w, build(metricStreamSeries(3000)))
		finish()
		if status != http.StatusOK || err != nil || answerStreamsStarted.Load() != before+1 || rec.Body.String() != string(want) {
			t.Fatalf("status %d %v, streamed %d, %d bytes against %d", status, err, answerStreamsStarted.Load()-before, rec.Body.Len(), len(want))
		}
	})
	t.Run("streamed from the first series", func(t *testing.T) {
		answerStreamThreshold.Store(1)
		defer answerStreamThreshold.Store(0)
		rec := httptest.NewRecorder()
		ctx, w, finish := answerStreamRequest(p, &deadlineWriter{ResponseRecorder: rec}, nil)
		status, _ := p.writeEvaluatedAnswer(ctx, w, build(metricStreamSeries(3000)))
		finish()
		if status != http.StatusOK || rec.Body.String() != string(want) {
			t.Fatalf("status %d, %d bytes against %d", status, rec.Body.Len(), len(want))
		}
	})
	t.Run("fits", func(t *testing.T) {
		small, _ := legacyEncodeBinarySeries(context.Background(), legacySeriesOf(metricStreamSeries(3)), "matrix", math.MaxInt)
		rec := httptest.NewRecorder()
		ctx, w, finish := answerStreamRequest(p, &deadlineWriter{ResponseRecorder: rec}, nil)
		before := answerStreamsStarted.Load()
		status, _ := p.writeEvaluatedAnswer(ctx, w, build(metricStreamSeries(3)))
		finish()
		if status != http.StatusOK || answerStreamsStarted.Load() != before || rec.Body.String() != string(small) {
			t.Fatalf("status %d, streamed %d: %s", status, answerStreamsStarted.Load()-before, rec.Body.String())
		}
	})
	t.Run("over the samples limit", func(t *testing.T) {
		rec := httptest.NewRecorder()
		ctx, w, finish := answerStreamRequest(p, &deadlineWriter{ResponseRecorder: rec}, nil)
		limits := defaultExecutionLimits()
		limits.BinaryOutputSamples = 3000*5 - 1
		ctx = withExecutionLimits(ctx, limits)
		before := answerStreamsStarted.Load()
		status, err := p.writeEvaluatedAnswer(ctx, w, func(stream *answerStream) ([]byte, error) {
			return encodeBinarySeries(ctx, metricStreamSeries(3000), "matrix", 64<<10, stream)
		})
		finish()
		if status != http.StatusBadRequest || !boundIs(err, limitspec.BinaryOutputSamples) || answerStreamsStarted.Load() != before ||
			!strings.Contains(rec.Body.String(), "limit reached while evaluating the query") {
			t.Fatalf("status %d %v, streamed %d: %.200s", status, err, answerStreamsStarted.Load()-before, rec.Body.String())
		}
	})
	t.Run("write failure after the first byte", func(t *testing.T) {
		answerStreamFailFlush.Store(2)
		defer answerStreamFailFlush.Store(0)
		rec := httptest.NewRecorder()
		ctx, w, finish := answerStreamRequest(p, &deadlineWriter{ResponseRecorder: rec}, nil)
		defer finish()
		aborted := func() (r any) {
			defer func() { r = recover() }()
			_, _ = p.writeEvaluatedAnswer(ctx, w, build(metricStreamSeries(3000)))
			return nil
		}()
		if aborted != http.ErrAbortHandler || rec.Body.Len() == 0 || json.Valid(rec.Body.Bytes()) {
			t.Fatalf("recovered %v, %d bytes (valid JSON %v)", aborted, rec.Body.Len(), json.Valid(rec.Body.Bytes()))
		}
	})
	t.Run("client gone after the first byte", func(t *testing.T) {
		rec := httptest.NewRecorder()
		ctx, cancel := context.WithCancel(context.Background())
		reqCtx, w, finish := answerStreamRequest(p, &cancelWriter{deadlineWriter: deadlineWriter{ResponseRecorder: rec}, cancel: cancel}, nil)
		defer finish()
		aborted := func() (r any) {
			defer func() { r = recover() }()
			_, _ = p.writeEvaluatedAnswer(reqCtx, w, func(stream *answerStream) ([]byte, error) {
				return encodeBinarySeries(ctx, metricStreamSeries(3000), "matrix", 64<<10, stream)
			})
			return nil
		}()
		if aborted != http.ErrAbortHandler || json.Valid(rec.Body.Bytes()) {
			t.Fatalf("recovered %v, %d bytes (valid JSON %v)", aborted, rec.Body.Len(), json.Valid(rec.Body.Bytes()))
		}
	})
	t.Run("no lifetime", func(t *testing.T) {
		unbounded := answerStreamProxy(t, true, 64<<10, Config{StreamedAnswerWriteTimeout: -1})
		rec := httptest.NewRecorder()
		ctx, w, finish := answerStreamRequest(unbounded, &deadlineWriter{ResponseRecorder: rec}, nil)
		status, err := unbounded.writeEvaluatedAnswer(ctx, w, build(metricStreamSeries(3000)))
		finish()
		if status != http.StatusInternalServerError || err == nil || rec.Body.Len() == 0 || strings.Contains(rec.Body.String(), `"status":"success"`) {
			t.Fatalf("status %d %v: %.200s", status, err, rec.Body.String())
		}
	})
}

// cancelWriter ends the request's context at its first write: the client went away after the answer's first byte.
type cancelWriter struct {
	deadlineWriter
	cancel func()
}

func (c *cancelWriter) Write(b []byte) (int, error) {
	n, err := c.deadlineWriter.Write(b)
	c.cancel()
	return n, err
}

// The sum of a `sum without` fold adds values: the 'f' -1 text the encoder before read back is the value itself.
//
// conformance: semantics/metric-answer-samples-loki-maximum
func TestSumWithoutMetricNameAddsValues(t *testing.T) {
	body := binaryTestBody([]map[string]string{{"__name__": "a", "app": "x"}, {"__name__": "b", "app": "x"}}, [][]any{{1, "0.1"}}, [][]any{{1, "0.2"}})
	got, err := sumWithoutMetricName(context.Background(), body)
	if err != nil {
		t.Fatal(err)
	}
	a, b := 0.1, 0.2 // float64 sums, not a constant's exact 0.3
	if want := strconv.FormatFloat(a+b, 'f', -1, 64); !strings.Contains(string(got), `"`+want+`"`) {
		t.Fatalf("%s, want the value %s", got, want)
	}
}

// The bucket merge's samples check counts the samples its matrix writes: for random bucket series (counts, unwrap
// merges, present buckets, windows longer and shorter than the step, steps off the buckets' grid) the count equals the
// points of the matrix the builder writes, and the check answers the bound only past it.
//
// conformance: semantics/metric-answer-samples-loki-maximum
func TestHitsMatrixSamplesCountTheWrittenPoints(t *testing.T) {
	rnd := rand.New(rand.NewSource(2072))
	for round := 0; round < 300; round++ {
		step := time.Duration(1+rnd.Intn(60)) * time.Second
		window := time.Duration(1+rnd.Intn(300)) * time.Second
		start := time.Unix(1_800_000_000+int64(rnd.Intn(600)), 0)
		end := start.Add(time.Duration(rnd.Intn(200)) * step)
		fn := []string{"count_over_time", "rate", "bytes_over_time", "min", "max", "avg", "first", "last", "stddev", rateCounterZeroFunc}[rnd.Intn(10)]
		series := map[string]manualSeriesSamples{}
		for s := rnd.Intn(6); s >= 0; s-- {
			var entry manualSeriesSamples
			entry.Metric = map[string]string{"s": strconv.Itoa(s)}
			for b := rnd.Intn(40); b > 0; b-- {
				ts := start.Add(-window).UnixNano() + rnd.Int63n(int64(end.Sub(start)+2*window))
				v := float64(rnd.Intn(4)) // zero counts too
				entry.Samples = append(entry.Samples, rangeMetricSample{ts: ts, value: v})
				entry.Counts = append(entry.Counts, rangeMetricSample{ts: ts, value: 1})
				entry.Deviations = append(entry.Deviations, rangeMetricSample{ts: ts})
				if rnd.Intn(3) == 0 {
					entry.PresentBuckets = append(entry.PresentBuckets, ts)
				}
			}
			sort.Slice(entry.Samples, func(i, j int) bool { return entry.Samples[i].ts < entry.Samples[j].ts })
			sort.Slice(entry.Counts, func(i, j int) bool { return entry.Counts[i].ts < entry.Counts[j].ts })
			sort.Slice(entry.PresentBuckets, func(i, j int) bool { return entry.PresentBuckets[i] < entry.PresentBuckets[j] })
			if rnd.Intn(2) == 0 {
				entry.PresentBuckets = nil
			}
			series["k"+strconv.Itoa(s)] = entry
		}
		body, err := buildHitsRangeMetricMatrixStreamed(fn, series, start, end, step, window, math.MaxInt, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		var answer struct {
			Data struct {
				Result []struct {
					Values [][]any `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &answer); err != nil {
			t.Fatalf("%s: %v", body, err)
		}
		written := 0
		for _, s := range answer.Data.Result {
			written += len(s.Values)
		}
		if got := hitsMatrixSamples(context.Background(), fn, series, start, end, step, window, math.MaxInt64); got != int64(written) {
			t.Fatalf("round %d %s step %s window %s: counted %d samples, the matrix holds %d", round, fn, step, window, got, written)
		}
		limits := defaultExecutionLimits()
		for _, bound := range []int{written, written - 1} {
			limits.BinaryOutputSamples = bound
			err := hitsMatrixSamplesCheck(withExecutionLimits(context.Background(), limits), fn, series, start, end, step, window)
			if over := bound > 0 && written > bound; over != boundIs(err, limitspec.BinaryOutputSamples) || !over && err != nil {
				t.Fatalf("round %d: %d samples at a bound of %d answered %v", round, written, bound, err)
			}
		}
	}
}

// samplesRun is one query_range request of rows through the shipped handler chain: the merge on or off (lowering),
// the backend wrapped by wrap, the answer's samples bound set to limit (0: the default); its status, body and counts.
func samplesRun(t *testing.T, rows []vlemu.Row, lowering bool, wrap func(http.Handler) http.Handler, target string, limit int, edit func(*Config)) (int, string, map[string]int) {
	t.Helper()
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}
	backend := httptest.NewServer(wrap(emu.Handler()))
	defer backend.Close()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100_000}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	cfg.DisableQueryPlanLowering = !lowering
	cfg.ExecutionLimits.BinaryMetricMaxOutputSamples = limit
	if edit != nil {
		edit(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	res := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "0"})
	return res.Code, res.Body.String(), shadowCounts(t, p)
}

// answerSamples is the count of the samples of a matrix answer.
func answerSamples(t *testing.T, body string) int {
	t.Helper()
	var answer struct {
		Data struct {
			Result []struct {
				Values [][]any `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &answer); err != nil {
		t.Fatalf("%v: %.200s", err, body)
	}
	n := 0
	for _, s := range answer.Data.Result {
		n += len(s.Values)
	}
	return n
}

// -binary-metric-max-output-samples holds the answer of a query alike on every route it can take: the raw
// evaluator's buffered answer, its time chunks, and the bucket merge whole and in time chunks. At the answer's own
// samples every route answers 200 with the raw evaluator's answer; one sample under, every route answers Loki's 400
// `limit reached while evaluating the query`, the same body, before any byte of a 200.
//
// conformance: semantics/metric-answer-samples-loki-maximum
func TestOutputSamplesLimitEvenOnEveryRoute(t *testing.T) {
	rnd := rand.New(rand.NewSource(2072))
	s := generateDynWindowScenario(rnd, "", "", "avg_over_time", "json")
	s.bare = true
	s.step, s.window = 20*time.Second, 40*time.Second
	s.start -= s.start % int64(s.step)
	s.end = s.start + int64(time.Hour)
	from, span := s.start-int64(s.window), s.end-s.start+int64(s.window)
	var perLine, fewSeries []vlemu.Row
	for i := 0; i < 1200; i++ {
		perLine = append(perLine, dynWindowRow(from+int64(i)*span/1200+1, "a", "json", map[string]string{"req": "r" + strconv.Itoa(i)}, float64(i%7)))
		fewSeries = append(fewSeries, dynWindowRow(from+int64(i)*span/1200+1, "a", "json", map[string]string{"route": []string{"/x", "/y", "/z"}[i%3]}, float64((i*7919)%101)))
	}
	target := func(q string) string {
		return "/loki/api/v1/query_range?" + url.Values{"query": {q}, "start": {strconv.FormatInt(s.start/1e9, 10)},
			"end": {strconv.FormatInt(s.end/1e9, 10)}, "step": {"20"}}.Encode()
	}
	plain := func(h http.Handler) http.Handler { return h }
	small := func(n int) func(*Config) {
		return func(c *Config) {
			// A bounded write lets an answer past the buffered bound stream (answer_stream.go).
			c.ExecutionLimits.BackendMaxBufferedResponseBytes, c.StreamedAnswerWriteTimeout = n, 30*time.Second
		}
	}
	avg := `avg_over_time({app="dw"} | json | unwrap amount [40s])`
	quantile := `quantile_over_time(0.9, {app="dw"} | json | unwrap amount [1m])`
	for _, tc := range []struct {
		name     string
		rows     []vlemu.Row
		query    string
		lowering bool
		wrap     func(http.Handler) http.Handler
		bodyCap  int64
		edit     func(*Config)
		count    string
	}{
		{"bucket merge", perLine, avg, true, plain, 0, nil, "flipped " + rootServed},
		{"bucket merge in time chunks", perLine, avg, true, listing(1200), 24 << 10, nil, "flipped " + rootChunked},
		{"raw evaluator, time chunks", fewSeries, quantile, true, plain, 0, small(96 << 10), "flipped " + rawChunked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.bodyCap > 0 {
				old := maxStatsBucketResponseBytes
				maxStatsBucketResponseBytes = tc.bodyCap
				t.Cleanup(func() { maxStatsBucketResponseBytes = old })
			}
			// The raw evaluator's buffered answer with room for every row is the reference.
			refCode, ref, _ := samplesRun(t, tc.rows, false, plain, target(tc.query), 0, nil)
			if refCode != http.StatusOK {
				t.Fatalf("reference %d: %.300s", refCode, ref)
			}
			n := answerSamples(t, ref)
			for _, limit := range []int{n, n - 1} {
				wantCode, want, _ := samplesRun(t, tc.rows, false, plain, target(tc.query), limit, nil)
				gotCode, got, counts := samplesRun(t, tc.rows, tc.lowering, tc.wrap, target(tc.query), limit, tc.edit)
				if limit == n-1 && (wantCode != http.StatusBadRequest || !strings.Contains(want, "limit reached while evaluating the query")) {
					t.Fatalf("raw evaluator at %d samples (answer %d): %d %.200s", limit, n, wantCode, want)
				}
				if gotCode != wantCode {
					t.Fatalf("at %d samples (answer %d): %d %.200s, want the raw evaluator's %d %.200s", limit, n, gotCode, got, wantCode, want)
				}
				if wantCode == http.StatusOK {
					var w, g any
					_ = json.Unmarshal([]byte(want), &w)
					_ = json.Unmarshal([]byte(got), &g)
					sortMatrix(w)
					sortMatrix(g)
					if diff := raceAnswerDiff(g, w, "$"); diff != "" {
						t.Fatalf("at %d samples: %s", limit, diff)
					}
				} else if got != want {
					t.Fatalf("at %d samples: %q, want %q", limit, got, want)
				}
				if counts[tc.count] == 0 {
					t.Fatalf("not counted as %q: %v", tc.count, counts)
				}
			}
		})
	}
}

// Every bound of the encoder answers what the encoder before answered, wherever it falls in the answer: at every
// encoded size from 0 to the answer's (each point's text cut at any byte) and at every operand byte budget, the same
// bytes or the same error. A cancelled request stops the encoder before its first byte and the per-point sample check,
// and a long label checks it within the string.
//
// conformance: semantics/metric-answer-samples-loki-maximum
func TestBinaryEncoderBoundsMatchLegacyEverywhere(t *testing.T) {
	series := map[string]*binaryMatchedSeries{
		"s": {labels: map[string]string{"app": "a<>", "q": `"\`}, points: []metricPoint{{ts: 1733000000.5, v: 1.25}, {ts: 1e-7, v: math.Inf(-1)}, {ts: 1e21, v: math.Copysign(0, -1)}}},
		"t": {labels: map[string]string{"i": "1"}, texts: [][]any{{float64(1733000001.5), "1.50"}, {int64(7), "1e3"}}},
	}
	encoded := func(budget int, legacy bool, resultType string, limit int) ([]byte, error) {
		ctx := binaryEvaluationContext(context.Background())
		if budget >= 0 {
			ctx.Value(binaryEvaluationKey{}).(binaryEvaluationState).budget.bytes = budget
		}
		if legacy {
			return legacyEncodeBinarySeries(ctx, legacySeriesOf(series), resultType, limit)
		}
		return encodeBinarySeriesContext(ctx, series, resultType, limit)
	}
	for _, resultType := range []string{"matrix", "vector"} {
		full, err := encoded(-1, false, resultType, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		for n := 0; n <= len(full)+1; n++ {
			for _, bound := range []struct{ budget, limit int }{{-1, n}, {n, 1 << 20}} {
				want, wantErr := encoded(bound.budget, true, resultType, bound.limit)
				got, err := encoded(bound.budget, false, resultType, bound.limit)
				if (err == nil) != (wantErr == nil) || err != nil && err.Error() != wantErr.Error() || string(got) != string(want) {
					t.Fatalf("%s budget %d limit %d: %q %v, want %q %v", resultType, bound.budget, bound.limit, got, err, want, wantErr)
				}
			}
		}
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := encodeBinarySeriesContext(cancelled, series, "matrix", 1<<20); !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled encode answered %v", err)
	}
	if err := checkBinaryOutputSample(binaryEvaluationContext(cancelled)); !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled sample check answered %v", err)
	}
	if _, err := binaryJSONStringSize(cancelled, strings.Repeat("x", 5000)); !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled long label answered %v", err)
	}
	if err := checkBinaryOutputLabels(binaryEvaluationContext(cancelled), map[string]string{strings.Repeat("k", 5000): "v"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled check of a long label answered %v", err)
	}
	if size, err := binaryJSONStringSize(cancelled, "short"); err != nil || size != 7 {
		t.Fatalf("a short label answered %d %v (checked once a series by its caller)", size, err)
	}
}

// An answer past the buffered bound (-backend-max-buffered-response-bytes) is never answered the buffered bound's
// 500 where it was the output samples 400 before the bound rose: on every route, in the Loki-compatible profile and
// out of it, a top-level answer streams (the same answer as the one buffered with room for it); an answer held whole
// (a binary operand, a union, whose series limit reads it) is a typed 400 once its samples pass what an answer held
// whole may hold (-binary-metric-max-operand-samples). The buffered bound is 512 KiB here: the answers pass it, the
// backend reads do not. With the default bounds and the stream threshold at 64 KiB (answerStreamThreshold), every
// top-level answer but a union's streams and is the buffered answer.
//
// conformance: semantics/metric-answer-samples-loki-maximum
func TestBufferedBoundNeverAnswersTheSamples500(t *testing.T) {
	rnd := rand.New(rand.NewSource(2072))
	s := generateDynWindowScenario(rnd, "", "", "avg_over_time", "json")
	s.step, s.window = time.Second, 40*time.Second
	s.start -= s.start % int64(20*time.Second)
	s.end = s.start + int64(3*time.Hour)
	from, span := s.start-int64(s.window), s.end-s.start+int64(s.window)
	var rows []vlemu.Row
	for i := 0; i < 1200; i++ {
		rows = append(rows, dynWindowRow(from+int64(i)*span/1200+1, "a", "json", map[string]string{"route": []string{"/x", "/y", "/z"}[i%3], "req": "r" + strconv.Itoa(i%40)}, float64((i*7919)%101)))
	}
	target := func(q string) string {
		return "/loki/api/v1/query_range?" + url.Values{"query": {q}, "start": {strconv.FormatInt(s.start/1e9, 10)},
			"end": {strconv.FormatInt(s.end/1e9, 10)}, "step": {"1"}}.Encode()
	}
	sel := `{app="dw"} | json`
	type query struct {
		q string
		// held: the answer, or an operand of it, is held whole; streams: the answer streams past the stream
		// threshold with the default bounds (a union's answer, label_replace's and an aggregation's operand are held
		// whole: they are read; VictoriaLogs' stats answer of an aggregation is read within the buffered bound, and
		// the groups the aggregation folds from it stream, issue #2131).
		held, streams bool
	}
	queries := map[string]query{
		"bare unwrap":   {`avg_over_time(` + sel + ` | unwrap amount [40s])`, false, true},
		"bare quantile": {`quantile_over_time(0.9, ` + sel + ` | unwrap amount [1m])`, false, true},
		"by route":      {`max_over_time(` + sel + ` | unwrap amount [40s]) by (route)`, false, true},
		"aggregation":   {`sum by (route) (avg_over_time(` + sel + ` | unwrap amount [40s]))`, false, true},
		"quantile by":   {`quantile_over_time(0.5, ` + sel + ` | unwrap amount [1m]) by (req)`, false, true},
		"first, 1m":     {`first_over_time(` + sel + ` | unwrap amount [1m])`, false, true},
		// A number on a range metric holds no operand (binary_scalar_root.go): the range metric's answer streams.
		"binary scalar":       {`avg_over_time(` + sel + ` | unwrap amount [40s]) by (req) * 2`, false, true},
		"binary join":         {`max_over_time(` + sel + ` | unwrap amount [40s]) by (req) / min_over_time(` + sel + ` | unwrap amount [40s]) by (req)`, true, true},
		"binary union":        {`max_over_time(` + sel + ` | unwrap amount [40s]) by (req) or min_over_time(` + sel + ` | unwrap amount [40s]) by (route)`, true, false},
		"aggregated binary":   {`sum by (route) (max_over_time(` + sel + ` | unwrap amount [40s]) by (route, req) * 2)`, true, false},
		"label_replace":       {`label_replace(max_over_time(` + sel + ` | unwrap amount [40s]) by (req), "r", "$1", "req", "(.*)")`, true, false},
		"count, bucket route": {`sum by (req) (count_over_time({app="dw"} [40s]))`, false, true},
	}
	var jsonEqual func(a, b string) bool
	run := func(t *testing.T, q string, loki bool, buffered int) (int, string) {
		emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}
		backend := httptest.NewServer(emu.Handler())
		defer backend.Close()
		// With the response cache: a streamed answer passes its capture and is not kept (the second ask below).
		cfg := Config{MaxStatsQuerySeries: 100_000, StreamedAnswerWriteTimeout: 30 * time.Second, Cache: cache.New(time.Minute, 1000)}
		if loki {
			cfg.LabelStyle, cfg.MetadataFieldMode = LabelStyleUnderscores, MetadataFieldModeTranslated
		}
		cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
		if buffered > 0 {
			// What an answer held whole may hold: a few hundred samples here.
			cfg.ExecutionLimits.BackendMaxBufferedResponseBytes = buffered
			cfg.ExecutionLimits.BinaryMetricMaxOperandSamples = 400
		}
		p, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestProxy(p)
		if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
			t.Fatal(err)
		}
		// A served request: a streamed answer needs the connection's write deadline.
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		front := httptest.NewServer(mux)
		defer front.Close()
		ask := func() (int, string) {
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, front.URL+target(q), nil)
			req.Header.Set("X-Scope-OrgID", "0")
			resp, err := front.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
			return resp.StatusCode, string(stripQueryStats(body))
		}
		code, body := ask()
		// The same request again: the same answer, never a cut or partial one the cache kept.
		if again, second := ask(); again != code || !jsonEqual(second, body) {
			t.Fatalf("second ask: %d %.200s, first %d %.200s", again, second, code, body)
		}
		return code, body
	}
	jsonEqual = func(a, b string) bool {
		var x, y any
		if json.Unmarshal([]byte(a), &x) != nil || json.Unmarshal([]byte(b), &y) != nil {
			return a == b
		}
		sortMatrix(x)
		sortMatrix(y)
		return raceAnswerDiff(x, y, "$") == ""
	}
	same := func(t *testing.T, got, want string) {
		t.Helper()
		var w, g any
		if err := json.Unmarshal([]byte(got), &g); err != nil {
			t.Fatalf("%v: %.300s", err, got)
		}
		_ = json.Unmarshal([]byte(want), &w)
		sortMatrix(w)
		sortMatrix(g)
		if diff := raceAnswerDiff(g, w, "$"); diff != "" {
			t.Fatalf("streamed answer: %.300s", diff)
		}
	}
	names := make([]string, 0, len(queries))
	for name := range queries {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, loki := range []bool{true, false} {
		for _, name := range names {
			c := queries[name]
			t.Run(fmt.Sprintf("loki=%v/%s", loki, name), func(t *testing.T) {
				refCode, ref := run(t, c.q, loki, 0)
				if refCode != http.StatusOK {
					t.Fatalf("reference %d: %.300s", refCode, ref)
				}
				if len(ref) <= 512<<10 {
					t.Fatalf("the answer (%d bytes) does not pass the buffered bound", len(ref))
				}
				before := answerStreamsStarted.Load()
				code, got := run(t, c.q, loki, 512<<10)
				switch {
				case code == http.StatusOK && strings.Contains(got, "to fit the query limits"):
					// The proxy raised the step to fit the bound (range_metric_compat.go): no answer past it.
				case code == http.StatusOK && !c.held:
					same(t, got, ref)
					if answerStreamsStarted.Load() == before {
						t.Fatal("the answer past the buffered bound did not stream")
					}
				case code == http.StatusBadRequest && c.held:
					if !strings.Contains(got, "limit reached while evaluating the query") {
						t.Fatalf("400 is not the samples limit: %.300s", got)
					}
				default:
					t.Fatalf("%d past the buffered bound: %.300s", code, got)
				}
				answerStreamThreshold.Store(64 << 10)
				defer answerStreamThreshold.Store(0)
				before = answerStreamsStarted.Load()
				code, got = run(t, c.q, loki, 0)
				if code != http.StatusOK {
					t.Fatalf("%d at the stream threshold: %.300s", code, got)
				}
				same(t, got, ref)
				if streamed := answerStreamsStarted.Load() != before; streamed != c.streams {
					t.Fatalf("streamed %v at the stream threshold, want %v", streamed, c.streams)
				}
			})
		}
	}
}
