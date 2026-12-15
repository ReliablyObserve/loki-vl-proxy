package proxy

import (
	"context"
	stdjson "encoding/json"
	"io"
	"net/http"
	"sort"
	"strconv"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
)

// Time chunks of the raw evaluator (fetchBareParserMetricSeries).
//
// quantile_over_time and rate_counter of an unwrapped label at the root of a parser need every sample of a series in
// its window, in time order: a bucket of the stats keeps neither. The raw evaluator reads the window's rows in one
// read, which passes -backend-max-buffered-response-bytes on a long window of many lines, where Loki answers: its
// frontend splits the range, and each split's answer fits its message size.
//
// Each step's window (t-range, t] holds only the rows of that span, so the steps are read in time chunks: a chunk of
// the steps [first, last] reads the rows of (first-range, last] with the raw evaluator's own read and evaluates its
// own steps exactly as the raw evaluator does (bareParserMetricWindowValue over each series' samples in time order).
// The chunks' steps do not meet, so a series' points are its chunks' points one after another, and the answer is the
// one a single read would give. A chunk is sized so that its read fills half the buffered bound (from the bytes the
// chunk before read); a chunk past the bound is cut to a quarter and read again.
//
// The series limit is held as the chunks are merged (the limit resolver's QuerySeries, Loki's series-limit error),
// as each chunk's read holds it. The answer streams past the buffered bound (answer_stream.go). Memory: the reads
// running at once (rawChunkReaders, each at most the buffered bound) and the merged points, at most the series limit
// of series with a point per step each.

// rawChunkReaders is how many chunk reads of one request run at once (rootChunkReaders, the bucket merge's chunks).
const rawChunkReaders = rootChunkReaders

// rawChunksFunc reports a range function the raw evaluator's chunks answer: one whose windows need every sample of a
// series, which no bucket merge serves.
func rawChunksFunc(funcName string) bool {
	return funcName == "quantile_over_time" || funcName == "rate_counter"
}

// rawChunksAnswer reports a query whose answer the raw evaluator's chunks may give, so it may stream
// (armAnswerStream): a function evaluated from raw rows over an unwrapped label at the root of a parser, read with the
// Loki-compatible profile.
func (p *Proxy) rawChunksAnswer(query string) bool {
	if !p.lokiCompatibleProfile() {
		return false
	}
	spec, ok := parseBareParserMetricCompatSpec(query)
	return ok && spec.unwrapField != "" && p.canChunkRawSeries(query, spec)
}

// A disabled lowering leaves the full parser identity to the raw evaluator.
// Split oversized reads at step boundaries under the same per-read limits.
func (p *Proxy) canChunkRawSeries(query string, spec bareParserMetricCompatSpec) bool {
	return rawChunksFunc(spec.funcName) || (!p.queryPlanLowering && p.rootParserIdentity(query))
}

// rawReadMeterKey carries a *rawReadMeter: fetchBareParserMetricSeries records the bytes its read took and whether
// the read passed the buffered bound (the measure of the read, as statsReadMeter is a stats read's: the answer to the
// bound stays the raw read's own, built by the limit resolver, when no chunk can hold a step).
type rawReadMeterKey struct{}

type rawReadMeter struct {
	bytes int64
	over  bool
}

// recordRawRead records into the request's rawReadMeter, when it carries one, the bytes the raw read took through
// limited (read with a bound of bound bytes) and whether it passed the bound.
func recordRawRead(ctx context.Context, bound int64, limited *io.LimitedReader) {
	if m, ok := ctx.Value(rawReadMeterKey{}).(*rawReadMeter); ok {
		m.bytes, m.over = bound+1-limited.N, limited.N <= 0
	}
}

// rawChunkPoint is one evaluated step of a series.
type rawChunkPoint struct {
	tNS   int64
	value float64
}

// rawChunkSeries is a series of the merged chunks; its key in the merged map is its labels as the answer writes them
// (rawMetricJSON), so no label map is kept per series.
type rawChunkSeries struct {
	points []rawChunkPoint
}

// rawMetricJSON is a series' labels as the answer's encoder writes its metric (sorted names, encoding/json's
// escaping): the key of the series in the merged chunks and the bytes the answer writes for it.
func rawMetricJSON(metric map[string]string) string {
	if b, ok := appendManualJSONValue(nil, metric); ok {
		return string(b)
	}
	b, _ := stdjson.Marshal(metric)
	return string(b)
}

// rawChunkResult is one chunk's read and evaluation.
type rawChunkResult struct {
	first, last int64
	series      map[string]*rawChunkSeries
	bytes       int64
	over        bool
	err         error
}

// rawChunks is one request's chunked raw read.
type rawChunks struct {
	p                  *Proxy
	originalQuery      string
	spec               bareParserMetricCompatSpec
	startNS, stepNS, n int64
	bound              int64
	limit              int64
	bounds             requestBounds
	merged             map[string]*rawChunkSeries
	// samples is the points of the merged series, held to -binary-metric-max-output-samples as the chunks merge.
	samples             int64
	reads               int
	readers             int
	limitErr, answerErr error
	// lastSteps and lastBytes are the steps and the bytes read of the chunk merged last: they size the next chunks.
	lastSteps, lastBytes int64
}

// serveRawChunks answers a range query whose raw read passed the buffered bound from time chunks and reports whether
// it wrote the answer; false leaves the raw read's own answer to the caller (a single step past the bound, a request
// that keeps its first series, a range of one step).
func (p *Proxy) serveRawChunks(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64) bool {
	ctx := r.Context()
	n := stepCount(startNanos, endNanos, stepNanos)
	if n < 2 || requestKeepsPartialSeries(ctx) || !p.canChunkRawSeries(originalQuery, spec) {
		return false
	}
	began := time.Now()
	bounds := p.requestBounds(ctx)
	ch := &rawChunks{p: p, originalQuery: originalQuery, spec: spec, startNS: startNanos, stepNS: stepNanos, n: n,
		bound: int64(p.limits().BufferedBackendBodyBytes), limit: bounds.Value(limitspec.QuerySeries), bounds: bounds,
		merged: map[string]*rawChunkSeries{}, readers: rawChunkReaders}
	verdict := ch.run(ctx)
	p.rootStage("raw_chunks", verdict, began)
	status := 0
	switch verdict {
	case "served":
		status = p.writeRawChunks(ctx, w, ch.merged)
	case "series_limit", "samples_limit":
		status = p.writeErr(w, ctx, ch.limitErr)
	case "error":
		status = p.writeErr(w, ctx, ch.answerErr)
	default:
		return false
	}
	elapsed := time.Since(start)
	p.recordRangeRequest(ctx, "query_range", unwrapRecordedStatus(ctx, status), elapsed)
	p.queryTracker.Record("query_range", originalQuery, elapsed, status != http.StatusOK)
	if p.queryPlanLowering || rawChunksFunc(spec.funcName) {
		p.recordLoweringShadow(shadowFlipped, rawChunked)
	}
	return true
}

// rawChunked is the construct of a window the raw evaluator served from time chunks.
const rawChunked = "RangeAgg raw chunks"

// run reads every chunk: the first alone (it sizes the others), the rest readers at a time, merged in order. The
// verdict is served, series_limit or samples_limit (limitErr), error (answerErr: a chunk's read answered an error of
// its own) or too_large (a step's window alone passes the bound).
func (ch *rawChunks) run(ctx context.Context) string {
	first := min64(ch.n, max(1, ch.n/8))
	verdict := ch.readSpans(ctx, []timeSpan{{first: 0, last: first - 1}})
	if verdict == "" && first < ch.n {
		verdict = ch.readSpans(ctx, chunkSpans(first, ch.n-1, ch.nextSize(ch.lastSteps, ch.lastBytes)))
	}
	if verdict == "" {
		return "served"
	}
	return verdict
}

// readSpans reads the steps of spans in chunks, readers at a time, and merges them in order (timeChunks): a chunk past
// the bound over more than one step is read again in four parts. It returns the verdict that ends the request, ""
// when every chunk merged.
func (ch *rawChunks) readSpans(ctx context.Context, spans []timeSpan) string {
	reader := timeChunks[rawChunkResult]{
		readers: ch.readers,
		read: func(ctx context.Context, s timeSpan) (rawChunkResult, bool, error) {
			res := ch.read(ctx, s.first, s.last)
			return res, res.err != nil && res.over && s.last > s.first, nil
		},
		split: func(_ context.Context, s timeSpan, _ rawChunkResult) []timeSpan {
			ch.reads++
			return splitTimeSpan(s, 4)
		},
		add: func(s timeSpan, res rawChunkResult) error {
			ch.reads++
			if verdict, _ := ch.outcome(res); verdict != "" {
				return chunkVerdict(verdict)
			}
			if verdict := ch.add(res); verdict != "" {
				return chunkVerdict(verdict)
			}
			ch.lastSteps, ch.lastBytes = s.last-s.first+1, res.bytes
			return nil
		},
	}
	err := reader.run(ctx, spans)
	verdict := chunkVerdictOf(err, "error")
	if verdict == "error" && ch.answerErr == nil {
		ch.answerErr = err // the request stopped: its own error, as a chunk's read would answer it
	}
	return verdict
}

// read reads and evaluates the steps [first, last].
func (ch *rawChunks) read(ctx context.Context, first, last int64) rawChunkResult {
	window := int64(ch.spec.rangeWindow)
	from, to := ch.startNS+first*ch.stepNS, ch.startNS+last*ch.stepNS
	meter := &rawReadMeter{}
	series, err := ch.p.fetchBareParserMetricSeries(context.WithValue(ctx, rawReadMeterKey{}, meter), ch.originalQuery, ch.spec,
		strconv.FormatInt(from-window, 10), strconv.FormatInt(to, 10))
	res := rawChunkResult{first: first, last: last, bytes: meter.bytes, over: meter.over, err: err}
	if err != nil {
		return res
	}
	res.series = make(map[string]*rawChunkSeries, len(series))
	for _, s := range series {
		var points []rawChunkPoint
		left, right := 0, 0
		for t := from; t <= to; t += ch.stepNS {
			for right < len(s.samples) && s.samples[right].tsNanos <= t {
				right++
			}
			for left < right && s.samples[left].tsNanos <= t-window {
				left++
			}
			if right > left {
				points = append(points, rawChunkPoint{tNS: t, value: bareParserMetricWindowValue(ch.spec.funcName, s.samples[left:right], ch.spec)})
			}
		}
		if len(points) > 0 {
			res.series[rawMetricJSON(s.metric)] = &rawChunkSeries{points: points}
		}
	}
	return res
}

// add merges a chunk's series, its steps after every step merged before, and holds the series limit and the answer's
// samples limit (-binary-metric-max-output-samples, as the raw evaluator holds the points it builds): both are known
// before the answer's first byte.
func (ch *rawChunks) add(res rawChunkResult) string {
	for key, s := range res.series {
		ch.samples += int64(len(s.points))
		if have, ok := ch.merged[key]; ok {
			have.points = append(have.points, s.points...)
			continue
		}
		ch.merged[key] = s
	}
	if ch.limit > 0 {
		if err := ch.bounds.Check(limitspec.QuerySeries, int64(len(ch.merged))); err != nil {
			ch.limitErr = err
			return "series_limit"
		}
	}
	if err := ch.bounds.Check(limitspec.BinaryOutputSamples, ch.samples); err != nil {
		ch.limitErr = err
		return "samples_limit"
	}
	return ""
}

// outcome is the verdict of a chunk's read that did not answer: "" to read it again in smaller chunks (past the
// bound, more than one step), or the request's verdict.
func (ch *rawChunks) outcome(res rawChunkResult) (string, bool) {
	switch {
	case res.err == nil:
		return "", false
	case res.over && res.last > res.first:
		return "", true
	case res.over:
		return "too_large", false
	}
	// The chunk's own answer (its read's series-limit error among them), as the raw evaluator answers it.
	ch.answerErr = res.err
	return "error", false
}

// nextSize is the steps of the chunk after one of steps steps that read bytes: half the bound's worth.
func (ch *rawChunks) nextSize(steps, bytes int64) int64 {
	if bytes <= 0 {
		return min64(ch.n, steps*2)
	}
	return max(1, min64(ch.n, steps*ch.bound/(2*bytes)))
}

// writeRawChunks writes the merged series as the matrix the raw evaluator writes (its points' timestamps and values
// in the same form), in the order of their labels; past the buffered bound the answer streams (answer_stream.go).
func (p *Proxy) writeRawChunks(ctx context.Context, w http.ResponseWriter, merged map[string]*rawChunkSeries) int {
	stream := p.answerStreamFor(ctx, w)
	body, err := rawChunksMatrix(ctx, merged, p.limits().BufferedBackendBodyBytes, stream)
	if stream != nil && stream.started {
		if err == nil {
			err = stream.finish()
		}
		if err != nil {
			stream.abort(err)
		}
		return http.StatusOK
	}
	if err != nil {
		return p.writeErr(w, ctx, err)
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; proxy returns pre-built JSON
	return http.StatusOK
}

// rawChunksMatrix encodes merged as a matrix within maxBytes, or into stream past it (nil body then).
func rawChunksMatrix(ctx context.Context, merged map[string]*rawChunkSeries, maxBytes int, stream *answerStream) ([]byte, error) {
	keys := make([]string, 0, len(merged))
	for key := range merged {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	budget := answerBudget{max: stream.threshold(maxBytes), stream: stream, ctx: ctx}
	results := make([]map[string]interface{}, 0, len(keys))
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s := merged[key]
		budget.used += len(key)
		var points []byte
		for _, point := range s.points {
			var formatted int
			points, formatted = appendHitsPoint(points, len(s.points), point.tNS, point.value)
			if err := budget.add(formatted+26, &results); err != nil {
				return nil, err
			}
		}
		var err error
		if results, err = stream.keep(results, stdjson.RawMessage(key), points); err != nil {
			return nil, err
		}
	}
	if stream != nil && stream.started {
		return nil, nil
	}
	return marshalManualMetricResponse("matrix", results), nil
}
