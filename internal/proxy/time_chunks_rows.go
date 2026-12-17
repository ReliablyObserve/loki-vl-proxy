package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// The raw-row evaluator's read in time chunks (time_chunks.go), for an evaluation whose answer is built on its own
// grid (collectOrderedJSONMetric).
//
// The window is read in one VictoriaLogs call, as before, while it fits the read's bounds: the decoded-body limit
// (-backend-max-decoded-response-bytes, or -backend-max-buffered-response-bytes when larger), the bytes of the rows
// (-ordered-json-metric-max-bytes) and the rows (-manual-range-metric-row-limit). These bound one read, not the
// request: a read past one of them is dropped and its span is read again in parts sized from VictoriaLogs' count
// of the span's rows (orderedJSONOverParts), side by side
// (orderedJSONRowReaders at a time, under one heavy-query slot for all of them), and a part past a bound is split
// again. Only
// a single nanosecond whose rows pass a bound, a span of one row, or a read whose first row alone passes a byte bound
// (firstRowOver) keeps that bound's error, without further reads. Loki answers such a window: its frontend splits
// the range, and the proxy's rows are streamed, so the bounds only size the reads.
//
// Memory is bounded by construction: the rows of a read are streamed and each one adds to its series at once, and
// rows whose timestamps fall between the same two points of the grid (an evaluation time, or an evaluation time
// less the range) are one sample (orderedJSONSampleGrid). A series holds at most two samples per step, whatever the
// rows, and the series are held to the series limit (seriesLimitCollecting, the limit resolver's value) as each part
// is merged.

// orderedJSONRowReaders is how many raw-row reads of one request run at once once the window is split.
const orderedJSONRowReaders = 4

// orderedJSONSampleGrid is the evaluation grid of a raw-row evaluation: evaluations at start, start+step, ... up to
// end, each over (eval-window, eval].
type orderedJSONSampleGrid struct {
	start, end, step, window int64
}

func newOrderedJSONSampleGrid(start, end time.Time, step, window time.Duration) *orderedJSONSampleGrid {
	if step <= 0 || window <= 0 || end.Before(start) {
		return nil
	}
	return &orderedJSONSampleGrid{start: start.UnixNano(), end: end.UnixNano(), step: int64(step), window: int64(window)}
}

// canonical is the timestamp a row at ts counts at: the first point at or after ts of the grid's evaluation times or
// of the evaluation times less the range. No point lies between ts and it, so every evaluation counts both or
// neither (an evaluation at e counts a row at t when e-window < t <= e). ts itself when neither grid point is known.
func (g *orderedJSONSampleGrid) canonical(ts int64) int64 {
	best, found := int64(0), false
	if at, ok := gridCeil(ts, g.start, g.step); ok {
		best, found = at, true
	}
	// The first evaluation e with e-window >= ts is the first one at or after ts+window; past int64 there is none.
	if shifted, ok := addNs(ts, g.window); ok && g.window > 0 {
		if at, ok := gridCeil(shifted, g.start, g.step); ok && (!found || at-g.window < best) {
			best, found = at-g.window, true
		}
	}
	if !found {
		return ts
	}
	return best
}

// gridCeil is the first point origin + k*step (k >= 0) at or after ts; false past int64.
func gridCeil(ts, origin, step int64) (int64, bool) {
	if ts <= origin {
		return origin, true
	}
	distance := uint64(ts) - uint64(origin)
	k := distance / uint64(step)
	if distance%uint64(step) != 0 {
		k++
	}
	if k > uint64(1<<63-1)/uint64(step) {
		return 0, false
	}
	return addNs(origin, int64(k*uint64(step)))
}

// orderedJSONGridCompactMin is the fewest samples of a series compacted when it would grow.
const orderedJSONGridCompactMin = 64

// appendGridSample adds s to samples whose timestamps are canonical: into the last sample when it has the same
// timestamp, and otherwise appended, after the samples are compacted (compactGridSamples) when they would grow.
func appendGridSample(samples []rangeMetricSample, s rangeMetricSample) []rangeMetricSample {
	if n := len(samples); n > 0 && samples[n-1].ts == s.ts {
		samples[n-1].value += s.value
		return samples
	}
	if len(samples) == cap(samples) && len(samples) >= orderedJSONGridCompactMin {
		samples = compactGridSamples(samples)
	}
	return append(samples, s)
}

// compactGridSamples sorts samples and adds the values of equal timestamps into one sample.
func compactGridSamples(samples []rangeMetricSample) []rangeMetricSample {
	slices.SortFunc(samples, func(a, b rangeMetricSample) int {
		switch {
		case a.ts < b.ts:
			return -1
		case a.ts > b.ts:
			return 1
		}
		return 0
	})
	out := samples[:0]
	for _, s := range samples {
		if n := len(out); n > 0 && out[n-1].ts == s.ts {
			out[n-1].value += s.value
			continue
		}
		out = append(out, s)
	}
	return out
}

// chunkReader is an empty reader for one span of reader's request: the same bounds and grid, its own series, caches
// and counts (spans are read side by side).
func (reader *orderedJSONRowReader) chunkReader(p *Proxy) *orderedJSONRowReader {
	return &orderedJSONRowReader{
		series:       make(map[string]manualSeriesSamples),
		streamLabels: make(map[string]map[string]string),
		descriptors:  make(map[string]cachedLogQueryStreamDescriptor),
		exposures:    make(map[string][]metadataFieldExposure),
		levels:       p.newLogRowLevels(),
		limit:        reader.limit,
		maxBytes:     reader.maxBytes,
		grid:         reader.grid,
		rowSample:    reader.rowSample,
		steps:        reader.steps.fresh(),
	}
}

// orderedJSONReadOver reports a read past one of its bounds (the decoded body, the bytes of the rows, the rows):
// its span is read again in parts.
func orderedJSONReadOver(err error) bool {
	var capped *backendBodyTooLargeError
	var rows *rowLimitError
	return errors.As(err, &capped) || errors.As(err, &rows) || errors.Is(err, causeOrderedResponse)
}

// readOrderedJSONGridRows reads the rows query selects in [from, to] (both inclusive) into reader in time chunks (see
// above). The window's first read is one call, admitted as before. Once it passes a bound, its parts (and the counts
// that size them) are read under one heavy-query slot taken for all of them, as the parts of a split stats scan are
// (statsSplitFetch): a window of many parts holds one slot, not one per part, and waits for it once.
func (p *Proxy) readOrderedJSONGridRows(ctx context.Context, plan *orderedJSONMetricPlan, reader *orderedJSONRowReader, query string, from, to, start, end time.Time, step time.Duration) error {
	read := func(ctx context.Context, s timeSpan) (*orderedJSONRowReader, bool, error) {
		part := reader.chunkReader(p)
		err := p.readOrderedJSONMetricSpan(ctx, plan, part, query, time.Unix(0, s.first), time.Unix(0, s.last), start, end, step)
		return part, err != nil && ctx.Err() == nil && orderedJSONReadOver(err), err
	}
	window := timeSpan{first: from.UnixNano(), last: to.UnixNano()}
	// The parts' query and row bound (readOrderedJSONMetricSpan's), so the slot is the one a part would wait for.
	params := url.Values{"query": {query}, "limit": {strconv.Itoa(reader.limit + 1)}, "start": {from.UTC().Format(time.RFC3339Nano)},
		"end": {to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano)}}
	partCtx := context.WithValue(ctx, statsSplitGroupKey{}, true)
	chunks := timeChunks[*orderedJSONRowReader]{
		readers: orderedJSONRowReaders,
		read:    read,
		split: func(ctx context.Context, s timeSpan, over *orderedJSONRowReader) []timeSpan {
			if over != nil && over.firstRowOver {
				return nil // a row alone passes the bound: the span keeps its read's error
			}
			return splitTimeSpan(s, p.orderedJSONOverParts(ctx, query, s, over))
		},
		add: func(_ timeSpan, part *orderedJSONRowReader) error {
			return p.mergeOrderedJSONGridPart(ctx, reader, part.series, part.steps)
		},
	}
	if parts, release, ok := p.orderedJSONRowsSplit(ctx, reader, window, params); ok {
		// Read in parts side by side from the start (ordered_json_rows_split.go), under one heavy-query slot.
		defer p.statsSplitActive.Store(false)
		if release == nil {
			admission, err := p.admitBackendRequest(ctx, "/select/logsql/query", params)
			if err != nil {
				return err
			}
			release = admission.Release
		}
		defer release()
		chunks.readers = parts
		return chunks.run(partCtx, splitTimeSpan(window, int64(parts)))
	}
	whole, over, err := read(ctx, window)
	if !over {
		if err != nil {
			return err
		}
		return p.mergeOrderedJSONGridPart(ctx, reader, whole.series, whole.steps)
	}
	if whole.firstRowOver {
		// One row alone passes the bound: every span holding it would too, so the window is not split.
		return err
	}
	admission, admitErr := p.admitBackendRequest(ctx, "/select/logsql/query", params)
	if admitErr != nil {
		return admitErr
	}
	defer admission.Release()
	parts := splitTimeSpan(window, p.orderedJSONOverParts(partCtx, query, window, whole))
	if len(parts) < 2 {
		return err
	}
	return chunks.run(partCtx, parts)
}

// orderedJSONSplitWidth is the most parts one span past a bound is split into at once.
const orderedJSONSplitWidth = 1024

// orderedJSONCountPipe counts the rows of a read and the bytes of their lines: one row, n and b.
var orderedJSONCountPipe = logsql.PipeStats{Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: "n"}, {Func: logsql.SumLen{Field: "_msg"}, Alias: "b"}}}

// orderedJSONRowOverhead is what a raw row takes beyond its line: _time, _stream and the JSON around them.
const orderedJSONRowOverhead = 160

// orderedJSONOverParts is how many parts a span whose read passed a bound is split into: enough for each part's rows
// to fill half of the read's bounds, from VictoriaLogs' count of the span's rows and of their lines' bytes (one stats
// call, which transfers one row) and the bytes a row of the dropped read took, when it read whole rows; and
// listedChunkShrink when the count is not known. The rows are taken as spread evenly over the span; a part that still
// passes a bound is split again.
func (p *Proxy) orderedJSONOverParts(ctx context.Context, query string, s timeSpan, over *orderedJSONRowReader) int64 {
	parts := int64(listedChunkShrink)
	if over == nil || s.last <= s.first {
		return parts
	}
	rows, lineBytes, ok := p.orderedJSONSpanRows(ctx, query, s)
	if !ok {
		return parts
	}
	if rows <= 1 {
		return 1 // a span of one row cannot be split into reads that fit better
	}
	bytes := over.maxBytes
	if decoded := p.decodedBodyLimit(); decoded > 0 && decoded < bytes {
		bytes = decoded
	}
	perRow := lineBytes/rows + orderedJSONRowOverhead
	if over.rows > 0 && over.read > 0 {
		perRow = max(perRow, over.read/int64(over.rows))
	}
	if rows > math.MaxInt64/perRow {
		return orderedJSONSplitWidth
	}
	want := max(ceilDiv64(rows*perRow, max(1, bytes/2)), ceilDiv64(rows, int64(max(1, over.limit/2))))
	if want > parts {
		parts = want
	}
	if parts > orderedJSONSplitWidth {
		parts = orderedJSONSplitWidth
	}
	return parts
}

// orderedJSONSpanRows is VictoriaLogs' count of the rows query selects in s, and of the bytes of their lines.
func (p *Proxy) orderedJSONSpanRows(ctx context.Context, query string, s timeSpan) (rows, lineBytes int64, ok bool) {
	params := url.Values{"query": {appendPipes(query, orderedJSONCountPipe)},
		"start": {time.Unix(0, s.first).UTC().Format(time.RFC3339Nano)}, "end": {time.Unix(0, s.last).Add(time.Nanosecond).UTC().Format(time.RFC3339Nano)}}
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return 0, 0, false
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return 0, 0, false
	}
	var row struct {
		N string `json:"n"`
		B string `json:"b"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<10)).Decode(&row); err != nil {
		return 0, 0, false
	}
	n, errN := strconv.ParseInt(row.N, 10, 64)
	b, errB := strconv.ParseInt(row.B, 10, 64)
	return n, b, errN == nil && errB == nil && n > 0 && b >= 0
}

func ceilDiv64(a, b int64) int64 { return (a + b - 1) / b }

// mergeOrderedJSONGridChunk adds a span's series to reader's, holding the series limit as new series come.
func (p *Proxy) mergeOrderedJSONGridChunk(ctx context.Context, reader *orderedJSONRowReader, series map[string]manualSeriesSamples) error {
	return p.mergeOrderedJSONGridPart(ctx, reader, series, nil)
}

// mergeOrderedJSONGridPart is mergeOrderedJSONGridChunk of a part read with its own step order (steps, nil for none),
// which the reader's takes in first: past the limit the reader keeps no samples.
func (p *Proxy) mergeOrderedJSONGridPart(ctx context.Context, reader *orderedJSONRowReader, series map[string]manualSeriesSamples, steps *orderedJSONStepOrder) error {
	if reader.steps != nil && steps != nil {
		reader.steps.merge(steps)
		if reader.steps.over {
			clear(reader.series)
			return ctx.Err()
		}
		for key, next := range series {
			entry, exists := reader.series[key]
			if !exists {
				reader.series[key] = next
				continue
			}
			for _, s := range next.Samples {
				entry.Samples = appendGridSample(entry.Samples, s)
			}
			reader.series[key] = entry
		}
		return ctx.Err()
	}
	limit := p.resolvedMaxStatsQuerySeries(ctx)
	for key, next := range series {
		entry, exists := reader.series[key]
		if !exists {
			if err := seriesLimitCollecting(ctx, len(reader.series), limit); err != nil {
				return err
			}
			reader.series[key] = next
			continue
		}
		for _, s := range next.Samples {
			entry.Samples = appendGridSample(entry.Samples, s)
		}
		reader.series[key] = entry
	}
	return ctx.Err()
}
