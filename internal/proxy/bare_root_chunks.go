package proxy

import (
	"context"
	stdjson "encoding/json"
	"errors"
	"net/http"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// Time chunks of the bare root bucket merge (bare_root_bucket_merge.go).
//
// A window of a series per line (a request id on every line) holds as many series as lines. Loki answers it: its
// frontend splits the range, each split's answer fits its message size, and the joined answer holds every series up
// to max_query_series. The merge's stats answer of such a window passes the stats body bound, and the raw read passes
// -backend-max-buffered-response-bytes, so neither answers it in one read.
//
// Each bucket depends only on its own rows, so the window's buckets are read in time chunks, one after another, and
// merged per series (seriesChunkMerge, listed_window_chunks.go): every bucket comes from the one chunk whose read
// starts at or before it and whose next chunk's read starts after it. The merged buckets are the whole window's read,
// so the answer is the one a single read would give. A chunk is sized so that its read fills half the body bound
// (rootChunkBound; rootChunkRowBytes per row of the window, then what each read held); a read that passes the bound
// is cut to a quarter and read again.
//
// The series limit is held as the chunks are merged: once the merged series pass the request's bound (QuerySeries),
// the series met so far are named by their Loki labels, and when those still pass it, the request answers Loki's
// series-limit error through the limit resolver, as Loki does at its limit+1st series. Two canonical values that name
// one Loki series (keys Loki names alike on different lines) count as one, and their buckets are merged when the series
// are named (rootSeriesLabels); a value holding two such keys leaves the window to the raw evaluator.
//
// The answer streams past the buffered bound (answer_stream.go). Memory: one chunk's read (at most the stats body
// bound) and the merged series, at most the series limit of them, each with its buckets.

// rootChunkRowBytes is what one row of a window of a series per line takes in the stats answer: a measured 360 bytes
// (the canonical value and one bucket point) on 480,000 JSON lines with a key of their own, rounded up.
const rootChunkRowBytes = 400

// rootChunkRows is the fewest rows of a window of more series than one stats read holds that the time chunks read
// even where the raw read holds them: the raw read cost about 34 us a row, the chunks about 17 us a row and 0.3 s more
// (VictoriaLogs v1.54.0, cold proxy, windows of one series per line: 44,000 logfmt rows over 6 h 1.0 s against 1.6 s
// raw, 42,000 JSON rows over 1 h 1.0 s against 1.4 s, 20,000 JSON rows over 1 h 0.76 s against 0.65 s).
const rootChunkRows = 30_000

// rootChunksFirst reports a window of rows that the time chunks read without waiting for the raw read: its rows pass
// the read's body bound at the size of a stats row (as raw rows they pass it too), or they are rootChunkRows or more.
func rootChunksFirst(rows, bound int64) bool {
	return rows*rootChunkRowBytes > bound || rows >= rootChunkRows
}

// rootChunkRead is one chunked read of the bucket merge: the request and the stats read the probes let through.
type rootChunkRead struct {
	start                    time.Time
	originalQuery            string
	spec                     bareParserMetricCompatSpec
	manualFunc, statsAggFunc string
	base                     string
	exposure                 *lineFieldExposure
	startT, endT             time.Time
	step, window, bucket     time.Duration
	rows                     int64
	// exact reads every sample's text, so a window adds as Loki does (exact_sample_read.go).
	exact bool
	// pieces marks a window read in several calls: its whole-number sums would not add as their samples do beside
	// another call's decimals.
	pieces bool
}

// rootChunked is the construct of a window the bucket merge served from time chunks.
const rootChunked = "RangeAgg root chunks"

// serveBareRootChunks answers c from time chunks and reports whether it did; false leaves the request to the raw
// evaluator's answer (a chunk VictoriaLogs did not answer, a single step past a bound, two values of one series).
// The first chunk is read alone and sizes the others, which are read rootChunkReaders at a time and merged in order
// (timeChunks); a chunk whose read passes the bound is read again in smaller chunks.
func (p *Proxy) serveBareRootChunks(w http.ResponseWriter, r *http.Request, ctx context.Context, c rootChunkRead) bool {
	began := time.Now()
	n := stepCount(c.startT.UnixNano(), c.endT.UnixNano(), c.step.Nanoseconds())
	bucketSteps := listedChunkBucketSteps(c.step, c.window, c.bucket)
	if n <= 0 || bucketSteps < 1 {
		return p.rootVerdict(rootTooLarge)
	}
	noteReadGrid(ctx, "root-chunks", c.step, c.window, c.bucket, readGridBuckets(c.startT, c.endT, c.window, c.bucket))
	// The chunks hold every bucket from one read, so the merged values are the single read's: the settled steps keep
	// them under the bucket merge's route and a moved window's gap, read in one piece, merges with them.
	markQueryStepsRoute(ctx, "root-buckets")
	noteReadRoute(ctx, "root-chunks")
	c.pieces = true
	ch := p.newRootChunks(ctx, c, n, bucketSteps, began, rootChunkReaders)
	first := min64(n, rootFirstChunk(n, bucketSteps, c.rows*rootStatsResults(c.statsAggFunc), ch.bound))
	verdict := ch.readSpans(ctx, []timeSpan{{first: 0, last: first - 1}})
	if verdict == "" && first < n {
		size := nextListedChunkSize(ch.lastSteps, ch.bucketSteps, ch.lastMeter, int(ch.limit), int(ch.bound))
		verdict = ch.readSpans(ctx, chunkSpans(first, n-1, size))
	}
	if verdict == "" {
		series, ok := p.rootSeriesLabels(ctx, ch.merge.series, c)
		if !ok {
			verdict = rootLabelsUnproven
		} else {
			p.rootStage("chunks", "read_"+strconv.Itoa(min(ch.reads, 9)), began)
			stage := time.Now()
			status := p.writeRootMatrixSteps(ctx, w, c, series)
			p.rootStage("merge", "chunks", stage)
			p.recordRootChunksAnswer(ctx, c, status)
			return true
		}
	}
	if verdict == rootChunkedLimit {
		p.rootStage("chunks", "series_limit", began)
		status := p.writeErr(w, ctx, ch.limitErr)
		p.recordRootChunksAnswer(ctx, c, status)
		return true
	}
	p.rootStage("chunks", rootStageOutcome(verdict), began)
	return p.rootVerdict(verdict)
}

// rootChunkReaders is how many chunk reads of one request run at once: VictoriaLogs reads them side by side (a day
// of a series per line in four parts took a third of the time of one read, measured on v1.54.0) while the proxy
// decodes the ones before. The request holds this many chunk bodies at most; across requests the replica's stats
// read slots (takeStatsQueryRangeSlot) bound the reads VictoriaLogs serves at once.
const rootChunkReaders = 4

// rootReadParts is the most time parts the stats read of a long window the merge serves is read in, side by side
// (rootPartsRead): a day of few series read in eight parts took a third of one read's time (0.27 s against 0.79 s,
// VictoriaLogs v1.54.0). rootPartsBuckets is the fewest buckets a window is split at whatever its rows, and
// rootPartsRows the fewest rows (the field probe's count) of a window of rootPartsMinBuckets buckets or more that is
// split too: an hour of few series (24,490 JSON rows, 66 buckets) read in six parts took 0.06 s against 0.09 s in one
// read, and a window of a few thousand rows gains less than the parts cost.
const (
	rootReadParts       = 8
	rootPartsBuckets    = 360
	rootPartsRows       = 10_000
	rootPartsMinBuckets = 60
)

// rootReadPartsFor is how many parts a long window's stats read is read in: rootReadParts, but no more than the stats
// read slots free now (takeStatsQueryRangeSlot). Each part holds a slot, so the parts run in one wave: eight parts
// over the six built-in slots ran as two waves (a day of few series: 0.38 to 0.44 s in the proxy against 0.23 s for
// eight parts read direct, VictoriaLogs v1.54.0), and parts beyond the free slots only wait for slots other requests
// hold. Fewer than two free slots read the window in one call.
func (p *Proxy) rootReadPartsFor() int {
	if p.statsQueryRangeSem == nil {
		return rootReadParts
	}
	return min(rootReadParts, len(p.statsQueryRangeSem))
}

// rootChunkedLimit is the verdict of chunks whose merged series passed the series limit (rootChunks.limitErr).
const rootChunkedLimit = "RangeAgg root chunks series limit"

// rootChunks is one request's chunked read.
type rootChunks struct {
	p              *Proxy
	ctx            context.Context
	c              rootChunkRead
	n, bucketSteps int64
	bound, limit   int64
	bounds         requestBounds
	merge          *seriesChunkMerge
	reads          int
	readers        int
	limitErr       error
	// lastSteps and lastMeter are the steps and the meter of the chunk merged last: they size the next chunks.
	lastSteps int64
	lastMeter statsReadMeter
	// named holds the Loki keys of the merged series once they passed the series limit.
	named map[string]struct{}
}

// rootChunkResult is one chunk's read.
type rootChunkResult struct {
	first, last int64
	fetchFrom   time.Time
	read        map[string]manualSeriesSamples
	answered    int
	meter       *statsReadMeter
	err         error
}

// read reads the chunk of the steps [first, last].
func (ch *rootChunks) read(ctx context.Context, first, last int64) rootChunkResult {
	c := ch.c
	from, to := c.startT.Add(time.Duration(first)*c.step), c.startT.Add(time.Duration(last)*c.step)
	fetchFrom := from.Add(-c.window)
	route := []statsBucketRoute{func(ctx context.Context, from, to time.Time) (map[string]manualSeriesSamples, bool, error) {
		read, err := ch.p.rootBuckets(ctx, c, c.base, []string{dynamicSeriesHashLabel}, from, to)
		return read, err == nil, err
	}}
	// A chunk read is not kept in the stats extent cache: its buckets are one request's, and storing and rendering them
	// cost a sixth of the proxy's time on a day of a series per line. A repeat request is answered from the answer cache
	// when its answer fits it.
	ctx = context.WithValue(ctx, statsExtentRequestKey{}, false)
	read, answered, meter, err := readListedChunk(ctx, route, fetchFrom, to, first, last)
	return rootChunkResult{first: first, last: last, fetchFrom: fetchFrom, read: read, answered: answered, meter: meter, err: err}
}

// add merges a chunk that answered within its bound and holds the series limit: rootChunkedLimit once the merged
// series, named by their Loki labels, pass it (rootLabelsUnproven when a value holds two keys Loki names alike).
func (ch *rootChunks) add(res rootChunkResult) string {
	c := ch.c
	ch.merge.addChunk(res.read, res.fetchFrom, c.startT.Add(time.Duration(res.last)*c.step), c.step, c.window, 0, res.first == 0, res.last == ch.n-1)
	if ch.limit <= 0 || int64(len(ch.merge.series)) <= ch.limit {
		return ""
	}
	// The canonical values met so far pass the bound: named by their Loki labels, they decide the error. Two values of
	// one Loki series (keys Loki names alike on different lines) count once; a value holding two such keys is not
	// proved, and the raw evaluator answers then. Only the Loki keys are kept, each named once: the names of a million
	// series, kept whole, held gigabytes.
	ch.named = make(map[string]struct{}, len(ch.merge.series))
	if !ch.nameAll(c) {
		return rootLabelsUnproven
	}
	if err := ch.bounds.Check(limitspec.QuerySeries, int64(len(ch.named))); err != nil {
		ch.limitErr = err
		return rootChunkedLimit
	}
	return ""
}

// nameAll names the merged canonical values by their Loki labels into ch.named, on up to rootNamingWorkers goroutines (a
// namer of their own each: naming a million series took seconds on one), and stops as soon as the named series pass the
// limit: the error does not depend on how many more there are (the count is the limit's, not the series'). false when a
// value holds two keys Loki names alike.
func (ch *rootChunks) nameAll(c rootChunkRead) bool {
	workers := min(runtime.GOMAXPROCS(0), rootNamingWorkers)
	if workers < 2 || len(ch.merge.series) < rootNamingParallelMin {
		n := ch.p.newRootNamer(ch.ctx, c.exposure, c.spec)
		defer n.close()
		for key, entry := range ch.merge.series {
			if !ch.name(n, rootCanonicalValue(key, entry)) {
				return false
			}
			if int64(len(ch.named)) > ch.limit {
				return true
			}
		}
		return true
	}
	type item struct {
		key string
		ok  bool
	}
	var stop atomic.Bool
	in := make(chan string, 256)
	out := make(chan item, 256)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n := ch.p.newRootNamer(ch.ctx, c.exposure, c.spec)
			defer n.close()
			for value := range in {
				metric, ok := n.metric(value)
				if !ok {
					out <- item{ok: false}
					continue
				}
				out <- item{canonicalLabelsKey(metric), true}
			}
		}()
	}
	go func() {
		for key, entry := range ch.merge.series {
			if stop.Load() {
				break
			}
			in <- rootCanonicalValue(key, entry)
		}
		close(in)
		wg.Wait()
		close(out)
	}()
	proved := true
	for it := range out {
		if stop.Load() {
			continue // drained, so no worker is left blocked
		}
		if !it.ok {
			proved = false
			stop.Store(true)
			continue
		}
		ch.named[it.key] = struct{}{}
		if int64(len(ch.named)) > ch.limit {
			stop.Store(true)
		}
	}
	return proved
}

// name counts the Loki series of a merged canonical value; false when the value holds two keys Loki names alike.
func (ch *rootChunks) name(n *rootNamer, canonical string) bool {
	metric, ok := n.metric(canonical)
	if !ok {
		return false
	}
	ch.named[canonicalLabelsKey(metric)] = struct{}{}
	return true
}

// readSpans reads the steps of spans in chunks, rootChunks.readers at a time, and merges them in order (timeChunks):
// a chunk past its bound is split into the parts its read sizes (listedChunkShrinkFor) and read the same way. It
// returns the verdict that ends the request, "" when every chunk merged.
func (ch *rootChunks) readSpans(ctx context.Context, spans []timeSpan) string {
	reader := timeChunks[rootChunkResult]{
		readers: ch.readers,
		read: func(ctx context.Context, s timeSpan) (rootChunkResult, bool, error) {
			res := ch.read(ctx, s.first, s.last)
			return res, res.meter != nil && res.meter.over && s.last > s.first, nil
		},
		split: func(_ context.Context, s timeSpan, res rootChunkResult) []timeSpan {
			ch.reads++
			return splitTimeSpan(s, max(2, listedChunkShrinkFor(*res.meter)))
		},
		add: func(s timeSpan, res rootChunkResult) error {
			ch.reads++
			if res.meter == nil || res.meter.over || res.err != nil || res.answered < 0 {
				// One step's window past a bound, or a read VictoriaLogs did not answer: the raw evaluator's answer.
				return chunkVerdict(rootReadFailed)
			}
			if verdict := ch.add(res); verdict != "" {
				return chunkVerdict(verdict)
			}
			ch.lastSteps, ch.lastMeter = s.last-s.first+1, *res.meter
			return nil
		},
	}
	return chunkVerdictOf(reader.run(ctx, spans), rootReadFailed)
}

// chunkVerdict is the verdict of a chunk that ends a chunked read, carried out of timeChunks as add's error.
type chunkVerdict string

func (v chunkVerdict) Error() string { return string(v) }

// chunkVerdictOf is the verdict of a chunked read's error: "" for none, a chunk's verdict, or failed for any other
// error (a read the request stopped).
func chunkVerdictOf(err error, failed string) string {
	var verdict chunkVerdict
	switch {
	case err == nil:
		return ""
	case errors.As(err, &verdict):
		return string(verdict)
	}
	return failed
}

// chunkSpans cuts the steps [first, last] into spans of about size steps (at least one).
func chunkSpans(first, last, size int64) []timeSpan {
	whole, size := timeSpan{first: first, last: last}, max(1, size)
	if parts := splitTimeSpan(whole, (last-first+size)/size); parts != nil {
		return parts
	}
	return []timeSpan{whole}
}

// recordRootChunksAnswer records the request the chunks answered with status.
func (p *Proxy) recordRootChunksAnswer(ctx context.Context, c rootChunkRead, status int) {
	elapsed := time.Since(c.start)
	p.recordRangeRequest(ctx, "query_range", unwrapRecordedStatus(ctx, status), elapsed)
	p.queryTracker.Record("query_range", c.originalQuery, elapsed, status != http.StatusOK)
	p.recordLoweringShadow(shadowFlipped, rootChunked)
}

// rootStatsResults is how many results the bucket stats of statsAggFunc answer per series (1 when unknown): each
// result is a series of the stats answer that repeats the canonical value. A day of a series per line read about 360
// bytes a row for first over time (one result) and about 1,030 for stddev over time (three), so the first chunk is
// sized by the rows times the results: sized by the rows alone, a stddev window's first read passed the body bound,
// was dropped and read again smaller.
func rootStatsResults(statsAggFunc string) int64 {
	funcs, ok := statsFunctions(statsAggFunc)
	if !ok || len(funcs) == 0 {
		return 1
	}
	return int64(len(funcs))
}

// rootFirstChunk is the steps of the first chunk: the share of n whose read of rows rows (each row counted once per
// result, rootStatsResults) fills half the body bound (rootChunkRowBytes a row), at least one step and at most
// bucketSteps.
func rootFirstChunk(n, bucketSteps, rows, bound int64) int64 {
	size := min64(n, bucketSteps)
	if est := rows * rootChunkRowBytes; est > 0 && bound > 0 && est*2 > bound {
		size = min64(size, max(1, n*bound/(2*est)))
	}
	return size
}

// rootChunkBound is the most one chunk's read may hold: the stats body bound, or the decoded body bound of a
// VictoriaLogs answer where that is lower (-backend-max-buffered-response-bytes).
func (p *Proxy) rootChunkBound() int64 {
	if limit := p.decodedBodyLimit(); limit > 0 && limit < maxStatsBucketResponseBytes {
		return limit
	}
	return maxStatsBucketResponseBytes
}

// rootIdentityAnswer reports a query the bucket merge may answer: a range function at the root whose series are a
// parser's dynamic identity (lower.RootDynamicUnwrapIdentity), with the query plan lowering on and the Loki-compatible
// profile. Its answer may stream (armAnswerStream): a window of a series per line holds as many series as Loki answers.
func (p *Proxy) rootIdentityAnswer(query string) bool {
	return p.queryPlanLowering && p.rootParserIdentity(query)
}

// rootParserIdentity describes the labels of the result, independently of
// which evaluator produced it. Inspecting the plan never enables lowering.
func (p *Proxy) rootParserIdentity(query string) bool {
	if !p.lokiCompatibleProfile() {
		return false
	}
	spec, ok := parseBareParserMetricCompatSpec(query)
	if !ok || spec.unwrapField == "" || bareRootMergeFunc(spec.funcName) == "" {
		return false
	}
	plan := resolvedPlan(bareRootQuery(query, spec))
	return plan != nil && lower.RootDynamicUnwrapIdentity(plan)
}

// rootFieldMemoKey carries the field listings one request has read (withRootFieldMemo): a ranking's operand asks
// for one before the operand's own query does.
type rootFieldMemoKey struct{}

func withRootFieldMemo(ctx context.Context) context.Context {
	return context.WithValue(ctx, rootFieldMemoKey{}, &sync.Map{})
}

// rootFieldNames is the field_names listing of params, read once per memo.
func (p *Proxy) rootFieldNames(ctx context.Context, params url.Values) ([]byte, error) {
	memo, _ := ctx.Value(rootFieldMemoKey{}).(*sync.Map)
	key := p.nativeCoalescerKey("root_stored_fields", ctx, params)
	if memo != nil {
		if body, ok := memo.Load(key); ok {
			return body.([]byte), nil
		}
	}
	body, err := p.vlGetCoalesced(ctx, key, "/select/logsql/field_names", params)
	if err == nil && memo != nil {
		memo.Store(key, body)
	}
	return body, err
}

// rootListUnproven reports a root function whose series the stored fields of the selected rows leave unproven, so it
// keeps the route it had before the bucket merge served it. A sum, max or min over an extraction list: a row that
// stores a field beyond its stream and level (a JSON line VictoriaLogs parsed at ingest, or structured metadata),
// which the raw evaluator names on every series. A sum after logfmt: a row that stores the unwrapped field, so the
// value is not the line's and the other stored fields would name the series. It costs one field listing; a listing
// that fails proves nothing.
func (p *Proxy) rootListUnproven(ctx context.Context, query string, spec bareParserMetricCompatSpec, startNanos, endNanos int64) bool {
	merge := bareRootMergeFunc(spec.funcName)
	if merge != "sum" && merge != "max" && merge != "min" {
		return false
	}
	plan := resolvedPlan(bareRootQuery(query, spec))
	if plan == nil {
		return false
	}
	list := lower.RootListIdentity(plan)
	if !list && (merge != "sum" || !lower.RootUnwrapLogfmtIdentity(plan)) {
		return false
	}
	base, err := p.translateQueryWithContext(ctx, spec.baseQuery)
	if err != nil {
		return true
	}
	from, to := time.Unix(0, startNanos).Add(-spec.rangeWindow), time.Unix(0, endNanos)
	if list {
		return !p.rootStoredFieldsHeld(ctx, base, from, to, spec.unwrapField)
	}
	return p.rootFieldStored(ctx, base, from, to, spec.unwrapField)
}

// rootFieldStored reports a selected row that stores field (the listing rootStoredFields reads).
func (p *Proxy) rootFieldStored(ctx context.Context, base string, from, to time.Time, field string) bool {
	head := base
	if at := translator.FirstTopLevelPipe(base); at >= 0 {
		head = base[:at]
	}
	params := url.Values{}
	params.Set("query", strings.TrimSpace(head))
	params.Set("start", from.UTC().Format(time.RFC3339Nano))
	params.Set("end", to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	ctx = context.WithValue(ctx, rootFieldListingKey{}, true)
	body, err := p.rootFieldNames(ctx, params)
	var names vlFieldNamesResponse
	if err != nil || stdjson.Unmarshal(body, &names) != nil {
		return true
	}
	toVL := p.labelsFor(ctx).ToVL(field)
	for _, item := range names.Values {
		if item.Value == toVL {
			return true
		}
	}
	return false
}

// rootTooLargeChunks follows a window the probes found too large for one stats read, or slower than the raw read: the
// raw read answers when it can hold the window; otherwise the window is read in time chunks (serveBareRootChunks).
// A window whose rows pass the read's body bound at the size of a stats row (rootChunkRowBytes) passes it as raw rows
// too, and a window of rootChunkRows rows or more reads faster in chunks than raw: a raw read still running stops and
// the chunks start at once. handled is false when the raw evaluator answers (its own answer, or a request the chunks
// do not serve: an instant query, a Logs Drilldown request that keeps its first series); out is the raw read the
// caller takes the answer from. A window whose raw read did not start beside the probes starts it here (rawRead), so
// a raw read past its bound still leaves the window to the chunks.
func (p *Proxy) rootTooLargeChunks(w http.ResponseWriter, r *http.Request, ctx context.Context, raw *rawBareRead, rawRead rawBareReadFunc, instant bool, c rootChunkRead) (served, handled bool, out *rawBareRead) {
	if instant || requestKeepsPartialSeries(ctx) {
		return false, false, raw
	}
	if rootChunksFirst(c.rows, p.rootChunkBound()) && (raw == nil || !raw.finished()) {
		if raw != nil {
			raw.stop()
			p.recordLoweringShadow(shadowSpeculativeCancelled, rootRawRead)
		}
		return p.serveBareRootChunks(w, r, ctx, c), true, nil
	}
	if raw == nil {
		if rawRead == nil {
			return false, false, nil
		}
		raw = p.startRawBareRead(r.Context(), rawRead)
	}
	<-raw.done
	if raw.rawReadDecides() {
		return false, false, raw
	}
	return p.serveBareRootChunks(w, r, ctx, c), true, raw
}

// newRootChunks is a chunked read of c over its n steps, readers chunk reads at a time.
func (p *Proxy) newRootChunks(ctx context.Context, c rootChunkRead, n, bucketSteps int64, began time.Time, readers int) *rootChunks {
	bounds := p.requestBounds(ctx)
	return &rootChunks{p: p, ctx: ctx, c: c, n: n, bucketSteps: bucketSteps, bound: p.rootChunkBound(), bounds: bounds,
		limit: bounds.Value(limitspec.QuerySeries), merge: &seriesChunkMerge{series: map[string]manualSeriesSamples{}, began: began},
		readers: readers}
}

// rootPartsRead reads the stats of a window the probes let through in rootReadParts time parts side by side and
// merges them per series: the buckets of the whole window's read. verdict is not empty when the parts do not answer:
// rootReadFailed (a part VictoriaLogs did not answer, or past its bound), rootChunkedLimit with limitErr (the merged
// series, named by their Loki labels, pass the series limit) or rootLabelsUnproven.
func (p *Proxy) rootPartsRead(ctx context.Context, c rootChunkRead, parts int) (read map[string]manualSeriesSamples, verdict string, limitErr error) {
	n := stepCount(c.startT.UnixNano(), c.endT.UnixNano(), c.step.Nanoseconds())
	bucketSteps := listedChunkBucketSteps(c.step, c.window, c.bucket)
	if parts < 2 || n < int64(parts) || bucketSteps < 1 {
		return nil, rootReadFailed, nil
	}
	c.pieces = true
	ch := p.newRootChunks(ctx, c, n, bucketSteps, time.Now(), parts)
	size := min64(bucketSteps, (n+int64(parts)-1)/int64(parts))
	if verdict = ch.readSpans(ctx, chunkSpans(0, n-1, size)); verdict != "" {
		return nil, verdict, ch.limitErr
	}
	return ch.merge.series, "", nil
}

// rootPartRows and rootSmallParts size the time parts of a window under rootSplitsRead's bounds: a part per
// rootPartRows rows of the window (the field probe's count), at most rootSmallParts, none below two parts. VictoriaLogs
// reads one block of a window on one core, so the parts of a short window run side by side on as many: one hour of
// 7,800 JSON rows of 15 series was read in 20 ms in one call, in 10.4 ms in four parts and in 11.7 ms in six; a
// quarter of an hour of 2,400 rows in 8.4 ms, and in 6.5 ms in two parts (VictoriaLogs v1.54.0, four cores). Each part
// reads its steps' range windows, so a short part also reads the range before it again.
const (
	rootPartRows   = 1_200
	rootSmallParts = 4
)

// rootPartsFor is how many time parts the stats read of a window of rows over buckets is read in (rootPartsRead), with
// free the parts the replica's stats read slots allow now (rootReadPartsFor); 1 or less reads it in one call.
func rootPartsFor(buckets, rows int64, free int) int {
	if rootSplitsRead(buckets, rows) {
		return free
	}
	return int(min64(min64(int64(free), rootSmallParts), rows/rootPartRows))
}

// rootSplitsRead reports a window the merge reads in time parts (rootPartsRead): at least rootPartsBuckets buckets,
// or rootPartsMinBuckets buckets and rootPartsRows rows (0 when the rows are not known yet).
func rootSplitsRead(buckets, rows int64) bool {
	return buckets >= rootPartsBuckets || (buckets >= rootPartsMinBuckets && rows >= rootPartsRows)
}
