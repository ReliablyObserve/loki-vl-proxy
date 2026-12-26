package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	fj "github.com/valyala/fastjson"
	"golang.org/x/sync/errgroup"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

var (
	windowCacheEnc *zstd.Encoder
	windowCacheDec *zstd.Decoder
)

func init() {
	// Window fragments do not need a multi-megabyte history per CPU. Bound the shared encoder's
	// parallel histories while keeping its frames readable by existing disk/peer consumers.
	windowCacheEnc, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(4), zstd.WithWindowSize(128<<10))
	windowCacheDec, _ = zstd.NewReader(nil)
}

const (
	maxQueryRangeWindows          = 4096
	queryRangeCollectedInitialCap = 1024
	queryRangeWindowFetchAttempts = 5
	// windowEntryScannerLineBytes caps NDJSON line size in window streaming.
	// Typical VL log entry is ≤ 64 KB; 1 MB covers pathological cases.
	windowEntryScannerLineBytes    = 1024 * 1024
	queryRangeRetryMinBackoff      = 100 * time.Millisecond
	queryRangeRetryMaxBackoff      = 5 * time.Second
	queryRangeBatchRetryAttempts   = 3
	queryRangePrefilterAttempts    = 2
	queryRangePrefilterFallbackTTL = 30 * time.Second
)

type queryRangeWindow struct {
	startNs int64
	endNs   int64
}

type queryRangeWindowEntry struct {
	Stream map[string]string
	Key    string // canonicalLabelsKey(Stream), pre-computed to avoid per-entry recomputation
	Ts     string
	Msg    string
	// SM and Parsed are kept only when the request emits categorize-labels
	// metadata (categorizedLabels and emitStructuredMetadata) or has named
	// regexp captures.
	SM     map[string]string
	Parsed map[string]string
}

type queryRangeWindowCacheEntry struct {
	Entries []queryRangeWindowEntry
	// Complete is set when VictoriaLogs answered every row of the window (fewer
	// rows than the read limit). Entries kept before it existed read false.
	Complete bool `json:",omitempty"`
}

// logQueryShape holds what a log query's LogQL pipeline decides about turning
// VictoriaLogs rows into Loki stream entries. It is derived once per request
// and shared by every window fetch, background warm and window cache key.
type logQueryShape struct {
	classifyAsParsed bool
	// exposure is what the pipeline's stages expose of a JSON line, used by
	// the Loki-compatible profile; parsed is false when the parser rejected
	// the query (every field is kept then, as before).
	exposure      lineFieldExposure
	parsed        bool
	captureFields map[string]bool
	// captureSets are the capture sets of the regexp stages (queryCaptureSets): the empty labels they set.
	captureSets []translate.CaptureSet
	// lineFields are the fields the pipeline writes, left out of rebuilt lines.
	lineFields     map[string]bool
	dropConditions []translate.DropCondition
	bareDropFields []string
	keeps          keepRules
	// pipeline is the parsed pipeline (parsed only).
	pipeline []logqlpkg.Stage
	// jsonLineErrors is how the pipeline's | json stage marks a line it cannot parse (parsed only).
	jsonLineErrors jsonLineErrors
	// rowLines picks a placeholder row's rebuilt-line fields with
	// -json-line-fields-as-line-keys (json_line_keys.go).
	rowLines rowLineFields
	// fingerprint identifies the LogQL pipeline in window cache keys. Cached
	// fragments hold resolved stream labels, and some stages that change them
	// (conditional | drop / | keep) emit no LogsQL.
	fingerprint string
}

func newLogQueryShape(query string) logQueryShape {
	lq, err := parseLogQLQuery(noFlowCtx, query)
	if err != nil {
		// Each helper keeps its own fallback for queries the parser rejects.
		sets := queryCaptureSets(query)
		shape := logQueryShape{
			classifyAsParsed: hasLabelParserStage(query) || formatSetsIn(sets),
			captureFields:    queryRenamedCaptureFields(query),
			captureSets:      sets,
			lineFields:       logQueryLineFields(query),
			fingerprint:      logQueryShapeFingerprint(responseKeyFences(nil, query, responseKeyLogWindowShape) + query),
		}
		shape.dropConditions, shape.bareDropFields, shape.keeps = extractDropKeepFromAST(query)
		return shape
	}
	stages := make([]string, 0, len(lq.Pipeline))
	for _, stage := range lq.Pipeline {
		stages = append(stages, stage.String())
	}
	shape := logQueryShape{
		classifyAsParsed: pipelineHasParserStageOf(lq.Pipeline, true, true) || formatSetsIn(pipelineCaptureSets(lq.Pipeline)),
		exposure:         pipelineAddsLabels(lq.Pipeline),
		parsed:           true,
		pipeline:         lq.Pipeline,
		jsonLineErrors:   logParseErrorLabels(lq.Pipeline),
		captureFields:    renamedCaptureFields(lq.Pipeline),
		captureSets:      pipelineCaptureSets(lq.Pipeline),
		lineFields:       pipelineLineFields(lq.Pipeline),
		fingerprint:      logQueryShapeFingerprint(responseKeyFences(nil, query, responseKeyLogWindowShape) + strings.Join(stages, "\n")),
	}
	shape.dropConditions, shape.bareDropFields, shape.keeps = dropKeepFromPipeline(lq.Pipeline)
	return shape
}

// newLogQueryShape is newLogQueryShape with the placeholder reading of
// -json-line-fields-as-line-keys (json_line_keys.go) on the exposure.
func (p *Proxy) newLogQueryShape(query string) logQueryShape {
	shape := newLogQueryShape(query)
	p.declareStoredFields(&shape.exposure)
	p.planHeldLevel(&shape.exposure)
	if !shape.parsed || !p.jsonLineKeysActive() {
		return shape
	}
	p.withPlaceholderLine(&shape.exposure, shape.pipeline)
	shape.rowLines = rowLineFieldsOf(&shape.exposure, shape.lineFields)
	return shape
}

func logQueryShapeFingerprint(pipeline string) string {
	sum := sha256.Sum256([]byte(pipeline))
	return hex.EncodeToString(sum[:16])
}

// snapshotEntriesForPatterns returns a shallow copy of entries with a 1-key
// Stream map containing only the field the pattern autodetect goroutine
// reads (detected_level). This breaks the alias between the goroutine
// and the main thread's applyDerivedFields writer, eliminating the
// "concurrent map read and map write" race seen in production
// (postprocess.go:390 vs stream_processing.go:319). Cheap: two map lookups
// plus a 2-key map alloc per entry, no full deep copy of the descriptor
// cache's translatedLabels map.
func snapshotEntriesForPatterns(entries []queryRangeWindowEntry) []queryRangeWindowEntry {
	if len(entries) == 0 {
		return nil
	}
	out := make([]queryRangeWindowEntry, len(entries))
	for i, e := range entries {
		// extractLogPatternsFromWindowEntriesWithStats only reads detected_level
		// — see postprocess.go.
		stream := make(map[string]string, 1)
		if v := windowEntryDetectedLevel(e); v != "" {
			stream[detectedLevelLabel] = v
		}
		out[i] = queryRangeWindowEntry{
			Stream: stream,
			Ts:     e.Ts,
			Msg:    e.Msg,
		}
	}
	return out
}

//nolint:gocyclo // splits range into windows then drives per-window fetch, merge, dedup and limit short-circuiting; branching is inherent to windowed log queries.
func (p *Proxy) proxyLogQueryWindowed(w http.ResponseWriter, r *http.Request, logsqlQuery string) bool {
	if !p.queryRangeWindowing || p.streamResponse {
		return false
	}

	startNs, endNs, ok := parseLokiTimeRangeToUnixNano(r.FormValue("start"), r.FormValue("end"))
	if !ok {
		return false
	}
	windows := halfOpenQueryRangeWindows(splitQueryRangeWindowsWithOptions(
		startNs,
		endNs,
		p.queryRangeSplitInterval,
		r.FormValue("direction"),
		p.queryRangeAlignWindows,
	), endNs)
	if len(windows) <= 1 {
		return false
	}
	originalWindowCount := len(windows)

	queryLimit := r.FormValue("limit")
	if queryLimit == "" {
		queryLimit = strconv.Itoa(p.maxLines)
	}
	queryLimit = sanitizeLimit(queryLimit, p.requestQueryLimits(r.Context()).MaxEntriesLimitPerQuery)
	limitValue, _ := strconv.Atoi(queryLimit)

	categorizedLabels := requestWantsCategorizedLabels(r)
	emitStructuredMetadata := p.shouldEmitStructuredMetadata(r)
	p.metrics.RecordTupleMode(tupleModeForRequest(categorizedLabels, emitStructuredMetadata))
	shape := p.newLogQueryShape(r.FormValue("query"))

	// Loki reads a limited log query's splits in the query's direction and
	// stops once the limit is met (backward splits are read newest first). A dense stream's limit
	// is usually held by the first window alone, so that window is read on its
	// own (from the window cache when it is kept) before the /hits prefilter
	// runs and before any batch fans out. When it fills the limit, VictoriaLogs
	// reads one window and answers no /hits call; otherwise the remaining
	// windows are read in spans (-query-range-span-max) or prefiltered and
	// read in batches.
	var windowHitEstimate map[string]int64
	// Sparse queries read runs of uncached windows in spans
	// (-query-range-span-max) where the /hits prefilter would run, in its
	// place: one call per span instead of one /hits call per window, so a
	// request never makes more VictoriaLogs calls than with the prefilter.
	// Rows a label filter drops are refilled per window, so those queries
	// keep window reads.
	spanWindows := 0
	if p.queryRangeSpanMax > 0 && p.queryRangeSplitInterval > 0 && p.queryRangePrefilterIndexStats && originalWindowCount >= p.queryRangePrefilterMinWindows &&
		(!shape.parsed || !shape.exposure.filtersLineFields() || !p.lokiCompatibleProfile()) {
		spanWindows = int(p.queryRangeSpanMax / p.queryRangeSplitInterval)
	}
	rereadBoundary := false
	// After a span whose cut it could not place (rows the proxy drops ended
	// it), the windows that span covered are read window by window: another
	// span over them would answer the same dropped rows again.
	windowReadsUntil := 0
	spanMode := spanWindows >= 2
	var spanProbes map[string]queryRangeWindowProbe
	if spanWindows >= 2 {
		spanProbes = make(map[string]queryRangeWindowProbe, len(windows))
	}
	prefiltered := false
	remaining := limitValue
	// Keep preallocation constant-sized to avoid any user-influenced allocation growth.
	collected := make([]queryRangeWindowEntry, 0, queryRangeCollectedInitialCap)
	for i := 0; i < len(windows) && remaining > 0; {
		if i > 0 && !prefiltered {
			prefiltered = true
			if spanWindows < 2 {
				rest, estimates, prefilterErr := p.prefilterQueryRangeWindowsByHits(r.Context(), r, logsqlQuery, windows[i:], originalWindowCount, shape)
				if prefilterErr != nil {
					p.log.Debug(
						"query_range window prefilter unavailable; using full window set",
						"error", prefilterErr,
						"window_count", originalWindowCount,
					)
				} else {
					windows, windowHitEstimate = append(windows[:i:i], rest...), estimates
				}
			}
			p.metrics.RecordQueryRangeWindowCount(len(windows))
			if i >= len(windows) {
				break
			}
		}
		batchSize := 1 // the first window is read alone
		spanBatch := false
		boundary := rereadBoundary // the window where a span stopped is read alone
		rereadBoundary = false
		if i > 0 && !boundary && i >= windowReadsUntil {
			batchSize, spanBatch = p.queryRangeSpanBatch(windows, i, len(collected), remaining, spanWindows)
		}
		if i > 0 && !spanBatch && !boundary && spanMode && p.queryRangeStreamAwareBatching {
			// Span mode reads no /hits estimates, so any window may be one
			// the prefilter would have marked expensive: window reads go at
			// -query-range-expensive-max-parallel, stopping once the limit
			// is met.
			batchSize = max(1, min(p.queryRangeExpensiveWindowMaxParallel, len(windows)-i))
		} else if i > 0 && !spanBatch && !boundary {
			batchSize = min(p.queryRangeWindowBatchParallelLimit(windows[i], windowHitEstimate), len(windows)-i)
			if i == 1 && len(collected) > 0 {
				// The lines the first window held size the next batch: a
				// stream that filled part of the limit there needs about this
				// many more windows, and siblings past them only compete for
				// VictoriaLogs' CPUs. Later batches are not sized this way.
				leadSpan := windows[0].endNs - windows[0].startNs
				perWindow := float64(len(collected)) * float64(p.queryRangeSplitInterval.Nanoseconds()) / float64(leadSpan)
				batchSize = min(batchSize, max(1, int(math.Ceil(float64(remaining)/perWindow))))
			}
		}
		if batchSize <= 0 {
			batchSize = 1
		}
		retryAttempt := 0
		var results []queryRangeWindowCacheEntry
		var err error
		consumed := batchSize
		stopped := false
		unplacedSpan := 0
		for {
			batch := windows[i : i+batchSize]
			limitForBatch := remaining
			if spanBatch {
				results, consumed, stopped, unplacedSpan, err = p.fetchQueryRangeWindowSpans(r, logsqlQuery, queryLimit, batch, spanWindows, limitForBatch, limitValue, spanProbes, shape, categorizedLabels, emitStructuredMetadata)
			} else {
				results, err = p.fetchQueryRangeWindowBatch(r, logsqlQuery, queryLimit, batch, limitForBatch, limitValue, batchSize, shape, categorizedLabels, emitStructuredMetadata)
				consumed = batchSize
			}
			if err == nil {
				break
			}
			if spanBatch && shouldRetryQueryRangeWindow(err) && r.Context().Err() == nil {
				// VictoriaLogs could not answer a span in time: the rest of
				// the request reads window by window, as before.
				p.metrics.RecordQueryRangeWindowRetry()
				p.log.Warn("query_range span read failed; reading windows one by one",
					"error", err,
					"batch_start", i,
					"span_windows", batchSize,
				)
				spanBatch, spanWindows = false, 0
				batchSize = max(1, min(p.queryRangeWindowBatchParallelLimit(windows[i], windowHitEstimate), len(windows)-i))
				if p.queryRangeStreamAwareBatching {
					batchSize = max(1, min(p.queryRangeExpensiveWindowMaxParallel, batchSize))
				}
				continue
			}

			retryable := shouldRetryQueryRangeWindow(err) && p.windowRetryAllowed()
			// Fewer windows at once is another read, not a repeat of the
			// same one: an overloaded VictoriaLogs (a deadline, 429, 503)
			// answers a smaller batch. A lost backend (502, no answer) whose
			// reads the shared retry already repeated (doBackendRead) is not
			// read again.
			if retryable && batchSize > 1 && (!backendLost(err) || !p.retriedByBackendRead(err)) {
				nextBatchSize := max(1, batchSize/2)
				p.metrics.RecordQueryRangeWindowDegradedBatch()
				p.metrics.RecordQueryRangeWindowRetry()
				p.log.Warn("query_range windowed batch backoff",
					"error", err,
					"window_count", len(windows),
					"batch_start", i,
					"batch_size", batchSize,
					"next_batch_size", nextBatchSize,
				)
				p.forceQueryRangeParallelBackoff()
				p.observeInternalOperation(r.Context(), backendRetryReasonOp, retryReasonOf(err), 0)
				retryAttempt++
				backoff := queryRangeWindowRetryBackoff(retryAttempt)
				select {
				case <-r.Context().Done():
					p.writeErr(w, r.Context(), r.Context().Err())
					return true
				case <-time.After(backoff):
				}
				batchSize = nextBatchSize
				continue
			}

			// The same window again only when a repeat may change the
			// answer: never after a deadline (it waits for the same one) or
			// after the shared retry already repeated it.
			if retryable && batchSize == 1 && retryAttempt < queryRangeBatchRetryAttempts && p.readRepeatable(r.Context(), err, shouldRetryQueryRangeWindow) {
				retryAttempt++
				p.metrics.RecordQueryRangeWindowRetry()
				p.observeInternalOperation(r.Context(), backendRetryReasonOp, retryReasonOf(err), 0)
				backoff := queryRangeWindowRetryBackoff(retryAttempt)
				p.log.Warn("query_range single-window retrying after batch failure",
					"error", err,
					"window_count", len(windows),
					"window_index", i,
					"attempt", retryAttempt+1,
					"max_attempts", queryRangeBatchRetryAttempts+1,
					"backoff", backoff.String(),
				)
				select {
				case <-r.Context().Done():
					p.writeErr(w, r.Context(), r.Context().Err())
					return true
				case <-time.After(backoff):
				}
				continue
			}
			if retryable && p.queryRangePartialResponses {
				p.metrics.RecordQueryRangeWindowPartialResponse()
				w.Header().Set("X-Loki-VL-Partial-Response", "true")
				if p.queryRangeBackgroundWarm {
					p.warmQueryRangeWindowsAsync(r.Clone(withProxyOwnWork(context.WithoutCancel(r.Context()))), logsqlQuery, queryLimit, windows[i:], shape, categorizedLabels, emitStructuredMetadata)
				}
				p.log.Warn("query_range returning partial response after retryable batch failure",
					"error", err,
					"remaining_windows", len(windows)-i,
				)
				break
			}
			status := statusFromUpstreamErr(err)
			p.log.Warn("query_range windowed fetch failed",
				"error", err,
				"window_count", len(windows),
				"batch_size", batchSize,
				"status", status,
			)
			p.writeErr(w, r.Context(), err)
			return true
		}

		for _, result := range results {
			if len(result.Entries) == 0 {
				continue
			}
			collected = append(collected, result.Entries...)
			if len(collected) >= limitValue {
				collected = collected[:limitValue]
				remaining = 0
				break
			}
			remaining = limitValue - len(collected)
		}
		if stopped {
			// A span stopped at its limit inside window i+consumed: that
			// window is read on its own next, as before.
			rereadBoundary = true
		}
		if unplacedSpan > 0 {
			windowReadsUntil = i + unplacedSpan
		}
		i += consumed
	}
	if !prefiltered {
		p.metrics.RecordQueryRangeWindowCount(1)
	}

	mergeStart := time.Now()
	// resolveLogQueryStream returns desc.translatedLabels as an alias when
	// no drop/keep or extracted-label change applies, so entries from one _stream
	// share one map (the descriptor cache's). The main thread then calls
	// applyDerivedFields which WRITES into that map via streamStringMap. If we
	// hand `collected` to the autodetect goroutine, its read of
	// entry.Stream["detected_level"] races with that write. Snapshot the
	// per-entry fields the goroutine needs (level + ts + msg) before
	// spawning — cheap, avoids a full map clone, eliminates the race.
	patternSnapshot := snapshotEntriesForPatterns(collected)
	go p.maybeAutodetectPatternsFromWindowEntries(
		r.Header.Get("X-Scope-OrgID"),
		p.fingerprintFromCtx(r.Context(), r),
		r.FormValue("query"),
		r.FormValue("start"),
		r.FormValue("end"),
		r.FormValue("step"),
		patternSnapshot,
	)
	streams := groupQueryRangeWindowEntries(collected, r.FormValue("direction"), emitStructuredMetadata, categorizedLabels)
	p.metrics.RecordQueryRangeWindowMergeDuration(time.Since(mergeStart))

	if len(p.derivedFields) > 0 {
		p.applyDerivedFields(streams)
	}
	originalQuery := r.FormValue("query")
	if strings.Contains(originalQuery, "decolorize") {
		decolorizeStreams(streams)
	}
	streams, err := applyQueryLineFormat(r.Context(), streams, originalQuery)
	if err != nil {
		p.writeErrorCtx(r.Context(), w, http.StatusBadRequest, err.Error())
		return true
	}

	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(marshalWindowedStreamsResult(streams, categorizedLabels)) // nosemgrep
	return true
}

func (p *Proxy) warmQueryRangeWindowsAsync(
	r *http.Request,
	logsqlQuery string,
	queryLimit string,
	windows []queryRangeWindow,
	shape logQueryShape,
	categorizedLabels bool,
	emitStructuredMetadata bool,
) {
	if len(windows) == 0 || p == nil {
		return
	}
	maxWarm := p.queryRangeBackgroundWarmMaxWindows
	if maxWarm <= 0 || maxWarm > len(windows) {
		maxWarm = len(windows)
	}
	toWarm := append([]queryRangeWindow(nil), windows[:maxWarm]...)
	warmLimit, err := strconv.Atoi(queryLimit)
	if err != nil || warmLimit <= 0 {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 30*time.Second)
		defer cancel()
		for _, window := range toWarm {
			select {
			case <-ctx.Done():
				return
			default:
			}
			_, _ = p.fetchQueryRangeWindow(ctx, r, logsqlQuery, queryLimit, warmLimit, window, shape, categorizedLabels, emitStructuredMetadata)
		}
	}()
}

func (p *Proxy) fetchQueryRangeWindowBatch(
	r *http.Request,
	logsqlQuery string,
	queryLimit string,
	windows []queryRangeWindow,
	limitForBatch int,
	fullLimit int,
	maxParallel int,
	shape logQueryShape,
	categorizedLabels bool,
	emitStructuredMetadata bool,
) ([]queryRangeWindowCacheEntry, error) {
	results := make([]queryRangeWindowCacheEntry, len(windows))
	var mu sync.Mutex
	g, ctx := errgroup.WithContext(r.Context())
	if maxParallel <= 0 {
		maxParallel = 1
	}
	g.SetLimit(min(maxParallel, len(windows)))
	if limitForBatch <= 0 {
		limitForBatch = 1
	}
	for i := range windows {
		i := i
		window := windows[i]
		// A window the cache keeps is read with the request's whole limit,
		// like each of Loki's interval splits, not with the rows still
		// missing: its cached rows then depend only on the window and the
		// limit, so a moved, longer or shorter range and a sequential or
		// parallel batch layout all reuse it. The collector trims the rows
		// past the limit. A window no cache keeps (newer than
		// -query-range-freshness with no recent TTL) reads only what is
		// missing, on every request.
		windowLimit := p.queryRangeWindowReadLimit(window, limitForBatch, fullLimit)
		g.Go(func() error {
			entry, err := p.fetchQueryRangeWindow(
				ctx,
				r,
				logsqlQuery,
				queryLimit,
				windowLimit,
				window,
				shape,
				categorizedLabels,
				emitStructuredMetadata,
			)
			if err != nil {
				return err
			}
			mu.Lock()
			results[i] = entry
			mu.Unlock()
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return results, nil
}

// queryRangeWindowReadLimit is the limit a window is read and keyed with: the
// request's whole limit when the cache keeps the window, else the lines still
// missing (fetchQueryRangeWindowBatch).
func (p *Proxy) queryRangeWindowReadLimit(window queryRangeWindow, limitForBatch, fullLimit int) int {
	if limitForBatch < fullLimit && p.queryRangeWindowTTL(window.endNs) > 0 {
		return fullLimit
	}
	return limitForBatch
}

// queryRangeSpanBatch decides whether the windows from i on are read in spans
// (-query-range-span-max) and how many windows the batch covers. The lines
// of the windows read so far give the density: when the limit still needs
// more windows than one parallel batch reads, one VictoriaLogs read per span
// replaces a call per window (and the /hits prefilter); otherwise the windows
// are read one by one as before. A batch is one span: every row it answers
// is used (its limit is the lines still missing), so VictoriaLogs never
// returns more rows than the window reads would.
func (p *Proxy) queryRangeSpanBatch(windows []queryRangeWindow, i, lines, remaining, spanWindows int) (int, bool) {
	left := len(windows) - i
	if spanWindows < 2 || left < 2 || remaining <= 0 {
		return 0, false
	}
	parallel := max(1, p.queryRangeWindowParallelLimit())
	need := left
	if lines > 0 {
		var read int64
		for _, w := range windows[:i] {
			read += w.endNs - w.startNs
		}
		perWindow := float64(lines) * float64(p.queryRangeSplitInterval.Nanoseconds()) / float64(max(read, 1))
		need = min(left, int(math.Ceil(float64(remaining)/perWindow)))
	}
	if need <= parallel {
		return 0, false
	}
	return min(left, spanWindows), true
}

// queryRangeWindowProbe is a window cache lookup made once per request.
type queryRangeWindowProbe struct {
	entry queryRangeWindowCacheEntry
	hit   bool
}

// fetchQueryRangeWindowSpans reads the windows of a batch in order with at
// most one VictoriaLogs call: the leading windows the cache keeps come from
// the cache, then the run of uncached windows after them (up to spanWindows
// windows, ending at the next cached one) is read with one call for the
// lines still missing, or as a single window read when it is one window. A
// span read below its limit holds every row of its windows; one that
// reached it holds every row of the windows before the one of its last row.
// Windows read in full are kept in the window cache as a read of each alone
// would keep them.
// It returns the results of the leading answered windows, how many they
// are, whether a span stopped inside its windows (the caller then reads the
// next window on its own) and, when the span could not place its cut, how
// many windows it covered (the caller reads those window by window). probes
// holds the request's cache lookups so a window is looked up once.
func (p *Proxy) fetchQueryRangeWindowSpans(
	r *http.Request,
	logsqlQuery string,
	queryLimit string,
	windows []queryRangeWindow,
	spanWindows int,
	limitForBatch int,
	fullLimit int,
	probes map[string]queryRangeWindowProbe,
	shape logQueryShape,
	categorizedLabels bool,
	emitStructuredMetadata bool,
) ([]queryRangeWindowCacheEntry, int, bool, int, error) {
	if limitForBatch <= 0 {
		limitForBatch = 1
	}
	ctx := r.Context()
	keys := make([]string, len(windows))
	limits := make([]int, len(windows))
	var missing []int
	for j, window := range windows {
		limits[j] = p.queryRangeWindowReadLimit(window, limitForBatch, fullLimit)
		keys[j] = p.queryRangeWindowCacheKey(r, logsqlQuery, queryLimit, limits[j], window, shape, categorizedLabels, emitStructuredMetadata)
		if _, ok := probes[keys[j]]; !ok {
			missing = append(missing, j)
		}
	}
	if len(missing) > 0 {
		found := make([]queryRangeWindowProbe, len(missing))
		probe, pctx := errgroup.WithContext(ctx)
		probe.SetLimit(min(max(1, p.queryRangeWindowParallelLimit()), len(missing)))
		for k, j := range missing {
			probe.Go(func() error {
				found[k].entry, found[k].hit = p.cachedQueryRangeWindowFor(pctx, r, logsqlQuery, queryLimit, limits[j], windows[j], keys[j], shape, categorizedLabels, emitStructuredMetadata)
				return nil
			})
		}
		_ = probe.Wait()
		for k, j := range missing {
			probes[keys[j]] = found[k]
		}
	}

	results := make([]queryRangeWindowCacheEntry, 0, len(windows))
	from := 0
	for from < len(windows) && probes[keys[from]].hit {
		results = append(results, probes[keys[from]].entry)
		from++
	}
	if from > 0 || from == len(windows) {
		return results, from, false, 0, nil
	}
	to := 1
	for to < len(windows) && to < spanWindows && !probes[keys[to]].hit {
		to++
	}
	// A head window (cachedQueryRangeWindowFor) is read with its split
	// window when the rows come newest first: alone, or as the oldest part
	// of the span.
	var cell queryRangeWindow
	cellKey := ""
	if c, ok := p.queryRangeHeadCell(windows[to-1], shape); ok && r.FormValue("direction") != "forward" {
		cell, cellKey = c, p.queryRangeWindowCacheKey(r, logsqlQuery, queryLimit, limits[to-1], c, shape, categorizedLabels, emitStructuredMetadata)
	}
	if to == 1 {
		var entry queryRangeWindowCacheEntry
		var err error
		if cellKey != "" {
			entry, err = p.readQueryRangeHeadWindow(ctx, r, logsqlQuery, limits[0], windows[0], cell, keys[0], cellKey, shape, categorizedLabels, emitStructuredMetadata)
		} else {
			entry, err = p.fetchQueryRangeWindowUncached(ctx, r, logsqlQuery, limits[0], windows[0], keys[0], shape, categorizedLabels, emitStructuredMetadata)
		}
		if err != nil {
			return nil, 0, false, 0, err
		}
		return append(results, entry), 1, false, 0, nil
	}
	spanResults := make([]queryRangeWindowCacheEntry, to)
	complete := make([]bool, to)
	placed, err := p.readQueryRangeSpan(ctx, r, logsqlQuery, limitForBatch, windows[:to], keys[:to], cell, cellKey, spanResults, complete, shape, categorizedLabels, emitStructuredMetadata)
	if err != nil {
		return nil, 0, false, 0, err
	}
	consumed := 0
	for consumed < to && complete[consumed] {
		consumed++
	}
	unplaced := 0
	if !placed {
		unplaced = to
	}
	return spanResults[:consumed], consumed, consumed < to, unplaced, nil
}

// readQueryRangeSpan reads consecutive uncached windows (in the request's
// direction) with one VictoriaLogs call for the want lines still missing and
// fills results and complete for the windows it read in full, keeping them in
// the window cache. With cellKey set the last window is a head window read
// newest first: the call also reads the rest of its split window cell, after
// every row of the span, and the split window is kept under cellKey when the
// call answered all of it. placed is false when the span stopped at its limit
// on a row that did not become an entry (one the proxy cannot decode or
// drops): the window of its last answered row is then unknown, so the cut
// falls on the window of the last entry, or the span's first window.
func (p *Proxy) readQueryRangeSpan(
	ctx context.Context,
	r *http.Request,
	logsqlQuery string,
	want int,
	span []queryRangeWindow,
	keys []string,
	cell queryRangeWindow,
	cellKey string,
	results []queryRangeWindowCacheEntry,
	complete []bool,
	shape logQueryShape,
	categorizedLabels bool,
	emitStructuredMetadata bool,
) (placed bool, err error) {
	startNs, endNs := span[0].startNs, span[0].endNs
	for _, w := range span[1:] {
		if w.startNs < startNs {
			startNs = w.startNs
		}
		if w.endNs > endNs {
			endNs = w.endNs
		}
	}
	head := len(span) - 1
	if cellKey != "" && cell.startNs < startNs {
		startNs = cell.startNs
	}
	p.metrics.RecordQueryRangeSpanRead(len(span))
	ctx, built := withWorkScope(ctx)
	// A span gets the per-window timeout (VictoriaLogs' own
	// -search.maxQueryDuration bounds it too); one that fails makes the rest
	// of the request read window by window (proxyLogQueryWindowed).
	entries, rows, lastKept, err := p.readQueryRangeRows(ctx, r, logsqlQuery, want, startNs, endNs, p.queryRangeWindowTimeout, true, shape, categorizedLabels, emitStructuredMetadata)
	if err != nil {
		return false, err
	}
	ts := make([]int64, len(entries))
	win := make([]int, len(entries))
	for i, e := range entries {
		ts[i], win[i] = -1, -1
		if t, err := strconv.ParseInt(e.Ts, 10, 64); err == nil {
			ts[i], win[i] = t, queryRangeSpanWindowIndex(span, t)
		}
	}
	// Rows of the head's split window before the head (cellKey set) come
	// after every row of the span.
	extra := 0
	if cellKey != "" {
		for i := len(entries) - 1; i >= 0 && win[i] < 0 && ts[i] >= cell.startNs && ts[i] < span[head].startNs; i-- {
			win[i] = len(span)
			extra++
		}
	}
	proven := len(span) // windows the span read in full
	placed = true
	if rows >= want {
		placed = lastKept
		// VictoriaLogs stopped at the limit: the windows before the one of
		// the last row it answered are complete. That window is then read
		// on its own with the request's whole limit, as before, so it is
		// kept and equal timestamps at the cut resolve as they did.
		proven = 0
		if n := len(entries); n > 0 {
			proven = min(max(win[n-1], 0), len(span))
		}
	}
	var cellEntries []queryRangeWindowEntry
	for i, e := range entries {
		j := win[i]
		if j == len(span) {
			cellEntries = append(cellEntries, e)
			continue
		}
		if j < 0 || j >= proven {
			continue
		}
		results[j].Entries = append(results[j].Entries, e)
	}
	work := built.work()
	for j := 0; j < proven; j++ {
		complete[j] = true
		results[j].Complete = true
		// The span's work is recorded once, on its first window, so reuse
		// of its windows never claims it more than once.
		p.keepQueryRangeWindow(keys[j], span[j], results[j], work, j == 0)
	}
	if cellKey != "" && rows < want && len(entries) == rows && proven == len(span) {
		// The call answered every row of the split window (each decoded):
		// it is kept as a read of it alone with the request's whole limit.
		whole := append(append(make([]queryRangeWindowEntry, 0, len(results[head].Entries)+extra), results[head].Entries...), cellEntries...)
		p.keepQueryRangeWindow(cellKey, cell, queryRangeWindowCacheEntry{Entries: whole, Complete: true}, work, false)
	}
	p.metrics.RecordQueryRangeSpanOutcome(proven, len(span)-proven)
	return placed, nil
}

// queryRangeSpanWindowIndex returns the index of the window of span holding
// ts, or -1. span is contiguous, in either direction.
func queryRangeSpanWindowIndex(span []queryRangeWindow, ts int64) int {
	n := len(span)
	if n == 0 {
		return -1
	}
	if span[0].startNs <= span[n-1].startNs {
		j := sort.Search(n, func(k int) bool { return span[k].endNs > ts })
		if j < n && span[j].startNs <= ts {
			return j
		}
		return -1
	}
	j := sort.Search(n, func(k int) bool { return span[k].startNs <= ts })
	if j < n && span[j].endNs > ts {
		return j
	}
	return -1
}

func (p *Proxy) fetchQueryRangeWindow(
	ctx context.Context,
	r *http.Request,
	logsqlQuery string,
	queryLimit string,
	windowLimit int,
	window queryRangeWindow,
	shape logQueryShape,
	categorizedLabels bool,
	emitStructuredMetadata bool,
) (queryRangeWindowCacheEntry, error) {
	if pieces := p.queryRangeTailPieces(r, window, shape); len(pieces) > 0 {
		return p.fetchQueryRangeTailWindow(ctx, r, logsqlQuery, queryLimit, windowLimit, window, pieces, shape, categorizedLabels, emitStructuredMetadata)
	}
	// Key by the backend read limit. A kept window is read with the
	// request's whole limit (fetchQueryRangeWindowBatch); a fragment read
	// with fewer rows, as an earlier version read later windows, cannot
	// answer a request which needs more rows from the same aligned window.
	cacheKey := p.queryRangeWindowCacheKey(r, logsqlQuery, queryLimit, windowLimit, window, shape, categorizedLabels, emitStructuredMetadata)
	if cell, ok := p.queryRangeHeadCell(window, shape); ok {
		cellKey := p.queryRangeWindowCacheKey(r, logsqlQuery, queryLimit, windowLimit, cell, shape, categorizedLabels, emitStructuredMetadata)
		if entry, ok := p.cachedQueryRangeHeadWindow(ctx, r, cellKey, window); ok {
			return entry, nil
		}
		return p.readQueryRangeHeadWindow(ctx, r, logsqlQuery, windowLimit, window, cell, cacheKey, cellKey, shape, categorizedLabels, emitStructuredMetadata)
	}
	if entry, ok := p.cachedQueryRangeWindow(ctx, cacheKey); ok {
		return entry, nil
	}
	return p.fetchQueryRangeWindowUncached(ctx, r, logsqlQuery, windowLimit, window, cacheKey, shape, categorizedLabels, emitStructuredMetadata)
}

// readQueryRangeHeadWindow reads a head window the cache does not answer.
// Read newest first, the rows of its split window before the head's start are
// the last the split window answers: trimming them leaves exactly the head's
// rows, so the split window is read and kept whole. Read oldest first, they
// would take the head's limit: the head is read on its own and not kept.
func (p *Proxy) readQueryRangeHeadWindow(
	ctx context.Context,
	r *http.Request,
	logsqlQuery string,
	windowLimit int,
	window, cell queryRangeWindow,
	cacheKey, cellKey string,
	shape logQueryShape,
	categorizedLabels bool,
	emitStructuredMetadata bool,
) (queryRangeWindowCacheEntry, error) {
	if r.FormValue("direction") != "forward" {
		entry, err := p.fetchQueryRangeWindowUncached(ctx, r, logsqlQuery, windowLimit, cell, cellKey, shape, categorizedLabels, emitStructuredMetadata)
		if err != nil {
			return queryRangeWindowCacheEntry{}, err
		}
		if trimmed, ok := trimQueryRangeWindowEntry(entry, window); ok {
			return trimmed, nil
		}
	}
	return p.fetchQueryRangeWindowUncached(ctx, r, logsqlQuery, windowLimit, window, cacheKey, shape, categorizedLabels, emitStructuredMetadata)
}

// cachedQueryRangeWindow returns the window the cache keeps under cacheKey.
func (p *Proxy) cachedQueryRangeWindow(ctx context.Context, cacheKey string) (queryRangeWindowCacheEntry, bool) {
	entry, tier, ok := p.lookupQueryRangeWindow(ctx, cacheKey)
	if ok {
		p.noteQueryRangeWindowHit(ctx, cacheKey, tier)
	}
	return entry, ok
}

// lookupQueryRangeWindow reads the window kept under cacheKey and the tier
// that answered, without counting a hit.
func (p *Proxy) lookupQueryRangeWindow(ctx context.Context, cacheKey string) (queryRangeWindowCacheEntry, string, bool) {
	if cached, _, tier, ok := p.cacheGetShared(ctx, p.cache, cacheKey); ok {
		if decompressed, err := windowCacheDec.DecodeAll(cached, make([]byte, 0, len(cached)*4)); err == nil {
			var entry queryRangeWindowCacheEntry
			if err := json.Unmarshal(decompressed, &entry); err == nil {
				return entry, tier, true
			}
		}
	}
	return queryRangeWindowCacheEntry{}, "", false
}

func (p *Proxy) noteQueryRangeWindowHit(ctx context.Context, cacheKey, tier string) {
	p.metrics.RecordQueryRangeWindowCacheHit()
	p.noteCachedReuse(ctx, cacheKey, metrics.ReuseWindow, tier)
}

// cachedQueryRangeWindowFor is cachedQueryRangeWindow for a window of the
// request: a head window is answered from the split window holding it
// (cachedQueryRangeHeadWindow), every other window from its own entry.
func (p *Proxy) cachedQueryRangeWindowFor(ctx context.Context, r *http.Request, logsqlQuery, queryLimit string, windowLimit int, window queryRangeWindow, cacheKey string, shape logQueryShape, categorizedLabels, emitStructuredMetadata bool) (queryRangeWindowCacheEntry, bool) {
	if cell, ok := p.queryRangeHeadCell(window, shape); ok {
		cellKey := p.queryRangeWindowCacheKey(r, logsqlQuery, queryLimit, windowLimit, cell, shape, categorizedLabels, emitStructuredMetadata)
		return p.cachedQueryRangeHeadWindow(ctx, r, cellKey, window)
	}
	return p.cachedQueryRangeWindow(ctx, cacheKey)
}

// cachedQueryRangeHeadWindow answers a head window from its split window kept
// under cellKey when that answer is exactly the head's own read: always when
// the rows are read newest first (the head ends where the split window ends,
// so the rows trimmed off are the last read), and read oldest first only when
// VictoriaLogs answered every row of the split window.
func (p *Proxy) cachedQueryRangeHeadWindow(ctx context.Context, r *http.Request, cellKey string, window queryRangeWindow) (queryRangeWindowCacheEntry, bool) {
	entry, tier, ok := p.lookupQueryRangeWindow(ctx, cellKey)
	if !ok || (r.FormValue("direction") == "forward" && !entry.Complete) {
		return queryRangeWindowCacheEntry{}, false
	}
	trimmed, ok := trimQueryRangeWindowEntry(entry, window)
	if !ok {
		return queryRangeWindowCacheEntry{}, false
	}
	p.noteQueryRangeWindowHit(ctx, cellKey, tier)
	return trimmed, true
}

// trimQueryRangeWindowEntry keeps the rows of entry inside window (the range
// VictoriaLogs reads for it: from its start, up to its end left out, as every
// window of a request is, halfOpenQueryRangeWindows).
func trimQueryRangeWindowEntry(entry queryRangeWindowCacheEntry, window queryRangeWindow) (queryRangeWindowCacheEntry, bool) {
	out := queryRangeWindowCacheEntry{Entries: make([]queryRangeWindowEntry, 0, len(entry.Entries)), Complete: entry.Complete}
	for _, e := range entry.Entries {
		ts, err := strconv.ParseInt(e.Ts, 10, 64)
		if err != nil {
			return queryRangeWindowCacheEntry{}, false
		}
		if ts >= window.startNs && ts < window.endNs {
			out.Entries = append(out.Entries, e)
		}
	}
	return out, true
}

// queryRangeHeadCell returns the split window holding a head window: with
// aligned splitting, the first window of a request whose start is not on the
// grid ends where its split window ends. A head newer than
// -query-range-freshness has no kept split window and reads as before, and so
// does a query whose label filter refills rows (queryRangeRefillsRows): its
// read of the split window would page on through the rows before the head.
func (p *Proxy) queryRangeHeadCell(window queryRangeWindow, shape logQueryShape) (queryRangeWindow, bool) {
	split := p.queryRangeSplitInterval.Nanoseconds()
	if !p.queryRangeAlignWindows || split <= 0 || p.queryRangeRefillsRows(shape) || floorModNs(window.startNs, split) == 0 ||
		floorModNs(window.endNs, split) != 0 || window.endNs-window.startNs >= split {
		return queryRangeWindow{}, false
	}
	cell := queryRangeWindow{startNs: window.endNs - split, endNs: window.endNs}
	if p.queryRangeWindowTTL(cell.endNs) <= 0 {
		return queryRangeWindow{}, false
	}
	return cell, true
}

// queryRangeTailGrid is the size of the pieces a tail window's settled rows
// are kept in: a twelfth of the split interval (5m for 1h), when that is at
// least a minute and divides it; 0 keeps no pieces.
func (p *Proxy) queryRangeTailGrid() int64 {
	split := p.queryRangeSplitInterval.Nanoseconds()
	g := split / 12
	if g < int64(time.Minute) || split%g != 0 {
		return 0
	}
	return g
}

// queryRangeTailPieces cuts a tail window (aligned splitting: a window
// starting on the grid that ends before its split window does, or a split
// window that ended after now - -query-range-freshness) into pieces in the
// request's read order: the tail-grid pieces that ended before now -
// -query-range-freshness, kept under keys that stay the same while the
// request's end moves, then the rest up to the end. VictoriaLogs reads each
// piece from its start up to its end left out, so together they read what the
// window reads. Nil when the window has no settled piece, or when rows a Loki
// label filter drops are refilled (refillLineFieldRows): the read limit then
// counts kept rows, which pieces cannot add up.
func (p *Proxy) queryRangeTailPieces(r *http.Request, window queryRangeWindow, shape logQueryShape) []queryRangeWindow {
	split := p.queryRangeSplitInterval.Nanoseconds()
	g := p.queryRangeTailGrid()
	if !p.queryRangeAlignWindows || g <= 0 || p.queryRangeHistoryCacheTTL <= 0 || floorModNs(window.startNs, split) != 0 ||
		p.queryRangeRefillsRows(shape) {
		return nil
	}
	if window.endNs-window.startNs >= split && window.endNs <= cache.Now().Add(-p.queryRangeFreshness).UnixNano() {
		return nil // a settled split window: kept whole
	}
	settled := cache.Now().Add(-p.queryRangeFreshness).UnixNano()
	if window.endNs < settled {
		settled = window.endNs
	}
	last := settled - floorModNs(settled, g)
	if last <= window.startNs {
		return nil
	}
	pieces := make([]queryRangeWindow, 0, (last-window.startNs)/g+1)
	for from := window.startNs; from < last; from += g {
		pieces = append(pieces, queryRangeWindow{startNs: from, endNs: from + g})
	}
	if last < window.endNs {
		pieces = append(pieces, queryRangeWindow{startNs: last, endNs: window.endNs})
	}
	if r.FormValue("direction") != "forward" {
		slices.Reverse(pieces)
	}
	return pieces
}

// fetchQueryRangeTailWindow reads a tail window from its pieces
// (queryRangeTailPieces) as one read of the whole tail with limit
// windowLimit would answer: pieces in read order, kept ones from the cache
// and each run of the others with one VictoriaLogs call for the rows still
// missing. A refresh then reads the newest pieces only. Pieces a call proves
// complete (it answered every row of them, each one decoded) are kept with
// the request's whole limit in their key, like any window. A tail that ended
// before now - -query-range-freshness is also kept and looked up whole, as
// before, for requests that end where it ends.
//
// The cache is asked for at most the next two kept pieces before a call: a
// cold tail (neither held) is read with one call as before, and a tail whose
// limit its newest rows fill asks the cache twice, not once per piece.
func (p *Proxy) fetchQueryRangeTailWindow(
	ctx context.Context,
	r *http.Request,
	logsqlQuery string,
	queryLimit string,
	windowLimit int,
	window queryRangeWindow,
	pieces []queryRangeWindow,
	shape logQueryShape,
	categorizedLabels bool,
	emitStructuredMetadata bool,
) (queryRangeWindowCacheEntry, error) {
	fullLimit, err := strconv.Atoi(queryLimit)
	if err != nil || fullLimit < windowLimit {
		fullLimit = windowLimit
	}
	wholeKey := ""
	if p.queryRangeWindowTTL(window.endNs) > 0 {
		wholeKey = p.queryRangeWindowCacheKey(r, logsqlQuery, queryLimit, windowLimit, window, shape, categorizedLabels, emitStructuredMetadata)
		if entry, ok := p.cachedQueryRangeWindow(ctx, wholeKey); ok {
			return entry, nil
		}
	}
	n := len(pieces)
	keys := make([]string, n)
	keepable := make([]bool, n)
	keyer := p.newQueryRangeWindowKeyer(r, logsqlQuery, queryLimit, fullLimit, shape, categorizedLabels, emitStructuredMetadata)
	for i, piece := range pieces {
		if keepable[i] = p.queryRangeWindowKeepable(piece) && p.queryRangeWindowTTL(piece.endNs) > 0; keepable[i] {
			keys[i] = keyer.key(piece)
		}
	}
	probed := make([]bool, n)
	found := make([]queryRangeWindowProbe, n)
	tiers := make([]string, n)
	// probe looks up the next count kept pieces from from that are not
	// looked up yet, side by side.
	probe := func(from, count int) {
		var idx []int
		for i := from; i < n && len(idx) < count; i++ {
			if keepable[i] && !probed[i] {
				idx = append(idx, i)
			}
		}
		var wg sync.WaitGroup
		for _, i := range idx {
			probed[i] = true
			wg.Add(1)
			go func() {
				defer wg.Done()
				found[i].entry, tiers[i], found[i].hit = p.lookupQueryRangeWindow(ctx, keys[i])
			}()
		}
		wg.Wait()
	}

	// The limit comes from the request: the initial capacity never exceeds
	// the constant, and the slice grows with the rows read.
	initialCap := queryRangeCollectedInitialCap
	if windowLimit < queryRangeCollectedInitialCap {
		initialCap = windowLimit
	}
	out := queryRangeWindowCacheEntry{Entries: make([]queryRangeWindowEntry, 0, initialCap)}
	want := windowLimit
	probe(0, 2)
	for i := 0; i < n && want > 0; {
		if found[i].hit {
			// A kept piece holds every row of it, each decoded: its first
			// want rows are what the read of the whole tail answers next.
			// Counted as reuse only when used: a piece looked up ahead and
			// not needed is no hit.
			p.noteQueryRangeWindowHit(ctx, keys[i], tiers[i])
			held := found[i].entry.Entries
			if len(held) > want {
				held = held[:want]
			}
			out.Entries = append(out.Entries, held...)
			want -= len(held)
			i++
			probe(i, n) // a held piece: the next ones most likely are too
			continue
		}
		// A run of pieces read with one call: up to the next held piece among
		// the two after i, or to the end when neither is held. When a piece
		// past the held ones is missing and the held ones may not fill the
		// limit, the run goes to the end as well: one call reads the tail,
		// never more than a read of the whole tail would make.
		probe(i+1, 2)
		j := n
		for k := i + 1; k < n && k <= i+2; k++ {
			if found[k].hit {
				j = k
				break
			}
		}
		if j < n {
			probe(j, n)
			held := 0
			for k := j; k < n; k++ {
				if !found[k].hit {
					if held < want {
						j = n
					}
					break
				}
				held += len(found[k].entry.Entries)
			}
		}
		rows, work, recorded, err := p.readQueryRangeTailRun(ctx, r, logsqlQuery, want, pieces[i:j], keys[i:j], keepable[i:j], &out, shape, categorizedLabels, emitStructuredMetadata)
		if err != nil {
			return queryRangeWindowCacheEntry{}, err
		}
		if i == 0 && j == n && wholeKey != "" {
			// The whole tail was read with one call, as a read of the tail alone.
			p.keepQueryRangeWindow(wholeKey, window, queryRangeWindowCacheEntry{Entries: out.Entries, Complete: rows < want}, work, !recorded)
		}
		if rows >= want {
			break
		}
		want -= rows
		i = j
	}
	return out, nil
}

// readQueryRangeTailRun reads the consecutive pieces of run with one call for
// want rows, appends the rows to out and keeps the pieces it read in full. It
// returns how many rows VictoriaLogs answered, the call's work and whether a
// kept piece recorded it.
func (p *Proxy) readQueryRangeTailRun(
	ctx context.Context,
	r *http.Request,
	logsqlQuery string,
	want int,
	run []queryRangeWindow,
	keys []string,
	keepable []bool,
	out *queryRangeWindowCacheEntry,
	shape logQueryShape,
	categorizedLabels bool,
	emitStructuredMetadata bool,
) (int, metrics.VLWork, bool, error) {
	startNs, endNs := run[0].startNs, run[0].endNs
	for _, piece := range run[1:] {
		if piece.startNs < startNs {
			startNs = piece.startNs
		}
		if piece.endNs > endNs {
			endNs = piece.endNs
		}
	}
	p.metrics.RecordQueryRangeWindowCacheMiss()
	ctx, built := withWorkScope(ctx)
	entries, rows, _, err := p.readQueryRangeRows(ctx, r, logsqlQuery, want, startNs, endNs, p.queryRangeWindowTimeout, true, shape, categorizedLabels, emitStructuredMetadata)
	if err != nil {
		return 0, metrics.VLWork{}, false, err
	}
	out.Entries = append(out.Entries, entries...)
	work := built.work()
	if len(entries) != rows {
		return rows, work, false, nil // a row that did not decode has no time: no piece is proven
	}
	// Rows come in read order, so each piece's rows are one run of them:
	// entries[bounds[k]:bounds[k+1]].
	bounds := make([]int, len(run)+1)
	k := 0
	for i, e := range entries {
		ts, err := strconv.ParseInt(e.Ts, 10, 64)
		if err != nil {
			return rows, work, false, nil
		}
		for k < len(run) && (ts < run[k].startNs || ts >= run[k].endNs) {
			k++
			bounds[k] = i
		}
		if k == len(run) {
			return rows, work, false, nil
		}
	}
	for j := k + 1; j <= len(run); j++ {
		bounds[j] = len(entries)
	}
	proven := len(run)
	if rows >= want {
		// Stopped at the limit: the pieces before the one of the last row
		// were read in full.
		proven = k
	}
	recorded := false
	for i := 0; i < proven; i++ {
		if keepable[i] {
			p.keepQueryRangeWindow(keys[i], run[i], queryRangeWindowCacheEntry{Entries: entries[bounds[i]:bounds[i+1]:bounds[i+1]], Complete: true}, work, !recorded)
			recorded = true
		}
	}
	return rows, work, recorded, nil
}

// queryRangeWindowKeepable reports whether a later request can ask for
// window again. With aligned splitting every window starts on the grid (the
// tail grid of queryRangeTailGrid, or the split grid) except the head window
// of a request whose start is off it: only a request with the same start asks
// for that one again, which a refreshed relative range never sends, so it is
// not kept (its split window is, cachedQueryRangeHeadWindow). Without
// alignment every window is kept, as before.
func (p *Proxy) queryRangeWindowKeepable(window queryRangeWindow) bool {
	unit := p.queryRangeTailGrid()
	if unit <= 0 {
		unit = p.queryRangeSplitInterval.Nanoseconds()
	}
	if !p.queryRangeAlignWindows || unit <= 0 {
		return true
	}
	return floorModNs(window.startNs, unit) == 0
}

// queryRangeRefillsRows reports whether rows a Loki label filter drops are
// refilled by further reads (readQueryRangeRows, refillLineFieldRows): the
// read limit then counts kept rows.
func (p *Proxy) queryRangeRefillsRows(shape logQueryShape) bool {
	return shape.parsed && shape.exposure.filtersLineFields() && p.lokiCompatibleProfile()
}

func floorModNs(v, m int64) int64 {
	if r := v % m; r < 0 {
		return r + m
	} else {
		return r
	}
}

// fetchQueryRangeWindowUncached reads one window from VictoriaLogs and keeps
// it under cacheKey when its TTL allows.
func (p *Proxy) fetchQueryRangeWindowUncached(
	ctx context.Context,
	r *http.Request,
	logsqlQuery string,
	windowLimit int,
	window queryRangeWindow,
	cacheKey string,
	shape logQueryShape,
	categorizedLabels bool,
	emitStructuredMetadata bool,
) (queryRangeWindowCacheEntry, error) {
	p.metrics.RecordQueryRangeWindowCacheMiss()
	// The window's VictoriaLogs work is its build cost (vl_reuse.go).
	ctx, built := withWorkScope(ctx)
	entries, rows, _, err := p.readQueryRangeRows(ctx, r, logsqlQuery, windowLimit, window.startNs, window.endNs, p.queryRangeWindowTimeout, true, shape, categorizedLabels, emitStructuredMetadata)
	if err != nil {
		return queryRangeWindowCacheEntry{}, err
	}
	cacheEntry := queryRangeWindowCacheEntry{Entries: entries, Complete: rows < windowLimit}
	p.keepQueryRangeWindow(cacheKey, window, cacheEntry, built.work(), true)
	return cacheEntry, nil
}

// keepQueryRangeWindow stores a window read in full with the request's limit
// when a later request can ask for it again (queryRangeWindowKeepable).
func (p *Proxy) keepQueryRangeWindow(cacheKey string, window queryRangeWindow, entry queryRangeWindowCacheEntry, work metrics.VLWork, recordWork bool) {
	ttl := p.queryRangeWindowTTL(window.endNs)
	if ttl <= 0 || !p.queryRangeWindowKeepable(window) {
		return
	}
	if data, encErr := json.Marshal(entry); encErr == nil {
		compressed := windowCacheEnc.EncodeAll(data, make([]byte, 0, len(data)/4))
		// The bounded shared cache admits the same compressed fragment to
		// L1, L2 and its peer owner. A restart or another frontend can then
		// reuse settled windows without reading VictoriaLogs again.
		p.cache.SetWithTTL(cacheKey, compressed, ttl)
		if recordWork {
			p.noteBuilt(work, cacheKey)
		}
	}
}

// readQueryRangeRows reads the log rows of [startNs, endNs) (VictoriaLogs
// leaves the end out) with the given limit, sorted in the request's
// direction, and converts them to window entries. With countRows, rows is the
// number of rows VictoriaLogs answered before any conversion or label-filter
// refill, and lastKept whether the last of them became an entry.
func (p *Proxy) readQueryRangeRows(
	ctx context.Context,
	r *http.Request,
	logsqlQuery string,
	limit int,
	startNs, endNs int64,
	timeout time.Duration,
	countRows bool,
	shape logQueryShape,
	categorizedLabels bool,
	emitStructuredMetadata bool,
) (entries []queryRangeWindowEntry, rows int, lastKept bool, err error) {
	fetchCtx := ctx
	cancel := func() {}
	if timeout > 0 {
		fetchCtx, cancel = context.WithTimeout(ctx, timeout)
	}
	defer cancel()

	windowQuery := withQueryDirectionSort(logsqlQuery, r.FormValue("direction"))
	params := url.Values{}
	params.Set("query", windowQuery)
	params.Set("start", strconv.FormatInt(startNs, 10))
	params.Set("end", strconv.FormatInt(endNs, 10))
	params.Set("limit", strconv.Itoa(limit))
	refills := p.queryRangeRefillsRows(shape)
	if refills && shape.exposure.filtersHiddenStoredLevel() {
		// A level filter over rows whose stored level the answer can hide
		// takes part of the refill budget up front (refillFirstPageLimit);
		// rows counts every row it answered. Any other filter reads the
		// window's limit, the limit its cache entry is read with.
		params.Set("limit", strconv.Itoa(p.refillFirstPageLimit(limit)))
	}

	// Guard: if the circuit breaker is open, bail before spending any retry budget.
	// All retries below use vlPostHTTP (no per-attempt CB recording) so that N retries
	// of one failing window count as one failure, not N. RecordSuccess/RecordFailure is
	// called exactly once per window fetch at the bottom.
	if !p.breaker.Allow() {
		return nil, 0, false, fmt.Errorf("circuit breaker open — backend unavailable")
	}

	var lastFetchErr error
	for attempt := 1; attempt <= queryRangeWindowFetchAttempts; attempt++ {
		fetchStart := time.Now()
		// vlPostHTTP: raw HTTP without circuit-breaker recording.
		// We skip the coalescer to avoid the 256 MB io.ReadAll allocation
		// in the hot path (8+ parallel windows).
		resp, err := p.vlPostHTTP(fetchCtx, "/select/logsql/query", params)
		fetchDuration := time.Since(fetchStart)
		p.metrics.RecordQueryRangeWindowFetchDuration(fetchDuration)

		if err == nil && resp.StatusCode < 400 {
			p.breaker.RecordSuccess()
			p.observeQueryRangeWindowFetch(fetchDuration, false)
			var counted *lineCountingReader
			var body io.Reader = resp.Body
			if countRows {
				counted = &lineCountingReader{r: resp.Body}
				body = counted
			}
			if refills {
				// Rows a Loki label filter would not match are dropped
				// before the window's limit, reading further pages to fill it.
				filled, err := p.refillLineFieldRows(fetchCtx, body, params, limit, r.FormValue("direction") == "forward", &shape.exposure,
					!categorizedLabels || !emitStructuredMetadata, func(ctx context.Context, next url.Values) (*http.Response, error) {
						return p.vlPostHTTP(ctx, "/select/logsql/query", next)
					})
				if err != nil {
					_ = resp.Body.Close()
					return nil, 0, false, err
				}
				body = bytes.NewReader(filled)
			}
			entries, convErr := p.vlLogsToLokiWindowEntriesStreamTail(ctx, body, shape, categorizedLabels, emitStructuredMetadata, &lastKept)
			_ = resp.Body.Close()
			if convErr != nil {
				return nil, 0, false, convErr
			}
			if counted != nil {
				rows = counted.rows()
			}
			return entries, rows, lastKept, nil
		}

		var fetchErr error
		if err != nil {
			fetchErr = err
		} else {
			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			fetchErr = p.redactedBackendStatusError("", resp.StatusCode, errBody)
		}
		lastFetchErr = fetchErr

		p.observeQueryRangeWindowFetch(fetchDuration, true)
		// A deadline or a failure the shared retry already repeated is
		// not read again (readRepeatable).
		if attempt >= queryRangeWindowFetchAttempts || !p.readRepeatable(fetchCtx, fetchErr, shouldRetryQueryRangeWindow) || !p.windowRetryAllowed() {
			break
		}

		p.metrics.RecordQueryRangeWindowRetry()
		p.observeInternalOperation(fetchCtx, backendRetryReasonOp, retryReasonOf(fetchErr), 0)
		backoff := queryRangeWindowRetryBackoff(attempt)
		p.log.Warn(
			"query_range window fetch retrying",
			"attempt", attempt+1,
			"max_attempts", queryRangeWindowFetchAttempts,
			"backoff", backoff.String(),
			"error", fetchErr,
		)
		select {
		case <-fetchCtx.Done():
			return nil, 0, false, fetchCtx.Err()
		case <-time.After(backoff):
		}
	}

	// Record exactly one circuit-breaker outcome for the entire window fetch attempt.
	// Transport failures (connection refused, EOF) count; HTTP errors do not, and
	// neither does a fetch aborted by its own context (a failing sibling window
	// cancels the batch errgroup, which must not count as N backend failures).
	if shouldRecordBreakerFailure(fetchCtx, lastFetchErr) {
		p.breaker.RecordFailure()
	}
	return nil, 0, false, lastFetchErr
}

// lineCountingReader counts the lines read through it: the rows of a
// VictoriaLogs JSON-lines answer (one row per line, no empty lines).
type lineCountingReader struct {
	r       io.Reader
	n       int
	pending bool // bytes read since the last newline
}

func (c *lineCountingReader) Read(b []byte) (int, error) {
	n, err := c.r.Read(b)
	if n > 0 {
		c.n += bytes.Count(b[:n], []byte{'\n'})
		c.pending = b[n-1] != '\n'
	}
	return n, err
}

func (c *lineCountingReader) rows() int {
	if c.pending {
		return c.n + 1
	}
	return c.n
}

func (p *Proxy) prefilterQueryRangeWindowsByHits(
	ctx context.Context,
	r *http.Request,
	logsqlQuery string,
	windows []queryRangeWindow,
	splitCount int, // the request's windows, the first one included: -query-range-prefilter-min-windows counts them
	shape logQueryShape,
) ([]queryRangeWindow, map[string]int64, error) {
	if !p.queryRangePrefilterIndexStats || splitCount < p.queryRangePrefilterMinWindows || len(windows) == 0 {
		return windows, nil, nil
	}
	p.metrics.RecordQueryRangeWindowPrefilterAttempt()
	start := time.Now()
	defer func() {
		p.metrics.RecordQueryRangeWindowPrefilterDuration(time.Since(start))
	}()

	prefilterQuery := queryRangePrefilterQuery(logsqlQuery)
	if prefilterQuery == "" {
		prefilterQuery = "*"
	}

	keep := make([]bool, len(windows))
	estimates := make([]int64, len(windows))
	maxParallel := min(4, max(1, p.queryRangeWindowParallelLimit()))
	maxParallel = min(maxParallel, len(windows))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(maxParallel)
	for i := range windows {
		i := i
		window := windows[i]
		if cell, ok := p.queryRangeHeadCell(window, shape); ok && r.FormValue("direction") != "forward" {
			// A head window read newest first is read as its split window
			// (readQueryRangeHeadWindow): the split window's estimate is kept
			// under a key a moved range asks for again.
			window = cell
		}
		g.Go(func() error {
			hitEstimate, err := p.queryRangeWindowHitEstimate(gctx, r, prefilterQuery, window)
			if err != nil {
				return err
			}
			estimates[i] = hitEstimate
			keep[i] = hitEstimate > 0
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		p.metrics.RecordQueryRangeWindowPrefilterError()
		return windows, nil, err
	}

	filtered := make([]queryRangeWindow, 0, len(windows))
	filteredEstimates := make(map[string]int64, len(windows))
	for i, hasHits := range keep {
		if hasHits {
			filtered = append(filtered, windows[i])
			filteredEstimates[queryRangeWindowKey(windows[i])] = estimates[i]
		}
	}
	p.metrics.RecordQueryRangeWindowPrefilterOutcome(len(filtered), len(windows)-len(filtered))
	return filtered, filteredEstimates, nil
}

func (p *Proxy) queryRangeWindowHitEstimate(
	ctx context.Context,
	r *http.Request,
	logsqlQuery string,
	window queryRangeWindow,
) (int64, error) {
	cacheKey := p.queryRangeWindowHasHitsCacheKey(r, logsqlQuery, window)
	if cached, ok := p.cacheGet(ctx, p.cache, cacheKey); ok && len(cached) > 0 {
		if est, err := strconv.ParseInt(strings.TrimSpace(string(cached)), 10, 64); err == nil && est >= 0 {
			return est, nil
		}
		if cached[0] == '1' {
			return 1, nil
		}
		return 0, nil
	}

	params := url.Values{}
	params.Set("query", logsqlQuery)
	params.Set("start", strconv.FormatInt(window.startNs, 10))
	params.Set("end", strconv.FormatInt(window.endNs, 10))
	windowSeconds := max(int64(1), (window.endNs-window.startNs)/int64(time.Second))
	params.Set("step", formatVLStep(strconv.FormatInt(windowSeconds, 10)))

	coalesceKey := "query_range_window_prefilter:" + cacheKey
	for attempt := 1; attempt <= queryRangePrefilterAttempts; attempt++ {
		status, body, err := p.vlGetCoalescedWithStatus(ctx, coalesceKey, "/select/logsql/hits", params)
		if err == nil && status < http.StatusBadRequest {
			hitEstimate := int64(sumHitsValues(body))
			if hitEstimate < 0 {
				hitEstimate = 0
			}
			if ttl := p.queryRangeWindowPrefilterTTL(window.endNs); ttl > 0 && p.queryRangeWindowKeepable(window) {
				// Prefilter hit estimates are window-scoped scratch state. They are
				// cheap to recompute and do not justify peer write-through churn.
				p.cache.SetLocalOnlyWithTTL(cacheKey, []byte(strconv.FormatInt(hitEstimate, 10)), ttl)
			}
			return hitEstimate, nil
		}
		if err == nil {
			err = p.redactedBackendStatusError("", status, body)
		}
		if attempt >= queryRangePrefilterAttempts || !p.readRepeatable(ctx, err, shouldRetryQueryRangeWindow) {
			return 0, err
		}
		p.metrics.RecordQueryRangeWindowRetry()
		p.observeInternalOperation(ctx, backendRetryReasonOp, retryReasonOf(err), 0)
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(queryRangeWindowRetryBackoff(attempt)):
		}
	}
	return 0, errors.New("query_range window prefilter failed")
}

func queryRangeWindowKey(window queryRangeWindow) string {
	return strconv.FormatInt(window.startNs, 10) + ":" + strconv.FormatInt(window.endNs, 10)
}

func (p *Proxy) queryRangeWindowBatchParallelLimit(window queryRangeWindow, estimates map[string]int64) int {
	parallel := p.queryRangeWindowParallelLimit()
	if !p.queryRangeStreamAwareBatching || parallel <= 1 {
		return parallel
	}
	threshold := p.queryRangeExpensiveWindowHitThreshold
	if threshold <= 0 {
		return parallel
	}
	if estimates == nil {
		return parallel
	}
	hitEstimate, ok := estimates[queryRangeWindowKey(window)]
	if !ok || hitEstimate < threshold {
		return parallel
	}
	capParallel := p.queryRangeExpensiveWindowMaxParallel
	if capParallel <= 0 {
		capParallel = 1
	}
	if capParallel < parallel {
		p.metrics.RecordQueryRangeWindowDegradedBatch()
		return capParallel
	}
	return parallel
}

func (p *Proxy) queryRangeWindowHasHitsCacheKey(
	r *http.Request,
	logsqlQuery string,
	window queryRangeWindow,
) string {
	parts := []string{
		"query_range_window_has_hits",
		r.Header.Get("X-Scope-OrgID"),
		logsqlQuery,
		strconv.FormatInt(window.startNs, 10),
		strconv.FormatInt(window.endNs, 10),
	}
	if fp := p.fingerprintFromCtx(r.Context(), r); fp != "" {
		parts = append(parts, "auth:"+fp)
	}
	return strings.Join(parts, ":")
}

func (p *Proxy) queryRangeWindowPrefilterTTL(windowEndNs int64) time.Duration {
	ttl := p.queryRangeWindowTTL(windowEndNs)
	if ttl <= 0 {
		return queryRangePrefilterFallbackTTL
	}
	return ttl
}

// queryRangePrefilterQuery is the LogsQL of a split read without its pipes: the stream
// selector and the line filters, which is what /select/logsql/hits accepts. The filter part
// ends at the first pipe outside a quoted token; a pipe inside a quoted phrase or regexp
// (`~"a|b"`, the translation of `|~ "a|b"`) is part of that token, not a pipe. Cutting at the
// first `|` byte sent VictoriaLogs an unterminated token (`~"a`), which it refused with
// "compound token cannot start with", and the prefilter fell back to reading every window.
func queryRangePrefilterQuery(logsqlQuery string) string {
	query := strings.TrimSpace(logsqlQuery)
	if query == "" {
		return ""
	}
	for i := 0; i < len(query); i++ {
		switch query[i] {
		case '"', '\'', '`':
			i = skipQuoted(query, i)
		case '|':
			if i > 0 {
				if selector := strings.TrimSpace(query[:i]); selector != "" {
					return selector
				}
			}
			return query
		}
	}
	return query
}

func shouldRetryQueryRangeWindow(err error) bool {
	if err == nil {
		return false
	}
	if isCanceledErr(err) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	var httpErr interface{ StatusCode() int }
	if errors.As(err, &httpErr) {
		code := httpErr.StatusCode()
		if code == http.StatusTooManyRequests || code == http.StatusInternalServerError || code == http.StatusBadGateway || code == http.StatusServiceUnavailable || code == http.StatusGatewayTimeout {
			return true
		}
	}
	lower := strings.ToLower(err.Error())
	// Circuit breaker is already open: retrying immediately burns the open
	// window and accumulates more RecordFailure calls. Return false so the
	// caller surfaces the 503 right away instead of spinning.
	if strings.Contains(lower, "circuit breaker") {
		return false
	}
	return strings.Contains(lower, "backend unavailable") ||
		strings.Contains(lower, "all the 1 backends") ||
		strings.Contains(lower, "connection refused") ||
		strings.Contains(lower, "connection reset") ||
		strings.Contains(lower, "timeout") ||
		strings.Contains(lower, "temporarily unavailable")
}

func queryRangeWindowRetryBackoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	backoff := queryRangeRetryMinBackoff << (attempt - 1)
	if backoff > queryRangeRetryMaxBackoff {
		return queryRangeRetryMaxBackoff
	}
	return backoff
}

func (p *Proxy) queryRangeWindowTTL(windowEndNs int64) time.Duration {
	cutoff := cache.Now().Add(-p.queryRangeFreshness).UnixNano()
	if windowEndNs <= cutoff {
		return p.queryRangeHistoryCacheTTL
	}
	return p.queryRangeRecentCacheTTL
}

func (p *Proxy) queryRangeWindowCacheKey(
	r *http.Request,
	logsqlQuery string,
	queryLimit string,
	windowLimit int,
	window queryRangeWindow,
	shape logQueryShape,
	categorizedLabels bool,
	emitStructuredMetadata bool,
) string {
	return p.newQueryRangeWindowKeyer(r, logsqlQuery, queryLimit, windowLimit, shape, categorizedLabels, emitStructuredMetadata).key(window)
}

// queryRangeWindowKeyer builds the window cache keys of one request and read
// limit: everything but the window's bounds is built once.
type queryRangeWindowKeyer struct{ head, tail string }

func (p *Proxy) newQueryRangeWindowKeyer(
	r *http.Request,
	logsqlQuery string,
	queryLimit string,
	windowLimit int,
	shape logQueryShape,
	categorizedLabels bool,
	emitStructuredMetadata bool,
) queryRangeWindowKeyer {
	head := strings.Join([]string{
		"query_range_window",
		"budget-v1",
		r.Header.Get("X-Scope-OrgID"),
		"routing=" + p.scopeFingerprint(r.Context(), r.Header.Get("X-Scope-OrgID")),
		logLineCacheKeyVersion,
		logsqlQuery,
		r.FormValue("direction"),
		queryLimit,
		strconv.Itoa(windowLimit),
	}, ":")
	tail := []string{
		strconv.FormatBool(categorizedLabels),
		strconv.FormatBool(emitStructuredMetadata),
		// Fragments store resolved stream labels, which depend on the whole
		// LogQL pipeline and not only on the translated LogsQL.
		"shape=" + shape.fingerprint,
		p.detectedLevelCacheKey(),
	}
	if fp := p.fingerprintFromCtx(r.Context(), r); fp != "" {
		tail = append(tail, "auth:"+fp)
	}
	return queryRangeWindowKeyer{head: head, tail: strings.Join(tail, ":")}
}

// key is the window cache key of window: the request's parts with the
// window's bounds between them.
func (k queryRangeWindowKeyer) key(window queryRangeWindow) string {
	b := make([]byte, 0, len(k.head)+len(k.tail)+44)
	b = append(b, k.head...)
	b = append(b, ':')
	b = strconv.AppendInt(b, window.startNs, 10)
	b = append(b, ':')
	b = strconv.AppendInt(b, window.endNs, 10)
	b = append(b, ':')
	b = append(b, k.tail...)
	return string(b)
}

// vlLogsToLokiWindowEntries converts a buffered VL NDJSON body to Loki window
// entries. Kept for callers that already hold a []byte (tests, cache replay).
// Hot-path callers should use vlLogsToLokiWindowEntriesStream to avoid the
// io.ReadAll allocation entirely.
func (p *Proxy) vlLogsToLokiWindowEntries(ctx context.Context, body []byte, originalQuery string, categorizedLabels bool, emitStructuredMetadata bool) []queryRangeWindowEntry {
	entries, _ := p.vlLogsToLokiWindowEntriesStream(ctx, bytes.NewReader(body), p.newLogQueryShape(originalQuery), categorizedLabels, emitStructuredMetadata)
	return entries
}

// vlLogsToLokiWindowEntriesStream streams a VL NDJSON response line-by-line,
// converting each entry to a Loki window entry without buffering the full body.
// Uses fastjson (no map[string]interface{} allocation per line) and the same
// stream descriptor cache as vlReaderToLokiStreams to amortize label parsing
// and translation across entries from the same stream.
func (p *Proxy) vlLogsToLokiWindowEntriesStream(ctx context.Context, r io.Reader, shape logQueryShape, categorizedLabels bool, emitStructuredMetadata bool) ([]queryRangeWindowEntry, error) {
	return p.vlLogsToLokiWindowEntriesStreamTail(ctx, r, shape, categorizedLabels, emitStructuredMetadata, nil)
}

// vlLogsToLokiWindowEntriesStreamTail is vlLogsToLokiWindowEntriesStream that
// also reports, through lastKept when it is not nil, whether the last row of
// the body became an entry (a row with no or an unreadable _time, or one the
// row filter drops, does not).
//
//nolint:gocyclo // line-by-line VL→Loki window entry conversion with categorized labels, structured metadata, the Loki-profile row filter and stream merging; branching is inherent to the conversion contract, as in vlReaderToLokiStreams.
func (p *Proxy) vlLogsToLokiWindowEntriesStreamTail(ctx context.Context, r io.Reader, shape logQueryShape, categorizedLabels bool, emitStructuredMetadata bool, lastKept *bool) ([]queryRangeWindowEntry, error) {
	entries := make([]queryRangeWindowEntry, 0, 64)
	exposureCache := make(map[string][]metadataFieldExposure, 16)
	streamDescriptorCache := make(map[string]cachedLogQueryStreamDescriptor, 16)
	rowLevels := p.newLogRowLevels()
	lt := p.labelsFor(ctx)
	smBuf := metadataMapPool.Get().(map[string]string)
	pfBuf := metadataMapPool.Get().(map[string]string)
	defer func() {
		for k := range smBuf {
			delete(smBuf, k)
		}
		for k := range pfBuf {
			delete(pfBuf, k)
		}
		metadataMapPool.Put(smBuf)
		metadataMapPool.Put(pfBuf)
	}()

	classifyAsParsed := shape.classifyAsParsed
	var exposure *lineFieldExposure
	if shape.parsed && p.lokiCompatibleProfile() {
		exposure = &shape.exposure
	}
	mergeParsed := mergesParsedStreamLabels(classifyAsParsed, categorizedLabels, emitStructuredMetadata)
	captureFields := shape.captureFields
	mergeParsed, captureFields, mergeMetadata := exposure.streamLabelMerge(mergeParsed, captureFields, categorizedLabels, emitStructuredMetadata)
	emitTupleMetadata := categorizedLabels && emitStructuredMetadata
	// Entries keep SM/Parsed only when the tuple metadata is emitted or regexp
	// captures need them; parser labels are otherwise folded into the stream.
	keepEntryMetadata := emitTupleMetadata || len(captureFields) > 0
	needsClassification := keepEntryMetadata || mergeParsed || exposure.filtersLineFields()
	dropConditions, bareDropFields, keeps := shape.dropConditions, shape.bareDropFields, shape.keeps
	levelStages := newLevelDropKeep(bareDropFields, keeps)

	scanBufPtr := scannerBufPool.Get().(*[]byte)
	scanner := bufio.NewScanner(r)
	scanner.Buffer((*scanBufPtr)[:0], windowEntryScannerLineBytes)
	defer func() {
		if cap(*scanBufPtr) <= 256*1024 {
			scannerBufPool.Put(scanBufPtr)
		}
	}()

	badRows := 0
	for scanner.Scan() {
		line := scanner.Bytes()
		for len(line) > 0 && (line[0] == ' ' || line[0] == '\t' || line[0] == '\r') {
			line = line[1:]
		}
		for len(line) > 0 && (line[len(line)-1] == ' ' || line[len(line)-1] == '\t' || line[len(line)-1] == '\r') {
			line = line[:len(line)-1]
		}
		if len(line) == 0 {
			continue
		}
		if lastKept != nil {
			*lastKept = false
		}

		fjParser := vlFJParserPool.Get()
		fjVal, err := fjParser.ParseBytes(line)
		if err != nil {
			vlFJParserPool.Put(fjParser)
			badRows++
			continue
		}

		timeBytes := fjVal.GetStringBytes("_time")
		if len(timeBytes) == 0 {
			if fjVal.Type() != fj.TypeObject {
				badRows++ // a JSON value that is not a row
			}
			vlFJParserPool.Put(fjParser)
			continue
		}
		tsNanos, ok := formatEntryTimestamp(string(timeBytes))
		if !ok {
			vlFJParserPool.Put(fjParser)
			continue
		}
		fjObj, fjErr := fjVal.Object()
		if fjErr != nil {
			vlFJParserPool.Put(fjParser)
			continue
		}
		rawStream := fjVal.GetStringBytes("_stream")
		rowStream := rowLevels.stream(rawStream)
		detected := rowLevels.fjRow(fjVal, fjObj, rowStream)
		lineFields := shape.lineFields
		if shape.rowLines.active {
			lineFields = forRowMsg(shape.rowLines, fjVal.GetStringBytes("_msg"))
		}
		msg := storedLogLineFromFJ(fjVal, rowStream.labels, lineFields, p.defaultMsgValue())
		levelBytes := visibleStoredLevelFJ(fjVal, rowStream.labels, exposure, keeps)
		desc := p.logRowStreamDescriptor(lt, rawStream, rowStream, levelBytes, detected, emitTupleMetadata, levelStages, streamDescriptorCache)

		var structuredMetadata, parsedFields map[string]string
		if needsClassification {
			var drop bool
			structuredMetadata, parsedFields, drop = p.classifyEntryMetadataFieldsFJ(fjObj, desc.rawLabels, desc.streamLabels, desc.finalLabels(), classifyAsParsed, exposure, exposureCache, smBuf, pfBuf)
			if drop {
				vlFJParserPool.Put(fjParser)
				continue
			}
			if emitTupleMetadata {
				structuredMetadata = setDetectedLevelMetadata(structuredMetadata, smBuf, rowStream.labels, detected, levelStages)
			}
			parsedFields = promoteRegexpCaptureFields(captureFields, structuredMetadata, parsedFields)
			if len(shape.captureSets) > 0 {
				parsedFields = setEmptyCaptures(shape.captureSets, func(field string) string { return string(fjVal.GetStringBytes(field)) }, nil, structuredMetadata, parsedFields, desc.rawLabels, pfBuf)
			}
			if line, ok := p.jsonParserLine(fjVal, msg); ok {
				parsedFields = setJSONLineErrorLabels(shape.jsonLineErrors, line, parsedFields, pfBuf)
			}
			if len(dropConditions) > 0 {
				applyDropConditions(dropConditions, structuredMetadata, parsedFields)
			}
			dropEntryFields(bareDropFields, structuredMetadata, parsedFields)
			keeps.entry(structuredMetadata, parsedFields, lt)
			if mergeMetadata {
				parsedFields = mergeMetadataIntoParsed(structuredMetadata, parsedFields, pfBuf)
			}
		}

		streamKey, streamLabels := resolveLogQueryStream(
			desc, dropConditions, bareDropFields, keeps,
			parsedFields, mergeParsed, captureFields, lt,
		)

		entry := queryRangeWindowEntry{
			Stream: streamLabels,
			Key:    streamKey,
			Ts:     tsNanos,
			Msg:    msg,
		}
		if keepEntryMetadata {
			// smBuf/pfBuf are reused per line: copy before the next classify call.
			entry.SM = metadataFieldMap(structuredMetadata)
			entry.Parsed = metadataFieldMap(parsedFields)
		}
		entries = append(entries, entry)
		if lastKept != nil {
			*lastKept = true
		}
		vlFJParserPool.Put(fjParser)
	}
	// A body that broke off or holds a row that is not JSON is a failed window, not a short one.
	// A row above windowEntryScannerLineBytes is a limit of this scan and ends the window as before.
	if err := scanner.Err(); err != nil && !errors.Is(err, bufio.ErrTooLong) {
		return nil, err
	}
	if badRows > 0 {
		return nil, errVLBodyNotJSON
	}
	return entries, nil
}

// windowEntryDetectedLevel returns an entry's derived detected_level, carried
// in the stream labels or, for categorize-labels metadata, in structured
// metadata; under detected_level_extracted when the stream has a
// detected_level label.
func windowEntryDetectedLevel(e queryRangeWindowEntry) string {
	for _, source := range [...]map[string]string{e.SM, e.Stream} {
		if v := source[detectedLevelExtractedLabel]; v != "" {
			return v
		}
	}
	if v := e.SM[detectedLevelLabel]; v != "" {
		return v
	}
	return e.Stream[detectedLevelLabel]
}

func groupQueryRangeWindowEntries(entries []queryRangeWindowEntry, direction string, emitSM, categorizedLabels bool) []map[string]interface{} {
	type streamEntry struct {
		labels  map[string]string
		entries []queryRangeWindowEntry
	}
	streams := make(map[string]*streamEntry, len(entries)/2+1)
	for _, entry := range entries {
		key := entry.Key
		if key == "" {
			key = canonicalLabelsKey(entry.Stream) // fallback for cache-loaded entries
		}
		stream, ok := streams[key]
		if !ok {
			stream = &streamEntry{
				labels:  entry.Stream,
				entries: make([]queryRangeWindowEntry, 0, 8),
			}
			streams[key] = stream
		}
		stream.entries = append(stream.entries, entry)
	}
	// Sort stream keys for deterministic output order. Go map iteration is
	// non-deterministic; without this, stream order fluctuates across requests
	// whenever the same query spans multiple windows.
	keys := make([]string, 0, len(streams))
	for k := range streams {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	out := make([]map[string]interface{}, 0, len(streams))
	for _, k := range keys {
		stream := streams[k]
		// Sort entries within each stream by timestamp to stabilise window
		// boundaries from parallel fetches. Forward = ascending; backward
		// (default) = descending to match Loki's newest-first contract.
		forward := direction == "forward"
		sort.SliceStable(stream.entries, func(i, j int) bool {
			ti := stream.entries[i].Ts
			tj := stream.entries[j].Ts
			if ti == tj {
				// Same tie-break as vlReaderToLokiStreams for identical timestamps.
				return stream.entries[i].Msg < stream.entries[j].Msg
			}
			if forward {
				return ti < tj
			}
			return ti > tj
		})
		values := make([]interface{}, 0, len(stream.entries))
		for _, e := range stream.entries {
			values = append(values, buildStreamValue(e.Ts, e.Msg, e.SM, e.Parsed, emitSM, categorizedLabels))
		}
		out = append(out, map[string]interface{}{
			"stream": stream.labels,
			"values": values,
		})
	}
	return out
}

func withQueryDirectionSort(logsqlQuery, direction string) string {
	if direction == "forward" {
		return logsqlQuery + " " + logsql.PipeSort{By: []logsql.SortField{{Field: "_time"}}}.String()
	}
	return logsqlQuery + " " + logsql.PipeSort{By: []logsql.SortField{{Field: "_time", Desc: true}}}.String()
}

// halfOpenQueryRangeWindows turns the windows splitQueryRangeWindowsWithOptions
// cut from [startNs, endNs] into the ranges VictoriaLogs reads, from a start up
// to an end left out (as Loki reads a request's range): each window but the
// one ending at endNs (the request's end, left out like Loki leaves it out) now
// ends where the next window starts. Without it a window's VictoriaLogs read
// sent end = its last nanosecond, and a row at that nanosecond (hh:59:59.999999999
// with hourly windows) was read by no window, while Loki answers it.
func halfOpenQueryRangeWindows(windows []queryRangeWindow, endNs int64) []queryRangeWindow {
	for i := range windows {
		if windows[i].endNs < endNs {
			windows[i].endNs++
		}
	}
	return windows
}

func splitQueryRangeWindows(startNs, endNs int64, interval time.Duration, direction string) []queryRangeWindow {
	return splitQueryRangeWindowsWithOptions(startNs, endNs, interval, direction, false)
}

func splitQueryRangeWindowsWithOptions(startNs, endNs int64, interval time.Duration, direction string, align bool) []queryRangeWindow {
	if interval <= 0 || endNs < startNs {
		return nil
	}
	step := interval.Nanoseconds()
	if step <= 0 {
		return nil
	}
	windows := make([]queryRangeWindow, 0, min(int((endNs-startNs)/step)+1, maxQueryRangeWindows))
	cursor := startNs
	if align {
		if rem := cursor % step; rem != 0 {
			if rem < 0 {
				rem += step
			}
			firstEnd := cursor + (step - rem) - 1
			if firstEnd >= cursor {
				if firstEnd > endNs {
					firstEnd = endNs
				}
				windows = append(windows, queryRangeWindow{startNs: cursor, endNs: firstEnd})
				if firstEnd == endNs || len(windows) >= maxQueryRangeWindows {
					if direction != "forward" {
						for i, j := 0, len(windows)-1; i < j; i, j = i+1, j-1 {
							windows[i], windows[j] = windows[j], windows[i]
						}
					}
					return windows
				}
				cursor = firstEnd + 1
			}
		}
	}
	for cursor <= endNs && len(windows) < maxQueryRangeWindows {
		if cursor == endNs && len(windows) > 0 {
			// Extend the last window by 1 ns rather than emitting a [endNs,endNs]
			// tail window.  This happens when the query duration is an exact
			// multiple of the split interval (e.g. 1 h query with 1 h split).
			windows[len(windows)-1].endNs = endNs
			break
		}
		windowEnd := cursor + step - 1
		if windowEnd < cursor || windowEnd > endNs {
			windowEnd = endNs
		}
		windows = append(windows, queryRangeWindow{startNs: cursor, endNs: windowEnd})
		if windowEnd == math.MaxInt64 {
			break
		}
		cursor = windowEnd + 1
	}
	if direction != "forward" {
		for i, j := 0, len(windows)-1; i < j; i, j = i+1, j-1 {
			windows[i], windows[j] = windows[j], windows[i]
		}
	}
	return windows
}

func parseLokiTimeRangeToUnixNano(startRaw, endRaw string) (int64, int64, bool) {
	startNs, ok := parseLokiTimeToUnixNano(startRaw)
	if !ok {
		return 0, 0, false
	}
	endNs, ok := parseLokiTimeToUnixNano(endRaw)
	if !ok || endNs < startNs {
		return 0, 0, false
	}
	return startNs, endNs, true
}

func parseLokiTimeToUnixNano(raw string) (int64, bool) {
	// Digits only, up to the 19 of a nanosecond epoch: the parse below reads such a string as an integer, so
	// reading it here in one pass answers the same.
	if len(raw) <= 19 {
		if n, ok := parseDigitsInt64(raw); ok {
			return integerNanosIfHeld(n)
		}
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	// Grafana sends integer nanoseconds: read them before trying the time
	// layouts, whose failed parses allocate their errors. An integer is never
	// an RFC 3339 time, so the order does not change any answer.
	if isDecimalInteger(raw) {
		if nInt, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return integerNanosIfHeld(nInt)
		}
	}
	if parsed, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return unixNanoIfHeld(parsed)
	}
	if parsed, err := time.Parse(time.RFC3339, raw); err == nil {
		return unixNanoIfHeld(parsed)
	}
	if raw == "now" {
		return time.Now().UnixNano(), true
	}
	if strings.HasPrefix(raw, "now-") || strings.HasPrefix(raw, "now+") {
		sign := raw[3:4]
		d, err := time.ParseDuration(raw[4:])
		if err == nil {
			if sign == "-" {
				return unixNanoIfHeld(time.Now().Add(-d))
			}
			return unixNanoIfHeld(time.Now().Add(d))
		}
	}
	if nInt, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return integerNanosIfHeld(nInt)
	}
	n, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, false
	}
	return floatNanosIfHeld(n)
}

// parseDigitsInt64 reads s when it is 1 to 19 ASCII digits and cannot overflow int64 (a 19-digit string starts with
// 0 to 8), eight digits at a time. Every other string, a sign, a space, a letter, a 20-digit or 9-led 19-digit
// number, is left to the general parse.
func parseDigitsInt64(s string) (int64, bool) {
	n := len(s)
	if n == 0 || n > 19 || (n == 19 && s[0] > '8') {
		return 0, false
	}
	var v uint64
	i := 0
	for ; n-i >= 8; i += 8 {
		w, ok := eightDigits(s[i : i+8])
		if !ok {
			return 0, false
		}
		v = v*1e8 + w
	}
	for ; i < n; i++ {
		d := s[i] - '0'
		if d > 9 {
			return 0, false
		}
		v = v*10 + uint64(d)
	}
	return int64(v), true
}

// eightDigits is the value of eight ASCII digits, or false when one is not a digit (SWAR: all eight bytes are
// checked and converted with three multiplies).
func eightDigits(s string) (uint64, bool) {
	_ = s[7]
	w := uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24 |
		uint64(s[4])<<32 | uint64(s[5])<<40 | uint64(s[6])<<48 | uint64(s[7])<<56
	if (w&0xF0F0F0F0F0F0F0F0)|(((w+0x0606060606060606)&0xF0F0F0F0F0F0F0F0)>>4) != 0x3333333333333333 {
		return 0, false
	}
	w = (w & 0x0F0F0F0F0F0F0F0F) * 2561 >> 8
	w = (w & 0x00FF00FF00FF00FF) * 6553601 >> 16
	w = (w & 0x0000FFFF0000FFFF) * 42949672960001 >> 32
	return w, true
}

// unixNanoIfHeld is t as Unix nanoseconds, or false for a time before 1677-09-21
// or after 2262-04-11, which int64 nanoseconds cannot hold (UnixNano is
// undefined there and wraps to the other end of the range).
func unixNanoIfHeld(t time.Time) (int64, bool) {
	if t.Before(time.Unix(0, math.MinInt64)) || t.After(time.Unix(0, math.MaxInt64)) {
		return 0, false
	}
	return t.UnixNano(), true
}

// isDecimalInteger reports whether s is an optional sign and ASCII digits.
func isDecimalInteger(s string) bool {
	if s != "" && (s[0] == '-' || s[0] == '+') {
		s = s[1:]
	}
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func normalizeLokiIntTimeToUnixNano(v int64) int64 {
	abs := v
	if abs < 0 {
		abs = -abs
	}
	switch {
	case abs < 1e11:
		return v * int64(time.Second)
	case abs < 1e14:
		return v * int64(time.Millisecond)
	case abs < 1e17:
		return v * int64(time.Microsecond)
	default:
		return v
	}
}

func normalizeLokiNumericTimeToUnixNano(v float64) int64 {
	abs := math.Abs(v)
	switch {
	case abs < 1e11:
		return lokiFloatSecondsToNanos(v)
	case abs < 1e14:
		return int64(v * float64(time.Millisecond))
	case abs < 1e17:
		return int64(v * float64(time.Microsecond))
	default:
		return int64(v)
	}
}

func (p *Proxy) queryRangeWindowParallelLimit() int {
	if !p.queryRangeAdaptiveParallel {
		if p.queryRangeMaxParallel <= 0 {
			return 1
		}
		return p.queryRangeMaxParallel
	}
	p.queryRangeAdaptiveMu.Lock()
	defer p.queryRangeAdaptiveMu.Unlock()
	if p.queryRangeParallelCurrent < p.queryRangeParallelMin || p.queryRangeParallelCurrent > p.queryRangeParallelMax {
		p.queryRangeParallelCurrent = p.queryRangeParallelMin
	}
	if p.queryRangeParallelCurrent <= 0 {
		p.queryRangeParallelCurrent = 1
	}
	return p.queryRangeParallelCurrent
}

func (p *Proxy) observeQueryRangeWindowFetch(latency time.Duration, failed bool) {
	if !p.queryRangeAdaptiveParallel {
		return
	}

	p.queryRangeAdaptiveMu.Lock()
	defer p.queryRangeAdaptiveMu.Unlock()

	if latency < 0 {
		latency = 0
	}
	const alpha = 0.2
	if p.queryRangeLatencyEWMA <= 0 {
		p.queryRangeLatencyEWMA = latency
	} else {
		p.queryRangeLatencyEWMA = time.Duration((1-alpha)*float64(p.queryRangeLatencyEWMA) + alpha*float64(latency))
	}
	errSample := 0.0
	if failed {
		errSample = 1.0
	}
	p.queryRangeErrorEWMA = (1-alpha)*p.queryRangeErrorEWMA + alpha*errSample

	now := time.Now()
	if !p.queryRangeAdaptiveLastAdjust.IsZero() && now.Sub(p.queryRangeAdaptiveLastAdjust) < p.queryRangeAdaptiveCooldown {
		p.metrics.RecordQueryRangeAdaptiveState(p.queryRangeParallelCurrent, p.queryRangeLatencyEWMA, p.queryRangeErrorEWMA)
		return
	}

	oldCurrent := p.queryRangeParallelCurrent
	shouldBackoff := p.queryRangeErrorEWMA >= p.queryRangeErrorBackoffThreshold ||
		(p.queryRangeLatencyEWMA > 0 && p.queryRangeLatencyEWMA >= p.queryRangeLatencyBackoff)
	shouldIncrease := p.queryRangeErrorEWMA <= p.queryRangeErrorBackoffThreshold/2 &&
		p.queryRangeLatencyEWMA > 0 &&
		p.queryRangeLatencyEWMA <= p.queryRangeLatencyTarget

	if shouldBackoff && p.queryRangeParallelCurrent > p.queryRangeParallelMin {
		p.queryRangeParallelCurrent = max(p.queryRangeParallelMin, p.queryRangeParallelCurrent/2)
	} else if shouldIncrease && p.queryRangeParallelCurrent < p.queryRangeParallelMax {
		p.queryRangeParallelCurrent++
	}

	if p.queryRangeParallelCurrent != oldCurrent {
		p.queryRangeAdaptiveLastAdjust = now
	}
	p.metrics.RecordQueryRangeAdaptiveState(p.queryRangeParallelCurrent, p.queryRangeLatencyEWMA, p.queryRangeErrorEWMA)
}

func (p *Proxy) forceQueryRangeParallelBackoff() {
	if !p.queryRangeAdaptiveParallel {
		return
	}

	p.queryRangeAdaptiveMu.Lock()
	defer p.queryRangeAdaptiveMu.Unlock()

	if p.queryRangeParallelCurrent <= p.queryRangeParallelMin {
		return
	}
	p.queryRangeParallelCurrent = max(p.queryRangeParallelMin, p.queryRangeParallelCurrent/2)
	p.queryRangeAdaptiveLastAdjust = time.Now()
	p.metrics.RecordQueryRangeAdaptiveState(p.queryRangeParallelCurrent, p.queryRangeLatencyEWMA, p.queryRangeErrorEWMA)
}

// DownstreamConnectionPressure reports whether this proxy instance is currently
// experiencing enough query_range backpressure to justify nudging sticky
// downstream HTTP/1.x clients to reconnect elsewhere.
func (p *Proxy) DownstreamConnectionPressure() bool {
	if !p.queryRangeAdaptiveParallel {
		return false
	}

	p.queryRangeAdaptiveMu.Lock()
	defer p.queryRangeAdaptiveMu.Unlock()

	if p.queryRangeErrorEWMA > 0 && p.queryRangeErrorEWMA >= p.queryRangeErrorBackoffThreshold {
		return true
	}
	if p.queryRangeLatencyEWMA > 0 && p.queryRangeLatencyEWMA >= p.queryRangeLatencyBackoff {
		return true
	}
	return p.queryRangeParallelCurrent <= p.queryRangeParallelMin &&
		p.queryRangeLatencyEWMA > 0 &&
		p.queryRangeLatencyEWMA >= p.queryRangeLatencyTarget
}

// marshalWindowedStreamsResult serialises a Loki query_range streams response
// directly to []byte without reflection, using the pre-known structure produced
// by groupQueryRangeWindowEntries.
//
// For the common non-categorized case each value is []interface{}{"ts","msg"}.
// Categorized values have a third map element; those fall through to json.Marshal.
func marshalWindowedStreamsResult(streams []map[string]interface{}, categorizedLabels bool) []byte {
	buf := jsonBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer releaseJSONBuffer(buf)
	buf.Grow(256 + len(streams)*256)

	// encodingFlags must appear BEFORE result so streaming parsers that read the
	// JSON object key-by-key (e.g. Grafana's Loki datasource) know to decode
	// values as triplets before they encounter the result array.
	if categorizedLabels {
		buf.WriteString(`{"status":"success","data":{"resultType":"streams","encodingFlags":["categorize-labels"],"result":`)
	} else {
		buf.WriteString(`{"status":"success","data":{"resultType":"streams","result":`)
	}
	buf.WriteByte('[')
	for i, stream := range streams {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteString(`{"stream":`)
		if labels, ok := stream["stream"].(map[string]string); ok {
			marshalStringMapJSONTo(buf, labels)
		} else {
			buf.WriteString(`{}`)
		}
		buf.WriteString(`,"values":`)
		if vals, ok := stream["values"].([]interface{}); ok {
			marshalWindowedValues(buf, vals)
		} else {
			buf.WriteString(`[]`)
		}
		buf.WriteByte('}')
	}
	buf.WriteByte(']')
	buf.WriteString(`,"stats":{}}}`)

	out := make([]byte, buf.Len())
	copy(out, buf.Bytes())
	return out
}

// marshalWindowedValues writes a JSON array of stream values.
// Each value is either []interface{}{"ts","msg"} or []interface{}{"ts","msg",metadata}.
// Falls back to json.Marshal only when element types don't match the simple pair form.
func marshalWindowedValues(buf *bytes.Buffer, vals []interface{}) {
	buf.WriteByte('[')
	for i, v := range vals {
		if i > 0 {
			buf.WriteByte(',')
		}
		pair, ok := v.([]interface{})
		if !ok || len(pair) < 2 {
			// Unexpected shape — use reflection fallback for this element.
			b, _ := json.Marshal(v)
			buf.Write(b)
			continue
		}
		ts, tsOK := pair[0].(string)
		msg, msgOK := pair[1].(string)
		if !tsOK || !msgOK {
			b, _ := json.Marshal(v)
			buf.Write(b)
			continue
		}
		if len(pair) == 2 {
			// Common case: ["ts","msg"] — write directly without allocation.
			buf.WriteByte('[')
			appendJSONStringToBuffer(buf, ts)
			buf.WriteByte(',')
			appendJSONStringToBuffer(buf, msg)
			buf.WriteByte(']')
		} else {
			// Categorized: ["ts","msg",{metadata}] — marshal with reflection
			b, _ := json.Marshal(v)
			buf.Write(b)
		}
	}
	buf.WriteByte(']')
}

// marshalStringMapJSONTo writes m as a JSON object directly to buf,
// avoiding the per-call []byte allocation of marshalStringMapJSON.
func marshalStringMapJSONTo(buf *bytes.Buffer, m map[string]string) {
	if len(m) == 0 {
		buf.WriteString(`{}`)
		return
	}
	buf.WriteByte('{')
	first := true
	for k, v := range m {
		if !first {
			buf.WriteByte(',')
		}
		first = false
		appendJSONStringToBuffer(buf, k)
		buf.WriteByte(':')
		appendJSONStringToBuffer(buf, v)
	}
	buf.WriteByte('}')
}

// windowRetryAllowed reports whether a window fetch may be tried again under
// the backend retry bounds every other read follows: no retry while the circuit
// breaker is not closed, and each retry spends from the shared retry budget,
// so a backend outage cannot multiply the calls of every request.
func (p *Proxy) windowRetryAllowed() bool {
	if p.breaker != nil && p.breaker.State() != "closed" {
		return false
	}
	return p.backendRetry == nil || p.backendRetry.budget.spend()
}
