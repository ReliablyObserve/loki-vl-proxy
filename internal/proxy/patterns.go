package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"gopkg.in/yaml.v3"
)

type patternFetchDiagnostics struct {
	sourceLinesRequested int
	sourceLinesScanned   int
	sourceLinesObserved  int
	windowAttempts       int
	windowAccepted       int
	windowCapped         int
	secondPassWindows    int
	minedPreMerge        int
	minedPostMerge       int
	lowCoverage          bool
	// reduced is set when VictoriaLogs answered a read with fewer rows than it asked for (readPatternRows): the
	// answer is complete for the client but not kept for a repeat.
	reduced bool
	// badRequest holds the backend's rejection of the pattern source query.
	badRequest error
	// failure holds the backend call that failed (a transport error, an error status, a body that broke off or
	// was not VictoriaLogs JSON), so an answer with no patterns that came from it is the error Loki answers and
	// not an empty result. The whole-range read that follows the windows clears it when it succeeds.
	failure error
}

// fail records err as the failed backend call unless one is recorded already.
func (d *patternFetchDiagnostics) fail(err error) {
	if d.failure == nil {
		d.failure = err
	}
}

// errPatternsBodyNotJSON marks a VictoriaLogs 200 body with a row that is not JSON: the body is broken.
var errPatternsBodyNotJSON = errors.New("patterns source body is not VictoriaLogs JSON")

// patternWindowCacheValue is a Loki-layer mining result, not a raw VL response.
// Keep the extraction stats so a cached capped sample still takes its normal
// second pass and contributes to the same quality diagnostics.
type patternWindowCacheValue struct {
	Entries       []patternResultEntry `json:"entries"`
	ScannedLines  int                  `json:"scanned_lines"`
	ObservedLines int                  `json:"observed_lines"`
	PatternCount  int                  `json:"pattern_count"`
}

func (v patternWindowCacheValue) stats() patternExtractionStats {
	return patternExtractionStats{scannedLines: v.ScannedLines, observedLines: v.ObservedLines, patternCount: v.PatternCount}
}

func (p *Proxy) patternWindowCacheKey(r *http.Request, query, step string, patternLimit, limit int, startNs, endNs int64) string {
	scope := p.scopeFingerprint(r.Context(), r.Header.Get("X-Scope-OrgID"))
	fp := p.fingerprintFromCtx(r.Context(), r)
	identity, _ := json.Marshal([]any{
		scope,
		fp,
		p.backendInKeys(), query, normalizePatternCacheStep(step), patternLimit, limit, startNs, endNs,
		p.detectedLevelCacheKey(), p.defaultMsgValue(), p.patternGateKey(),
	})
	digest := sha256.Sum256(identity)
	return fmt.Sprintf("patterns_window:%s:v4:%x", scope, digest) + credentialScopeMark(fp)
}

func (d *patternFetchDiagnostics) recordExtraction(limit int, stats patternExtractionStats, windowed bool) {
	if limit > 0 {
		d.sourceLinesRequested += limit
	}
	d.sourceLinesScanned += stats.scannedLines
	d.sourceLinesObserved += stats.observedLines
	d.minedPreMerge += stats.patternCount
	if windowed && stats.hitLimit(limit) {
		d.windowCapped++
	}
}

func (d *patternFetchDiagnostics) recordWindowExtraction(limit int, stats patternExtractionStats, reused bool) {
	if !reused {
		d.recordExtraction(limit, stats, true)
		return
	}
	// A reused result still participates in mining and capped-window decisions,
	// but it did not request or scan source lines in this request.
	d.minedPreMerge += stats.patternCount
	if stats.hitLimit(limit) {
		d.windowCapped++
	}
}

func (d *patternFetchDiagnostics) markLowCoverage() {
	d.lowCoverage = true
}

func (d patternFetchDiagnostics) likelyLowCoverage() bool {
	if d.lowCoverage {
		return true
	}
	if d.windowAttempts > 0 {
		if d.windowAccepted == 0 {
			return true
		}
		if d.windowAccepted*2 < d.windowAttempts {
			return true
		}
		if d.windowCapped > 0 && d.minedPostMerge <= max(1, d.windowAccepted/2) {
			return true
		}
	}
	return false
}

func patternSecondPassLimit(baseLimit, sourceLimit, maxRows int) int {
	if baseLimit <= 0 {
		return 0
	}
	boosted := max(baseLimit*4, baseLimit+500)
	if sourceLimit > 0 && sourceLimit > baseLimit && boosted > sourceLimit {
		boosted = sourceLimit
	}
	if boosted > maxRows {
		boosted = maxRows
	}
	if boosted <= baseLimit {
		return 0
	}
	return boosted
}

func (p *Proxy) recordPatternFetchDiagnostics(diag patternFetchDiagnostics) {
	if p == nil || p.metrics == nil {
		return
	}
	p.metrics.RecordPatternsQuality(
		diag.sourceLinesRequested,
		diag.sourceLinesScanned,
		diag.sourceLinesObserved,
		diag.windowAttempts,
		diag.windowAccepted,
		diag.windowCapped,
		diag.secondPassWindows,
		diag.minedPreMerge,
		diag.minedPostMerge,
		diag.likelyLowCoverage(),
	)
}

// writePatternSuccess keeps Loki's media type on both mined and cached answers.
func writePatternSuccess(w http.ResponseWriter, body []byte) {
	w.Header().Set("Content-Type", lokiJSONUTF8)
	if body == nil {
		_ = json.NewEncoder(w).Encode(emptyMultiTenantResponse("patterns"))
		return
	}
	_, _ = w.Write(body)
}

// handlePatterns returns log patterns for Grafana Logs Drilldown.
//
//nolint:gocyclo // handler dispatches across enable flag, multi-tenant fanout, windowing, mining, and response shaping for the patterns endpoint; complexity is inherent.
func (p *Proxy) handlePatterns(w http.ResponseWriter, r *http.Request) {
	// Loki answers this route without its delete requests (delete_tombstones.go).
	r = r.WithContext(withDeleteUnfilteredRoute(r.Context()))
	start := time.Now()
	if !p.patternsEnabled {
		writePatternSuccess(w, nil)
		p.metrics.RecordRequest("patterns", http.StatusOK, time.Since(start))
		return
	}
	if p.handleMultiTenantFanout(w, r, "patterns") {
		return
	}
	r = p.withRequestScope(r)
	r, cancelForward := p.withPatternsForwardDeadline(r)
	if p.patternsForwardedToUs(r) {
		w.Header().Set(patternsVersionHeader, p.patternsKeyPrefix())
	}
	defer cancelForward()
	orgID := r.Header.Get("X-Scope-OrgID")
	query := patternScopeQuery(r.FormValue("query"))
	startParam := strings.TrimSpace(firstNonEmpty(r.FormValue("start"), r.FormValue("from")))
	endParam := strings.TrimSpace(firstNonEmpty(r.FormValue("end"), r.FormValue("to")))
	requestStepParam := strings.TrimSpace(r.FormValue("step"))
	stepParam := requestStepParam
	if stepParam == "" {
		stepParam = derivePatternStep(startParam, endParam)
	}
	stepParam = patternSampleStep(stepParam)
	patternLimit := parsePatternLimit(r.FormValue("limit"))
	sourceLimit := parsePatternSourceLineLimit(r.FormValue("line_limit"), startParam, endParam, stepParam)
	authFP := p.fingerprintFromCtx(r.Context(), r)
	cacheLookupKeys := []string{p.patternsAutodetectCacheKey(orgID, authFP, query, startParam, endParam, requestStepParam)}
	if requestStepParam == "" {
		if derived := p.patternsAutodetectCacheKey(orgID, authFP, query, startParam, endParam, stepParam); derived != "" {
			cacheLookupKeys = append(cacheLookupKeys, derived)
		}
	}

	cacheWriteKey := cacheLookupKeys[0]
	if cacheWriteKey == "" {
		// The level of a pattern is derived, so the key carries the
		// derivation's version and setting: cached patterns outlive a
		// deployment by design (patternsCacheRetention).
		cacheWriteKey = p.patternsKeyPrefix() + orgID + ":" + r.URL.Query().Encode() + ":" + p.detectedLevelCacheKey() + ":" + p.patternAnswerGateKey()
		if authFP != "" {
			cacheWriteKey += ":auth:" + authFP
		}
	}

	for _, key := range cacheLookupKeys {
		if key == "" {
			continue
		}
		if cached, ok := p.cacheGet(r.Context(), p.cache, key); ok {
			body := p.applyCustomPatternsToPayload(cached, startParam, endParam, stepParam, patternLimit)
			recordPatternResponseMetrics(p.metrics, body)
			writePatternSuccess(w, body)
			p.metrics.RecordRequest("patterns", http.StatusOK, time.Since(start))
			p.metrics.RecordCacheHit()
			return
		}
	}

	if fallbackCached, ok := p.cacheGet(r.Context(), p.cache, cacheWriteKey); ok {
		body := p.applyCustomPatternsToPayload(fallbackCached, startParam, endParam, stepParam, patternLimit)
		recordPatternResponseMetrics(p.metrics, body)
		writePatternSuccess(w, body)
		p.metrics.RecordRequest("patterns", http.StatusOK, time.Since(start))
		p.metrics.RecordCacheHit()
		return
	}
	p.metrics.RecordCacheMiss()
	if requestStepParam == "" {
		// When request step is omitted, keep cache compatibility with warm payloads
		// generated by query/query_range autodetect path (empty step key).
		cacheWriteKey = p.patternsAutodetectCacheKey(orgID, authFP, query, startParam, endParam, "")
		if cacheWriteKey == "" {
			cacheWriteKey = p.patternsKeyPrefix() + orgID + ":" + r.URL.Query().Encode() + ":" + p.detectedLevelCacheKey() + ":" + p.patternAnswerGateKey()
			if authFP != "" {
				cacheWriteKey += ":auth:" + authFP
			}
		}
	}
	derivedStepCacheKey := ""
	if requestStepParam == "" && stepParam != "" {
		derivedStepCacheKey = p.patternsAutodetectCacheKey(orgID, authFP, query, startParam, endParam, stepParam)
	}

	logsqlQuery, err := p.translatePatternQuery(r.Context(), query)
	var parseErr *translate.ParseError
	if errors.As(err, &parseErr) {
		status := p.fail(w, r, queryRefusal(err))
		p.metrics.RecordRequest("patterns", status, time.Since(start))
		return
	}
	if isPlanTimeError(err) {
		// The planning budget refused the request: answered as such, never as an empty success.
		status := p.fail(w, r, err)
		p.metrics.RecordRequest("patterns", status, time.Since(start))
		return
	}
	if err != nil {
		writePatternSuccess(w, nil)
		p.metrics.RecordRequest("patterns", http.StatusOK, time.Since(start))
		return
	}

	params := url.Values{}
	readQuery := p.patternRowsQuery(p.labelsFor(r.Context()), query, logsqlQuery)
	params.Set("query", readQuery)
	if s := startParam; s != "" {
		params.Set("start", formatVLTimestamp(s))
	}
	if e := endParam; e != "" {
		params.Set("end", formatVLTimestamp(e))
	}
	params.Set("limit", strconv.Itoa(sourceLimit))
	diag := patternFetchDiagnostics{}
	// perStreamFilled is set when the entries' samples were counted as Loki counts them: in 10 s samples inside the
	// range, into steps, and zero-filled per cluster before equal patterns were summed (exact tier, one sampled
	// read). They are not filtered or filled again across the range.
	perStreamFilled := false
	// The counts tier filters complete samples before grouping them into
	// steps. Their first step can start before the requested range.
	countsAnswered := false
	// exactAnswered is set when the exact tier answered, which is final even if empty; exactRead when it read
	// lines to do so (a range without lines is no answer to keep).
	exactAnswered, exactRead := false, false
	// ownerNoState is set on the state's owner when a peer forwarded the request and the state cannot answer it.
	var ownerNoState patternsNoState
	rangeStartNs, rangeEndNs, _ := parseLokiTimeRangeToUnixNano(startParam, endParam)

	fetchPatterns := func(endpoint string) ([]patternResultEntry, bool) {
		fetchFromParams := func(queryParams url.Values) ([]patternResultEntry, bool) {
			askedLimit, _ := strconv.Atoi(strings.TrimSpace(queryParams.Get("limit")))
			resp, requestedLimit, err := p.readPatternRows(r.Context(), endpoint, queryParams)
			if err == nil && requestedLimit < askedLimit {
				diag.reduced = true
			}
			if err != nil {
				if isUpstreamQueryRejected(err) {
					diag.badRequest = err
				}
				diag.fail(err)
				return nil, false
			}
			defer resp.Body.Close()
			// Stream the VL NDJSON response directly without io.ReadAll buffering.
			extracted, stats, readErr := extractLogPatternsStreamFilled(resp.Body, stepParam, patternLimit, p.newLogRowLevels(), true, rangeStartNs, rangeEndNs)
			diag.recordExtraction(requestedLimit, stats, false)
			if readErr == nil && stats.badLines > 0 {
				readErr = errPatternsBodyNotJSON
			}
			if readErr != nil {
				p.log.Debug("patterns source read failed", "error", readErr)
				diag.fail(readErr)
				return nil, false
			}
			// The whole range was read: a window that failed before is no longer what the answer rests on.
			diag.failure = nil
			if len(extracted) == 0 {
				if stats.hitLimit(requestedLimit) {
					diag.markLowCoverage()
				}
				return nil, false
			}
			entries := patternResultEntriesFromMaps(extracted)
			if len(entries) == 0 {
				return nil, false
			}
			perStreamFilled = true
			return entries, true
		}

		if endpoint == "/select/logsql/query" {
			// The lines of the range mined as Loki mines them when the range is small enough, counted by
			// VictoriaLogs over the whole range when it can be; a sample of lines otherwise.
			entries, answered, read, noState := p.patternsFromLines(r, query, startParam, endParam, stepParam, patternLimit)
			p.log.Debug("patterns exact tier", "answered", answered, "read", read, "patterns", len(entries), "no_state", noState.set, "lines", noState.lines)
			if answered {
				perStreamFilled, exactAnswered, exactRead = true, true, read
				diag.reduced = diag.reduced || p.patternReadClamped(r, query, startParam, endParam, stepParam)
				return entries, true
			}
			if noState.historyErr != nil {
				// No retention-only response, sample or older snapshot may
				// replace a failed count for an explicitly full-range answer.
				skipCompatStore(r.Context())
				diag.fail(noState.historyErr)
				return nil, false
			}
			if noState.timeout != nil {
				if p.patternsNoStateAsked(r) {
					w.Header().Set(patternsNoStateHeader, "probe-timeout")
				}
				diag.fail(noState.timeout)
				return nil, false
			}
			if noState.set {
				ownerNoState = noState
				return nil, false
			}
			if entries, ok := p.patternsFromCounts(r, query, startParam, endParam, stepParam, patternLimit); ok {
				countsAnswered = true
				p.log.Debug("patterns counts tier answered", "patterns", len(entries))
				diag.reduced = diag.reduced || p.patternReadClamped(r, query, startParam, endParam, stepParam)
				return entries, true
			}
			denseWindowing := p.supportsDensePatternWindowingForRequest(r)
			startNs, endNs, splitInterval, perWindowLimit, secondPassCap, ok := patternWindowedSamplingConfig(startParam, endParam, stepParam, sourceLimit, denseWindowing)
			if ok {
				windows := halfOpenQueryRangeWindows(splitQueryRangeWindowsWithOptions(startNs, endNs, splitInterval, "backward", true), endNs)
				if len(windows) > 1 {
					windowEntries, windowSuccesses, windowDiag := p.fetchPatternsFromWindows(r, logsqlQuery, readQuery, sourceLimit, perWindowLimit, secondPassCap, windows, stepParam, patternLimit)
					diag.sourceLinesRequested += windowDiag.sourceLinesRequested
					diag.sourceLinesScanned += windowDiag.sourceLinesScanned
					diag.sourceLinesObserved += windowDiag.sourceLinesObserved
					diag.windowAttempts += windowDiag.windowAttempts
					diag.windowAccepted += windowDiag.windowAccepted
					diag.windowCapped += windowDiag.windowCapped
					diag.secondPassWindows += windowDiag.secondPassWindows
					diag.minedPreMerge += windowDiag.minedPreMerge
					if windowDiag.lowCoverage {
						diag.markLowCoverage()
					}
					diag.reduced = diag.reduced || windowDiag.reduced
					if windowDiag.badRequest != nil {
						diag.badRequest = windowDiag.badRequest
					}
					if windowDiag.failure != nil {
						diag.fail(windowDiag.failure)
					}
					if len(windowEntries) > diag.minedPostMerge {
						diag.minedPostMerge = len(windowEntries)
					}
					if shouldAcceptWindowedPatternResults(windowSuccesses, len(windows), denseWindowing) && len(windowEntries) > 0 {
						// Prefer distributed stratified windows so dense ranges keep full-range
						// visibility instead of collapsing to a recent-tail sample.
						return windowEntries, true
					}
				}
			}
		}

		entries, ok := fetchFromParams(params)
		if !ok {
			return nil, false
		}
		return entries, true
	}
	params.Set("limit", strconv.Itoa(patternBackendQueryLimit(startParam, endParam, stepParam, patternLimit, p.limits().PatternsBackendRows, p.limits().ZeroFillBuckets)))

	// Use /query with stratified windowing to preserve full selected-range buckets.
	entries, _ := fetchPatterns("/select/logsql/query")
	if ownerNoState.set {
		p.writePatternsNoState(w, r, ownerNoState.lines)
		p.metrics.RecordRequest("patterns", http.StatusOK, time.Since(start))
		return
	}
	if len(entries) == 0 && diag.badRequest != nil {
		// A rejected query must not be answered from the last pattern snapshot.
		status := p.writeErr(w, r.Context(), diag.badRequest)
		p.metrics.RecordRequest("patterns", status, time.Since(start))
		return
	}
	if len(entries) == 0 && !exactAnswered && !countsAnswered {
		if diag.failure != nil {
			// The backend failed: Loki answers the failure, never an empty result and never an earlier answer
			// under a success status. (The last snapshot below stands in for a read that succeeded empty.)
			status := p.writeErr(w, r.Context(), diag.failure)
			p.metrics.RecordRequest("patterns", status, time.Since(start))
			return
		}
		if fallbackPayload, ok := p.latestPatternSnapshotPayload(cacheWriteKey); ok {
			p.metrics.RecordPatternsSnapshotHit(true)
			p.recordPatternFetchDiagnostics(diag)
			resultBody := p.applyCustomPatternsToPayload(fallbackPayload, startParam, endParam, stepParam, patternLimit)
			recordPatternResponseMetrics(p.metrics, resultBody)
			writePatternSuccess(w, resultBody)
			p.metrics.RecordRequest("patterns", http.StatusOK, time.Since(start))
			return
		}
		p.metrics.RecordPatternsSnapshotMiss()
		diag.markLowCoverage()
	}
	// The last step before the response limit, once equal texts are merged: Loki answers only the patterns that
	// hold enough lines in the range.
	minedBeforeFilter := len(entries)
	if perStreamFilled || countsAnswered {
		// The samples inside the range are the ones counted: the steps they fall in may start before it.
		entries = dropPatternsBelowMinLines(entries, 0, 0)
	} else {
		entries = dropPatternsBelowMinLines(entries, rangeStartNs, rangeEndNs)
	}
	if entries == nil {
		entries = []patternResultEntry{}
	}
	if len(entries) > diag.minedPostMerge {
		diag.minedPostMerge = len(entries)
	}
	p.recordPatternFetchDiagnostics(diag)
	p.metrics.RecordPatternsDetected(len(entries))
	snapshotBody := []byte(nil)
	if len(entries) > 0 {
		rawSnapshotBody, marshalErr := json.Marshal(patternsResponse{
			Status: "success",
			Data:   entries,
		})
		if marshalErr == nil {
			snapshotBody = rawSnapshotBody
		}
	}
	entries = p.prependCustomPatternEntries(entries, startParam, stepParam, patternLimit)
	if !perStreamFilled {
		entries = fillPatternSamplesAcrossRequestedRange(entries, startParam, endParam, stepParam)
	}
	resultBody, err := json.Marshal(patternsResponse{
		Status: "success",
		Data:   entries,
	})
	if err != nil {
		p.metrics.SetPatternsLastResponse(0, 0)
		writePatternSuccess(w, nil)
		p.metrics.RecordRequest("patterns", http.StatusOK, time.Since(start))
		return
	}
	recordPatternResponseMetrics(p.metrics, resultBody)
	// Avoid sticky empty results: first-call empty probes should not poison long-lived pattern cache entries. An
	// answer empty because no pattern holds enough lines is an answer, cached like any other: a quiet service
	// is not read from VictoriaLogs on every refresh.
	if diag.reduced || r.Context().Err() != nil {
		// Mined from fewer rows than the read asked for, or the client left while the answer was built (the
		// history count and the later windows fail at once then): answered, not kept for a repeat.
		skipCompatStore(r.Context())
	} else if len(entries) > 0 || minedBeforeFilter > 0 || exactRead {
		now := time.Now().UTC()
		snapshotPayload := snapshotBody
		if len(snapshotPayload) == 0 {
			snapshotPayload = resultBody
		}
		p.cache.SetWithTTL(cacheWriteKey, resultBody, patternsCacheRetention)
		p.recordPatternSnapshotEntry(cacheWriteKey, snapshotPayload, now)
		if derivedStepCacheKey != "" && derivedStepCacheKey != cacheWriteKey {
			p.cache.SetWithTTL(derivedStepCacheKey, resultBody, patternsCacheRetention)
			p.recordPatternSnapshotEntry(derivedStepCacheKey, snapshotPayload, now)
		}
	}
	writePatternSuccess(w, resultBody)
	p.metrics.RecordRequest("patterns", http.StatusOK, time.Since(start))
}

//nolint:gocyclo // iterates windows with first/second-pass logic, per-window limits, error fan-in and diagnostic accumulation; branching is inherent to windowed mining.
func (p *Proxy) fetchPatternsFromWindows(
	r *http.Request,
	logsqlQuery, readQuery string,
	sourceLimit int,
	perWindowLimit int,
	maxSecondPassWindows int,
	windows []queryRangeWindow,
	stepParam string,
	patternLimit int,
) ([]patternResultEntry, int, patternFetchDiagnostics) {
	if len(windows) == 0 {
		return nil, 0, patternFetchDiagnostics{}
	}
	if perWindowLimit <= 0 {
		perWindowLimit = 1
	}
	if maxSecondPassWindows <= 0 {
		maxSecondPassWindows = DefaultPatternsSecondPassMaxWindows
	}
	effectiveLimit := perWindowLimit
	if sourceLimit > 0 && sourceLimit < effectiveLimit {
		effectiveLimit = sourceLimit
	}
	diag := patternFetchDiagnostics{windowAttempts: len(windows)}

	maxParallel := min(8, max(1, p.queryRangeWindowParallelLimit()))
	if maxParallel > len(windows) {
		maxParallel = len(windows)
	}

	sem := make(chan struct{}, maxParallel)
	var wg sync.WaitGroup

	baseParams := url.Values{}
	baseParams.Set("query", readQuery)
	// Bucketization for patterns is proxy-side. Forwarding step to VictoriaLogs
	// raw log queries makes split subrequests align backward to prior step
	// boundaries, which duplicates adjacent window buckets on deterministic data.
	type windowResult struct {
		window    queryRangeWindow
		entries   []patternResultEntry
		stats     patternExtractionStats
		cacheable bool
	}
	results := make([]windowResult, 0, len(windows))
	var mu sync.Mutex

	// The newest window (whichever end of windows it is: they come newest first) also reads the request's last step
	// whole, so the step the range ends in is counted with all its lines.
	var newestEnd int64
	for i, w := range windows {
		if i == 0 || w.endNs > newestEnd {
			newestEnd = w.endNs
		}
	}
	fetchWindow := func(window queryRangeWindow, limit int, cacheable bool) ([]patternResultEntry, patternExtractionStats, bool, bool) {
		params := cloneURLValues(baseParams)
		params.Set("start", strconv.FormatInt(window.startNs, 10))
		endNs := window.endNs
		if len(windows) > 0 && window.endNs == newestEnd {
			stepNs := int64(parsePatternStepSeconds(stepParam)) * int64(time.Second)
			if stepNs <= 0 {
				stepNs = 1
			}
			if math.MaxInt64-endNs < stepNs {
				endNs = math.MaxInt64
			} else {
				endNs += stepNs
			}
		}
		params.Set("end", strconv.FormatInt(endNs, 10))
		params.Set("limit", strconv.Itoa(limit))
		// Pattern mining obeys the same settled/recent policy as log-window
		// fragments. In particular the default recent TTL is zero, so late
		// arrivals at the moving edge are fetched again.
		cacheTTL := p.queryRangeWindowTTL(window.endNs)
		if !cacheable {
			p.observeInternalOperation(r.Context(), "patterns_window_cache", "edge", 0)
		} else if cacheTTL <= 0 {
			p.observeInternalOperation(r.Context(), "patterns_window_cache", "recent_disabled", 0)
			cacheable = false
		}
		cacheKey := ""
		if cacheable {
			cacheKey = p.patternWindowCacheKey(r, logsqlQuery, stepParam, patternLimit, limit, window.startNs, endNs)
			lookupStart := time.Now()
			if cached, ok := p.cacheGet(r.Context(), p.cache, cacheKey); ok {
				var value patternWindowCacheValue
				if json.Unmarshal(cached, &value) == nil && len(value.Entries) > 0 {
					p.observeInternalOperation(r.Context(), "patterns_window_cache", "hit", time.Since(lookupStart))
					return value.Entries, value.stats(), true, true
				}
				p.observeInternalOperation(r.Context(), "patterns_window_cache", "unreadable", time.Since(lookupStart))
			} else {
				p.observeInternalOperation(r.Context(), "patterns_window_cache", "miss", time.Since(lookupStart))
			}
		}
		resp, answeredLimit, err := p.readPatternRows(r.Context(), "/select/logsql/query", params)
		if err == nil && answeredLimit < limit {
			// Fewer rows than the window's key names: not kept for a repeat.
			cacheable = false
			mu.Lock()
			diag.reduced = true
			mu.Unlock()
		}
		if err != nil {
			p.log.Debug(
				"patterns window fetch failed",
				"start_ns", window.startNs,
				"end_ns", window.endNs,
				"error", err,
			)
			mu.Lock()
			if isUpstreamQueryRejected(err) {
				diag.badRequest = err
			}
			diag.fail(err)
			mu.Unlock()
			return nil, patternExtractionStats{}, false, false
		}
		defer resp.Body.Close()
		extracted, stats, readErr := extractLogPatternsStreamWithStatus(resp.Body, stepParam, patternLimit, p.newLogRowLevels())
		if readErr == nil && stats.badLines > 0 {
			readErr = errPatternsBodyNotJSON
		}
		if readErr != nil {
			p.log.Debug("patterns window source read failed", "start_ns", window.startNs, "end_ns", window.endNs, "error", readErr)
			mu.Lock()
			diag.fail(readErr)
			mu.Unlock()
			return nil, stats, false, false
		}
		if len(extracted) == 0 {
			return nil, stats, false, false
		}
		entries := patternResultEntriesFromMaps(extracted)
		if len(entries) == 0 {
			return nil, stats, false, false
		}
		if cacheable && r.Context().Err() == nil {
			value := patternWindowCacheValue{Entries: entries, ScannedLines: stats.scannedLines, ObservedLines: stats.observedLines, PatternCount: stats.patternCount}
			if encoded, err := json.Marshal(value); err == nil {
				p.cache.SetWithTTL(cacheKey, encoded, cacheTTL)
			}
		}
		return entries, stats, true, false
	}

	for i, window := range windows {
		window := window
		cacheable := i > 0 && i < len(windows)-1
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case <-r.Context().Done():
				return
			case sem <- struct{}{}:
			}
			defer func() { <-sem }()
			entries, stats, ok, reused := fetchWindow(window, effectiveLimit, cacheable)

			mu.Lock()
			diag.recordWindowExtraction(effectiveLimit, stats, reused)
			if ok {
				diag.windowAccepted++
				results = append(results, windowResult{
					window:    window,
					entries:   entries,
					stats:     stats,
					cacheable: cacheable,
				})
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	// Completion order depends on VL latency. Keep merging and second-pass
	// selection stable across requests so the same settled windows reuse their
	// cached widened samples on refresh. Newest-first is the request order.
	sort.Slice(results, func(i, j int) bool { return results[i].window.startNs > results[j].window.startNs })

	collected := make([]patternResultEntry, 0, len(results))
	cappedResults := make([]windowResult, 0, len(results))
	for _, result := range results {
		collected = mergePatternResultEntries(collected, result.entries)
		if result.stats.hitLimit(effectiveLimit) {
			cappedResults = append(cappedResults, result)
		}
	}
	if boostedLimit := patternSecondPassLimit(effectiveLimit, sourceLimit, p.limits().PatternsSecondPassRows); boostedLimit > 0 && len(cappedResults) > 0 {
		rerunCount := min(len(cappedResults), maxSecondPassWindows)
		diag.secondPassWindows += rerunCount
		for i := 0; i < rerunCount; i++ {
			// Spread the bounded second pass across the full range, including
			// both edges. This avoids a tail-only sample and selects the same
			// interior windows when Grafana moves start/end by one step.
			index := 0
			if rerunCount > 1 {
				index = i * (len(cappedResults) - 1) / (rerunCount - 1)
			}
			result := cappedResults[index]
			entries, stats, ok, reused := fetchWindow(result.window, boostedLimit, result.cacheable)
			diag.recordWindowExtraction(boostedLimit, stats, reused)
			if !ok || len(entries) == 0 {
				continue
			}
			collected = mergePatternResultEntries(collected, entries)
		}
	}
	diag.minedPostMerge = len(collected)
	if len(collected) == 0 || diag.windowAccepted == 0 || (diag.windowCapped > 0 && len(collected) <= max(1, diag.windowAccepted/2)) {
		diag.markLowCoverage()
	}
	if len(collected) == 0 {
		return nil, diag.windowAccepted, diag
	}
	return collected, diag.windowAccepted, diag
}

func patternScopeQuery(query string) string {
	query = strings.TrimSpace(query)
	if query == "" {
		return "*"
	}
	query = strings.TrimSpace(streamSelectorPrefix(query))
	if query == "" {
		return "*"
	}
	if query == "*" || strings.HasPrefix(query, "{") {
		return query
	}
	// Drilldown can emit LogsQL-like top-level filters (`field:=value`) without
	// braces. Keep those as-is and avoid wrapping into LogQL selector syntax.
	if looksLikeLogsQLQuery(query) {
		return query
	}
	return normalizeBareSelectorQuery(query)
}

func looksLikeLogsQLQuery(query string) bool {
	query = strings.TrimSpace(query)
	return strings.Contains(query, ":=") ||
		strings.Contains(query, ":~") ||
		strings.Contains(query, ":>") ||
		strings.Contains(query, ":<")
}

func (p *Proxy) translatePatternQuery(ctx context.Context, query string) (string, error) {
	scoped := patternScopeQuery(query)
	if scoped == "*" {
		return scoped, nil
	}
	if looksLikeLogsQLQuery(scoped) {
		return scoped, nil
	}
	return p.translateQueryWithContext(ctx, scoped)
}

// parsePatternLimit is the proxy's optional limit parameter. Loki's /patterns has none and answers every pattern
// (pkg/loghttp ParsePatternsQuery), so without it the answer holds up to maxPatternResponseLimit.
func parsePatternLimit(raw string) int {
	patternLimit := maxPatternResponseLimit
	if raw = strings.TrimSpace(raw); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			patternLimit = n
		}
	}
	if patternLimit > maxPatternResponseLimit {
		return maxPatternResponseLimit
	}
	return patternLimit
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func cloneURLValues(in url.Values) url.Values {
	out := make(url.Values, len(in))
	for k, vals := range in {
		copied := make([]string, len(vals))
		copy(copied, vals)
		out[k] = copied
	}
	return out
}

func parsePatternSourceLineLimit(raw, startParam, endParam, stepParam string) int {
	const (
		defaultPatternSourceLimit = 10_000
		minPatternSourceLimit     = 2_000
		maxPatternSourceLimit     = 50_000
		bucketSampleMultiplier    = 20
	)

	if raw = strings.TrimSpace(raw); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			if parsed > maxPatternSourceLimit {
				return maxPatternSourceLimit
			}
			return parsed
		}
	}

	startUnix, okStart := parsePatternUnixSeconds(startParam)
	endUnix, okEnd := parsePatternUnixSeconds(endParam)
	if !okStart || !okEnd || endUnix <= startUnix {
		return defaultPatternSourceLimit
	}

	stepSeconds := parsePatternStepSeconds(stepParam)
	if stepSeconds <= 0 {
		stepSeconds = 60
	}

	buckets := int(((endUnix - startUnix) / stepSeconds) + 1)
	estimate := buckets * bucketSampleMultiplier
	if estimate < minPatternSourceLimit {
		return minPatternSourceLimit
	}
	if estimate > maxPatternSourceLimit {
		return maxPatternSourceLimit
	}
	return estimate
}

// Retire answers that could hold only retention after a failed history read
// (v7), and answers counted from windows that left out each interior window's
// last nanosecond (v8, 2026-12-24, semantics/query-range-window-last-nanosecond:
// answers are kept for patternsCacheRetention, so no TTL retires them).
// The same versions protect peer replies, snapshots and compatibility keys.
// Complete counted windows have their own unchanged keys.
const patternsCacheKeyPrefix = "patterns:v8:"

// patternsKeyPrefix is the prefix of this proxy's /patterns answer keys: under -patterns-scope=selector a prefix
// of its own, so answers mined per stream (Loki's) and per selector are never served for each other.
// patternGateKey is the capability gate a pattern answer depends on without the LogsQL text showing it: dense
// windowing changes how the log sample is taken, and the gate can flip while the proxy runs (an upgrade or a
// rollback of VictoriaLogs), so every pattern key, the persisted pattern snapshot and the peer warm scope carry it.
func (p *Proxy) patternGateKey() string {
	key := "dw0"
	if p.supportsDensePatternWindowing() {
		key = "dw1"
	}
	// The state and the answers of another pattern model (Loki's retention and chunk age) are other bytes.
	return key + p.patternsModel.keyMark()
}

// patternAnswerGateKey is the gate key of a cached answer: that of a proxy that mines Loki's retention of a range
// wider than it (-patterns-full-range=false) is other bytes than the whole range's.
func (p *Proxy) patternAnswerGateKey() string {
	if !p.patternsFullRange {
		return p.patternGateKey() + ":lr"
	}
	return p.patternGateKey()
}

func (p *Proxy) patternsKeyPrefix() string {
	if p.patternsSelectorScope {
		return "patterns:v7-selector:" // v7: the window bounds of 2026-12-24, as patternsCacheKeyPrefix
	}
	return patternsCacheKeyPrefix
}

// derivePatternStep is the step Loki gives a /patterns request without one (pkg/loghttp step): the range over 250
// points, in whole seconds and at least one.
func derivePatternStep(startParam, endParam string) string {
	startUnix, okStart := parsePatternUnixSeconds(startParam)
	endUnix, okEnd := parsePatternUnixSeconds(endParam)
	if !okStart || !okEnd || endUnix <= startUnix {
		return ""
	}
	return strconv.FormatInt(max((endUnix-startUnix)/250, 1), 10) + "s"
}

// patternSampleStep is the step Loki answers pattern samples at: the request's step, but no less than the
// resolution it keeps them at (patternCountsMinStep; registry drilldown/patterns-counts-tier-step-buckets).
func patternSampleStep(step string) string {
	if d, ok := parsePositiveStepDuration(step); ok && d < patternCountsMinStep {
		return strconv.FormatInt(int64(patternCountsMinStep/time.Second), 10) + "s"
	}
	return step
}

func patternWindowedSamplingConfig(startParam, endParam, stepParam string, sourceLimit int, denseWindowing bool) (int64, int64, time.Duration, int, int, bool) {
	startNs, endNs, ok := parseLokiTimeRangeToUnixNano(startParam, endParam)
	if !ok || sourceLimit <= 0 || endNs <= startNs {
		return 0, 0, 0, 0, 0, false
	}

	span := time.Duration(endNs - startNs)
	minWindowedSpan := 20 * time.Minute
	targetWindowSpan := 20 * time.Minute
	minWindowSourceLimit := 200
	maxWindowSourceLimit := 1_000
	maxPatternWindowSamples := 96
	secondPassCap := DefaultPatternsSecondPassMaxWindows
	shortDenseSpanThreshold := 6 * time.Hour
	// The aligned splitter adds an extra boundary window, so keep the internal
	// cap at 20 to hold the effective backend fanout to about 21 windows while
	// still preserving enough bucket coverage for short Drilldown ranges.
	shortDenseWindowCap := 20
	shortDenseSecondPassCap := 4
	if denseWindowing {
		// Dense ranges can otherwise explode into hundreds of windows and produce
		// short/unstable tails under backend pressure. Keep fanout bounded so
		// short dense ranges don't turn a single /patterns refresh into dozens
		// of raw-log backend fetches.
		targetWindowSpan = 45 * time.Minute
		minWindowSourceLimit = 200
		maxWindowSourceLimit = 4_000
		maxPatternWindowSamples = 64
		// Long selected ranges need enough source lines per window to cover the
		// full window rather than a single 5m bucket from each 45m sample.
		if span >= 24*time.Hour {
			minWindowSourceLimit = maxWindowSourceLimit
		}
	}
	if span < minWindowedSpan {
		return 0, 0, 0, 0, 0, false
	}

	windowCount := int(span/targetWindowSpan) + 1
	stepSeconds := parsePatternStepSeconds(stepParam)
	if denseWindowing && stepSeconds > 0 && span <= shortDenseSpanThreshold {
		stepNs := stepSeconds * int64(time.Second)
		if stepNs > 0 {
			stepBasedCount := int(((endNs - startNs) / stepNs) + 1)
			if stepBasedCount > windowCount {
				windowCount = stepBasedCount
			}
		}
		if windowCount > shortDenseWindowCap {
			windowCount = shortDenseWindowCap
		}
		secondPassCap = shortDenseSecondPassCap
	}
	if !denseWindowing {
		if stepSeconds > 0 {
			stepNs := stepSeconds * int64(time.Second)
			if stepNs > 0 {
				stepBasedCount := int(((endNs - startNs) / stepNs) + 1)
				if stepBasedCount > windowCount {
					windowCount = stepBasedCount
				}
			}
		}
	}
	if windowCount < 2 {
		windowCount = 2
	}
	if windowCount > maxPatternWindowSamples {
		windowCount = maxPatternWindowSamples
	}

	intervalNs := (endNs - startNs) / int64(windowCount)
	if intervalNs <= 0 {
		return 0, 0, 0, 0, 0, false
	}
	interval := time.Duration(intervalNs)

	perWindowLimit := sourceLimit / windowCount
	if perWindowLimit < minWindowSourceLimit {
		perWindowLimit = minWindowSourceLimit
	}
	if perWindowLimit > maxWindowSourceLimit {
		perWindowLimit = maxWindowSourceLimit
	}

	return startNs, endNs, interval, perWindowLimit, secondPassCap, true
}

func shouldAcceptWindowedPatternResults(successes, total int, denseWindowing bool) bool {
	if successes <= 0 || total <= 0 {
		return false
	}
	if successes >= total {
		return true
	}
	if !denseWindowing {
		return true
	}
	// For dense mode, avoid returning highly partial window samples; they tend
	// to collapse to short recent tails and churn on refresh.
	return successes*2 >= total
}

func limitPatternPayload(payload []byte, limit int) []byte {
	if limit <= 0 || limit >= maxPatternResponseLimit || len(payload) == 0 {
		return payload
	}
	var resp patternsResponse
	if err := json.Unmarshal(payload, &resp); err != nil {
		return payload
	}
	if len(resp.Data) <= limit {
		return payload
	}
	resp.Data = resp.Data[:limit]
	encoded, err := json.Marshal(resp)
	if err != nil {
		return payload
	}
	return encoded
}

func customPatternSeedBucket(startParam, stepParam string) int64 {
	nowBucket := time.Now().UTC().Unix()
	if parsed, ok := parsePatternUnixSeconds(strings.TrimSpace(startParam)); ok {
		nowBucket = parsed
	}
	stepSeconds := parsePatternStepSeconds(stepParam)
	if stepSeconds > 0 {
		nowBucket = (nowBucket / stepSeconds) * stepSeconds
	}
	return nowBucket
}

// lokiPatternMinLines is the fewest lines a pattern holds in the requested range for Loki to answer it. It is
// Loki's observed behaviour, not a documented limit: on Loki 3.7.9 with its default pattern_rate_threshold a pattern
// with 29 lines in the range is left out and one with 30 answered, whatever the stream's volume and the step.
const lokiPatternMinLines = 30

// dropPatternsBelowMinLines is the entries Loki would answer: those with at least lokiPatternMinLines lines in
// [startNs, endNs), a line counting in the sample of the step it falls in when the step starts inside the range.
// A bound that is not a time (startNs or endNs 0) does not limit the range. entries are not changed.
func dropPatternsBelowMinLines(entries []patternResultEntry, startNs, endNs int64) []patternResultEntry {
	kept := make([]patternResultEntry, 0, len(entries))
	for _, e := range entries {
		lines := 0
		for _, sample := range e.Samples {
			if len(sample) < 2 {
				continue
			}
			at, okAt := numberToInt64(sample[0])
			n, okN := numberToInt(sample[1])
			if !okAt || !okN || startNs > 0 && at*int64(time.Second) < startNs || endNs > 0 && at*int64(time.Second) >= endNs {
				continue
			}
			lines += n
		}
		if lines >= lokiPatternMinLines {
			kept = append(kept, e)
		}
	}
	return kept
}

// dropPatternSamplesBefore removes the samples of entries older than startNs (the entries keep their patterns).
func dropPatternSamplesBefore(entries []patternResultEntry, startNs int64) []patternResultEntry {
	for i := range entries {
		kept := entries[i].Samples[:0:0]
		for _, sample := range entries[i].Samples {
			if len(sample) < 2 {
				continue
			}
			if at, ok := numberToInt64(sample[0]); ok && at*int64(time.Second) >= startNs {
				kept = append(kept, sample)
			}
		}
		entries[i].Samples = kept
	}
	return entries
}

func patternResultEntriesFromMaps(patterns []map[string]interface{}) []patternResultEntry {
	if len(patterns) == 0 {
		return nil
	}
	out := make([]patternResultEntry, 0, len(patterns))
	for _, item := range patterns {
		pattern, _ := item["pattern"].(string)
		pattern = strings.TrimSpace(pattern)
		if pattern == "" {
			continue
		}
		entry := patternResultEntry{
			Pattern: pattern,
			Samples: [][]interface{}{},
		}
		if level, ok := item["level"].(string); ok {
			entry.Level = strings.TrimSpace(level)
		}
		if rawSamples, ok := item["samples"].([][]interface{}); ok {
			entry.Samples = rawSamples
		} else if rawSamples, ok := item["samples"].([]interface{}); ok && len(rawSamples) > 0 {
			samples := make([][]interface{}, 0, len(rawSamples))
			for _, sample := range rawSamples {
				pair, ok := sample.([]interface{})
				if !ok || len(pair) != 2 {
					continue
				}
				samples = append(samples, pair)
			}
			entry.Samples = samples
		}
		out = append(out, entry)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

type mergedPatternBucket struct {
	level       string
	tokens      []string
	spacesAfter []int
	samples     map[int64]int
	total       int
}

const patternResultPlaceholderSentinel = "__lvp_pattern_placeholder__"

func mergePatternResultEntries(base, extra []patternResultEntry) []patternResultEntry {
	if len(base) == 0 {
		return extra
	}
	if len(extra) == 0 {
		return base
	}

	tokenizer := newPatternLineTokenizer()
	merged := map[string][]*mergedPatternBucket{}
	add := func(items []patternResultEntry) {
		for _, item := range items {
			pattern := strings.TrimSpace(item.Pattern)
			if pattern == "" {
				continue
			}
			tokens, spacesAfter, ok := tokenizePatternResultPattern(tokenizer, pattern)
			if !ok {
				tokens = []string{pattern}
				spacesAfter = nil
			}
			signature := strings.Join([]string{strings.TrimSpace(item.Level), strconv.Itoa(len(tokens))}, "\x00")
			candidates := merged[signature]
			b := bestMergedPatternBucket(candidates, tokens)
			if b == nil {
				b = &mergedPatternBucket{
					level:       strings.TrimSpace(item.Level),
					tokens:      cloneTokens(tokens),
					spacesAfter: cloneInts(spacesAfter),
					samples:     map[int64]int{},
				}
				merged[signature] = append(merged[signature], b)
			} else {
				b.tokens = mergePatternTemplate(b.tokens, tokens)
			}
			for _, pair := range item.Samples {
				if len(pair) < 2 {
					continue
				}
				ts, okTS := numberToInt64(pair[0])
				count, okCount := numberToInt(pair[1])
				if !okTS || !okCount {
					continue
				}
				if count > b.samples[ts] {
					b.total += count - b.samples[ts]
					b.samples[ts] = count
				}
			}
		}
	}

	add(base)
	add(extra)

	items := make([]*mergedPatternBucket, 0, len(base)+len(extra))
	for _, group := range merged {
		items = append(items, group...)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].total != items[j].total {
			return items[i].total > items[j].total
		}
		if items[i].level != items[j].level {
			return items[i].level < items[j].level
		}
		return tokenizer.Join(items[i].tokens, items[i].spacesAfter) < tokenizer.Join(items[j].tokens, items[j].spacesAfter)
	})

	out := make([]patternResultEntry, 0, len(items))
	for _, item := range items {
		timestamps := make([]int64, 0, len(item.samples))
		for ts := range item.samples {
			timestamps = append(timestamps, ts)
		}
		sort.Slice(timestamps, func(i, j int) bool { return timestamps[i] < timestamps[j] })
		samples := make([][]interface{}, 0, len(timestamps))
		for _, ts := range timestamps {
			samples = append(samples, []interface{}{ts, item.samples[ts]})
		}
		entry := patternResultEntry{
			Pattern: tokenizer.Join(item.tokens, item.spacesAfter),
			Samples: samples,
		}
		if item.level != "" {
			entry.Level = item.level
		}
		out = append(out, entry)
	}

	return out
}

func tokenizePatternResultPattern(tokenizer *patternLineTokenizer, pattern string) ([]string, []int, bool) {
	normalized := strings.ReplaceAll(pattern, patternVarPlaceholder, patternResultPlaceholderSentinel)
	tokens, spacesAfter, ok := tokenizer.Tokenize(normalized)
	if !ok {
		return nil, nil, false
	}
	for i := range tokens {
		if tokens[i] == patternResultPlaceholderSentinel {
			tokens[i] = patternVarPlaceholder
		}
	}
	return tokens, spacesAfter, true
}

func bestMergedPatternBucket(candidates []*mergedPatternBucket, tokens []string) *mergedPatternBucket {
	var match *mergedPatternBucket
	maxSim := -1.0
	maxParamCount := -1

	for _, candidate := range candidates {
		if !patternPrefixCompatible(candidate.tokens, tokens) {
			continue
		}
		curSim, paramCount := getPatternSimilarity(candidate.tokens, tokens)
		if paramCount < 0 {
			continue
		}
		if curSim > maxSim || (curSim == maxSim && paramCount > maxParamCount) {
			maxSim = curSim
			maxParamCount = paramCount
			match = candidate
		}
	}
	if maxSim >= patternSimThreshold {
		return match
	}
	return nil
}

func (p *Proxy) prependCustomPatternEntries(patterns []patternResultEntry, startParam, stepParam string, limit int) []patternResultEntry {
	if len(p.patternsCustom) == 0 {
		if limit > 0 && len(patterns) > limit {
			return patterns[:limit]
		}
		return patterns
	}

	seedBucket := customPatternSeedBucket(startParam, stepParam)
	out := make([]patternResultEntry, 0, len(patterns))
	seen := make(map[string]struct{}, len(patterns))

	for _, customPattern := range p.patternsCustom {
		customPattern = strings.TrimSpace(customPattern)
		if customPattern == "" {
			continue
		}
		if _, ok := seen[customPattern]; ok {
			continue
		}
		seen[customPattern] = struct{}{}
		out = append(out, patternResultEntry{
			Pattern: customPattern,
			Samples: [][]interface{}{{seedBucket, 0}},
		})
	}

	for _, entry := range patterns {
		patternKey := strings.TrimSpace(entry.Pattern)
		if patternKey == "" {
			continue
		}
		if _, ok := seen[patternKey]; ok {
			continue
		}
		seen[patternKey] = struct{}{}
		out = append(out, entry)
	}

	if limit > 0 && len(out) > limit {
		return out[:limit]
	}
	return out
}

// applyCustomPatternsToPayload is a cached or persisted answer as it is served: limited, with the custom patterns
// in front. Its samples are served as they were cached, already counted and filled as the answer was made (for an
// answer mined per stream, zero-filled per stream, which filling the whole answer again would change).
func (p *Proxy) applyCustomPatternsToPayload(payload []byte, startParam, endParam, stepParam string, limit int) []byte {
	trimmed := limitPatternPayload(payload, limit)
	if len(trimmed) == 0 || len(p.patternsCustom) == 0 {
		return trimmed
	}
	var resp patternsResponse
	if err := json.Unmarshal(trimmed, &resp); err != nil {
		return trimmed
	}
	resp.Data = p.prependCustomPatternEntries(resp.Data, startParam, stepParam, limit)
	encoded, err := json.Marshal(resp)
	if err != nil {
		return trimmed
	}
	return encoded
}

func (p *Proxy) patternsAutodetectCacheKey(orgID, authFP, query, start, end, step string) string {
	query = patternScopeQuery(query)
	if strings.TrimSpace(query) == "" {
		return ""
	}
	params := url.Values{}
	params.Set("query", strings.TrimSpace(query))
	normalizedStep := normalizePatternCacheStep(step)
	if trimmed := strings.TrimSpace(start); trimmed != "" {
		params.Set("start", normalizePatternCacheBoundary(trimmed, normalizedStep))
	}
	if trimmed := strings.TrimSpace(end); trimmed != "" {
		params.Set("end", normalizePatternCacheBoundary(trimmed, normalizedStep))
	}
	if trimmed := strings.TrimSpace(normalizedStep); trimmed != "" {
		params.Set("step", trimmed)
	}
	// Pattern levels are derived detected_level values.
	key := p.patternsKeyPrefix() + orgID + ":" + params.Encode() + ":" + p.detectedLevelCacheKey() + ":" + p.patternAnswerGateKey() + regexpExactResponseKeyVersion(query)
	if authFP != "" {
		key += ":auth:" + authFP
	}
	return key
}

func normalizePatternCacheBoundary(raw, normalizedStep string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	ts := formatVLTimestamp(raw)
	ns, ok := parseLokiTimeToUnixNano(raw)
	if !ok {
		return ts
	}
	isRelativeNow := raw == "now" || strings.HasPrefix(raw, "now-") || strings.HasPrefix(raw, "now+")
	if isRelativeNow {
		if stepSeconds := parsePatternStepSeconds(normalizedStep); stepSeconds > 0 {
			stepNs := stepSeconds * int64(time.Second)
			if stepNs > 0 {
				ns = (ns / stepNs) * stepNs
			}
		}
	}
	return strconv.FormatInt(ns, 10)
}

func fillPatternSamplesAcrossRequestedRange(entries []patternResultEntry, startParam, endParam, stepParam string) []patternResultEntry {
	if len(entries) == 0 {
		return entries
	}
	startUnix, okStart := parsePatternUnixSeconds(startParam)
	endUnix, okEnd := parsePatternUnixSeconds(endParam)
	if !okStart || !okEnd || endUnix < startUnix {
		return entries
	}
	stepSeconds := parsePatternStepSeconds(stepParam)
	if stepSeconds <= 0 {
		return entries
	}
	effectiveStepSeconds := stepSeconds
	startBucket := (startUnix / effectiveStepSeconds) * effectiveStepSeconds
	endBucket := (endUnix / effectiveStepSeconds) * effectiveStepSeconds
	if endBucket < startBucket {
		return entries
	}
	const maxPatternRangePoints = 11000
	points := int(((endBucket - startBucket) / effectiveStepSeconds) + 1)
	if points <= 0 {
		return entries
	}
	// For very long ranges with tiny steps (for example 1s over days), adaptively
	// coarsen bucket resolution instead of returning sparse short-tail samples.
	for points > maxPatternRangePoints {
		effectiveStepSeconds *= 2
		startBucket = (startUnix / effectiveStepSeconds) * effectiveStepSeconds
		endBucket = (endUnix / effectiveStepSeconds) * effectiveStepSeconds
		if endBucket < startBucket {
			return entries
		}
		points = int(((endBucket - startBucket) / effectiveStepSeconds) + 1)
	}
	for i := range entries {
		sampleMap := make(map[int64]int, len(entries[i].Samples))
		firstObservedBucket := int64(0)
		lastObservedBucket := int64(0)
		for _, pair := range entries[i].Samples {
			if len(pair) < 2 {
				continue
			}
			ts, okTS := numberToInt64(pair[0])
			count, okCount := numberToInt(pair[1])
			if !okTS || !okCount {
				continue
			}
			ts = (ts / effectiveStepSeconds) * effectiveStepSeconds
			sampleMap[ts] += count
			if firstObservedBucket == 0 || ts < firstObservedBucket {
				firstObservedBucket = ts
			}
			if ts > lastObservedBucket {
				lastObservedBucket = ts
			}
		}
		if firstObservedBucket == 0 && lastObservedBucket == 0 {
			continue
		}

		fillStartBucket := startBucket
		if firstObservedBucket > fillStartBucket {
			fillStartBucket = firstObservedBucket
		}
		fillEndBucket := endBucket
		if lastObservedBucket < fillEndBucket {
			fillEndBucket = lastObservedBucket
		}
		if fillEndBucket < fillStartBucket {
			continue
		}

		// Loki answers every step between a pattern's first and last sample, a step without lines as 0
		// (registry drilldown/patterns-full-range-counts).
		filledPoints := int(((fillEndBucket - fillStartBucket) / effectiveStepSeconds) + 1)
		filled := make([][]interface{}, 0, filledPoints)
		for ts := fillStartBucket; ts <= fillEndBucket; ts += effectiveStepSeconds {
			filled = append(filled, []interface{}{ts, sampleMap[ts]})
		}
		entries[i].Samples = filled
	}
	return entries
}

func normalizePatternCacheStep(step string) string {
	step = strings.TrimSpace(formatVLStep(step))
	if step == "" {
		return ""
	}
	dur, err := time.ParseDuration(step)
	if err != nil || dur <= 0 {
		return step
	}
	if dur%time.Second == 0 {
		return strconv.FormatInt(int64(dur/time.Second), 10) + "s"
	}
	return dur.String()
}

func (p *Proxy) storeAutodetectedPatterns(orgID, authFP, query, start, end, step string, patterns []map[string]interface{}) {
	if !p.patternsEnabled || !p.patternsAutodetectFromQueries || len(patterns) == 0 {
		return
	}
	cacheKey := p.patternsAutodetectCacheKey(orgID, authFP, query, start, end, step)
	if cacheKey == "" {
		return
	}
	p.metrics.RecordPatternsDetected(len(patterns))
	resultBody, err := json.Marshal(map[string]interface{}{
		"status": "success",
		"data":   patterns,
	})
	if err != nil {
		return
	}
	now := time.Now().UTC()
	p.cache.SetWithTTL(cacheKey, resultBody, patternsCacheRetention)
	p.recordPatternSnapshotEntry(cacheKey, resultBody, now)
}

// patternAutodetectMaxEntries caps how many entries the background pattern
// miner observes per windowed query. Pattern detection converges quickly — 500
// representative entries are enough to detect stable clusters. Capping prevents
// large log fetches (e.g. 5000-entry full_volume queries) from spending
// disproportionate CPU on autodetect mining.
const patternAutodetectMaxEntries = 500

func (p *Proxy) maybeAutodetectPatternsFromWindowEntries(orgID, authFP, query, start, end, step string, entries []queryRangeWindowEntry) {
	if !p.patternsEnabled || !p.patternsAutodetectFromQueries || len(entries) == 0 {
		return
	}
	sample := entries
	if len(entries) > patternAutodetectMaxEntries {
		// Stride-sample to preserve temporal distribution rather than only taking
		// the first N (which may all be from the oldest time bucket).
		stride := len(entries) / patternAutodetectMaxEntries
		sampled := make([]queryRangeWindowEntry, 0, patternAutodetectMaxEntries)
		for i := 0; i < len(entries); i += stride {
			sampled = append(sampled, entries[i])
		}
		sample = sampled
	}
	patterns := extractLogPatternsFromWindowEntries(sample, step, maxPatternResponseLimit)
	p.storeAutodetectedPatterns(orgID, authFP, query, start, end, step, patterns)
}

// handleFormatQuery returns the query as-is (pretty-printing is client-side for
// LogQL). Loki parses the query first and answers a query it cannot parse with
// 400 and {"status":"invalid-query","error":<the parser's message>}.
func (p *Proxy) handleFormatQuery(w http.ResponseWriter, r *http.Request) {
	query := r.FormValue("query")
	if msg := formatQueryError(query); msg != "" {
		p.fail(w, r, lokierr.ParserMessage(truncateQueryError(msg)))
		return
	}
	if err := p.validQueryComplexityError(query); err != nil {
		p.fail(w, r, err)
		return
	}
	p.writeJSON(w, map[string]interface{}{
		"status": "success",
		"data":   query,
	})
}

// handleDrilldownLimits returns Grafana Logs Drilldown limits metadata.
// Grafana uses this as a lightweight capability/bootstrap probe.
func (p *Proxy) handleDrilldownLimits(w http.ResponseWriter, r *http.Request) {
	patternIngesterEnabled := p.patternsEnabled && p.patternsAutodetectFromQueries
	limits := p.publishedTenantLimits(r)
	backendRaw, backendSemver, backendProfile := p.backendVersionState()
	profile := grafanaClientProfileFromContext(r.Context())
	if profile.surface == "" {
		profile = detectGrafanaClientProfile(r, "drilldown_limits", "/loki/api/v1/drilldown-limits")
	}
	resp := map[string]interface{}{
		"limits":                   limits,
		"pattern_ingester_enabled": patternIngesterEnabled,
		"version":                  "unknown",
		"maxDetectedFields":        1000,
		"maxDetectedValues":        1000,
		"maxLabelValues":           1000,
		"maxLines":                 p.maxLines,
	}
	if profile.surface != "" && profile.surface != "unknown" {
		resp["grafana_client_surface"] = profile.surface
	}
	if profile.version != "" {
		resp["grafana_runtime_version"] = profile.version
	}
	if profile.runtimeFamily != "" {
		resp["grafana_runtime_family"] = profile.runtimeFamily
	}
	if profile.drilldownProfile != "" {
		resp["drilldown_profile"] = profile.drilldownProfile
	}
	if profile.datasourceProfile != "" {
		resp["grafana_datasource_profile"] = profile.datasourceProfile
	}
	if backendRaw != "" {
		resp["backend_version_source"] = backendRaw
	}
	if backendSemver != "" {
		resp["backend_version_semver"] = backendSemver
	}
	if backendProfile != "" {
		resp["backend_capability_profile"] = backendProfile
	}
	p.writeJSON(w, resp)
}

// publishedTenantLimits answers drilldown-limits. A multi-tenant header, which
// Loki answers with 401, gets the limits the proxy enforces on such a request:
// every tenant combined the way Loki combines them.
func (p *Proxy) publishedTenantLimits(r *http.Request) map[string]any {
	return p.publishedTenantLimitsForOrgID(strings.TrimSpace(r.Header.Get("X-Scope-OrgID")))
}

func (p *Proxy) publishedTenantLimitsForOrgID(orgID string) map[string]any {
	patternPersistenceEnabled := p.patternsEnabled && strings.TrimSpace(p.patternsPersistPath) != ""
	limits := map[string]any{
		"discover_log_levels":        true,
		"discover_service_name":      []string{"service", "app", "application", "app_name", "name", "app_kubernetes_io_name", "container", "container_name", "k8s_container_name", "component", "workload", "job", "k8s_job_name"},
		"log_level_fields":           []string{"level", "LEVEL", "Level", "log.level", "severity", "SEVERITY", "Severity", "SeverityText", "lvl", "LVL", "Lvl", "severity_text", "Severity_Text", "SEVERITY_TEXT"},
		"max_line_size_truncate":     false,
		"metric_aggregation_enabled": false,
		"otlp_config": map[string]any{
			"resource_attributes": map[string]any{
				"attributes_config": []map[string]any{
					{
						"action":     "index_label",
						"attributes": []string{"service.name", "service.namespace", "service.instance.id", "deployment.environment", "deployment.environment.name", "cloud.region", "cloud.availability_zone", "k8s.cluster.name", "k8s.namespace.name", "k8s.pod.name", "k8s.container.name", "container.name", "k8s.replicaset.name", "k8s.deployment.name", "k8s.statefulset.name", "k8s.daemonset.name", "k8s.cronjob.name", "k8s.job.name"},
					},
				},
			},
		},
		"pattern_persistence_enabled": patternPersistenceEnabled,
		"retention_period":            "0s",
		// retention_stream is left out when empty, as Loki's JSON omits it.
		"volume_enabled": true,
	}

	p.configMu.RLock()
	allowlist := append([]string(nil), p.tenantLimitsAllowPublish...)
	defaultOverrides := cloneStringAnyMap(p.tenantDefaultLimits)
	tenantOverrides := cloneStringAnyMap(p.tenantLimits[orgID])
	p.configMu.RUnlock()

	if len(defaultOverrides) > 0 {
		mergeStringAnyMap(limits, defaultOverrides)
	}
	if len(tenantOverrides) > 0 {
		mergeStringAnyMap(limits, tenantOverrides)
	}
	// The limits the proxy enforces are published as enforced, from the same
	// resolver the request path reads.
	p.publishEnforcedLimits(limits, orgID)
	return filterPublishedLimits(limits, allowlist)
}

func (p *Proxy) handleTenantLimitsConfig(w http.ResponseWriter, r *http.Request) {
	orgID := strings.TrimSpace(r.Header.Get("X-Scope-OrgID"))
	if strings.Contains(orgID, "|") {
		// Loki's tenant.ExtractTenantIDFromHTTPRequest answer.
		http.Error(w, "multiple org IDs present", http.StatusUnauthorized)
		return
	}
	limits := p.publishedTenantLimitsForOrgID(orgID)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	data, err := yaml.Marshal(limits)
	if err != nil {
		// Loki answers its encoder's error text with http.Error; the proxy keeps the
		// shape and answers Loki's fixed text, the error goes to the log.
		p.writeErrorShapedCtx(r.Context(), w, http.StatusInternalServerError, lokiErrInternal, err, writeLokiHTTPError)
		return
	}
	_, _ = w.Write(data)
}

// handleDetectedLabels returns stream-level labels (similar to detected_fields but for stream labels).
func (p *Proxy) handleDetectedLabels(w http.ResponseWriter, r *http.Request) {
	// Loki answers this route from its index and the ingesters' label sets, without its delete requests (delete_tombstones.go).
	r = r.WithContext(withDeleteUnfilteredRoute(r.Context()))
	start := time.Now()
	if p.handleMultiTenantFanout(w, r, "detected_labels") {
		return
	}
	orgID := r.Header.Get("X-Scope-OrgID")
	nearNowTTL := metadataWindowTTL(r.FormValue("start"), r.FormValue("end"), p.endpointTTL("detected_labels"))
	cacheKey, detectedLabelsTTL, settled := p.settledReadCache("detected_labels", r, p.canonicalReadCacheKey("detected_labels", orgID, r), nearNowTTL)
	if cached, remaining, _, ok := p.endpointReadCacheEntry(r.Context(), "detected_labels", cacheKey); ok {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(cached)
		p.metrics.RecordRequest("detected_labels", http.StatusOK, time.Since(start))
		p.metrics.RecordCacheHit()
		if !settled && p.shouldRefreshLabelsInBackground(remaining, detectedLabelsTTL) {
			p.refreshDetectedLabelsCacheAsync(orgID, cacheKey, r.FormValue("query"), r.FormValue("start"), r.FormValue("end"), parseDetectedLineLimit(r), p.snapshotForwardedAuth(r))
		}
		return
	}
	p.metrics.RecordCacheMiss()

	r = p.withRequestScope(r)
	lineLimit := parseDetectedLineLimit(r)
	query, startRaw, endRaw := r.FormValue("query"), r.FormValue("start"), r.FormValue("end")
	// detectLabels marks a degraded answer: a settled one keeps the near-now
	// TTL then. Each read gets a mark of its own.
	detect := func(ctx context.Context) ([]map[string]interface{}, time.Duration, error) {
		var degraded *answerNearNowMark
		if settled {
			ctx, degraded = withAnswerNearNowMark(ctx)
		}
		// One count read answers when it can (detectLabelCardinalities); a
		// rejected count query and the cases it does not cover read the listing.
		labels, ok, err := p.detectLabelCardinalities(ctx, query, startRaw, endRaw, lineLimit)
		if err != nil && !isUpstreamQueryRejected(err) {
			return nil, 0, err
		}
		if err != nil || !ok {
			labels, _, err = p.detectLabels(ctx, query, startRaw, endRaw, lineLimit)
		}
		return labels, settledStoreTTL(detectedLabelsTTL, nearNowTTL, degraded), err
	}
	detectedLabelsPayload := func(detectedLabels interface{}) map[string]interface{} {
		return map[string]interface{}{
			"status":         "success",
			"data":           detectedLabels,
			"detectedLabels": detectedLabels,
			"limit":          lineLimit,
		}
	}
	lastAnswer := p.drilldownLastAnswerFor(r, "detected_labels", orgID)
	lastAnswer.atOnce = true
	var edge metadataEdgeAnswer
	if lastAnswer.ok {
		edge = p.serveDrilldownLastAnswer(w, r, r.Context(), lastAnswer, cacheKey, start, func(ctx context.Context) ([]byte, error) {
			readStart := time.Now()
			detectedLabels, ttl, err := detect(ctx)
			if err != nil {
				return nil, err
			}
			payload := detectedLabelsPayload(detectedLabels)
			body, err := json.Marshal(payload)
			if err != nil {
				return nil, err
			}
			p.setEndpointReadCacheWithTTL("detected_labels", cacheKey, body, ttl)
			p.storeDrilldownLastAnswer(lastAnswer, readStart, body)
			return body, nil
		})
	}
	if edge.served {
		return
	}
	var detectedLabels []map[string]interface{}
	storeTTL := detectedLabelsTTL
	err := edge.err
	if err == nil {
		detectedLabels, storeTTL, err = detect(r.Context())
	}
	if err != nil {
		if p.serveStaleReadCacheOnError(r.Context(), w, "detected_labels", cacheKey, start, err) {
			return
		}
		status := p.writeErr(w, r.Context(), err)
		p.metrics.RecordRequest("detected_labels", status, time.Since(start))
		return
	}

	payload := detectedLabelsPayload(detectedLabels)
	p.observeDrilldownWait(r.Context(), lastAnswer, start)
	p.storeAndWriteJSONAnswer(w, lastAnswer, start, "detected_labels", cacheKey, storeTTL, payload)
	p.metrics.RecordRequest("detected_labels", http.StatusOK, time.Since(start))
}

// handleWriteBlocked answers a request to the push route, which this
// read-only proxy does not serve. Loki's push accepts POST only: any other
// method is the router's bodyless 405, as Loki answers it. A POST would be an
// ingest, which the proxy cannot do and Loki's answers (204, or 400 for a
// body it cannot read) have no counterpart for, so it is answered 405 in the
// shape Loki writes its push errors in, with the reason.
func (p *Proxy) handleWriteBlocked(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		p.fail(w, r, lokierr.MethodNotAllowed())
		return
	}
	p.fail(w, r, lokierr.WriteNotSupported())
}

// --- Error / JSON helpers ---

// requestLogger wraps a handler with structured logging and route-aware metrics.

// pipelineBuildErrorPrefix starts the message of a stage Loki accepts when it
// parses a query and rejects when it builds the pipeline to run it (a line
// filter regexp or a template that does not compile, a repeated label name,
// an ip() pattern that does not parse). format_query only parses.
const pipelineBuildErrorPrefix = "parse error : stage '"

// formatQueryError is the parser's message for a query format_query rejects,
// or "" for one it answers. Loki's format_query parses the query and builds no
// pipeline, so the stage errors that only a pipeline build raises do not
// reject it.
func formatQueryError(query string) string {
	msg := validateLogQLSyntax(query)
	if strings.HasPrefix(msg, pipelineBuildErrorPrefix) {
		return ""
	}
	return msg
}

// patternRowsMemoryRetries is how many times a sampled pattern read VictoriaLogs refused for memory is sent again,
// each time with half the rows, and patternRowsMinRetryLimit the fewest rows such a read asks for: the floor
// patternBackendQueryLimit keeps a read at.
const (
	patternRowsMemoryRetries = 3
	patternRowsMinRetryLimit = 1000
)

// readPatternRows posts a sampled pattern read (the plain and the windowed reads of /patterns) and answers its
// response when VictoriaLogs answered it, with the row limit the answered read asked for. VictoriaLogs answers the
// limit with its newest rows, a sort that it refuses when the rows it would hold need more memory than it allows
// (#1821): such a read is sent again with half the rows, at most patternRowsMemoryRetries times and not below
// patternRowsMinRetryLimit rows, each refusal counted as the internal operation patterns_rows, outcome
// backend_memory_limit (outcome reduced when a smaller read is answered). A read of fewer rows mines fewer, newer
// lines. Any other failure, and a refusal past the last retry, is answered as the error it is (an
// *upstreamStatusError for an answer with a failure status).
func (p *Proxy) readPatternRows(ctx context.Context, endpoint string, params url.Values) (*http.Response, int, error) {
	limit, _ := strconv.Atoi(strings.TrimSpace(params.Get("limit")))
	if err := ctx.Err(); err != nil {
		// The request ended (its client went away, or a forward's budget ran out): nothing is sent. The call would
		// fail at once and still count as a VictoriaLogs call of the request, with an error line.
		return nil, limit, err
	}
	for attempt := 0; ; attempt++ {
		start := time.Now()
		resp, err := p.vlPost(ctx, endpoint, params)
		if err != nil {
			return nil, limit, err
		}
		if resp.StatusCode < http.StatusBadRequest {
			if attempt > 0 {
				p.observeInternalOperation(ctx, "patterns_rows", "reduced", time.Since(start))
			}
			return resp, limit, nil
		}
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		_ = resp.Body.Close()
		statusErr := p.redactedBackendStatusError("", resp.StatusCode, body)
		if !isVLMemoryLimit(statusErr) {
			return nil, limit, statusErr
		}
		p.observeInternalOperation(ctx, "patterns_rows", "backend_memory_limit", time.Since(start))
		if attempt >= patternRowsMemoryRetries || limit <= patternRowsMinRetryLimit || ctx.Err() != nil {
			return nil, limit, statusErr
		}
		limit = max(limit/2, patternRowsMinRetryLimit)
		params = cloneURLValues(params)
		params.Set("limit", strconv.Itoa(limit))
	}
}
