package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
)

func (p *Proxy) genericRecentLabelNames(ctx context.Context, original *http.Request, query, search string) ([]string, error) {
	// A generic listing must use the original bounds, outside both
	// the shared stream flight and its cache.
	params, paramErr := p.metadataQueryParams(ctx, relaxedFieldDetectionQuery(query), lokiLabelStartToVL(original.FormValue("start")), lokiLabelEndToVL(original.FormValue("end")), "", search)
	if paramErr != nil {
		return nil, paramErr
	}
	declared := p.snapshotDeclaredLabelFields()
	if p.labelTranslator.listsAliases() {
		declared = nil
	}
	return p.genericLabelNames(withNamesOnlyListing(ctx), params, declared)
}

// handleLabels returns label names.
// Loki: GET /loki/api/v1/labels?start=...&end=...
// VL:   GET /select/logsql/stream_field_names?query=*&start=...&end=...
//
//	fallback /select/logsql/field_names for older backends
func (p *Proxy) handleLabels(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	r = withWidenedLabelPoint(r, start)
	if p.handleMultiTenantFanout(w, r, "labels") {
		return
	}
	orgID := r.Header.Get("X-Scope-OrgID")
	original := r
	var scope []string
	recent := p.activeLabelWindow(r, start)
	if recent {
		if p.labelNamesActiveIndex {
			scope = []string{"@active-names-v1"}
			r = liveLabelRequest(r, start)
		} else {
			// The rounded metadata key could span either edge of the index.
			// A stale answer for another window cannot establish overlap.
			// One discriminator keeps the canonical key memo available
			// for a repeated GET with exactly the same bounds.
			scope = []string{"@bounded-names-v1:" + r.FormValue("start") + ":" + r.FormValue("end")}
		}
	}
	cacheKey := p.canonicalReadCacheKey("labels", orgID, r, scope...)

	labelsTTL := metadataWindowTTL(r.FormValue("start"), r.FormValue("end"), p.cacheTTLLabels)
	cached, remaining, serve, freshFetch := p.metadataCacheLookup("labels", cacheKey, labelsTTL, r)
	var proofKey string
	if !serve && recent && !p.labelNamesActiveIndex {
		var proven []byte
		proofKey, proven = p.recentLabelProof(r)
		if proven != nil {
			cached, serve = proven, true
		}
	}
	// The outer cache deliberately bypasses recent listings. Report the
	// outcome of the scoped metadata cache, including empty answers.
	if recent {
		reportRecentLabelCache(r.Context(), serve)
	}
	if serve {
		w.Header().Set("Content-Type", lokiJSONUTF8)
		_, _ = w.Write(cached)
		p.metrics.RecordRequest("labels", http.StatusOK, time.Since(start))
		p.metrics.RecordCacheHit()
		if !recent && !metadataListPayloadEmpty(cached) && p.shouldRefreshLabelsInBackground(remaining, labelsTTL) {
			p.refreshLabelsCacheAsync(orgID, cacheKey, r.FormValue("query"), r.FormValue("start"), r.FormValue("end"), p.labelSearchParam(r), p.snapshotForwardedAuth(r))
		}
		// An answer from the response cache still prefetches the hours the
		// next moved window needs, as a listing would.
		if p.prefetchLabelInventory(r, recent) {
			p.prefetchLabelsWindow(r)
		}
		if p.inventoryWarm != nil {
			p.noteInventoryWarmTenant(r, "", cached)
		}
		return
	}
	p.metrics.RecordCacheMiss()
	r = p.withRequestScope(r)

	search := p.labelSearchParam(r)

	// A near-now request past the freshness check also skips the short-lived
	// exact-window field-name caches, so the refetch reads the inventory.
	fetchCtx := freshFetchContext(r.Context(), freshFetch)
	// Drilldown tracks contained ranges by span and marks partial replies.
	// Keep the default short range discoverable by a later wider request.
	var drilldownScope []string
	if p.labelNamesActiveIndex {
		drilldownScope = []string{"@active-names-v1"}
	}
	lastAnswer := p.drilldownLastAnswerFor(r, "labels", orgID, drilldownScope...)
	query, startRaw, endRaw := r.FormValue("query"), r.FormValue("start"), r.FormValue("end")
	// answer lists the labels, stores the answer and returns it; a near-now
	// request may run it detached (serveMetadataEdge).
	answer := func(ctx context.Context) ([]byte, error) {
		// Join only inside the actual fetch. A request with a prior
		// response keeps its original deadline for serving that response.
		if proofKey != "" {
			finish, body := p.observeLabelWindow(ctx, proofKey, startRaw, endRaw)
			if finish != nil {
				defer finish()
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if body != nil {
				reportRecentLabelCache(ctx, true)
				return body, nil
			}
		}
		listing := &activeLabelListing{at: start}
		if recent {
			ctx = context.WithValue(ctx, activeLabelListingKey{}, listing)
		}
		labels, started, err := p.syncFetchStringsAt(ctx, cacheKey, func() ([]string, error) {
			return p.fetchScopedLabelNames(ctx, query, startRaw, endRaw, search, !freshFetch && !recent)
		})
		fallback := errors.Is(err, errLiveNamesUnavailable)
		if fallback {
			labels, err = p.genericRecentLabelNames(ctx, original, query, search)
		}
		if err != nil {
			return nil, err
		}

		labels = p.lokiLabelListing(ctx, labels)
		// Loki answers label names sorted, as the cached answer is; VictoriaLogs
		// orders its listing by hits.
		sort.Strings(labels)

		// The fetch above covers the full requested [start, end] range, so this first
		// response is already complete; no follow-up refresh is needed.
		result := lokiLabelsResponse(labels)
		if fallback {
			return result, nil
		}
		p.storeLabelsCache("labels", cacheKey, labels, labelsTTL)
		p.storeRecentLabelProof(proofKey, listing, result, labelsTTL)
		p.recordMetadataEdgeRead(cacheKey, started)
		p.storeDrilldownLastAnswer(lastAnswer, started, result)
		return result, nil
	}
	var err error
	edge := p.serveDrilldownLastAnswer(w, r, fetchCtx, lastAnswer, cacheKey, start, answer)
	if edge.served {
		return
	}
	err = edge.err
	if freshFetch && err == nil {
		edge = p.serveMetadataEdge(w, r, fetchCtx, "labels", cacheKey, start, answer)
		if edge.served {
			return
		}
		err = edge.err
	}
	var result []byte
	if err == nil {
		result, err = answer(fetchCtx)
	}
	if err != nil {
		// Last known-good full-range answer, if any; otherwise the error, never a
		// capped partial list.
		if p.serveStaleReadCacheOnError(r.Context(), w, "labels", cacheKey, start, err) {
			return
		}
		status := p.writeErr(w, r.Context(), err)
		p.metrics.RecordRequest("labels", status, time.Since(start))
		return
	}
	p.observeMetadataEdgeWait(fetchCtx, freshFetch, start)
	p.observeDrilldownWait(fetchCtx, lastAnswer, start)
	w.Header().Set("Content-Type", lokiJSONUTF8)
	w.Write(result)
	p.metrics.RecordRequest("labels", http.StatusOK, time.Since(start))
	if p.inventoryWarm != nil {
		p.noteInventoryWarmTenant(r, "", result)
	}
}

// handleLabelValues returns values for a specific label.
// Loki: GET /loki/api/v1/label/{name}/values?start=...&end=...
// VL:   GET /select/logsql/stream_field_values?query=*&field={name}&start=...&end=...
//
//	fallback /select/logsql/field_values for older backends
func (p *Proxy) handleLabelValues(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	// Extract label name from URL: /loki/api/v1/label/{name}/values
	path := r.URL.Path
	parts := strings.Split(path, "/")
	if len(parts) < 7 || parts[6] != "values" {
		p.fail(w, r, lokierr.NotFound())
		return
	}
	labelName := parts[5]
	if strings.Contains(r.Header.Get("X-Scope-OrgID"), "|") && labelName == "__tenant_id__" {
		values := splitMultiTenantOrgIDs(r.Header.Get("X-Scope-OrgID"))
		result := lokiLabelsResponse(values)
		w.Header().Set("Content-Type", lokiJSONUTF8)
		_, _ = w.Write(result)
		p.metrics.RecordRequest("label_values", http.StatusOK, time.Since(start))
		return
	}
	if p.handleMultiTenantFanout(w, r, "label_values") {
		return
	}
	if labelName == detectedLevelLabel {
		p.handleDetectedLevelLabelValues(w, r, start)
		return
	}
	orgID := r.Header.Get("X-Scope-OrgID")
	cacheKey := p.canonicalReadCacheKey("label_values", orgID, r, labelName)
	rawQuery := r.FormValue("query")
	rawLimit := r.FormValue("limit")
	rawOffset := r.FormValue("offset")
	search := r.FormValue("search")
	if strings.TrimSpace(search) == "" {
		search = r.FormValue("q")
	}
	if !p.labelBrowseExtensions() {
		rawLimit, rawOffset, search = "", "", ""
	}
	offset := parseNonNegativeInt(rawOffset, 0)
	// Loki answers /label/{name}/values with every value it knows. The browse
	// window (limit, offset, search) is a proxy extension, so only a request
	// that asks for one gets one: -label-values-hot-limit sizes the indexed
	// browse cache, it never truncates a plain Loki request.
	browseWindow := strings.TrimSpace(rawLimit) != "" || strings.TrimSpace(search) != "" || offset > 0
	limit := p.limits().EntriesPerQuery
	if browseWindow {
		limit = p.defaultLabelValuesLimit(rawLimit)
	}

	labelValuesTTL := metadataWindowTTL(r.FormValue("start"), r.FormValue("end"), p.cacheTTLLabelValues)
	cached, remaining, serve, freshFetch := p.metadataCacheLookup("label_values", cacheKey, labelValuesTTL, r)
	if serve {
		p.serveLabelValuesCacheHit(w, r, start, cached, remaining, labelValuesTTL, cacheKey, labelName, rawLimit, search)
		return
	}
	p.metrics.RecordCacheMiss()
	r = p.withRequestScope(r)

	// A request that bypassed a stale near-now hit skips the hot index shortcut
	// (the index only knows values an earlier fetch saw) and the short-lived
	// exact-window field-name cache.
	fetchCtx := freshFetchContext(r.Context(), freshFetch)
	if !freshFetch && browseWindow && p.labelValuesBrowseMode(rawQuery) &&
		p.serveIndexedLabelValues(w, start, p.scopedIndexOrg(r, orgID), cacheKey, labelName, search, offset, limit, labelValuesTTL) {
		return
	}

	indexOrg := p.scopedIndexOrg(r, orgID)
	lastAnswer := p.drilldownLastAnswerFor(r, "label_values", orgID, labelName)
	startRaw, endRaw := r.FormValue("start"), r.FormValue("end")
	responseCap := p.labelValuesMaxResponseBytes(orgID)
	// answer lists the values, stores the answer and returns it; a near-now
	// request may run it detached (serveMetadataEdge).
	answer := func(ctx context.Context) ([]byte, error) {
		// Loki's querier fails a response above grpc_server_max_send_msg_size; the
		// proxy stops reading VictoriaLogs at -label-values-max-response-bytes.
		valuesCtx := withLabelValuesResponseCap(ctx, responseCap)
		values, started, err := p.syncFetchStringsAt(valuesCtx, cacheKey, func() ([]string, error) {
			if labelName == "service_name" {
				// service_name comes from its discovery path, not the generic listing.
				return p.serviceNameValues(valuesCtx, rawQuery, lokiLabelStartToVL(startRaw), lokiLabelEndToVL(endRaw))
			}
			return p.fetchScopedLabelValues(valuesCtx, labelName, rawQuery, startRaw, endRaw, rawLimit, search)
		})
		if err != nil {
			return nil, err
		}

		p.updateLabelValuesIndex(indexOrg, labelName, values)
		if browseWindow {
			values = p.labelValuesBrowseWindow(values, indexOrg, labelName, rawQuery, search, offset, limit)
		}

		result := lokiLabelsResponse(values)
		p.setMetadataListCache("label_values", cacheKey, result, len(values), labelValuesTTL)
		p.recordMetadataEdgeRead(cacheKey, started)
		p.storeDrilldownLastAnswer(lastAnswer, started, result)
		return result, nil
	}
	var err error
	edge := p.serveDrilldownLastAnswer(w, r, fetchCtx, lastAnswer, cacheKey, start, answer)
	if edge.served {
		return
	}
	err = edge.err
	if freshFetch && err == nil {
		edge = p.serveMetadataEdge(w, r, fetchCtx, "label_values", cacheKey, start, answer)
		if edge.served {
			return
		}
		err = edge.err
	}
	var result []byte
	if err == nil {
		result, err = answer(fetchCtx)
	}
	if err != nil {
		// Last known-good full-range answer, if any; otherwise the error. A
		// response over its size limit is answered with the limit error.
		if (labelName == "service_name" || !isLabelValuesResponseTooLarge(err)) && p.serveStaleReadCacheOnError(r.Context(), w, "label_values", cacheKey, start, err) {
			return
		}
		status := p.writeErr(w, r.Context(), err)
		p.metrics.RecordRequest("label_values", status, time.Since(start))
		return
	}
	p.observeMetadataEdgeWait(fetchCtx, freshFetch, start)
	p.observeDrilldownWait(fetchCtx, lastAnswer, start)
	w.Header().Set("Content-Type", lokiJSONUTF8)
	w.Write(result)
	p.metrics.RecordRequest("label_values", http.StatusOK, time.Since(start))
	if p.inventoryWarm != nil {
		p.noteInventoryWarmTenant(r, labelName, result)
	}
}

// labelValuesBrowseWindow applies a request's browse window (limit, offset,
// search) to values: from the hot values index in browse mode, otherwise by
// windowing the listing. service_name is windowed only in browse mode.
func (p *Proxy) labelValuesBrowseWindow(values []string, indexOrg, labelName, rawQuery, search string, offset, limit int) []string {
	browseMode := p.labelValuesBrowseMode(rawQuery)
	if labelName == "service_name" && !browseMode {
		return values
	}
	if indexedValues, ok := p.selectLabelValuesFromIndex(indexOrg, labelName, search, offset, limit); browseMode && ok {
		return indexedValues
	}
	return selectLabelValuesWindow(values, search, offset, limit, p.limits().EntriesPerQuery)
}

// freshFetchContext makes a refetch that replaces a stale near-now hit skip the
// short-lived exact-window field-name caches.
func freshFetchContext(ctx context.Context, fresh bool) context.Context {
	if !fresh {
		return ctx
	}
	return context.WithValue(ctx, labelCacheBypassKey{}, true)
}

// serveIndexedLabelValues answers a browse-window request from the hot values
// index when it can, and reports whether it did.
func (p *Proxy) serveIndexedLabelValues(w http.ResponseWriter, start time.Time, indexOrg, cacheKey, labelName, search string, offset, limit int, ttl time.Duration) bool {
	indexedValues, ok := p.selectLabelValuesFromIndex(indexOrg, labelName, search, offset, limit)
	if !ok {
		return false
	}
	result := lokiLabelsResponse(indexedValues)
	p.setMetadataListCache("label_values", cacheKey, result, len(indexedValues), ttl)
	w.Header().Set("Content-Type", lokiJSONUTF8)
	w.Write(result)
	p.metrics.RecordRequest("label_values", http.StatusOK, time.Since(start))
	return true
}

// serveLabelValuesCacheHit writes a cached /label/{name}/values answer and, once
// the entry is past the refresh threshold, schedules the background refresh.
func (p *Proxy) serveLabelValuesCacheHit(w http.ResponseWriter, r *http.Request, start time.Time, cached []byte, remaining, ttl time.Duration, cacheKey, labelName, rawLimit, search string) {
	w.Header().Set("Content-Type", lokiJSONUTF8)
	_, _ = w.Write(cached)
	p.metrics.RecordRequest("label_values", http.StatusOK, time.Since(start))
	p.metrics.RecordCacheHit()
	if p.inventoryWarm != nil {
		p.noteInventoryWarmTenant(r, labelName, cached)
	}
	if !metadataListPayloadEmpty(cached) && p.shouldRefreshLabelsInBackground(remaining, ttl) {
		p.refreshLabelValuesCacheAsync(
			r.Header.Get("X-Scope-OrgID"),
			cacheKey,
			labelName,
			r.FormValue("query"),
			r.FormValue("start"),
			r.FormValue("end"),
			rawLimit,
			search,
			p.snapshotForwardedAuth(r),
		)
	}
}

// handleDetectedLevelLabelValues answers /label/detected_level/values like
// Loki: the per-entry detected_level is not indexed, so only a detected_level
// stream label (a VictoriaLogs stream field) has values, and without one Loki
// answers success with no data. The level column is never consulted.
func (p *Proxy) handleDetectedLevelLabelValues(w http.ResponseWriter, r *http.Request, start time.Time) {
	orgID := r.Header.Get("X-Scope-OrgID")
	cacheKey := p.canonicalReadCacheKey("label_values", orgID, r, detectedLevelLabel)
	ttl := metadataWindowTTL(r.FormValue("start"), r.FormValue("end"), p.cacheTTLLabelValues)
	if cached, _, serve, _ := p.metadataCacheLookup("label_values", cacheKey, ttl, r); serve {
		w.Header().Set("Content-Type", lokiJSONUTF8)
		_, _ = w.Write(cached)
		p.metrics.RecordRequest("label_values", http.StatusOK, time.Since(start))
		p.metrics.RecordCacheHit()
		return
	}
	p.metrics.RecordCacheMiss()
	r = p.withRequestScope(r)
	var values []string
	if p.supportsStreamMetadataEndpoints() {
		for _, candidate := range metadataQueryCandidates(r.FormValue("query")) {
			params, err := p.metadataQueryParams(r.Context(), candidate, lokiLabelStartToVL(r.FormValue("start")), lokiLabelEndToVL(r.FormValue("end")), p.labelLimitParam(r), "")
			if err != nil {
				status := p.fail(w, r, queryRefusal(err))
				p.metrics.RecordRequest("label_values", status, time.Since(start))
				return
			}
			params.Set("field", detectedLevelLabel)
			candidateValues, err := p.fetchVLFieldValues(r.Context(), "/select/logsql/stream_field_values", params)
			if err != nil {
				status := p.writeErr(w, r.Context(), err)
				p.metrics.RecordRequest("label_values", status, time.Since(start))
				return
			}
			// Like fetchScopedLabelValues: the first candidate that answers
			// wins, so a relaxed candidate never replaces a narrower answer.
			if len(candidateValues) > 0 {
				values = candidateValues
				break
			}
		}
	}
	// Loki returns label values sorted, as fetchPreferredLabelValues does for
	// every other label.
	sort.Strings(values)
	w.Header().Set("Content-Type", lokiJSONUTF8)
	if len(values) == 0 {
		// Loki's answer for a label it does not index. It costs one
		// stream_field_values call, and caching it would hide a
		// detected_level stream that has just been written, so the empty
		// answer is not cached even for the negative TTL.
		_, _ = w.Write([]byte(`{"status":"success"}`))
	} else {
		body := lokiLabelsResponse(values)
		p.setMetadataListCache("label_values", cacheKey, body, len(values),
			metadataWindowTTL(r.FormValue("start"), r.FormValue("end"), p.cacheTTLLabelValues))
		_, _ = w.Write(body)
	}
	p.metrics.RecordRequest("label_values", http.StatusOK, time.Since(start))
}

// metadataNegativeCacheTTL is the floor of the TTL for an empty /labels or
// /label/{name}/values answer (and an empty VictoriaLogs field-name list). It
// absorbs repeated polling of idle tenants or selectors without data (Grafana
// autocomplete) without full-range backend scans on every request, while data
// that arrives later becomes visible within this TTL. The TTL actually used is
// effectiveMetadataNegativeTTL.
const metadataNegativeCacheTTL = 30 * time.Second

// effectiveMetadataNegativeTTL returns max(metadataNegativeCacheTTL, minimums).
// Callers pass the disk minimum write TTL (-disk-cache-min-ttl) and the peer
// write-through minimum TTL (-peer-write-through-min-ttl). Both gates are
// inclusive, so an empty answer with this TTL goes through the same write paths
// as a non-empty one and overwrites an earlier non-empty copy of the key in
// memory, on disk and on the owner peer. A shorter TTL would be skipped by those
// tiers, and their older non-empty copy would be served again once the empty
// entry expired.
func effectiveMetadataNegativeTTL(minimums ...time.Duration) time.Duration {
	ttl := metadataNegativeCacheTTL
	for _, minimum := range minimums {
		if minimum > ttl {
			ttl = minimum
		}
	}
	return ttl
}

// metadataNegativeTTL returns the TTL for empty label lists derived at
// construction, or the floor for a Proxy built without New.
func (p *Proxy) metadataNegativeTTL() time.Duration {
	if p == nil || p.metadataNegativeCacheTTL <= 0 {
		return metadataNegativeCacheTTL
	}
	return p.metadataNegativeCacheTTL
}

// setMetadataListCache caches a /labels or /label/{name}/values response body
// holding n items through the endpoint's normal write path: for ttl when
// non-empty, for the negative TTL (metadataNegativeTTL) when empty.
func (p *Proxy) setMetadataListCache(endpoint, cacheKey string, body []byte, n int, ttl time.Duration) {
	if n == 0 {
		ttl = p.metadataNegativeTTL()
	}
	p.setEndpointReadCacheWithTTL(endpoint, cacheKey, body, ttl)
}

// metadataListPayloadEmpty reports whether a Loki label-list body carries no
// items (status alone, or legacy empty arrays and null). Negative entries are short-lived
// and are never refreshed in the background.
func metadataListPayloadEmpty(body []byte) bool {
	if len(body) > 64 {
		return false
	}
	return string(bytes.TrimSpace(body)) == emptyLokiLabels || bytes.Contains(body, []byte(`"data":[]`)) || bytes.Contains(body, []byte(`"data":null`))
}

// handleSeries returns stream/series metadata.
// Loki: GET /loki/api/v1/series?match[]={...}&start=...&end=...
// VL:   GET /select/logsql/streams?query={...}&start=...&end=...
//
// The answer is the union of every match[] (and match) selector; see
// series_union.go.
func (p *Proxy) handleSeries(w http.ResponseWriter, r *http.Request) {
	// Loki answers this route from its index and the ingesters' label sets, without its delete requests; its stream
	// listing reads /select/logsql/query, which would carry the tombstones unmarked (delete_tombstones.go).
	r = r.WithContext(withDeleteUnfilteredRoute(r.Context()))
	start := time.Now()
	if p.handleMultiTenantFanout(w, r, "series") {
		return
	}
	r = p.withRequestScope(r)
	query, err := p.seriesUnionQuery(r.Context(), seriesMatchGroups(r))
	if err != nil {
		status := p.fail(w, r, queryRefusal(err))
		p.metrics.RecordRequest("series", status, time.Since(start))
		return
	}

	params := url.Values{}
	params.Set("query", query)
	startRaw := r.FormValue("start")
	endRaw := r.FormValue("end")
	// Apply the default-lookback guard via the shared helper so /series stays
	// in lockstep with /labels and /label/{name}/values. See
	// applyDefaultMetadataLookback for semantics.
	startRaw, endRaw = applyDefaultMetadataLookback(startRaw, endRaw, p.metadataDefaultLookback)
	if startRaw != "" {
		params.Set("start", startRaw)
	}
	if endRaw != "" {
		params.Set("end", endRaw)
	}

	limit := int64(p.seriesMaxResponseBytes(r.Header.Get("X-Scope-OrgID")))
	// Identical requests in flight share one VictoriaLogs read and one answer; a
	// request under another bound never shares it.
	coalKey := p.nativeCoalescerKey("series", r.Context(), params) + ":cap:" + strconv.FormatInt(limit, 10) + ":scope:" + p.contextScopeFingerprint(r.Context())
	status, _, _, value, err := p.coalescer.DoValueWithGuardCtx(r.Context(), coalKey, p.breaker.Allow, func(callCtx context.Context) (*http.Response, error) {
		answer, err := p.seriesAnswerFor(callCtx, params, limit)
		if err != nil {
			return nil, err
		}
		return &http.Response{StatusCode: answer.status, Body: answer}, nil
	})
	if errors.Is(err, mw.ErrGuardRejected) {
		err = errBreakerOpen
	}
	answer, _ := value.(*seriesAnswer)
	if err == nil && answer == nil {
		err = errors.New("series answer missing")
	}
	if err != nil {
		httpStatus := p.writeErr(w, r.Context(), err)
		p.metrics.RecordRequest("series", httpStatus, time.Since(start))
		return
	}

	// Propagate VL error status
	if status >= 400 {
		code := p.writeBackendError(w, r.Context(), status, answer.body)
		p.metrics.RecordRequest("series", code, time.Since(start))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(answer.body)
	p.metrics.RecordRequest("series", http.StatusOK, time.Since(start))
}

// handleIndexStats returns index statistics from one VictoriaLogs stats row.
// Loki: GET /loki/api/v1/index/stats?query={...}&start=...&end=...
// Response: {"streams":N, "chunks":N, "entries":N, "bytes":N}
func (p *Proxy) handleIndexStats(w http.ResponseWriter, r *http.Request) {
	// Loki answers this route without its delete requests (delete_tombstones.go).
	r = r.WithContext(withDeleteUnfilteredRoute(r.Context()))
	start := time.Now()
	if p.handleMultiTenantFanout(w, r, "index_stats") {
		return
	}
	orgID := r.Header.Get("X-Scope-OrgID")
	cacheKey, indexStatsTTL, _ := p.settledReadCache("index_stats", r, p.canonicalReadCacheKey("index_stats", orgID, r), p.endpointTTL("index_stats"))
	if cached, _, _, ok := p.endpointReadCacheEntry(r.Context(), "index_stats", cacheKey); ok {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(cached)
		p.metrics.RecordRequest("index_stats", http.StatusOK, time.Since(start))
		p.metrics.RecordCacheHit()
		return
	}
	p.metrics.RecordCacheMiss()

	r = p.withRequestScope(r)
	// Loki reads index/stats over its range window (registry
	// quality/index-stats-default-window): a missing start or end is the
	// last hour, never all of VictoriaLogs' retention.
	qStart, qEnd := r.FormValue("start"), r.FormValue("end")
	if strings.TrimSpace(qStart) == "" || strings.TrimSpace(qEnd) == "" {
		if s, e, ok := lokiRangeBounds(r, time.Now()); ok {
			if strings.TrimSpace(qStart) == "" {
				qStart = strconv.FormatInt(s.UnixNano(), 10)
			}
			if strings.TrimSpace(qEnd) == "" {
				qEnd = strconv.FormatInt(e.UnixNano(), 10)
			}
		}
	}
	query := r.FormValue("query")
	lastAnswer := p.drilldownLastAnswerFor(r, "index_stats", orgID)
	var edge metadataEdgeAnswer
	if lastAnswer.ok {
		edge = p.serveDrilldownLastAnswer(w, r, r.Context(), lastAnswer, cacheKey, start, func(ctx context.Context) ([]byte, error) {
			readStart := time.Now()
			result, err := p.computeIndexStatsResult(ctx, query, qStart, qEnd)
			if err != nil {
				return nil, err
			}
			p.setEndpointReadCacheWithTTL("index_stats", cacheKey, result, indexStatsTTL)
			p.storeDrilldownLastAnswer(lastAnswer, readStart, result)
			return result, nil
		})
	}
	if edge.served {
		return
	}
	var result []byte
	err := edge.err
	if err == nil {
		result, err = p.computeIndexStatsResult(r.Context(), query, qStart, qEnd)
	}
	if err != nil {
		if p.serveStaleReadCacheOnError(r.Context(), w, "index_stats", cacheKey, start, err) {
			return
		}
		status := p.writeErr(w, r.Context(), err)
		p.metrics.RecordRequest("index_stats", status, time.Since(start))
		return
	}
	p.setEndpointReadCacheWithTTL("index_stats", cacheKey, result, indexStatsTTL)
	p.storeDrilldownLastAnswer(lastAnswer, start, result)
	p.observeDrilldownWait(r.Context(), lastAnswer, start)
	w.Header().Set("Content-Type", "application/json")
	w.Write(result)
	p.metrics.RecordRequest("index_stats", http.StatusOK, time.Since(start))
}

func (p *Proxy) computeIndexStatsResult(ctx context.Context, query, start, end string) ([]byte, error) {
	if query == "" {
		query = "*"
	}
	logsqlQuery, err := p.translateQueryWithContext(ctx, query)
	if err != nil {
		return nil, err
	}

	// Loki counts the entries and streams of the requested window. One stats
	// row over that window gives both; /select/logsql/hits widened the window
	// to whole buckets and counted no streams. VictoriaLogs has no chunks and
	// no ingested-bytes accounting, so chunks is the stream count and bytes an
	// estimate of 100 bytes per entry, as before.
	//
	// Loki's streams and entries are estimates read from chunk metadata: a
	// chunk that straddles the window adds its entries pro rata by time, and the
	// ingester, store, 24h-split and results-cache answers are summed without
	// deduplication (registry quality/index-stats-loki-chunk-accounting). The counts here are exact; they
	// equal Loki's when each chunk lies inside the window and is counted once.
	//
	// count_uniq_hash keeps one 64-bit hash per stream instead of the stream id
	// itself: at millions of streams over a week count_uniq cost about 3x the
	// CPU and 4.6x the peak memory of the old hits call, count_uniq_hash about
	// 2x and 1.8x. Identical concurrent requests share one VictoriaLogs call.
	params := url.Values{}
	params.Set("query", logsqlQuery+" | stats count() entries, count_uniq_hash(_stream_id) streams")
	if s := start; s != "" {
		params.Set("start", formatVLTimestamp(s))
	}
	if e := end; e != "" {
		params.Set("end", formatVLTimestamp(e))
	}

	status, body, err := p.vlPostCoalesced(ctx, "index_stats:"+getOrgID(ctx)+":"+params.Encode(), "/select/logsql/query", params)
	if err != nil {
		return nil, err
	}
	if status >= http.StatusBadRequest {
		return nil, p.redactedBackendStatusError("", status, body)
	}

	var row struct {
		Entries string `json:"entries"`
		Streams string `json:"streams"`
	}
	if line := bytes.TrimSpace(body); len(line) > 0 {
		if err := json.Unmarshal(line, &row); err != nil {
			return nil, fmt.Errorf("decode index stats: %w", err)
		}
	}
	entries, _ := strconv.ParseInt(row.Entries, 10, 64)
	streams, _ := strconv.ParseInt(row.Streams, 10, 64)
	result := []byte(fmt.Sprintf(`{"streams":%d,"chunks":%d,"bytes":%d,"entries":%d}`, streams, streams, entries*100, entries))
	return result, nil
}

func (p *Proxy) resolveTargetLabelFields(ctx context.Context, targetLabels string, params url.Values) []string {
	fields := splitTargetLabels(targetLabels)
	if len(fields) == 0 {
		return nil
	}
	lt := p.labelsFor(ctx)

	var (
		available []string
		fetchErr  error
	)

	needsInventory := false
	if p.labelTranslator != nil && p.labelTranslator.style == LabelStyleUnderscores {
		for _, field := range fields {
			translated := lt.ToVL(field)
			if translated == strings.TrimSpace(field) && strings.Contains(field, "_") {
				needsInventory = true
				break
			}
		}
	}

	if needsInventory {
		lookup := url.Values{}
		for _, key := range []string{"query", "start", "end"} {
			if value := strings.TrimSpace(params.Get(key)); value != "" {
				lookup.Set(key, value)
			}
		}
		available, fetchErr = p.fetchPreferredLabelNamesCached(ctx, lookup)
		if fetchErr != nil {
			p.log.Debug("target label inventory lookup failed; falling back to direct mapping", "error", fetchErr)
		}
	}

	if len(available) == 0 {
		available = p.snapshotDeclaredLabelFields()
	}
	available = appendUniqueStrings(available, p.snapshotDeclaredLabelFields()...)

	resolved := make([]string, 0, len(fields))
	for _, field := range fields {
		name := strings.TrimSpace(field)
		if name == "" {
			continue
		}
		mapped := lt.ToVL(name)
		if len(available) > 0 {
			candidates := lt.ResolveLabelCandidates(name, available)
			if len(candidates.candidates) > 0 {
				if candidates.ambiguous {
					p.log.Debug("ambiguous label alias for targetLabels; using first candidate",
						"label", name,
						"candidate_count", len(candidates.candidates),
					)
				}
				mapped = candidates.candidates[0]
			}
		}
		resolved = appendUniqueStrings(resolved, mapped)
		// For underscore proxy: when a label is a known OTel semantic convention
		// (e.g. service_name → service.name via knownUnderscoreToDot), also query
		// the underscore form as a fallback. Loki-push data stores stream labels
		// under underscore names; OTel data uses dotted names. VL returns hits for
		// whichever field exists; TranslateLabelsMap coalesces by preferring the
		// non-empty value. Applies only to knownUnderscoreToDot entries — not to
		// custom fields resolved via inventory (those are stored as dotted OTel).
		if p.labelTranslator != nil && p.labelTranslator.style == LabelStyleUnderscores {
			if _, isKnownOTel := knownUnderscoreToDot[name]; isKnownOTel {
				// When OTel translation is enabled, the primary form is dotted;
				// add the underscore form as a fallback for Loki-push data.
				// When disabled, ToVL already returns the underscore form — skip.
				if p.labelTranslator.translateOTel {
					resolved = appendUniqueStrings(resolved, name)
				}
			}
		}
	}
	return resolved
}

// detectedFieldsPayload is the detected_fields answer for fields. Loki sets
// its limit only when it lists a field (registry semantics/detected-fields-empty-answer), and its JSON omits an empty
// list and a zero limit, so an answer without fields carries no limit.
func detectedFieldsPayload(fields []map[string]interface{}) map[string]interface{} {
	if fields == nil {
		fields = []map[string]interface{}{}
	}
	payload := map[string]interface{}{
		"status": "success",
		"data":   fields,
		"fields": fields,
	}
	if len(fields) > 0 {
		// Loki returns 1000 here regardless of the requested line_limit.
		// Drilldown reads this value and displays it as "Fields N" in the UI.
		// Echoing the requested line_limit causes "Fields 5,951" etc. to appear.
		payload["limit"] = 1000
	}
	return payload
}

// handleDetectedFields returns detected field names.
func (p *Proxy) handleDetectedFields(w http.ResponseWriter, r *http.Request) {
	// Loki reads this route through its log select, so its delete requests filter every line (delete_tombstones.go).
	r = r.WithContext(withDeleteFilteredListings(r.Context()))
	start := time.Now()
	if p.handleMultiTenantFanout(w, r, "detected_fields") {
		return
	}
	orgID := r.Header.Get("X-Scope-OrgID")
	lineLimit := p.detectedFieldsLineLimit(r)
	// A settled answer is kept longer under a fenced key and never refreshed
	// in the background: its window no longer changes. An answer built after
	// the scan budget ran out keeps the near-now TTL.
	nearNowTTL := metadataWindowTTL(r.FormValue("start"), r.FormValue("end"), p.endpointTTL("detected_fields"))
	cacheKey, detectedFieldsTTL, settled := p.settledReadCache("detected_fields", r, p.canonicalReadCacheKey("detected_fields", orgID, r), nearNowTTL)
	if cached, remaining, _, ok := p.endpointReadCacheEntry(r.Context(), "detected_fields", cacheKey); ok {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(cached)
		p.metrics.RecordRequest("detected_fields", http.StatusOK, time.Since(start))
		p.metrics.RecordCacheHit()
		if !settled && p.shouldRefreshLabelsInBackground(remaining, detectedFieldsTTL) {
			p.refreshDetectedFieldsCacheAsync(orgID, cacheKey, r.FormValue("query"), r.FormValue("start"), r.FormValue("end"), lineLimit, p.snapshotForwardedAuth(r))
		}
		return
	}
	p.metrics.RecordCacheMiss()

	r = p.withRequestScope(r)
	query, startRaw, endRaw := r.FormValue("query"), r.FormValue("start"), r.FormValue("end")
	// detectedFieldsFor reads the fields of the window. Bound the slow
	// log-scan path so a single Drilldown panel never blocks past
	// drilldownScanTimeout. A cancelled request, a call that hit
	// -backend-timeout and any other failed call are errors, as on every
	// other route.
	// It returns the answer, the TTL to keep it for and whether the scan
	// budget cut it: such an answer lists what was found (possibly nothing),
	// is never kept by any cache, and is answered with Loki's warnings field
	// (drilldownPartialWarning), never as a complete, silent empty list
	// (detectedFieldsPartial).
	detectedFieldsFor := func(ctx context.Context) (any, time.Duration, bool, error) {
		scanCtx, scanCancel := p.withDrilldownScanTimeout(ctx)
		defer scanCancel()
		fields, _, err := p.detectFields(scanCtx, query, startRaw, endRaw, lineLimit)
		// detectFields can also answer an empty success once the deadline cut its
		// scan (a transport error on the strict candidate), so the deadline is
		// read from the scan context itself.
		scanTimedOut := errors.Is(scanCtx.Err(), context.DeadlineExceeded)
		if err != nil {
			if !drilldownScanBudgetSpent(ctx, scanCtx, err) {
				return nil, 0, false, err
			}
			p.observeInternalOperation(ctx, "drilldown_scan_timeout", "detected_fields_handler", 0)
			fields = nil
			scanTimedOut = true
		}
		ttl := detectedFieldsTTL
		if scanTimedOut {
			keepAnswerNearNow(ctx)
			ttl = nearNowTTL
		}
		// Loki lists only the fields of the lines the query itself returns: a query that matches
		// no line, or only lines without fields, has no fields. Only a scan that
		// ran out of time in an index-enriched metadata profile falls back to a
		// native-only lookup on the bare stream selector.
		if len(fields) == 0 && scanTimedOut && !p.fieldsSampleOnly(ctx) {
			if relaxed := relaxedFieldDetectionQuery(query); relaxed != "" && relaxed != query {
				if relaxedFields, _ := p.detectFieldsNativeOnly(ctx, relaxed, startRaw, endRaw); len(relaxedFields) > 0 {
					fields = relaxedFields
				}
			}
		}
		return detectedFieldsPayload(fields), ttl, scanTimedOut, nil
	}
	lastAnswer := p.drilldownLastAnswerFor(r, "detected_fields", orgID)
	var edge metadataEdgeAnswer
	if lastAnswer.ok {
		edge = p.serveDrilldownLastAnswer(w, r, r.Context(), lastAnswer, cacheKey, start, func(ctx context.Context) ([]byte, error) {
			readStart := time.Now()
			payload, ttl, partial, err := detectedFieldsFor(ctx)
			if err != nil {
				return nil, err
			}
			body, err := json.Marshal(payload)
			if err != nil {
				return nil, err
			}
			if partial {
				return nil, detectedFieldsPartial{body: withLokiWarning(body, drilldownPartialWarning)}
			}
			p.setEndpointReadCacheWithTTL("detected_fields", cacheKey, body, ttl)
			p.storeDrilldownLastAnswer(lastAnswer, readStart, body)
			return body, nil
		})
	}
	if edge.served {
		return
	}
	var payload any
	storeTTL := detectedFieldsTTL
	partial := false
	err := edge.err
	if err == nil {
		payload, storeTTL, partial, err = detectedFieldsFor(r.Context())
	}
	if err == nil && partial {
		p.writeDetectedFieldsPartial(w, r.Context(), cacheKey, start, payload)
		return
	}
	if err != nil {
		if p.serveStaleReadCacheOnError(r.Context(), w, "detected_fields", cacheKey, start, err) {
			return
		}
		status := p.writeErr(w, r.Context(), err)
		p.metrics.RecordRequest("detected_fields", status, time.Since(start))
		return
	}
	p.observeDrilldownWait(r.Context(), lastAnswer, start)
	p.storeAndWriteJSONAnswer(w, lastAnswer, start, "detected_fields", cacheKey, storeTTL, payload)
	p.metrics.RecordRequest("detected_fields", http.StatusOK, time.Since(start))
}

// detectedFieldsPartial is a detected_fields answer cut by the Drilldown scan
// budget (-drilldown-scan-timeout): the fields of what was read, with Loki's
// warnings field. It is never kept by a cache; as an error it keeps a
// detached read from storing it.
type detectedFieldsPartial struct {
	body []byte
}

func (e detectedFieldsPartial) Error() string {
	return "detected fields scan cut by -drilldown-scan-timeout"
}

// writeDetectedFieldsPartial answers a request whose scan the budget cut: the
// complete answer of the same window kept earlier when one exists (served
// stale, as after a backend failure), else the partial answer with Loki's
// warnings field. Both carry X-Proxy-Stale-Response, so no cache keeps them.
func (p *Proxy) writeDetectedFieldsPartial(w http.ResponseWriter, ctx context.Context, cacheKey string, started time.Time, payload any) {
	p.observeInternalOperation(ctx, "drilldown_scan_timeout", "detected_fields_partial", time.Since(started))
	body, _, _, ok := p.staleEndpointCacheEntry(ctx, "detected_fields", cacheKey)
	if !ok || len(body) == 0 {
		raw, err := json.Marshal(payload)
		if err != nil {
			status := p.writeErr(w, ctx, err)
			p.metrics.RecordRequest("detected_fields", status, time.Since(started))
			return
		}
		body = withLokiWarning(raw, drilldownPartialWarning)
	}
	w.Header().Set("Content-Type", "application/json")
	markStaleResponse(w.Header())
	_, _ = w.Write(body)
	p.metrics.RecordRequest("detected_fields", http.StatusOK, time.Since(started))
}

// handleDetectedFieldValues returns values for a detected field.
// Loki: GET /loki/api/v1/detected_field/{name}/values?query=...
// Response: {"values":["debug","info","warn","error"],"limit":1000}
func (p *Proxy) handleDetectedFieldValues(w http.ResponseWriter, r *http.Request) {
	// Loki reads this route through its log select, so its delete requests filter every line (delete_tombstones.go).
	r = r.WithContext(withDeleteFilteredListings(r.Context()))
	start := time.Now()
	if p.handleMultiTenantFanout(w, r, "detected_field_values") {
		return
	}
	orgID := r.Header.Get("X-Scope-OrgID")
	r = p.withRequestScope(r)
	// Extract field name from URL: /loki/api/v1/detected_field/{name}/values
	path := r.URL.Path
	parts := strings.Split(path, "/")
	fieldName := ""
	for i, part := range parts {
		if part == "detected_field" && i+1 < len(parts) {
			fieldName = parts[i+1]
			break
		}
	}
	if fieldName == "" {
		p.fail(w, r, lokierr.NotFound())
		return
	}

	lineLimit := parseDetectedLineLimit(r)
	nearNowTTL := metadataWindowTTL(r.FormValue("start"), r.FormValue("end"), p.endpointTTL("detected_field_values"))
	cacheKey, detectedFieldValuesTTL, settled := p.settledReadCache("detected_field_values", r, p.canonicalReadCacheKey("detected_field_values", orgID, r, fieldName), nearNowTTL)
	if cached, remaining, _, ok := p.endpointReadCacheEntry(r.Context(), "detected_field_values", cacheKey); ok {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(cached)
		p.metrics.RecordRequest("detected_field_values", http.StatusOK, time.Since(start))
		p.metrics.RecordCacheHit()
		if !settled && p.shouldRefreshLabelsInBackground(remaining, detectedFieldValuesTTL) {
			p.refreshDetectedFieldValuesCacheAsync(orgID, cacheKey, fieldName, r.FormValue("query"), r.FormValue("start"), r.FormValue("end"), lineLimit, p.snapshotForwardedAuth(r))
		}
		return
	}
	p.metrics.RecordCacheMiss()
	// A settled answer built after the scan budget ran out keeps the
	// near-now TTL (resolveDetectedFieldValues marks it).
	var degraded *answerNearNowMark
	if settled {
		var ctx context.Context
		ctx, degraded = withAnswerNearNowMark(r.Context())
		r = r.WithContext(ctx)
	}

	if fieldName == "service_name" {
		if values, err := p.serviceNameValues(r.Context(), r.FormValue("query"), r.FormValue("start"), r.FormValue("end")); err == nil && len(values) > 0 {
			payload := map[string]interface{}{
				"status": "success",
				"data":   values,
				"values": values,
				"limit":  lineLimit,
			}
			p.setEndpointJSONCacheWithTTL("detected_field_values", cacheKey, detectedFieldValuesTTL, payload)
			p.writeJSON(w, payload)
			p.metrics.RecordRequest("detected_field_values", http.StatusOK, time.Since(start))
			return
		}
	}

	values, err := p.resolveDetectedFieldValues(r.Context(), fieldName, r.FormValue("query"), r.FormValue("start"), r.FormValue("end"), lineLimit, true)
	if err != nil {
		if p.serveStaleReadCacheOnError(r.Context(), w, "detected_field_values", cacheKey, start, err) {
			return
		}
		status := p.writeErr(w, r.Context(), err)
		p.metrics.RecordRequest("detected_field_values", status, time.Since(start))
		return
	}

	payload := map[string]interface{}{
		"status": "success",
		"data":   values,
		"values": values,
		"limit":  lineLimit,
	}
	// Skip caching empty value lists — see setCachedDetectedFields rationale.
	// Drilldown otherwise shows "No values" for the full TTL even after data appears.
	if len(values) > 0 {
		p.setEndpointJSONCacheWithTTL("detected_field_values", cacheKey, settledStoreTTL(detectedFieldValuesTTL, nearNowTTL, degraded), payload)
	}
	p.writeJSON(w, payload)
	p.metrics.RecordRequest("detected_field_values", http.StatusOK, time.Since(start))
}

// detectedLabelValuesForField returns the values the stream labels hold for fieldName. A label read that fails is
// the error, not "no values".
func (p *Proxy) detectedLabelValuesForField(ctx context.Context, fieldName, query, start, end string, lineLimit int) ([]string, error) {
	// A stream label of a mapped field in the alias and both modes (an alias, and in both the -label-style name) is
	// a detected field only as the parsed key of a line whose stream lacks the field, which the field scan reads with
	// Loki's collision rule: Loki lists no stream label, so neither fallback answers for it.
	if p.labelTranslator.isAliasLabel(fieldName) {
		return nil, nil
	}
	// The scan supplement of detectLabels is where level and service_name come from when no stored label holds them.
	_, summaries, err := p.detectLabelsFor(ctx, query, start, end, lineLimit, fieldName == "level" || fieldName == "service_name")
	if err != nil {
		return nil, err
	}
	if summaries == nil {
		return nil, nil
	}

	available := make([]string, 0, len(summaries))
	for name := range summaries {
		available = append(available, name)
	}
	resolution := p.labelsFor(ctx).ResolveLabelCandidates(fieldName, available)
	if len(resolution.candidates) == 0 {
		resolution = fieldResolution{candidates: []string{fieldName}}
		// A mapping name the alias mode does not list reads its field's labels.
		if answer, ok := p.labelTranslator.answerName(fieldName); ok && summaries[fieldName] == nil {
			resolution.candidates = []string{answer}
		}
	}

	valueSet := make(map[string]struct{})
	for _, candidate := range resolution.candidates {
		summary := summaries[candidate]
		if summary == nil {
			continue
		}
		for value := range summary.values {
			if strings.TrimSpace(value) == "" {
				continue
			}
			valueSet[value] = struct{}{}
		}
	}
	if len(valueSet) == 0 {
		return nil, nil
	}

	values := make([]string, 0, len(valueSet))
	for value := range valueSet {
		values = append(values, value)
	}
	sort.Strings(values)
	return values, nil
}

// lokiQueryParamRule describes how Loki v3.7 parses the selector parameter of a
// read endpoint before doing any work.
type lokiQueryParamRule int

const (
	// syntax.ParseMatchers(query, true) when query is set (/labels,
	// /label/<name>/values, /detected_labels).
	lokiMatchersOptional lokiQueryParamRule = iota + 1
	// syntax.ParseMatchers(query, true); a missing query is a parse error
	// (/index/stats, /patterns).
	lokiMatchersRequired
	// Like lokiMatchersRequired, but the literal "{}" means every stream
	// (seriesvolume.MatchAny on /index/volume and /index/volume_range).
	lokiVolumeMatchers
	// Every match[] value is a bare selector; {} selects all series (/series).
	lokiSeriesMatchers
	// syntax.ParseLogSelector(query, true) plus pipeline construction; a missing
	// query is a parse error (/detected_fields, /detected_field/<name>/values).
	lokiLogSelectorRequired
	// syntax.ParseExpr(query) before the websocket upgrade (/tail).
	lokiTailQuery
)

var lokiQueryParamRules = map[string]lokiQueryParamRule{
	"labels":                lokiMatchersOptional,
	"label_values":          lokiMatchersOptional,
	"detected_labels":       lokiMatchersOptional,
	"index_stats":           lokiMatchersRequired,
	"patterns":              lokiMatchersRequired,
	"volume":                lokiVolumeMatchers,
	"volume_range":          lokiVolumeMatchers,
	"series":                lokiSeriesMatchers,
	"detected_fields":       lokiLogSelectorRequired,
	"detected_field_values": lokiLogSelectorRequired,
	"tail":                  lokiTailQuery,
}

// lokiEmptyQueryError is what Loki's parser reports for a missing query.
const lokiEmptyQueryError = "parse error : syntax error: unexpected $end"

// cachedSelectorValidation memoizes a deterministic selector validation in the
// bounded validationCache shared with validateLogQLSyntax. The NUL-delimited
// kind prefix keeps each validator's results apart from raw query keys. Only
// short queries are cached (validationCacheMaxQueryBytes), so the cache holds
// at most validationCacheMaxSize small entries.
func cachedSelectorValidation(kind, query string, validate func(string) string) string {
	if len(query) > validationCacheMaxQueryBytes {
		return validate(query)
	}
	key := "\x00" + kind + "\x00" + query
	if v, ok := validationCache.Load(key); ok {
		if cached, ok := v.(string); ok {
			return cached
		}
	}
	result := validate(query)
	storeValidationResult(key, result)
	return result
}

// queryLengthError rejects an oversized query before it is parsed or cached:
// Loki's "input size too long" at or above syntax.maxInputSize, the proxy's
// maxQueryLength message for anything longer than that limit.
func queryLengthError(query string, maxBytes int) string {
	if err := queryLengthLimit(query, maxBytes); err != nil {
		return err.Text()
	}
	return ""
}

// queryLengthLimit is queryLengthError as a typed error: Loki's "input size
// too long" for a query at or above syntax.maxInputSize, the same class and
// text for a query over the proxy's own -max-query-length-bytes, whose flag goes
// to the log line only. nil when the query is within both.
func queryLengthLimit(query string, maxBytes int) *lokierr.Error {
	if len(query) >= logqlpkg.MaxInputSize {
		return lokierr.InputTooLong(len(query), logqlpkg.MaxInputSize)
	}
	if maxBytes > 0 && len(query) > maxBytes {
		return lokierr.InputTooLong(len(query), maxBytes).WithLimit(flagMaxQueryLengthBytes, int64(maxBytes))
	}
	return nil
}

// queryParamLengthLimit is the query-length check of lokiQueryParamError,
// typed, over the selector parameters of a metadata request: series reads
// every match and match[] group, the other routes their query.
func queryParamLengthLimit(rule lokiQueryParamRule, r *http.Request, maxQueryBytes int) *lokierr.Error {
	query := r.FormValue("query") // parses the form
	if rule == lokiSeriesMatchers {
		for _, group := range append(append([]string(nil), r.Form["match"]...), r.Form["match[]"]...) {
			if err := queryLengthLimit(group, maxQueryBytes); err != nil {
				return err
			}
		}
		return nil
	}
	return queryLengthLimit(query, maxQueryBytes)
}

// maxEchoedErrorBytes bounds how much of a rejected query a validation error
// echoes into the response body and the request log.
const maxEchoedErrorBytes = 2048

// truncateQueryError shortens an error message that embeds query text to
// maxEchoedErrorBytes, cutting on a UTF-8 boundary.
func truncateQueryError(msg string) string {
	if len(msg) <= maxEchoedErrorBytes {
		return msg
	}
	cut := maxEchoedErrorBytes
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut] + "... (truncated)"
}

// lokiQueryParamError returns Loki's 400 message for an invalid selector
// parameter on endpoint, or "" when Loki would accept the request.
//
// nameError, when set, reports a name Loki's grammar rejects (the
// Loki-compatible profile's dotted-name check); it runs after the size check
// and before the selector is parsed, where Loki's lexer reports it.
func lokiQueryParamError(rule lokiQueryParamRule, r *http.Request, maxQueryBytes int, nameError func(string) string) string {
	query := r.FormValue("query")
	if rule == lokiSeriesMatchers {
		// Loki reads both match and match[] (loghttp.ParseSeriesQuery).
		groups := append(append([]string(nil), r.Form["match"]...), r.Form["match[]"]...)
		for _, group := range groups {
			if msg := queryLengthError(group, maxQueryBytes); msg != "" {
				return msg
			}
			if nameError != nil {
				if msg := nameError(group); msg != "" {
					return msg
				}
			}
		}
		return logqlpkg.ValidateSeriesMatchers(groups)
	}
	if msg := queryLengthError(query, maxQueryBytes); msg != "" {
		return msg
	}
	if nameError != nil {
		if msg := nameError(query); msg != "" {
			return msg
		}
	}
	switch rule {
	case lokiMatchersOptional:
		if query == "" {
			return ""
		}
		return cachedSelectorValidation("matchers", query, validateMatchersQuery)
	case lokiMatchersRequired, lokiVolumeMatchers:
		if query == "" {
			return lokiEmptyQueryError
		}
		if rule == lokiVolumeMatchers && query == "{}" {
			return ""
		}
		return cachedSelectorValidation("matchers", query, validateMatchersQuery)
	case lokiLogSelectorRequired:
		return validateLogSelectorQuery(query)
	case lokiTailQuery:
		return validateLogQLSyntax(query)
	}
	return ""
}

// lokiQueryParamValidation rejects requests Loki answers with 400 before cache
// lookup, tenant fan-out or any VictoriaLogs call: a parameter it cannot read
// (requestParamChecks, in Loki's order), then a selector parameter it answers
// with bad_data (a non-selector expression, an empty-compatible selector such
// as {app=""}, an oversized input or a parse error). Tail reads its query
// first. Endpoints with neither pass through.
func (p *Proxy) lokiQueryParamValidation(endpoint string, next http.HandlerFunc) http.HandlerFunc {
	rule, hasRule := lokiQueryParamRules[endpoint]
	checks := requestParamChecks[endpoint]
	if !hasRule && len(checks) == 0 {
		return next
	}
	queryFirst := endpoint == "tail"
	return func(w http.ResponseWriter, r *http.Request) {
		var ok bool
		if !queryFirst {
			if r, ok = p.requestParamValidation(w, r, endpoint, checks); !ok {
				return
			}
		}
		if hasRule {
			if err := queryParamLengthLimit(rule, r, p.limits().QueryLengthBytes); err != nil {
				p.fail(w, r, err)
				p.metrics.RecordRequest(endpoint, http.StatusBadRequest, 0)
				return
			}
			if msg := lokiQueryParamError(rule, r, p.limits().QueryLengthBytes, p.lokiNameCheck()); msg != "" {
				p.writeErrorCtx(r.Context(), w, http.StatusBadRequest, truncateQueryError(msg))
				p.metrics.RecordRequest(endpoint, http.StatusBadRequest, 0)
				return
			}
			// The operator's limits on a query's size come after the checks Loki makes: a query it rejects is
			// answered by its error, never by a limit.
			if err := p.queryParamComplexityError(rule, r); err != nil {
				p.failQueryLimit(w, r, err)
				return
			}
		}
		if queryFirst {
			if r, ok = p.requestParamValidation(w, r, endpoint, checks); !ok {
				return
			}
		}
		if !hasRule && (endpoint == "query" || endpoint == "query_range") {
			// The expression routes answer the operator's size limits here, ahead of the response cache, as the
			// selector routes do: an answer cached under other limits never replaces the refusal.
			if err := p.validQueryComplexityError(r.FormValue("query")); err != nil {
				p.failQueryLimit(w, r, err)
				return
			}
		}
		next(w, r)
	}
}
