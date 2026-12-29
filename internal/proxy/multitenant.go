package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// multiTenantRequest is whether r names more than one tenant, so handleMultiTenantFanout answers it per tenant.
func multiTenantRequest(r *http.Request) bool {
	orgID := strings.TrimSpace(r.Header.Get("X-Scope-OrgID"))
	return hasMultiTenantOrgID(orgID) && len(splitMultiTenantOrgIDs(orgID)) > 0
}

func (p *Proxy) writeEmptyTenantSelection(w http.ResponseWriter, r *http.Request, endpoint string) {
	if endpoint == "query" {
		// No tenant left to ask is no reason to answer `streams`: a log query is no instant query.
		if _, err := parseLogQLExpr(r.Context(), r.FormValue("query")); err != nil {
			p.failUnparseableQuery(w, r, err)
			return
		}
		if !logQLProducesSamples(r.FormValue("query")) {
			p.fail(w, r, lokierr.InstantLogQuery())
			return
		}
	}
	if endpoint == "patterns" {
		writePatternSuccess(w, nil)
	} else {
		p.writeEmptyResult(w, endpoint, emptyMultiTenantResponse(endpoint))
	}
}

// A tenant filter and a lookback limit can both bypass the label handlers.
func (p *Proxy) writeEmptyResult(w http.ResponseWriter, endpoint string, result map[string]interface{}) {
	if endpoint == "labels" || endpoint == "label_values" {
		w.Header().Set("Content-Type", lokiJSONUTF8)
		_, _ = w.Write(lokiLabelsResponse(nil))
		return
	}
	p.writeJSON(w, result)
}

func (p *Proxy) handleMultiTenantFanout(w http.ResponseWriter, r *http.Request, endpoint string) bool {
	orgID := strings.TrimSpace(r.Header.Get("X-Scope-OrgID"))
	if !hasMultiTenantOrgID(orgID) {
		return false
	}
	// One distinct ID beside an empty member ("a|") is still a multi-tenant
	// request to Loki, answered with __tenant_id__; "a|a" was made "a" by
	// normalizeTenantHeader.
	tenantIDs := splitMultiTenantOrgIDs(orgID)
	if len(tenantIDs) == 0 {
		return false
	}
	if len(tenantIDs) > p.limits().MultiTenantFanout {
		fanout := p.limits().MultiTenantFanout
		p.writeErr(w, r.Context(), lokierr.LimitReached(flagMultiTenantMaxFanout, int64(fanout),
			&limitCause{msg: fmt.Sprintf("multi-tenant fanout exceeds limit of %d tenants; raise %s or query fewer tenants", fanout, flagMultiTenantMaxFanout)}))
		return true
	}
	filteredReq, filteredTenants, err := p.applyTenantSelectorFilter(r, tenantIDs)
	if err != nil {
		p.fail(w, r, queryRefusal(err))
		return true
	}
	if len(filteredTenants) == 0 {
		p.writeEmptyTenantSelection(w, r, endpoint)
		return true
	}

	if cacheKey, cacheable := p.multiTenantCacheKey(filteredReq, endpoint); cacheable {
		if cached, remaining, age, ok := p.cacheGetWithAge(r.Context(), p.cache, cacheKey); ok {
			if !p.multiTenantMergeStale(endpoint, cached, remaining, age, filteredReq) {
				if endpoint == "patterns" {
					writePatternSuccess(w, cached)
				} else {
					w.Header().Set("Content-Type", cachedJSONContentType(endpoint))
					_, _ = w.Write(cached)
				}
				return true
			}
			p.noteFreshnessBypass(endpoint, cacheKey)
		}
	}

	switch endpoint {
	case "detected_fields", "detected_labels":
		merge := p.multiTenantDetectedFieldsResponse
		if endpoint == "detected_labels" {
			merge = p.multiTenantDetectedLabelsResponse
		}
		body, contentType, err := merge(filteredReq, filteredTenants)
		if err != nil {
			p.writeErr(w, r.Context(), err)
			return true
		}
		p.writeMultiTenantMerged(w, filteredReq, endpoint, body, contentType, false)
		return true
	}

	type tenantResult struct {
		tenantID string
		rec      *httptest.ResponseRecorder
		// failureStatus is the status of a failed sub-request, 0 on success.
		failureStatus int
	}

	results := make([]tenantResult, len(filteredTenants))
	var wg sync.WaitGroup
	for i, tenantID := range filteredTenants {
		wg.Add(1)
		go func(i int, tenantID string) {
			defer wg.Done()
			subReq := filteredReq.Clone(filteredReq.Context())
			subReq.Header = filteredReq.Header.Clone()
			subReq.Header.Set("X-Scope-OrgID", tenantID)
			// The tenant's own scope (org ID, auth fingerprint, original request) before the handler runs: a key the
			// handler builds before its own withRequestScope (the response cache key) is the tenant's, never the
			// multi-tenant request's, which every tenant would share.
			subReq = p.withRequestScope(subReq)
			rec := httptest.NewRecorder()
			p.serveEndpoint(endpoint, rec, subReq)
			results[i] = tenantResult{tenantID: tenantID, rec: rec, failureStatus: multiTenantSubRequestFailure(rec)}
		}(i, tenantID)
	}
	wg.Wait()

	// Loki fails a multi-tenant request as a whole when any tenant fails
	// (it returns the first tenant error), so
	// nothing is merged or cached from a fanout with a failed tenant.
	var failed *tenantResult
	for i := range results {
		res := &results[i]
		if res.failureStatus == 0 {
			continue
		}
		p.log.Warn("multi-tenant sub-request failed, failing the request",
			"endpoint", endpoint, "tenant", res.tenantID, "status", res.failureStatus)
		// Loki validates the query once before splitting by tenant, so a
		// rejected query reports its 400 whatever the other tenants returned.
		if failed == nil || (res.failureStatus == http.StatusBadRequest && failed.failureStatus != http.StatusBadRequest) {
			failed = res
		}
	}
	if failed != nil {
		p.writeMultiTenantFailure(w, failed.rec, failed.failureStatus)
		return true
	}

	// Collect results in original order (deterministic merge).
	successTenants := make([]string, 0, len(filteredTenants))
	recorders := make([]*httptest.ResponseRecorder, 0, len(filteredTenants))
	stale := false
	for _, r := range results {
		successTenants = append(successTenants, r.tenantID)
		recorders = append(recorders, r.rec)
		if r.rec.Header().Get(staleResponseHeader) != "" {
			stale = true
		}
	}

	var body []byte
	var contentType string
	if (endpoint == "query" || endpoint == "query_range") && isAbsentOverTimeQuery(filteredReq.FormValue("query")) {
		body, err = mergeAbsentMultiTenant(recorders)
		contentType = "application/json"
	} else {
		body, contentType, err = mergeMultiTenantResponses(endpoint, successTenants, recorders)
	}
	if err != nil {
		p.writeErr(w, r.Context(), err)
		return true
	}
	if body, err = p.limitMultiTenantMetricSeries(filteredReq, endpoint, recorders, body); err != nil {
		p.writeErr(w, r.Context(), err)
		return true
	}
	if len(body) > p.limits().MultiTenantMergedBytes {
		p.writeErr(w, r.Context(), lokierr.ResponseTooLarge(flagMultiTenantMaxMergedBytes, int64(len(body)), int64(p.limits().MultiTenantMergedBytes),
			&limitCause{msg: "multi-tenant merged response exceeds configured safety limit; raise " + flagMultiTenantMaxMergedBytes + " or query fewer tenants"}))
		return true
	}
	p.writeMultiTenantMerged(w, filteredReq, endpoint, body, contentType, stale)
	return true
}

// drilldownPartialUpstreamStatusHeader identifies legacy partial-failure
// responses. Keep rejecting them during merges rather than treating their
// empty data as a complete successful tenant response.
const drilldownPartialUpstreamStatusHeader = "X-Proxy-Upstream-Status"

// multiTenantSubRequestFailure returns the failure status of a tenant
// sub-response, or 0 when the tenant answered successfully. A Drilldown
// partial-results reply is a 200 that stands in for a failed backend call; the
// merge would drop its warnings and cache the other tenants' data as complete,
// so it fails the tenant with the backend status it replaced.
func multiTenantSubRequestFailure(rec *httptest.ResponseRecorder) int {
	if rec.Code >= http.StatusBadRequest {
		return rec.Code
	}
	if raw := rec.Header().Get(drilldownPartialUpstreamStatusHeader); raw != "" {
		if code, err := strconv.Atoi(raw); err == nil && code >= http.StatusBadRequest {
			return code
		}
		return http.StatusBadGateway
	}
	return 0
}

// multiTenantFailureStatus maps the status of a failed tenant sub-request to
// the status Loki returns for the whole multi-tenant request: client errors and
// cancellations keep their status, a timeout stays 504, and every other backend
// failure is 500.
func multiTenantFailureStatus(code int) int {
	if code < http.StatusInternalServerError || code == http.StatusGatewayTimeout {
		return code
	}
	return http.StatusInternalServerError
}

// writeMultiTenantFailure answers a multi-tenant request with the failure of
// one tenant sub-request: Loki's status and the sub-request's error text as
// Loki's query frontend writes it (see writeLokiErrorBody).
func (p *Proxy) writeMultiTenantFailure(w http.ResponseWriter, failed *httptest.ResponseRecorder, failureStatus int) {
	code := multiTenantFailureStatus(failureStatus)
	if code == failed.Code {
		w.Header().Set("Content-Type", failed.Header().Get("Content-Type"))
		if nosniff := failed.Header().Get("X-Content-Type-Options"); nosniff != "" {
			w.Header().Set("X-Content-Type-Options", nosniff)
		}
		w.WriteHeader(code)
		_, _ = w.Write(failed.Body.Bytes())
		return
	}
	msg := ""
	if failed.Code >= http.StatusBadRequest {
		msg = strings.TrimSpace(failed.Body.String()) // the sub-request's error is Loki's text
	}
	if msg == "" {
		msg = "multi-tenant sub-request failed"
	}
	p.writeError(w, code, msg)
}

// writeMultiTenantMerged writes a merged multi-tenant response. A merge that
// includes a stale tenant answer is marked stale (so the edge cache skips it)
// and is not stored in the merge cache.
func (p *Proxy) writeMultiTenantMerged(w http.ResponseWriter, r *http.Request, endpoint string, body []byte, contentType string, stale bool) {
	if contentType == "" {
		contentType = "application/json"
	}
	w.Header().Set("Content-Type", contentType)
	if stale {
		markStaleResponse(w.Header())
	}
	_, _ = w.Write(body)
	if stale {
		return
	}
	if cacheKey, cacheable := p.multiTenantCacheKey(r, endpoint); cacheable {
		p.setMultiTenantMergeCache(endpoint, cacheKey, body)
	}
}

// multiTenantMergeStale reports whether a cached merged listing of a near-now
// labels, label values or series request is older than max-staleness and must
// be rebuilt from the tenants, like the single-tenant answers.
func (p *Proxy) multiTenantMergeStale(endpoint string, cached []byte, remaining, age time.Duration, r *http.Request) bool {
	if !isMetadataListEndpoint(endpoint) {
		return false
	}
	ttl := p.endpointTTL(endpoint)
	if (endpoint == "labels" || endpoint == "label_values") && metadataListPayloadEmpty(cached) {
		ttl = p.shortenedTTL(endpoint, p.metadataNegativeTTL())
	}
	return p.shouldBypassStaleEntry(endpoint, ttl, remaining, age, r)
}

// setMultiTenantMergeCache stores a merged multi-tenant response through the
// normal write path; empty merged label lists use the negative TTL.
func (p *Proxy) setMultiTenantMergeCache(endpoint, cacheKey string, body []byte) {
	ttl := p.endpointTTL(endpoint)
	if (endpoint == "labels" || endpoint == "label_values") && metadataListPayloadEmpty(body) {
		ttl = p.shortenedTTL(endpoint, p.metadataNegativeTTL())
	}
	p.cache.SetWithTTL(cacheKey, body, ttl)
}

func (p *Proxy) serveEndpoint(endpoint string, w http.ResponseWriter, r *http.Request) {
	switch endpoint {
	case "labels":
		p.handleLabels(w, r)
	case "label_values":
		p.handleLabelValues(w, r)
	case "series":
		p.handleSeries(w, r)
	case "index_stats":
		p.handleIndexStats(w, r)
	case "query":
		p.handleQuery(w, r)
	case "query_range":
		p.handleQueryRange(w, r)
	case "volume":
		p.handleVolume(w, r)
	case "volume_range":
		p.handleVolumeRange(w, r)
	case "detected_field_values":
		p.handleDetectedFieldValues(w, r)
	case "patterns":
		p.handlePatterns(w, r)
	}
}

type lokiStringListResponse struct {
	Status string   `json:"status"`
	Data   []string `json:"data"`
}

type lokiSeriesResponse struct {
	Status string              `json:"status"`
	Data   []map[string]string `json:"data"`
}

type lokiQueryResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType    string          `json:"resultType"`
		Result        json.RawMessage `json:"result"`
		Stats         json.RawMessage `json:"stats,omitempty"`
		EncodingFlags []string        `json:"encodingFlags,omitempty"`
	} `json:"data"`
}

type lokiStreamResult struct {
	Stream map[string]string `json:"stream"`
	Values [][]interface{}   `json:"values"`
}

type lokiVectorResult struct {
	Metric map[string]string `json:"metric"`
	Value  []interface{}     `json:"value"`
}

type lokiMatrixResult struct {
	Metric map[string]string `json:"metric"`
	Values [][]interface{}   `json:"values"`
}

type detectedFieldResponse struct {
	Status string                `json:"status"`
	Data   []detectedFieldRecord `json:"data"`
	Fields []detectedFieldRecord `json:"fields"`
}

type detectedFieldRecord struct {
	Label       string        `json:"label"`
	Type        string        `json:"type"`
	Cardinality int           `json:"cardinality"`
	Parsers     []string      `json:"parsers"`
	JSONPath    []interface{} `json:"jsonPath,omitempty"`
}

type detectedFieldValuesResponse struct {
	Status string   `json:"status"`
	Data   []string `json:"data"`
	Values []string `json:"values"`
}

type detectedLabelResponse struct {
	Status         string                `json:"status"`
	Data           []detectedLabelRecord `json:"data"`
	DetectedLabels []detectedLabelRecord `json:"detectedLabels"`
}

type detectedLabelRecord struct {
	Label       string `json:"label"`
	Cardinality int    `json:"cardinality"`
}

type patternsResponse struct {
	Status string               `json:"status"`
	Data   []patternResultEntry `json:"data"`
}

type patternResultEntry struct {
	Pattern string          `json:"pattern"`
	Level   string          `json:"level,omitempty"`
	Samples [][]interface{} `json:"samples"`
}

// detectedFieldValuesDefaultLimit is the default cap for
// /loki/api/v1/detected_field/{name}/values when the client does not supply
// an explicit limit. Matches Loki's effective default (100): even when the
// upstream HTTP API allows up to 1000, Loki's sample-based detection caps the
// unique-value set at ~100 entries per field. Grafana Drilldown's plugin uses
// the returned count as a render-vs-placeholder signal — fields with 100
// values get a sparkline placeholder while fields with 1000 get a chart that
// Grafana cannot render usefully for unique-per-request data (trace_id,
// span_id, *_id). Keeping the proxy default at 100 produces identical
// Drilldown UI behaviour across backends.
const detectedFieldValuesDefaultLimit = 100

func parseDetectedLineLimit(r *http.Request) int {
	lineLimit := detectedFieldValuesDefaultLimit
	if value := strings.TrimSpace(r.FormValue("line_limit")); value != "" {
		if n, err := strconv.Atoi(value); err == nil && n > 0 {
			lineLimit = n
		}
	}
	if value := strings.TrimSpace(r.FormValue("limit")); value != "" {
		if n, err := strconv.Atoi(value); err == nil && n > 0 {
			lineLimit = n
		}
	}
	return lineLimit
}

func (p *Proxy) multiTenantCacheKey(r *http.Request, endpoint string) (string, bool) {
	// Each tenant may have a different live horizon or a narrower limit.
	// Keep the per-tenant entries instead of reusing an unqualified merge.
	if endpoint == "labels" && p.recentLabelRange(r, time.Now()) {
		return "", false
	}
	if r.Method != http.MethodGet {
		return "", false
	}
	if (endpoint == "query" || endpoint == "query_range") && requestCallsNow(r.FormValue("query")) {
		return "", false // a template that calls now: the merged answer depends on when it ran
	}
	if endpoint == "patterns" || endpoint == "index_stats" || endpoint == "volume" || endpoint == "volume_range" || endpoint == "detected_labels" || endpoint == "detected_fields" || endpoint == "detected_field_values" || endpoint == "series" || endpoint == "labels" || endpoint == "label_values" || endpoint == "query" || endpoint == "query_range" {
		key := "mt:" + endpoint + ":" + r.Header.Get("X-Scope-OrgID") + ":" + r.URL.RawQuery
		switch endpoint {
		case "labels", "index_stats", "volume", "volume_range", "detected_labels", "detected_fields":
			key = "mt:" + p.canonicalReadCacheKey(endpoint, r.Header.Get("X-Scope-OrgID"), r)
		case "label_values":
			parts := strings.Split(r.URL.Path, "/")
			if len(parts) >= 7 {
				key = "mt:" + p.canonicalReadCacheKey(endpoint, r.Header.Get("X-Scope-OrgID"), r, parts[5])
			}
		case "detected_field_values":
			parts := strings.Split(r.URL.Path, "/")
			for i, part := range parts {
				if part == "detected_field" && i+1 < len(parts) {
					key = "mt:" + p.canonicalReadCacheKey(endpoint, r.Header.Get("X-Scope-OrgID"), r, parts[i+1])
					break
				}
			}
		case "patterns":
			// The merge outlives deployments. Match the per-tenant answer's
			// sample version, mining scope and level derivation.
			key = "mt:" + p.canonicalReadCacheKey(endpoint, r.Header.Get("X-Scope-OrgID"), r, p.patternsKeyPrefix(), p.detectedLevelCacheKey())
		case "series":
			key = "mt:" + p.canonicalReadCacheKey(endpoint, r.Header.Get("X-Scope-OrgID"), r)
		}
		if endpoint == "query" || endpoint == "query_range" {
			// The response profile carries the tuple mode, the detected_level
			// derivation and the Grafana client profile: a Logs Drilldown
			// answer over the series limit is partial, every other client's
			// is an error, so the two never share an entry.
			key = "mt:" + p.canonicalReadCacheKey(endpoint, r.Header.Get("X-Scope-OrgID"), r, p.responseProfileCacheKey(r, endpoint))
		}
		if len(p.answerCacheTTLs) != 0 && !readCacheKeyFencedByTTL(endpoint) {
			// The merge is stored with endpointTTL (setMultiTenantMergeCache);
			// the canonical key fenced the others already.
			key += p.answerTTLKeyFence(endpoint)
		}
		return key, true
	}
	return "", false
}

// limitMultiTenantMetricSeries applies the series limit to a merged
// multi-tenant metric answer, as Loki applies it to the one result its engine
// builds across the tenants: every tenant can be within the limit while their
// union is not. A plain client gets Loki's error; Logs Drilldown keeps the
// series the -drilldown-series-limit-mode ranks first (in the Loki mode cut at
// the step where the merged answer trips the limit) and Loki's warning, also
// when a tenant's own answer was already cut (its warning is otherwise lost in
// the merge).
func (p *Proxy) limitMultiTenantMetricSeries(r *http.Request, endpoint string, recorders []*httptest.ResponseRecorder, body []byte) ([]byte, error) {
	if (endpoint != "query" && endpoint != "query_range") || !logQLProducesSamples(r.FormValue("query")) {
		return body, nil
	}
	scoped, scope := p.withSeriesLimitScope(r)
	if scope.drilldown {
		for _, rec := range recorders {
			if limit := seriesLimitWarningLimit(rec.Body.Bytes()); limit > 0 {
				_ = seriesLimitReached(scoped.Context(), limit)
				scope.innerTripped.Store(true)
			}
		}
	}
	// Loki limits the one result it builds across tenants with the smallest
	// max_query_series of them (SmallestPositiveIntPerTenant).
	capped, err := capSeriesToLimit(scoped.Context(), body, p.queryLimitsFor(r.Header.Get("X-Scope-OrgID")).MaxQuerySeries)
	if err != nil {
		return nil, err
	}
	// The merged answer is cut where Loki's one evaluation of each split across the tenants passes the limit: the
	// tenants' own answers end at their trip steps, which lie at or after it.
	if scope.lokiCut && scope.truncated.Load() > 0 {
		capped = scope.cutAnswer(capped)
	}
	return addSeriesLimitWarning(capped, scope), nil
}

func (p *Proxy) tupleModeCacheKey(r *http.Request) string {
	categorizedLabels := requestWantsCategorizedLabels(r)
	if p.emitStructuredMetadata && categorizedLabels {
		return "categorize_labels_3tuple"
	}
	return "default_2tuple"
}

func emptyMultiTenantResponse(endpoint string) map[string]interface{} {
	switch endpoint {
	case "labels", "label_values":
		return map[string]interface{}{"status": "success"}
	case "series":
		return map[string]interface{}{"status": "success", "data": []interface{}{}}
	case "query":
		return map[string]interface{}{"status": "success", "data": map[string]interface{}{"resultType": "streams", "result": []interface{}{}, "stats": map[string]interface{}{}}}
	case "query_range":
		return map[string]interface{}{"status": "success", "data": map[string]interface{}{"resultType": "streams", "result": []interface{}{}, "stats": map[string]interface{}{}}}
	case "index_stats":
		return map[string]interface{}{"streams": 0, "chunks": 0, "bytes": 0, "entries": 0}
	case "volume":
		return map[string]interface{}{"status": "success", "data": map[string]interface{}{"resultType": "vector", "result": []interface{}{}}}
	case "volume_range":
		return map[string]interface{}{"status": "success", "data": map[string]interface{}{"resultType": "vector", "result": []interface{}{}}}
	case "detected_fields":
		return map[string]interface{}{"status": "success", "data": []interface{}{}, "fields": []interface{}{}}
	case "detected_field_values":
		return map[string]interface{}{"status": "success", "data": []string{}, "values": []string{}}
	case "detected_labels":
		return map[string]interface{}{"status": "success", "data": []interface{}{}, "detectedLabels": []interface{}{}}
	case "patterns":
		return map[string]interface{}{"status": "success", "data": []interface{}{}}
	default:
		return map[string]interface{}{"status": "success"}
	}
}

func (p *Proxy) applyTenantSelectorFilter(r *http.Request, tenantIDs []string) (*http.Request, []string, error) {
	filteredReq := r.Clone(r.Context())
	filteredReq.Header = r.Header.Clone()
	queryValues := filteredReq.URL.Query()

	switch {
	case queryValues.Get("query") != "":
		query, filtered, err := filterTenantMatchers(queryValues.Get("query"), tenantIDs)
		if err != nil {
			return nil, nil, err
		}
		queryValues.Set("query", query)
		filteredReq.URL.RawQuery = queryValues.Encode()
		filteredReq.Form = queryValues
		filteredReq.PostForm = queryValues
		filteredReq.Header.Set("X-Scope-OrgID", strings.Join(filtered, "|"))
		return filteredReq, filtered, nil
	case len(queryValues["match[]"]) > 0:
		filtered := tenantIDs
		matchers := queryValues["match[]"]
		for i, expr := range matchers {
			updated, narrowed, err := filterTenantMatchers(expr, filtered)
			if err != nil {
				return nil, nil, err
			}
			matchers[i] = updated
			filtered = narrowed
		}
		queryValues["match[]"] = matchers
		filteredReq.URL.RawQuery = queryValues.Encode()
		filteredReq.Form = queryValues
		filteredReq.PostForm = queryValues
		filteredReq.Header.Set("X-Scope-OrgID", strings.Join(filtered, "|"))
		return filteredReq, filtered, nil
	default:
		return filteredReq, tenantIDs, nil
	}
}

func filterTenantMatchers(query string, tenantIDs []string) (string, []string, error) {
	query = strings.TrimSpace(query)
	if query == "" {
		return query, tenantIDs, nil
	}
	selector, rest, ok := splitLeadingSelector(query)
	if !ok {
		return query, tenantIDs, nil
	}
	matchers := splitSelectorMatchers(selector[1 : len(selector)-1])
	filteredMatchers := make([]string, 0, len(matchers))
	filteredTenants := append([]string(nil), tenantIDs...)
	for _, matcher := range matchers {
		nextTenants, handled, err := filterTenantsByMatcher(filteredTenants, matcher)
		if err != nil {
			return "", nil, err
		}
		if handled {
			filteredTenants = nextTenants
			continue
		}
		filteredMatchers = append(filteredMatchers, matcher)
	}
	var rebuilt string
	switch {
	case len(filteredMatchers) == 0 && strings.TrimSpace(rest) == "":
		rebuilt = "*"
	case len(filteredMatchers) == 0:
		rebuilt = "* " + strings.TrimSpace(rest)
	case strings.TrimSpace(rest) == "":
		rebuilt = "{" + strings.Join(filteredMatchers, ",") + "}"
	default:
		rebuilt = "{" + strings.Join(filteredMatchers, ",") + "} " + strings.TrimSpace(rest)
	}
	return strings.TrimSpace(rebuilt), filteredTenants, nil
}

func splitLeadingSelector(query string) (selector, rest string, ok bool) {
	query = strings.TrimSpace(query)
	if query == "" || query[0] != '{' {
		return "", "", false
	}
	end := findMatchingBraceLocal(query)
	if end < 0 {
		return "", "", false
	}
	return query[:end+1], strings.TrimSpace(query[end+1:]), true
}

func findMatchingBraceLocal(s string) int {
	depth := 0
	inQuote := false
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			if inQuote && i+1 < len(s) {
				i++
			}
		case '"':
			inQuote = !inQuote
		case '{':
			if !inQuote {
				depth++
			}
		case '}':
			if !inQuote {
				depth--
				if depth == 0 {
					return i
				}
			}
		}
	}
	return -1
}

func splitSelectorMatchers(s string) []string {
	var matchers []string
	inQuote := false
	start := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			if inQuote && i+1 < len(s) {
				i++
			}
		case '"':
			inQuote = !inQuote
		case ',':
			if !inQuote {
				part := strings.TrimSpace(s[start:i])
				if part != "" {
					matchers = append(matchers, part)
				}
				start = i + 1
			}
		}
	}
	part := strings.TrimSpace(s[start:])
	if part != "" {
		matchers = append(matchers, part)
	}
	return matchers
}

func filterTenantsByMatcher(tenantIDs []string, matcher string) ([]string, bool, error) {
	for _, op := range []string{"!~", "=~", "!=", "="} {
		if idx := strings.Index(matcher, op); idx > 0 {
			label := strings.TrimSpace(matcher[:idx])
			if label != "__tenant_id__" {
				return tenantIDs, false, nil
			}
			raw := strings.TrimSpace(matcher[idx+len(op):])
			raw = strings.Trim(raw, "\"`")
			return applyTenantMatch(tenantIDs, op, raw)
		}
	}
	return tenantIDs, false, nil
}

func applyTenantMatch(tenantIDs []string, op, raw string) ([]string, bool, error) {
	out := make([]string, 0, len(tenantIDs))
	switch op {
	case "=":
		for _, tenantID := range tenantIDs {
			if tenantID == raw {
				out = append(out, tenantID)
			}
		}
	case "!=":
		for _, tenantID := range tenantIDs {
			if tenantID != raw {
				out = append(out, tenantID)
			}
		}
	case "=~":
		// __tenant_id__ is a Loki LABEL matcher, so its regexp is anchored the
		// same way every other one is (registry semantics/tenant-label-default-aliases): without this `=~"prod"`
		// also selects `prod-eu` and `nonprod`, and it decides which tenants
		// get queried.
		re, err := regexp.Compile(logsql.AnchorLabelMatcherRegex(raw))
		if err != nil {
			return nil, true, fmt.Errorf("invalid __tenant_id__ regex: %w", err)
		}
		for _, tenantID := range tenantIDs {
			if re.MatchString(tenantID) {
				out = append(out, tenantID)
			}
		}
	case "!~":
		// Anchored like =~: `!~"prod"` keeps `prod-eu` and `nonprod`.
		re, err := regexp.Compile(logsql.AnchorLabelMatcherRegex(raw))
		if err != nil {
			return nil, true, fmt.Errorf("invalid __tenant_id__ regex: %w", err)
		}
		for _, tenantID := range tenantIDs {
			if !re.MatchString(tenantID) {
				out = append(out, tenantID)
			}
		}
	default:
		return tenantIDs, false, nil
	}
	return out, true, nil
}

func mergeMultiTenantResponses(endpoint string, tenantIDs []string, recorders []*httptest.ResponseRecorder) ([]byte, string, error) {
	switch endpoint {
	case "labels":
		values := make([]string, 0)
		for _, rec := range recorders {
			var resp lokiStringListResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				return nil, "", err
			}
			values = append(values, resp.Data...)
		}
		values = append(values, "__tenant_id__")
		return lokiLabelsResponse(uniqueSortedStrings(values)), lokiJSONUTF8, nil
	case "label_values":
		values := make([]string, 0)
		for _, rec := range recorders {
			var resp lokiStringListResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				return nil, "", err
			}
			values = append(values, resp.Data...)
		}
		return lokiLabelsResponse(uniqueSortedStrings(values)), lokiJSONUTF8, nil
	case "series":
		return mergeSeriesResponses(tenantIDs, recorders)
	case "query", "query_range", "volume", "volume_range":
		return mergeLokiQueryResponses(tenantIDs, recorders)
	case "index_stats":
		return mergeIndexStatsResponses(recorders)
	case "detected_fields":
		return mergeDetectedFieldsResponses(recorders)
	case "detected_field_values":
		return mergeDetectedFieldValuesResponses(recorders)
	case "detected_labels":
		return mergeDetectedLabelsResponses(tenantIDs, recorders)
	case "patterns":
		return mergePatternsResponses(recorders)
	default:
		return nil, "", fmt.Errorf("unsupported multi-tenant endpoint %q", endpoint)
	}
}

func uniqueSortedStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func injectTenantLabel(labels map[string]string, tenantID string) map[string]string {
	if labels == nil {
		labels = map[string]string{}
	}
	if existing, ok := labels["__tenant_id__"]; ok {
		if _, exists := labels["original___tenant_id__"]; !exists {
			labels["original___tenant_id__"] = existing
		}
	}
	labels["__tenant_id__"] = tenantID
	return labels
}

func interfaceStringMap(v interface{}) map[string]string {
	switch m := v.(type) {
	case map[string]string:
		out := make(map[string]string, len(m))
		for k, val := range m {
			out[k] = val
		}
		return out
	case map[string]interface{}:
		out := make(map[string]string, len(m))
		for k, val := range m {
			out[k] = fmt.Sprintf("%v", val)
		}
		return out
	default:
		return map[string]string{}
	}
}

func mergeSeriesResponses(tenantIDs []string, recorders []*httptest.ResponseRecorder) ([]byte, string, error) {
	seen := map[string]map[string]string{}
	for i, rec := range recorders {
		var resp lokiSeriesResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			return nil, "", err
		}
		for _, item := range resp.Data {
			labels := injectTenantLabel(item, tenantIDs[i])
			seen[canonicalLabelsKey(labels)] = labels
		}
	}
	keys := make([]string, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]map[string]string, 0, len(keys))
	for _, key := range keys {
		result = append(result, seen[key])
	}
	body, err := json.Marshal(map[string]interface{}{"status": "success", "data": result})
	return body, "application/json", err
}

func mergeLokiQueryResponses(tenantIDs []string, recorders []*httptest.ResponseRecorder) ([]byte, string, error) {
	var (
		resultType string
		stats      json.RawMessage
		streams    []lokiStreamResult
		vectors    []lokiVectorResult
		matrixes   []lokiMatrixResult
	)
	encodingFlagsSet := make(map[string]struct{})
	for i, rec := range recorders {
		var resp lokiQueryResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			return nil, "", err
		}
		for _, flag := range resp.Data.EncodingFlags {
			flag = strings.TrimSpace(flag)
			if flag == "" {
				continue
			}
			encodingFlagsSet[flag] = struct{}{}
		}
		if resp.Data.ResultType != "" && resultType == "" {
			resultType = resp.Data.ResultType
		}
		if len(resp.Data.Stats) > 0 {
			stats = resp.Data.Stats
		}
		switch resp.Data.ResultType {
		case "streams":
			var items []lokiStreamResult
			if err := json.Unmarshal(resp.Data.Result, &items); err != nil {
				return nil, "", err
			}
			for _, item := range items {
				item.Stream = injectTenantLabel(item.Stream, tenantIDs[i])
				normalizeMetadataPairTuples(item.Values)
				if streamValuesHaveCategorizedMetadata(item.Values) {
					encodingFlagsSet["categorize-labels"] = struct{}{}
				}
				streams = append(streams, item)
			}
		case "vector":
			var items []lokiVectorResult
			if err := json.Unmarshal(resp.Data.Result, &items); err != nil {
				return nil, "", err
			}
			for _, item := range items {
				item.Metric = injectTenantLabel(item.Metric, tenantIDs[i])
				vectors = append(vectors, item)
			}
		case "matrix":
			var items []lokiMatrixResult
			if err := json.Unmarshal(resp.Data.Result, &items); err != nil {
				return nil, "", err
			}
			for _, item := range items {
				item.Metric = injectTenantLabel(item.Metric, tenantIDs[i])
				matrixes = append(matrixes, item)
			}
		}
	}
	// Loki's volume_range answers a vector when every series has one sample, so
	// tenants can disagree: keep every sample by promoting vectors to a matrix.
	if len(matrixes) > 0 && (resultType == "vector" || len(vectors) > 0) {
		for _, item := range vectors {
			matrixes = append(matrixes, lokiMatrixResult{Metric: item.Metric, Values: [][]interface{}{item.Value}})
		}
		resultType = "matrix"
	}
	if resultType == "streams" {
		sort.SliceStable(streams, func(i, j int) bool {
			return latestStreamTimestampStrings(streams[i].Values) > latestStreamTimestampStrings(streams[j].Values)
		})
	}
	data := map[string]interface{}{"resultType": resultType}
	switch resultType {
	case "streams":
		data["result"] = streams
	case "vector":
		data["result"] = vectors
	case "matrix":
		data["result"] = matrixes
	default:
		data["result"] = []interface{}{}
	}
	if len(stats) > 0 {
		data["stats"] = json.RawMessage(stats)
	} else {
		data["stats"] = map[string]interface{}{}
	}
	if len(encodingFlagsSet) > 0 {
		encodingFlags := make([]string, 0, len(encodingFlagsSet))
		for flag := range encodingFlagsSet {
			encodingFlags = append(encodingFlags, flag)
		}
		sort.Strings(encodingFlags)
		data["encodingFlags"] = encodingFlags
	}
	body, err := json.Marshal(map[string]interface{}{"status": "success", "data": data})
	return body, "application/json", err
}

func latestStreamTimestampStrings(values [][]interface{}) string {
	if len(values) == 0 {
		return ""
	}
	if len(values[0]) == 0 {
		return ""
	}
	return fmt.Sprintf("%v", values[0][0])
}

// normalizeMetadataPairTuples rewrites tuple metadata to Loki categorized-label object maps.
// It normalizes legacy pair-object arrays ({name,value}) and pair tuples ([[k,v], ...]) into {"k":"v", ...}.
func normalizeMetadataPairTuples(values [][]interface{}) {
	for i := range values {
		if len(values[i]) < 3 {
			continue
		}
		meta, ok := values[i][2].(map[string]interface{})
		if !ok || len(meta) == 0 {
			continue
		}
		if raw, ok := meta["structuredMetadata"]; ok {
			if normalized := normalizeMetadataPairs(raw); len(normalized) > 0 {
				meta["structuredMetadata"] = normalized
			} else {
				delete(meta, "structuredMetadata")
			}
		}
		if raw, ok := meta["parsed"]; ok {
			if normalized := normalizeMetadataPairs(raw); len(normalized) > 0 {
				meta["parsed"] = normalized
			} else {
				delete(meta, "parsed")
			}
		}
		values[i][2] = meta
	}
}

func normalizeMetadataPairs(raw interface{}) map[string]string {
	switch typed := raw.(type) {
	case nil:
		return nil
	case map[string]string:
		out := make(map[string]string, len(typed))
		for key, value := range typed {
			trimmed := strings.TrimSpace(key)
			if trimmed == "" {
				continue
			}
			out[trimmed] = value
		}
		return out
	case []interface{}:
		out := make(map[string]string, len(typed))
		for _, item := range typed {
			switch pair := item.(type) {
			case []interface{}:
				if len(pair) < 2 {
					continue
				}
				key := fmt.Sprintf("%v", pair[0])
				if strings.TrimSpace(key) == "" {
					continue
				}
				out[key] = fmt.Sprintf("%v", pair[1])
			case []string:
				if len(pair) < 2 {
					continue
				}
				key := strings.TrimSpace(pair[0])
				if key == "" {
					continue
				}
				out[key] = pair[1]
			case map[string]interface{}:
				name := strings.TrimSpace(fmt.Sprintf("%v", pair["name"]))
				if name == "" {
					continue
				}
				out[name] = normalizeMetadataStringValue(pair["value"])
			}
		}
		return out
	case map[string]interface{}:
		keys := make([]string, 0, len(typed))
		for key := range typed {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		out := make(map[string]string, len(keys))
		for _, key := range keys {
			trimmed := strings.TrimSpace(key)
			if trimmed == "" {
				continue
			}
			out[trimmed] = normalizeMetadataStringValue(typed[key])
		}
		return out
	default:
		return nil
	}
}

func normalizeMetadataStringValue(raw interface{}) string {
	if raw == nil {
		return ""
	}
	return fmt.Sprintf("%v", raw)
}

func streamValuesHaveCategorizedMetadata(values [][]interface{}) bool {
	for _, tuple := range values {
		if len(tuple) < 3 {
			continue
		}
		if _, ok := tuple[2].(map[string]interface{}); ok {
			return true
		}
	}
	return false
}

func mergeIndexStatsResponses(recorders []*httptest.ResponseRecorder) ([]byte, string, error) {
	totals := map[string]int{"streams": 0, "chunks": 0, "bytes": 0, "entries": 0}
	for _, rec := range recorders {
		var resp map[string]interface{}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			return nil, "", err
		}
		for key := range totals {
			switch v := resp[key].(type) {
			case float64:
				totals[key] += int(v)
			case int:
				totals[key] += v
			}
		}
	}
	body, err := json.Marshal(totals)
	return body, "application/json", err
}

func mergeDetectedFieldsResponses(recorders []*httptest.ResponseRecorder) ([]byte, string, error) {
	type mergedField struct {
		Label       string
		Type        string
		Cardinality int
		Parsers     map[string]struct{}
		JSONPath    []interface{}
	}
	merged := map[string]*mergedField{}
	for _, rec := range recorders {
		var resp detectedFieldResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			return nil, "", err
		}
		for _, item := range resp.Fields {
			label := item.Label
			if label == "" {
				continue
			}
			mf := merged[label]
			if mf == nil {
				mf = &mergedField{Label: label, Type: item.Type, Parsers: map[string]struct{}{}, JSONPath: item.JSONPath}
				merged[label] = mf
			}
			mf.Cardinality += item.Cardinality
			for _, parser := range item.Parsers {
				mf.Parsers[parser] = struct{}{}
			}
		}
	}
	labels := make([]string, 0, len(merged))
	for label := range merged {
		labels = append(labels, label)
	}
	sort.Strings(labels)
	out := make([]detectedFieldRecord, 0, len(labels))
	for _, label := range labels {
		mf := merged[label]
		parsers := make([]string, 0, len(mf.Parsers))
		for parser := range mf.Parsers {
			parsers = append(parsers, parser)
		}
		sort.Strings(parsers)
		item := detectedFieldRecord{
			Label:       mf.Label,
			Type:        mf.Type,
			Cardinality: mf.Cardinality,
			Parsers:     parsers,
		}
		if len(mf.JSONPath) > 0 {
			item.JSONPath = mf.JSONPath
		}
		out = append(out, item)
	}
	body, err := json.Marshal(detectedFieldResponse{Status: "success", Data: out, Fields: out})
	return body, "application/json", err
}

func (p *Proxy) multiTenantDetectedFieldsResponse(r *http.Request, tenantIDs []string) ([]byte, string, error) {
	lineLimit := p.detectedFieldsLineLimit(r)
	type mergedField struct {
		Label            string
		Type             string
		Parsers          map[string]struct{}
		JSONPath         []interface{}
		Values           map[string]struct{}
		CardinalityFloor int
	}
	merged := map[string]*mergedField{}
	var tenantErr error
	for _, tenantID := range tenantIDs {
		subReq := r.Clone(r.Context())
		subReq.Header = r.Header.Clone()
		subReq.Header.Set("X-Scope-OrgID", tenantID)
		subReq = p.withRequestScope(subReq)

		fields, fieldValues, err := p.detectFields(subReq.Context(), subReq.FormValue("query"), subReq.FormValue("start"), subReq.FormValue("end"), lineLimit)
		if isUpstreamQueryRejected(err) {
			return nil, "", err
		}
		if err != nil || tenantErr != nil {
			// Loki fails the whole multi-tenant request on a tenant error. Later
			// tenants are still asked, so a rejected query reports its 400.
			if tenantErr == nil {
				tenantErr = err
			}
			continue
		}
		for _, item := range fields {
			label, _ := item["label"].(string)
			if label == "" {
				continue
			}
			mf := merged[label]
			if mf == nil {
				mf = &mergedField{
					Label:   label,
					Type:    fmt.Sprintf("%v", item["type"]),
					Parsers: map[string]struct{}{},
					Values:  map[string]struct{}{},
				}
				if jp, ok := item["jsonPath"].([]interface{}); ok {
					mf.JSONPath = jp
				}
				merged[label] = mf
			}
			if card, ok := numberToInt(item["cardinality"]); ok && card > mf.CardinalityFloor {
				mf.CardinalityFloor = card
			}
			if parsers, ok := item["parsers"].([]interface{}); ok {
				for _, parser := range parsers {
					mf.Parsers[fmt.Sprintf("%v", parser)] = struct{}{}
				}
			}
			for _, value := range fieldValues[label] {
				mf.Values[value] = struct{}{}
			}
		}
	}

	if tenantErr != nil {
		return nil, "", tenantErr
	}
	labels := make([]string, 0, len(merged))
	for label := range merged {
		labels = append(labels, label)
	}
	sort.Strings(labels)

	out := make([]map[string]interface{}, 0, len(labels))
	for _, label := range labels {
		mf := merged[label]
		parsers := make([]string, 0, len(mf.Parsers))
		for parser := range mf.Parsers {
			parsers = append(parsers, parser)
		}
		sort.Strings(parsers)
		cardinality := len(mf.Values)
		if mf.CardinalityFloor > cardinality {
			cardinality = mf.CardinalityFloor
		}
		item := map[string]interface{}{
			"label":       mf.Label,
			"type":        mf.Type,
			"cardinality": cardinality,
			"parsers":     parsers,
		}
		if len(mf.JSONPath) > 0 {
			item["jsonPath"] = mf.JSONPath
		}
		out = append(out, item)
	}
	payload := map[string]interface{}{"status": "success", "data": out, "fields": out}
	if len(out) > 0 {
		payload["limit"] = lineLimit // Loki sets the limit only when it lists a field
	}
	body, err := json.Marshal(payload)
	return body, "application/json", err
}

func mergeDetectedFieldValuesResponses(recorders []*httptest.ResponseRecorder) ([]byte, string, error) {
	values := make([]string, 0)
	for _, rec := range recorders {
		var resp detectedFieldValuesResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			return nil, "", err
		}
		values = append(values, resp.Values...)
	}
	values = uniqueSortedStrings(values)
	body, err := json.Marshal(detectedFieldValuesResponse{Status: "success", Data: values, Values: values})
	return body, "application/json", err
}

func (p *Proxy) multiTenantDetectedLabelsResponse(r *http.Request, tenantIDs []string) ([]byte, string, error) {
	lineLimit := parseDetectedLineLimit(r)
	merged := map[string]*detectedLabelSummary{
		"__tenant_id__": {
			label:  "__tenant_id__",
			values: map[string]struct{}{},
		},
	}
	var tenantErr error
	for _, tenantID := range tenantIDs {
		merged["__tenant_id__"].values[tenantID] = struct{}{}

		subReq := r.Clone(r.Context())
		subReq.Header = r.Header.Clone()
		subReq.Header.Set("X-Scope-OrgID", tenantID)
		subReq = p.withRequestScope(subReq)

		_, summaries, err := p.detectLabels(subReq.Context(), subReq.FormValue("query"), subReq.FormValue("start"), subReq.FormValue("end"), lineLimit)
		if isUpstreamQueryRejected(err) {
			return nil, "", err
		}
		if err != nil || tenantErr != nil {
			// Loki fails the whole multi-tenant request on a tenant error. Later
			// tenants are still asked, so a rejected query reports its 400.
			if tenantErr == nil {
				tenantErr = err
			}
			continue
		}
		for label, summary := range summaries {
			existing := merged[label]
			if existing == nil {
				existing = &detectedLabelSummary{
					label:  summary.label,
					values: map[string]struct{}{},
				}
				merged[label] = existing
			}
			for value := range summary.values {
				existing.values[value] = struct{}{}
			}
		}
	}

	if tenantErr != nil {
		return nil, "", tenantErr
	}
	out := formatDetectedLabelSummaries(merged)
	body, err := json.Marshal(map[string]interface{}{"status": "success", "data": out, "detectedLabels": out, "limit": lineLimit})
	return body, "application/json", err
}

func mergeDetectedLabelsResponses(tenantIDs []string, recorders []*httptest.ResponseRecorder) ([]byte, string, error) {
	cardinality := map[string]int{"__tenant_id__": len(tenantIDs)}
	for _, rec := range recorders {
		var resp detectedLabelResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			return nil, "", err
		}
		for _, item := range resp.DetectedLabels {
			label := item.Label
			if label == "" {
				continue
			}
			cardinality[label] += item.Cardinality
		}
	}
	labels := make([]string, 0, len(cardinality))
	for label := range cardinality {
		labels = append(labels, label)
	}
	sort.Slice(labels, func(i, j int) bool {
		if labels[i] == "service_name" {
			return true
		}
		if labels[j] == "service_name" {
			return false
		}
		return labels[i] < labels[j]
	})
	out := make([]detectedLabelRecord, 0, len(labels))
	for _, label := range labels {
		out = append(out, detectedLabelRecord{Label: label, Cardinality: cardinality[label]})
	}
	body, err := json.Marshal(detectedLabelResponse{Status: "success", Data: out, DetectedLabels: out})
	return body, "application/json", err
}

func mergePatternsResponses(recorders []*httptest.ResponseRecorder) ([]byte, string, error) {
	type bucket struct {
		level   string
		pattern string
		samples map[int64]int
		total   int
	}
	merged := map[string]*bucket{}
	for _, rec := range recorders {
		var resp patternsResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			return nil, "", err
		}
		for _, item := range resp.Data {
			pattern := item.Pattern
			level := item.Level
			key := level + "\x00" + pattern
			b := merged[key]
			if b == nil {
				b = &bucket{level: level, pattern: pattern, samples: map[int64]int{}}
				merged[key] = b
			}
			for _, pair := range item.Samples {
				if len(pair) < 2 {
					continue
				}
				ts, ok := numberToInt64(pair[0])
				if !ok {
					continue
				}
				count, ok := numberToInt(pair[1])
				if !ok {
					continue
				}
				b.samples[ts] += count
				b.total += count
			}
		}
	}
	items := make([]*bucket, 0, len(merged))
	for _, item := range merged {
		items = append(items, item)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].total > items[j].total })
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
		respItem := patternResultEntry{Pattern: item.pattern, Samples: samples}
		if item.level != "" {
			respItem.Level = item.level
		}
		out = append(out, respItem)
	}
	body, err := json.Marshal(patternsResponse{Status: "success", Data: out})
	return body, lokiJSONUTF8, err
}

func numberToInt64(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	case json.Number:
		out, err := n.Int64()
		return out, err == nil
	default:
		return 0, false
	}
}

func numberToInt(v interface{}) (int, bool) {
	switch n := v.(type) {
	case float64:
		return int(n), true
	case int:
		return n, true
	case int64:
		return int(n), true
	case json.Number:
		out, err := n.Int64()
		return int(out), err == nil
	default:
		return 0, false
	}
}

// --- Multitenancy ---

// forwardTenantHeaders maps Loki's X-Scope-OrgID to VL's AccountID/ProjectID.
// Reads orgID from the request context (set by withOrgID).
// tenantMap is protected by configMu (written by ReloadTenantMap on SIGHUP).
func (p *Proxy) forwardTenantHeaders(req *http.Request) {
	p.setResolvedTenantHeaders(req, false)
	orgID := getOrgID(req.Context())
	routing := p.routingForContext(req.Context())
	_, mapped := routing.tenants[orgID]
	// Preserve the established hot-backend forwarding contract. Cold dispatch
	// explicitly carries both routing representations for its separate backend.
	if p.forwardTenantHeader && !mapped && routing.label == "" && orgID != "" && !isDefaultTenantAlias(orgID) && orgID != "*" {
		req.Header.Set("X-Scope-OrgID", orgID)
	}
}

// injectTenantLabelFilter uses a server-enforced constraint, including nested
// queries. Clone parameters so concurrent fanout never mutates shared values.
func injectTenantLabelFilter(params url.Values, label, orgID string) url.Values {
	result := make(url.Values, len(params)+1)
	for k, values := range params {
		result[k] = append([]string(nil), values...)
	}
	filter, _ := json.Marshal(map[string]string{label: orgID})
	result.Set("extra_stream_filters", string(filter))
	return result
}
