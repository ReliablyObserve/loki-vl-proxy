package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
)

// shouldFallbackToGenericMetadata reports a 4xx from a stream metadata endpoint
// that means the endpoint is unavailable (older VictoriaLogs answers unknown
// paths with 400 "unsupported path requested"). A rejected query is not retried.
func shouldFallbackToGenericMetadata(err error) bool {
	var apiErr *upstreamStatusError
	if !errors.As(err, &apiErr) {
		return false
	}
	return apiErr.status >= 400 && apiErr.status < 500 && !isUpstreamQueryRejected(err)
}

// metadataWindowTTL scales a base TTL upward for wide time ranges where metadata
// changes rarely. A 7-day historical view does not need the same sub-5-minute
// freshness as a live 1-hour view: labels and field names are stable over hours.
// Longer TTLs cut VL call frequency and eliminate the constant "loading" indicator
// Grafana shows when the cache expires mid-session.
//
// Scale factors (capped at 1 hour):
//
//	≤  1h  → ×1   (keep base TTL for live ranges)
//	≤  6h  → ×3
//	≤ 24h  → ×10
//	≤  7d  → ×20
//	>  7d  → 1h hard cap
func metadataWindowTTL(startRaw, endRaw string, baseTTL time.Duration) time.Duration {
	const maxTTL = time.Hour
	if startRaw == "" || endRaw == "" {
		return baseTTL
	}
	startNs, ok1 := parseLokiTimeToUnixNano(startRaw)
	endNs, ok2 := parseLokiTimeToUnixNano(endRaw)
	if !ok1 || !ok2 || endNs <= startNs {
		return baseTTL
	}
	window := time.Duration(endNs - startNs)
	clamp := func(d time.Duration) time.Duration {
		if d > maxTTL {
			return maxTTL
		}
		return d
	}
	switch {
	case window <= time.Hour:
		return baseTTL
	case window <= 6*time.Hour:
		return clamp(baseTTL * 3)
	case window <= 24*time.Hour:
		return clamp(baseTTL * 10)
	case window <= 7*24*time.Hour:
		return clamp(baseTTL * 20)
	default:
		return maxTTL
	}
}

func appendUniqueStrings(dst []string, values ...string) []string {
	if len(values) == 0 {
		return dst
	}
	seen := make(map[string]struct{}, safeAddCap(len(dst), len(values)))
	for _, existing := range dst {
		seen[existing] = struct{}{}
	}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		dst = append(dst, value)
	}
	return dst
}

// applyDefaultMetadataLookback injects a now-lookback..now window when the client
// supplies neither start nor end, leaving any client-supplied bound untouched.
// Used by both metadataQueryParams (/labels, /label/{name}/values) and handleSeries
// (/series) so the default-lookback guard cannot drift between the two surfaces.
//
// Semantics:
//   - both blank + lookback > 0 → inject (now-lookback, now)
//   - either bound supplied     → return as-is (client wins, no half-injection)
//   - lookback == 0             → return as-is (disables the guard, restores
//     prior unbounded-scan behavior; opt-out for operators who want full retention)
//
// The lookback==0 escape hatch is a deliberate operator override surfaced via
// the --metadata-default-lookback=0 flag.
func applyDefaultMetadataLookback(start, end string, lookback time.Duration) (string, string) {
	if lookback <= 0 {
		return start, end
	}
	if strings.TrimSpace(start) != "" || strings.TrimSpace(end) != "" {
		return start, end
	}
	now := time.Now()
	return fmt.Sprintf("%d", now.Add(-lookback).UnixNano()), fmt.Sprintf("%d", now.UnixNano())
}

// Loki lists labels and label values from its index at millisecond precision:
// the querier turns the request's bounds into Unix milliseconds and a chunk
// matches when its From <= end and its Through >= start, both milliseconds
// (registry semantics/labels-end-inclusive-like-loki). So Loki lists every row whose millisecond lies in
// [start, end] floored to milliseconds: a row at end, and with start == end
// (Grafana's "Show context", which sends the row's time in milliseconds) the
// rows of that millisecond. VictoriaLogs' time filter is [start, end) in
// nanoseconds, so lokiLabelStartToVL floors start to its millisecond and
// lokiLabelEndToVL moves end to the start of the next millisecond. Series and
// log queries keep their bounds, as in Loki. An empty or unparsable bound is
// returned unchanged.
func lokiLabelStartToVL(start string) string {
	ns, ok := parseLokiLabelBound(start)
	if !ok {
		return start
	}
	return strconv.FormatInt(floorToMillisecond(ns), 10)
}

func lokiLabelEndToVL(end string) string {
	ns, ok := parseLokiLabelBound(end)
	if !ok {
		return end
	}
	ms := floorToMillisecond(ns)
	if ms > math.MaxInt64-int64(time.Millisecond) {
		return end
	}
	return strconv.FormatInt(ms+int64(time.Millisecond), 10)
}

func parseLokiLabelBound(raw string) (int64, bool) {
	if strings.TrimSpace(raw) == "" {
		return 0, false
	}
	return parseLokiTimeToUnixNano(raw)
}

func floorToMillisecond(ns int64) int64 {
	ms := int64(time.Millisecond)
	if ns < 0 && ns%ms != 0 {
		return (ns/ms - 1) * ms
	}
	return ns / ms * ms
}

func (p *Proxy) metadataQueryParams(ctx context.Context, candidate, start, end, limit, search string) (url.Values, error) {
	params := url.Values{}
	translated, err := p.translateQueryWithContext(ctx, candidate)
	if err != nil {
		return nil, err
	}
	params.Set("query", translated)
	// Inject a default-lookback window when the client omits both bounds, so
	// /labels and /label/{name}/values do not trigger a full-retention VL scan.
	// Shared with handleSeries (/series) via applyDefaultMetadataLookback to
	// keep all three metadata surfaces in lockstep.
	start, end = applyDefaultMetadataLookback(start, end, p.metadataDefaultLookback)
	if strings.TrimSpace(start) != "" {
		params.Set("start", start)
	}
	if strings.TrimSpace(end) != "" {
		params.Set("end", end)
	}
	if strings.TrimSpace(limit) != "" {
		params.Set("limit", limit)
	}
	if search = strings.TrimSpace(search); search != "" {
		params.Set("q", search)
		params.Set("filter", "substring")
	}
	return params, nil
}

func (p *Proxy) fetchScopedLabelNames(ctx context.Context, rawQuery, start, end, search string, useInventoryCache bool) ([]string, error) {
	// Its callers answer /labels, which lists the names sorted: their hits and
	// VictoriaLogs' order never reach a client.
	ctx = withNamesOnlyListing(ctx)
	start, end = lokiLabelStartToVL(start), lokiLabelEndToVL(end)
	candidates := metadataQueryCandidates(rawQuery)
	var lastErr error
	for i, candidate := range candidates {
		params, err := p.metadataQueryParams(ctx, candidate, start, end, "", search)
		if err != nil {
			lastErr = err
			if i+1 < len(candidates) {
				p.observeInternalOperation(ctx, "discovery_fallback", "label_names_relaxed_after_error", 0)
			}
			continue
		}
		var labels []string
		if useInventoryCache {
			labels, err = p.fetchPreferredLabelNamesCached(ctx, params)
		} else {
			labels, err = p.fetchPreferredLabelNames(ctx, params)
		}
		if err != nil {
			lastErr = err
			if i+1 < len(candidates) {
				p.observeInternalOperation(ctx, "discovery_fallback", "label_names_relaxed_after_error", 0)
			}
			continue
		}
		if len(labels) == 0 && i+1 < len(candidates) {
			p.observeInternalOperation(ctx, "discovery_fallback", "label_names_empty_primary", 0)
		}
		return labels, nil
	}
	return nil, lastErr
}

// prefetchLabelsWindow starts, for a /labels request the response cache
// answered, the background reads a listing of its window would start after
// its answer (fillTouchedDays): the next window, moved back by minutes, then
// finds the hours it needs in memory. It reads only memory itself.
func (p *Proxy) prefetchLabelsWindow(r *http.Request) {
	if !p.metadataInventoryPrefetch || p.metadataMaxStaleness <= 0 || !p.metadataInventoryEnabled() || !p.supportsStreamMetadataEndpoints() {
		return
	}
	r = p.withRequestScope(r)
	ctx := withNamesOnlyListing(r.Context())
	candidates := metadataQueryCandidates(r.FormValue("query"))
	if len(candidates) == 0 {
		return
	}
	params, err := p.metadataQueryParams(ctx, candidates[0], lokiLabelStartToVL(r.FormValue("start")), lokiLabelEndToVL(r.FormValue("end")), "", p.labelSearchParam(r))
	if err != nil {
		return
	}
	const path = "/select/logsql/stream_field_names"
	now := time.Now()
	plan, ok := p.inventoryPlan(path, params, now)
	if !ok {
		return
	}
	_, countable := inventoryQueryShape(params.Get("query"))
	p.fillTouchedDays(ctx, path, params, p.inventoryKeyBase(ctx, path, params), plan, now, countable, false)
}

func (p *Proxy) fetchScopedLabelValues(ctx context.Context, labelName, rawQuery, start, end, limit, search string) ([]string, error) {
	start, end = lokiLabelStartToVL(start), lokiLabelEndToVL(end)
	candidates := metadataQueryCandidates(rawQuery)
	var lastErr error
	for i, candidate := range candidates {
		params, err := p.metadataQueryParams(ctx, candidate, start, end, limit, search)
		if err != nil {
			lastErr = err
			if i+1 < len(candidates) {
				p.observeInternalOperation(ctx, "discovery_fallback", "label_values_relaxed_after_error", 0)
			}
			continue
		}
		params.Set("query", p.labelValuesSelector(params.Get("query")))
		values, err := p.fetchPreferredLabelValues(ctx, labelName, params)
		if err != nil {
			lastErr = err
			if i+1 < len(candidates) {
				p.observeInternalOperation(ctx, "discovery_fallback", "label_values_relaxed_after_error", 0)
			}
			continue
		}
		if len(values) == 0 && i+1 < len(candidates) {
			p.observeInternalOperation(ctx, "discovery_fallback", "label_values_empty_primary", 0)
		}
		return values, nil
	}
	return nil, lastErr
}

func (p *Proxy) snapshotDeclaredLabelFields() []string {
	if p == nil || len(p.declaredLabelFields) == 0 {
		return nil
	}
	out := make([]string, len(p.declaredLabelFields))
	copy(out, p.declaredLabelFields)
	return out
}

// nativeCoalescerKey builds a coalescer key for raw VL backend calls (field_names, streams).
// It scopes by orgID and per-user auth fingerprint so concurrent requests from different tenants
// or users (when downstream ACLs depend on forwarded credentials) do not share one backend response.
func (p *Proxy) nativeCoalescerKey(prefix string, ctx context.Context, params url.Values) string {
	key := prefix + ":" + getOrgID(ctx) + ":" + params.Encode()
	if origReq, ok := ctx.Value(origRequestKey).(*http.Request); ok && origReq != nil {
		if fp := p.fingerprintFromCtx(ctx, origReq); fp != "" {
			key += ":auth:" + fp
		}
	}
	return key
}

// A partial listing can omit a value, and a partial existence probe can
// look like an empty result. Neither can establish a cacheable answer.
func (p *Proxy) metadataReadError(status int, body []byte) error {
	if status == http.StatusOK {
		return nil
	}
	if status >= http.StatusBadRequest {
		return p.redactedBackendStatusError("", status, body)
	}
	return lokierr.BackendFailed(errors.New("incomplete metadata response"))
}

func (p *Proxy) vlGetMetadataCoalesced(ctx context.Context, path string, params url.Values) (int, []byte, error) {
	key := p.vlMetadataCoalesceKey(ctx, path, params)
	status, _, body, err := p.coalescer.DoWithGuardCtx(ctx, key, p.breaker.Allow, func(callCtx context.Context) (*http.Response, error) {
		// The time a row count of this query is compared with (budgetedInventoryCount).
		done, ok := p.startInventoryListing(ctx, params.Get("query")), false
		defer func() { done(ok) }()
		resp, err := p.vlGetInner(callCtx, path, params)
		ok = err == nil && resp != nil && resp.StatusCode == http.StatusOK
		return resp, err
	})
	if errors.Is(err, mw.ErrGuardRejected) {
		return 0, nil, errBreakerOpen
	}
	if err != nil {
		return 0, nil, err
	}
	return status, body, nil
}

// vlMetadataCoalesceKey identifies one metadata call for single-flighting.
// It carries the tenant and the per-user auth fingerprint so users never share
// a backend response, and a background marker so a background refresh that is
// skipped by the metadata-scan limiter never becomes the leader a synchronous
// request waits on: the user's own call must queue for its slot.
func (p *Proxy) vlMetadataCoalesceKey(ctx context.Context, path string, params url.Values) string {
	key := "vlmeta:get:" + getOrgID(ctx) + ":" + path + "?" + params.Encode() + responseCapKeySuffix(ctx) + p.deleteListingKeySuffix(ctx)
	if origReq, ok := ctx.Value(origRequestKey).(*http.Request); ok && origReq != nil {
		if fp := p.fingerprintFromCtx(ctx, origReq); fp != "" {
			key += ":auth:" + fp
		}
	}
	if isBackgroundInventory(ctx) {
		key += ":bg"
	}
	return key
}

func (p *Proxy) fetchVLFieldNames(ctx context.Context, path string, params url.Values) ([]string, error) {
	items, err := p.fetchVLListing(ctx, path, params)
	if err != nil {
		return nil, err
	}
	fields := listingValues(items)
	if strings.HasSuffix(path, "/stream_field_names") {
		p.labelsFor(ctx).LearnStreamFieldAliases(fields)
	} else {
		p.labelsFor(ctx).LearnFieldAliases(fields)
	}
	return fields, nil
}

// labelCacheBypassKey is a context key that instructs fetchStreamFieldNamesCached
// and fetchAllFieldNamesCached to skip their in-process short-TTL cache lookup.
// Background refresh goroutines set it so a refresh actually re-queries
// VictoriaLogs instead of re-reading the response it is meant to replace.
type labelCacheBypassKey struct{}

// fetchStreamFieldNamesCached wraps the stream_field_names VL call with a short-lived
// internal cache (always-on regardless of -cache-disabled). All label_values and
// label_names requests for the same query+timerange share one backend call.
//
// The call always covers the full requested [start, end] range, matching Loki's
// /labels contract: every label name with data anywhere in the range is returned
// on the first response. stream_field_names is used on both the synchronous and
// the background path because it lists only stream labels; field_names would also
// list message and structured fields that Loki never reports as labels.
func (p *Proxy) fetchStreamFieldNamesCached(ctx context.Context, params url.Values) ([]string, error) {
	prefix := "sfn:"
	if isNamesOnlyListing(ctx) {
		// The names of a names-only listing are not in VictoriaLogs' order,
		// which other readers of this cache keep.
		prefix = "sfn:names:"
	}
	cacheKey := p.metadataFieldNamesCacheKey(ctx, prefix, params)
	if ctx.Value(labelCacheBypassKey{}) == nil {
		if fields, ok := p.cachedFieldNames(ctx, cacheKey); ok {
			return fields, nil
		}
	}
	fields, err := p.fetchVLFieldNames(ctx, "/select/logsql/stream_field_names", params)
	if err != nil {
		return nil, err
	}
	if !isInventoryWarm(ctx) { // a warm fill answers no request
		p.storeFieldNames(cacheKey, fields)
	}
	return fields, nil
}

func (p *Proxy) metadataFieldNamesCacheKey(ctx context.Context, prefix string, params url.Values) string {
	cacheKey := prefix + getOrgID(ctx) + ":" + params.Encode() + p.deleteListingKeySuffix(ctx)
	if origReq, ok := ctx.Value(origRequestKey).(*http.Request); ok && origReq != nil {
		if fp := p.fingerprintFromCtx(ctx, origReq); fp != "" {
			cacheKey += ":auth:" + fp
		}
	}
	return cacheKey
}

// storeFieldNames caches a field-name list. An empty list (a window without
// data) uses the negative TTL like the endpoint caches, which can be longer than
// this cache's default TTL when a disk or write-through minimum TTL is raised.
func (p *Proxy) storeFieldNames(cacheKey string, fields []string) {
	encoded, err := json.Marshal(fields)
	if err != nil {
		return
	}
	if len(fields) == 0 {
		p.streamFieldNamesCache.SetWithTTL(cacheKey, encoded, p.metadataNegativeTTL())
		return
	}
	p.streamFieldNamesCache.Set(cacheKey, encoded)
}

func (p *Proxy) cachedFieldNames(ctx context.Context, cacheKey string) ([]string, bool) {
	cached, ok := p.cacheGet(ctx, p.streamFieldNamesCache, cacheKey)
	if !ok {
		return nil, false
	}
	var fields []string
	if err := json.Unmarshal(cached, &fields); err != nil {
		return nil, false
	}
	return fields, true
}

// metadataMaxFieldNamesWindow bounds the stream listing detected_fields reads to
// tell stream labels from fields (fetchNativeStreamLabelSet in drilldown.go). It
// is NOT applied to detected_labels, /labels or /label/{name}/values, which cover
// the full requested range.
const metadataMaxFieldNamesWindow = 5 * time.Minute

// capMetadataStartOnly caps the start of the time range to at most maxWindow before
// end, without bucketing either timestamp. This preserves the original end value so
// that recently-ingested data (within the last bucket interval) is never excluded,
// while still bounding the VL scan range to avoid O(days) scans.
func capMetadataStartOnly(params url.Values, maxWindow time.Duration) url.Values {
	startRaw := firstNonEmpty(params.Get("start"), params.Get("from"))
	endRaw := firstNonEmpty(params.Get("end"), params.Get("to"))
	if startRaw == "" || endRaw == "" {
		return params
	}
	startNs, ok1 := parseLokiTimeToUnixNano(startRaw)
	endNs, ok2 := parseLokiTimeToUnixNano(endRaw)
	if !ok1 || !ok2 || endNs <= startNs {
		return params
	}
	maxNs := maxWindow.Nanoseconds()
	if endNs-startNs <= maxNs {
		return params
	}
	capped := url.Values{}
	for k, vs := range params {
		capped[k] = vs
	}
	capped.Set("start", fmt.Sprintf("%d", endNs-maxNs))
	capped.Set("end", fmt.Sprintf("%d", endNs))
	capped.Del("from")
	capped.Del("to")
	return capped
}

// fetchAllFieldNamesCached wraps field_names (all fields, not just stream index) with
// the same internal cache. Used for label-value candidate resolution: it only needs
// to discover VL field aliases (e.g. k8s_namespace_name -> k8s.namespace.name).
// Like fetchStreamFieldNamesCached it covers the full requested range, so a field
// that only has data early in the range still resolves.
func (p *Proxy) fetchAllFieldNamesCached(ctx context.Context, params url.Values) ([]string, error) {
	cacheKey := p.metadataFieldNamesCacheKey(ctx, "afn:", params)
	if ctx.Value(labelCacheBypassKey{}) == nil {
		if fields, ok := p.cachedFieldNames(ctx, cacheKey); ok {
			return fields, nil
		}
	}
	fields, err := p.fetchVLFieldNames(ctx, "/select/logsql/field_names", params)
	if err != nil {
		return nil, err
	}
	if !isInventoryWarm(ctx) { // a warm fill answers no request
		p.storeFieldNames(cacheKey, fields)
	}
	return fields, nil
}

func (p *Proxy) fetchVLFieldValues(ctx context.Context, path string, params url.Values) ([]string, error) {
	items, err := p.fetchVLListing(ctx, path, params)
	if err != nil {
		return nil, err
	}
	return listingValues(items), nil
}

func (p *Proxy) fetchPreferredLabelNames(ctx context.Context, params url.Values) ([]string, error) {
	declared := p.snapshotDeclaredLabelFields()
	if p.labelTranslator.listsAliases() && isNamesOnlyListing(ctx) {
		// /labels lists an alias for a field with data only, so it keeps the
		// declared fields apart from VictoriaLogs' names (lokiLabelListing).
		declared = nil
	}
	listing, recent := ctx.Value(activeLabelListingKey{}).(*activeLabelListing)
	if p.supportsStreamMetadataEndpoints() {
		var labels []string
		var err error
		if recent {
			labels, err = p.readRecentLabelNames(ctx, params, listing)
		} else {
			labels, err = p.fetchStreamFieldNamesCached(ctx, params)
		}
		if err == nil {
			return appendDeclaredLabelFieldsIfData(labels, declared), nil
		}
		if !shouldFallbackToGenericMetadata(err) {
			return nil, err
		}
	}
	if recent && p.labelNamesActiveIndex {
		// Never share generic field names across different request ranges.
		return nil, errLiveNamesUnavailable
	}
	return p.genericLabelNames(ctx, params, declared)
}

func (p *Proxy) genericLabelNames(ctx context.Context, params url.Values, declared []string) ([]string, error) {
	fallback, fallbackErr := p.fetchVLFieldNames(ctx, "/select/logsql/field_names", params)
	if fallbackErr != nil {
		return nil, fallbackErr
	}
	// field_names also lists non-stream fields; a stored detected_level there
	// is structured metadata for Loki, not a label.
	filtered := fallback[:0:0]
	for _, name := range fallback {
		if name != detectedLevelLabel {
			filtered = append(filtered, name)
		}
	}
	return appendDeclaredLabelFieldsIfData(filtered, declared), nil
}

// appendDeclaredLabelFieldsIfData adds operator-declared label fields to a label
// name inventory, but only when VictoriaLogs reported data for the window. Loki
// returns no label names for a window without data.
//
// "Data" here means stream labels: rows ingested with no stream fields
// (_stream={}) have no stream label names, so /labels is empty for a window
// holding only such rows. Loki cannot store such rows at all (a push needs at
// least one label), so this has no Loki-originated equivalent.
func appendDeclaredLabelFieldsIfData(labels, declared []string) []string {
	if len(labels) == 0 {
		return labels
	}
	return appendUniqueStrings(labels, declared...)
}

func (p *Proxy) fetchPreferredLabelNamesCached(ctx context.Context, params url.Values) ([]string, error) {
	if p == nil || p.cache == nil {
		return p.fetchPreferredLabelNames(ctx, params)
	}

	cacheKey := "label_inventory:" + getOrgID(ctx) + ":" + readCacheKeyVersion("label_inventory") + ":" + params.Encode()
	if isNamesOnlyListing(ctx) {
		// Not in VictoriaLogs' order, which targetLabels resolution reads.
		cacheKey += ":names"
	}
	if origReq, ok := ctx.Value(origRequestKey).(*http.Request); ok && origReq != nil {
		if fp := p.fingerprintFromCtx(ctx, origReq); fp != "" {
			cacheKey += ":auth:" + fp
		}
	}
	if cached, ok := p.cacheGet(ctx, p.cache, cacheKey); ok {
		var labels []string
		if err := json.Unmarshal(cached, &labels); err == nil {
			return labels, nil
		}
	}

	labels, err := p.fetchPreferredLabelNames(ctx, params)
	if err != nil {
		return nil, err
	}
	// Skip caching empty label-name responses. VL legitimately returns an
	// empty list during ingestion startup, transient backend hiccups, or
	// when the query window pre-dates any data; caching that response
	// blanks out Drilldown/Explore label selectors for the full TTL even
	// after data appears.
	if len(labels) > 0 {
		if encoded, err := json.Marshal(labels); err == nil {
			p.cache.SetWithTTL(cacheKey, encoded, CacheTTLs["label_inventory"])
		}
	}
	return labels, nil
}

// unscopedResolutionParams returns the params of the unscoped listing of the
// same window, tenant and options, when params are scoped by a selector.
func (p *Proxy) unscopedResolutionParams(ctx context.Context, params url.Values) (url.Values, bool) {
	if isInventoryWarm(ctx) || !p.supportsStreamMetadataEndpoints() {
		return nil, false
	}
	candidates := metadataQueryCandidates("")
	if len(candidates) == 0 {
		return nil, false
	}
	unscoped, err := p.translateQueryWithContext(ctx, candidates[0])
	if err != nil || strings.TrimSpace(unscoped) == strings.TrimSpace(params.Get("query")) {
		return nil, false
	}
	out := make(url.Values, len(params))
	for k, vs := range params {
		out[k] = vs
	}
	out.Set("query", unscoped)
	return out, true
}

func (p *Proxy) fetchPreferredLabelValues(ctx context.Context, labelName string, params url.Values) ([]string, error) {
	// When the field the resolution checks first is a declared label field,
	// every resolution's names hold it (the declared fields are added to them),
	// so it resolves to that field alone whatever VictoriaLogs lists, under any
	// selector: no field-name listing is read and one resolution serves.
	if field := p.labelTranslator.firstLabelCandidate(labelName); field != "" && slices.Contains(p.declaredLabelFields, field) {
		p.learnFromCachedFieldNames(ctx, params)
		return p.readLabelValueFields(ctx, []string{field}, params)
	}
	// Positive evidence under a selector also establishes membership in
	// the unscoped names. Only the first literal candidate can win without
	// seeing the other fields. An empty answer still needs alias resolution.
	provedEmpty := false
	if p.metadataScanLimiter != nil && p.supportsStreamMetadataEndpoints() &&
		labelName != "" && isValidLabelName(labelName) && !strings.Contains(labelName, "_") &&
		p.labelTranslator.firstLabelCandidate(labelName) == labelName {
		query := params.Get("query")
		if name, _ := exactLabelPredicate(query); query == "*" || name != "" {
			if vals, proved := p.streamLabelValuesByProof(withNamesOnlyListing(ctx), labelName, params); proved {
				if len(vals) > 0 {
					p.learnFromCachedFieldNames(ctx, params)
					return slices.Compact(vals), nil
				}
				// An alias can still supply values unless the entire selector
				// is empty. A column equality alone cannot establish that.
				if name != "" {
					probe := ctx
					if deleteFilterModeFrom(ctx) == deleteFilterRows {
						probe = withDeleteUnfilteredRoute(ctx)
					}
					if found, err := p.streamProofMatches(probe, params, query); err == nil && !found {
						return []string{}, nil
					}
				}
				provedEmpty = true
			}
		}
	}
	read := func(fields []string) ([]string, error) {
		if provedEmpty && len(fields) == 1 && fields[0] == labelName {
			return []string{}, nil
		}
		return p.readLabelValueFields(ctx, fields, params)
	}
	// Under a selector, the field names that resolve the label are first read
	// unscoped: the unscoped listing of the window is shared by every selector
	// and kept warm, while the selector's own is a new listing for each
	// selector. The unscoped names are a superset of the selector's, and a
	// candidate they resolve to that is not among the selector's names has no
	// row under the selector, so it lists no value. Any non-empty answer is
	// therefore the one the selector's names give (see
	// TestLabelValuesUnscopedResolution*); an empty one is resolved again with
	// the selector's names, unless that resolution cannot name a field the
	// first one did not read (labelResolution.scopeCanChange).
	if unscoped, ok := p.unscopedResolutionParams(ctx, params); ok {
		resolution, err := p.resolveLabelValueFields(ctx, labelName, unscoped)
		if err != nil {
			return nil, err
		}
		values, err := read(resolution.candidates)
		if err != nil || len(values) > 0 || !p.scopeCanChange(p.labelsFor(ctx), labelName, resolution) {
			return values, err
		}
	}
	resolution, err := p.resolveLabelValueFields(ctx, labelName, params)
	if err != nil {
		return nil, err
	}
	return read(resolution.candidates)
}

// learnFromCachedFieldNames learns the field aliases (LearnFieldAliases) of the
// window's unscoped field names when they are cached, as the resolution's own
// field_names read would, so that a label resolved without one still teaches
// what a cached listing knows. It reads nothing from VictoriaLogs.
func (p *Proxy) learnFromCachedFieldNames(ctx context.Context, params url.Values) {
	if p.labelTranslator == nil || p.labelTranslator.style != LabelStyleUnderscores {
		return
	}
	namesParams := params
	if unscoped, ok := p.unscopedResolutionParams(ctx, params); ok {
		namesParams = unscoped
	}
	if fields, ok := p.cachedFieldNames(ctx, p.metadataFieldNamesCacheKey(ctx, "afn:", namesParams)); ok {
		p.labelsFor(ctx).LearnFieldAliases(fields)
	}
}

// labelResolution is the fields a label's values are read from, the names
// they were resolved from (the field names with the declared fields added),
// and whether they came from a fallback because those names resolve none.
type labelResolution struct {
	candidates []string
	available  []string
	fallback   bool
}

// scopeCanChange reports whether resolving a label again from a selector's
// field names can name a field the unscoped resolution r did not, so that its
// values can differ from the empty answer r's fields gave under the selector.
// The selector's names are a subset of r.available that still holds every
// declared field, and every step of ResolveLabelCandidates keeps a field by
// the label and the field alone, so the selector's resolution is the first
// step with a field among its names:
//   - r came from the fallback: no step has a field in r.available, so none
//     has one in the subset, and the selector's resolution falls back to the
//     same field;
//   - a field of r is declared: the subset holds it and no earlier step has a
//     field, so the same step resolves to fields of r;
//   - otherwise it names a field outside r only if r.available holds one some
//     step keeps (resolving the rest of r.available finds it), or through the
//     fallback, which reads ToVL(label).
func (p *Proxy) scopeCanChange(lt *LabelTranslator, labelName string, r labelResolution) bool {
	if r.fallback {
		return false
	}
	for _, field := range r.candidates {
		if slices.Contains(p.declaredLabelFields, field) {
			return false
		}
	}
	rest := make([]string, 0, len(r.available))
	for _, field := range r.available {
		if !slices.Contains(r.candidates, field) {
			rest = append(rest, field)
		}
	}
	if len(rest) > 0 && len(lt.ResolveLabelCandidates(labelName, rest).candidates) > 0 {
		return true
	}
	return !slices.Contains(r.candidates, lt.ToVL(labelName))
}

// resolveLabelValueFields resolves the VictoriaLogs fields of labelName from
// the field names of namesParams.
func (p *Proxy) resolveLabelValueFields(ctx context.Context, labelName string, namesParams url.Values) (labelResolution, error) {
	// The field names resolve candidates by membership: neither the listing's
	// hits nor its order reach the client.
	ctx = withNamesOnlyListing(ctx)
	// Use cached field_names for candidate resolution (fast: 0.25s cold, instant cached).
	// Candidate resolution only needs to discover VL field aliases (e.g. k8s_namespace_name →
	// k8s.namespace.name); field_names provides this at much lower cost than stream_field_names.
	streamFields := []string{}
	if p.supportsStreamMetadataEndpoints() {
		fields, err := p.fetchAllFieldNamesCached(ctx, namesParams)
		if err != nil && !shouldFallbackToGenericMetadata(err) {
			return labelResolution{}, err
		}
		streamFields = fields
	}
	streamFields = appendUniqueStrings(streamFields, p.snapshotDeclaredLabelFields()...)

	out := labelResolution{available: streamFields}
	lt := p.labelsFor(ctx)
	resolution := lt.ResolveLabelCandidates(labelName, streamFields)
	if len(resolution.candidates) == 0 {
		out.fallback = true
		resolution = lt.ResolveLabelCandidates(labelName, p.snapshotDeclaredLabelFields())
	}
	if len(resolution.candidates) == 0 {
		resolution = fieldResolution{candidates: []string{lt.ToVL(labelName)}}
	}
	out.candidates = resolution.candidates
	return out, nil
}

// readLabelValueFields lists the values of the VictoriaLogs fields candidates
// over params, sorted and without duplicates.
func (p *Proxy) readLabelValueFields(ctx context.Context, candidates []string, params url.Values) ([]string, error) {
	if len(candidates) == 0 {
		return []string{}, nil
	}
	// The values are sorted below: neither a listing's hits nor its order
	// reach the client.
	ctx = withNamesOnlyListing(ctx)
	// The value fetch chooses the endpoint per candidate (see there): stream_field_values lists stream fields
	// only, field_values lists any field.
	//
	// VictoriaLogs answers stream_field_values only for a stream field (an empty list, not an error, for any other
	// field) and field_values for every field. Loki answers /label/{name}/values for indexed labels, so an undeclared
	// non-stream field keeps the empty stream answer; a field the operator declared (-stream-fields or
	// -extra-label-fields), which /labels lists, must have its values listed. On v1.50.0 and later the stream fields
	// are in the column index and field_values answers them too, in one call (capability.ColumnFieldValues); before
	// that the stream endpoint is tried first and field_values is read when it had no values.
	streamEndpoints := p.supportsStreamMetadataEndpoints()
	columnIndexed := p.supportsColumnIndexedFields()

	var values []string
	for _, candidate := range candidates {
		queryParams := url.Values{}
		for key, items := range params {
			for _, item := range items {
				queryParams.Add(key, item)
			}
		}
		queryParams.Set("field", candidate)

		isDeclared := slices.Contains(p.declaredLabelFields, candidate)
		var fieldValues []string
		var fieldErr error
		if !streamEndpoints || isDeclared && columnIndexed {
			fieldValues, fieldErr = p.fetchVLFieldValues(ctx, "/select/logsql/field_values", queryParams)
		} else {
			if proved, ok := p.streamLabelValuesByProof(ctx, candidate, params); ok {
				fieldValues = proved // label_values_stream_proof.go
			} else {
				fieldValues, fieldErr = p.fetchVLFieldValues(ctx, "/select/logsql/stream_field_values", queryParams)
			}
			if fieldErr != nil && shouldFallbackToGenericMetadata(fieldErr) {
				streamEndpoints = false // the backend has no stream endpoints: the rest of the lookup does not try them
				fieldValues, fieldErr = p.fetchVLFieldValues(ctx, "/select/logsql/field_values", queryParams)
			} else if fieldErr == nil && len(fieldValues) == 0 && isDeclared {
				fieldValues, fieldErr = p.fetchVLFieldValues(ctx, "/select/logsql/field_values", queryParams)
			}
		}
		if fieldErr != nil {
			return nil, fieldErr
		}
		if values == nil {
			values = make([]string, 0, len(fieldValues))
		}
		for _, value := range fieldValues {
			// field_values counts the rows that lack the field as the empty value; Loki has no label with an empty
			// value (a label with no value is not there), so it is not listed.
			if value != "" {
				values = append(values, value)
			}
		}
	}
	// Sorted, a value listed twice (by two candidates) is adjacent to its
	// copy: compacting gives the sorted set without a set of seen values.
	sort.Strings(values)
	return slices.Compact(values), nil
}

func (p *Proxy) shouldRefreshLabelsInBackground(remaining, ttl time.Duration) bool {
	if remaining <= 0 || ttl <= 0 {
		return false
	}
	threshold := (ttl * 4) / 5
	if threshold <= 0 {
		threshold = ttl / 2
	}
	return remaining <= threshold
}

// requestEndsWithin reports whether the request's end is within window of now.
// An omitted end means now, as in Loki. A request moved onto the step grid is
// judged on the end the client sent (stepAlignedRawEnd). An instant query
// (endpoint "query") ends at its evaluation time, Loki's time parameter: Loki
// reads neither end nor to there, and no other endpoint reads time.
func requestEndsWithin(r *http.Request, endpoint string, window time.Duration) bool {
	if r == nil || window <= 0 {
		return false
	}
	endRaw := requestEndRaw(r, endpoint)
	if endRaw == "" {
		return true
	}
	endNs, ok := parseLokiTimeToUnixNano(endRaw)
	if !ok {
		return false
	}
	nowNs := time.Now().UnixNano()
	if endNs > nowNs {
		endNs = nowNs
	}
	return nowNs-endNs <= window.Nanoseconds()
}

// isMetadataListEndpoint reports the endpoints Loki's results cache serves
// only for splits older than max_metadata_cache_freshness.
func isMetadataListEndpoint(endpoint string) bool {
	return endpoint == "labels" || endpoint == "label_values" || endpoint == "series"
}

// nearNowWindow returns how close to now a request's end must be for a cached
// answer to need a freshness check for endpoint, and whether the check applies.
// Metadata listings follow Loki's max_metadata_cache_freshness and are a
// correctness rule, independent of -recent-tail-refresh-enabled; the other
// endpoints keep the recent-tail refresh window.
func (p *Proxy) nearNowWindow(endpoint string) (time.Duration, bool) {
	if p == nil {
		return 0, false
	}
	if isMetadataListEndpoint(endpoint) {
		return p.metadataCacheFreshness, p.metadataCacheFreshness > 0
	}
	return p.recentTailRefreshWindow, p.recentTailRefreshEnabled && p.recentTailRefreshWindow > 0
}

// shouldBypassRecentTailCache reports whether a cache hit for a near-now request
// must be refetched. ttl is the TTL the entry was stored with (the endpoint TTL,
// or the window-scaled TTL for label listings): the entry's age is ttl minus its
// remaining TTL. A tier that shortens a TTL (non-owner shadow copy, negative
// TTL) only makes the entry look older, never younger, so a refetch is never
// missed.
func (p *Proxy) shouldBypassRecentTailCache(endpoint string, ttl, remaining time.Duration, r *http.Request) bool {
	return p.shouldBypassStaleEntry(endpoint, ttl, remaining, -1, r)
}

// shouldBypassStaleEntry is shouldBypassRecentTailCache for an entry whose age
// is known (age >= 0, from the time it was stored on this replica). A negative
// age falls back to ttl minus remaining. The known age is what keeps an entry
// stored with a shorter TTL than ttl (an empty answer, a non-owner shadow copy)
// from looking old: it is refetched once per max-staleness, not on every hit.
func (p *Proxy) shouldBypassStaleEntry(endpoint string, ttl, remaining, age time.Duration, r *http.Request) bool {
	window, ok := p.nearNowWindow(endpoint)
	if !ok || ttl <= 0 || remaining <= 0 {
		return false
	}
	if age < 0 {
		age = ttl - remaining
	}
	// The near-now freshness bypass must be able to fire BEFORE the cache entry
	// expires, otherwise it never triggers and live-tail Explore refreshes serve
	// stale data for the full TTL (the entry just expires and re-fetches on its
	// own schedule, ignoring this feature). If the configured max-staleness is
	// >= the endpoint TTL (e.g. query_range TTL 10s vs default max-staleness 15s),
	// clamp it to mid-TTL so near-now requests go fresh well within one TTL.
	maxStaleness := p.recentTailRefreshMaxStaleness
	if maxStaleness >= ttl {
		maxStaleness = ttl / 2
	}
	if age < maxStaleness {
		return false
	}
	return requestEndsWithin(r, endpoint, window)
}

// metadataCacheLookup reads a /labels or /label/{name}/values entry and decides
// what the request does with it. serve: the entry may be answered as is.
// freshFetch: the request ends within max-metadata-cache-freshness of now and
// has no entry or a stale one, so it is answered from the backend (through the
// inventory) and skips the short exact-window caches and the hot values index,
// like Loki reading the last 24h live. An entry is stale when it is older than
// max-staleness; an empty answer is stored with the negative TTL, which only
// matters when the entry's age is unknown.
func (p *Proxy) metadataCacheLookup(endpoint, cacheKey string, ttl time.Duration, r *http.Request) (cached []byte, remaining time.Duration, serve, freshFetch bool) {
	cached, remaining, age, _, hit := p.endpointReadCacheEntryAge(r.Context(), endpoint, cacheKey)
	window, enabled := p.nearNowWindow(endpoint)
	nearNow := enabled && requestEndsWithin(r, endpoint, window)
	stale := false
	if hit {
		if metadataListPayloadEmpty(cached) {
			ttl = p.metadataNegativeTTL()
		}
		if stale = p.shouldBypassStaleEntry(endpoint, ttl, remaining, age, r); stale {
			p.noteFreshnessBypass(endpoint, cacheKey)
		}
	}
	return cached, remaining, hit && !stale, nearNow && (!hit || stale)
}

// syncFetchStrings runs a synchronous label listing fetch so concurrent requests
// for the same cache key share one backend pass (a near-now request refetches
// a stale hit, so a burst of identical refreshes would otherwise each scan).
// A leader whose own request went away, or whose own deadline passed (a
// background edge refresh), fails its waiters with that error; a waiter that
// is still alive runs the fetch again.
func (p *Proxy) syncFetchStrings(ctx context.Context, cacheKey string, fetch func() ([]string, error)) ([]string, error) {
	values, _, err := p.syncFetchStringsAt(ctx, cacheKey, fetch)
	return values, err
}

// sharedFetch is the result of a shared listing fetch and when its leader
// started reading VictoriaLogs.
type sharedFetch struct {
	values  []string
	started time.Time
}

// syncFetchStringsAt is syncFetchStrings that also returns when the shared
// fetch started, which is how old the listing's near-now edge is.
func (p *Proxy) syncFetchStringsAt(ctx context.Context, cacheKey string, fetch func() ([]string, error)) ([]string, time.Time, error) {
	for attempt := 0; ; attempt++ {
		led := false
		v, err, _ := p.labelRefreshGroup.Do("sync:"+cacheKey, func() (interface{}, error) {
			led = true
			started := time.Now()
			values, err := fetch()
			return sharedFetch{values: values, started: started}, err
		})
		if err != nil {
			if attempt < 2 && ctx.Err() == nil && (errors.Is(err, context.Canceled) || !led && errors.Is(err, context.DeadlineExceeded)) {
				continue
			}
			return nil, time.Time{}, err
		}
		shared, _ := v.(sharedFetch)
		if shared.values == nil {
			return nil, shared.started, nil
		}
		// Waiters get their own copy: callers sort and filter in place.
		return append(make([]string, 0, len(shared.values)), shared.values...), shared.started, nil
	}
}

// snapshotForwardedAuth captures the configured forward headers and cookies from r into
// a minimal synthetic request that is safe to use from background goroutines after the
// original request has been closed. Returns nil when no forwarding is configured.
func (p *Proxy) snapshotForwardedAuth(r *http.Request) *http.Request {
	if r == nil {
		return nil
	}
	// Preserve routing even with no forwarded credentials, so a reload cannot
	// redirect background work whose cache key was captured before the reload.
	ctx := context.WithValue(context.Background(), requestRoutingKey{}, p.routingForContext(r.Context()))
	snap := (&http.Request{Header: p.forwardedIdentityHeaders(r)}).WithContext(ctx)
	snap.Header.Set("X-Scope-OrgID", r.Header.Get("X-Scope-OrgID"))
	for _, cookie := range r.Cookies() {
		if p.forwardCookies["*"] || p.forwardCookies[cookie.Name] {
			snap.AddCookie(cookie)
		}
	}
	return snap
}

func (p *Proxy) labelBackgroundTimeout() time.Duration {
	if p.client != nil && p.client.Timeout > 0 && p.client.Timeout < 10*time.Second {
		return p.client.Timeout
	}
	return 10 * time.Second
}

func (p *Proxy) refreshLabelsCacheAsync(orgID, cacheKey, rawQuery, start, end, search string, savedReq *http.Request) {
	refreshKey := "refresh:labels:" + cacheKey
	go func() {
		_, err, _ := p.labelRefreshGroup.Do(refreshKey, func() (interface{}, error) {
			// Background refreshes re-query the full user-requested range, like the
			// synchronous path. Use a longer timeout since VL may need to scan more
			// data for wide ranges.
			timeout := 60 * time.Second
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			if orgID != "" {
				ctx = context.WithValue(ctx, orgIDKey, orgID)
			}
			if savedReq != nil {
				ctx = context.WithValue(ctx, origRequestKey, savedReq)
			}
			// Bypass the in-process field-names cache so VL is actually re-queried.
			ctx = context.WithValue(ctx, labelCacheBypassKey{}, true)
			// A refresh never queues for a metadata-scan slot: the stale entry
			// keeps serving and the next hit schedules another refresh.
			ctx = withBackgroundInventory(ctx)

			labels, fetchErr := p.fetchScopedLabelNames(ctx, rawQuery, start, end, search, false)
			if fetchErr != nil {
				return nil, fetchErr
			}

			labels = p.lokiLabelListing(ctx, labels)
			// Write back with the same window-scaled TTL the handler compares the
			// remaining TTL against; the base TTL would make every later hit look
			// stale and schedule another full-range refresh.
			p.storeLabelsCache("labels", cacheKey, labels, metadataWindowTTL(start, end, p.cacheTTLLabels))
			return nil, nil
		})
		if err != nil {
			p.log.Debug("background labels refresh failed", "cache_key", cacheKey, "error", err)
		}
	}()
}

func (p *Proxy) refreshLabelValuesCacheAsync(orgID, cacheKey, labelName, rawQuery, start, end, limit, search string, savedReq *http.Request) {
	refreshKey := "refresh:label_values:" + cacheKey
	go func() {
		_, err, _ := p.labelRefreshGroup.Do(refreshKey, func() (interface{}, error) {
			ctx, cancel := context.WithTimeout(context.Background(), p.labelBackgroundTimeout())
			defer cancel()
			if orgID != "" {
				ctx = context.WithValue(ctx, orgIDKey, orgID)
			}
			if savedReq != nil {
				ctx = context.WithValue(ctx, origRequestKey, savedReq)
			}
			ctx = withBackgroundInventory(ctx)
			ctx = withLabelValuesResponseCap(ctx, p.labelValuesMaxResponseBytes(orgID))

			var (
				values   []string
				fetchErr error
			)

			if labelName == "service_name" {
				values, fetchErr = p.serviceNameValues(ctx, rawQuery, lokiLabelStartToVL(start), lokiLabelEndToVL(end))
			} else {
				values, fetchErr = p.fetchScopedLabelValues(ctx, labelName, rawQuery, start, end, limit, search)
			}
			if fetchErr != nil {
				return nil, fetchErr
			}

			p.updateLabelValuesIndex(p.scopedIndexOrg(savedReq, orgID), labelName, values)
			if p.labelValuesBrowseMode(rawQuery) {
				if indexedValues, ok := p.selectLabelValuesFromIndex(p.scopedIndexOrg(savedReq, orgID), labelName, "", 0, p.defaultLabelValuesLimit(limit)); ok {
					values = indexedValues
				}
			}
			// Skip caching empty values — background refresh would otherwise
			// overwrite a stale-but-non-empty entry with an empty one.
			if len(values) > 0 {
				p.setEndpointReadCacheWithTTL("label_values", cacheKey, lokiLabelsResponse(values), metadataWindowTTL(start, end, p.cacheTTLLabelValues))
			}
			return nil, nil
		})
		if err != nil {
			p.log.Debug("background label values refresh failed", "cache_key", cacheKey, "label", labelName, "error", err)
		}
	}()
}

// labelWarmupWindows are the standard Grafana time-picker presets that the proxy
// pre-populates on startup and keeps warm via the periodic keep-warm loop.
var labelWarmupWindows = []time.Duration{
	time.Hour,
	6 * time.Hour,
	24 * time.Hour,
	7 * 24 * time.Hour,
}

// warmMetadataCacheOnStartup pre-populates the label cache for common Grafana time
// presets (Last 1h, 6h, 24h, 7d). On startup any entries loaded from disk are served
// immediately (fast start); this goroutine refreshes entries that are expired or have
// less than warmupStaleThreshold remaining TTL so users always see fresh data on first
// request. Runs in a background goroutine; does not block startup.
func (p *Proxy) warmMetadataCacheOnStartup() {
	const warmupStaleThreshold = 30 * time.Second
	stop := p.keepWarmStop // closed by Shutdown
	p.keepWarmWG.Add(1)
	go func() {
		defer p.keepWarmWG.Done()
		// Wait until VL is reachable before warming. Exponential backoff up to 10s
		// per retry; total deadline 60s aligns with Kubernetes readiness probe timeout.
		warmCtx, warmCancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer warmCancel()
		if stop != nil {
			go func() {
				select {
				case <-stop:
					warmCancel()
				case <-warmCtx.Done():
				}
			}()
		}

		backoff := 2 * time.Second
		for {
			status, _, err := p.vlGetMetadataCoalesced(warmCtx, "/health", url.Values{})
			if err == nil && status < 500 {
				break
			}
			select {
			case <-warmCtx.Done():
				p.log.Debug("label cache warmup aborted: VL not ready within deadline")
				return
			case <-time.After(backoff):
				if backoff < 10*time.Second {
					backoff *= 2
				}
			}
		}

		// Jitter: spread startup warmup across a random window to prevent
		// all fleet instances from hammering VL with wide-range queries at once.
		if p.warmupMaxJitter > 0 {
			jitter := time.Duration(rand.Int64N(int64(p.warmupMaxJitter)))
			select {
			case <-warmCtx.Done():
				return
			case <-time.After(jitter):
			}
		}

		// Use a very short TTL for startup warmup so stale pre-ingestion cache
		// entries expire quickly. The keep-warm loop re-populates with the
		// full labels TTL once actual label data is available.
		//
		// Only the presets below the long-range threshold are warmed at
		// start. Replicas start together, and eleven of them warming the 6h,
		// 24h and 7d presets at once (12-36 s each under the crowd, against
		// 1-9 s alone) took a cold 8 GiB VictoriaLogs from 0 to 7.6 GiB in
		// 40 s and OOM-killed it 55 s after start. The long presets are
		// warmed by the jittered keep-warm loop through the adaptive
		// metadata-scan limiter, or by the first request that needs them.
		const startupWarmupTTL = 10 * time.Second
		if !p.metadataScanLimiter.backendHealthy(warmCtx) {
			// VictoriaLogs is short of memory or of select slots: warming now
			// would add to what it cannot serve. The keep-warm loop tries
			// again on its jittered schedule.
			p.log.Debug("label cache warmup deferred: backend busy")
			return
		}
		p.warmLabelWindows(warmCtx, warmupStaleThreshold, startupWarmupTTL, false, p.backendHeavyQueryMinRange)
	}()
}

// queryPeerHas asks a single peer which of the given cache keys it has, and their
// remaining TTLs. Uses /_cache/has — no value data is transferred.
// Returns nil on error (treated as "peer has nothing").
func (p *Proxy) queryPeerHas(ctx context.Context, peerAddr string, keys []string) map[string]cache.PeerKeyPresence {
	joined := url.QueryEscape(strings.Join(keys, ","))
	endpoint := fmt.Sprintf("http://%s/_cache/has?keys=%s", peerAddr, joined)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil
	}
	if p.peerAuthToken != "" {
		req.Header.Set("X-Peer-Token", p.peerAuthToken)
	}
	req.Header.Set("Accept-Encoding", "zstd, gzip")
	resp, err := p.client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	if err := decodeCompressedHTTPResponse(resp, p.decodedBodyLimit()); err != nil {
		return nil
	}
	body, err := readBodyLimited(resp.Body, 64<<10) // presence index is tiny
	if err != nil {
		return nil
	}
	var presence map[string]cache.PeerKeyPresence
	if err := json.Unmarshal(body, &presence); err != nil {
		return nil
	}
	return presence
}

// fetchCacheKeysFromPeers performs a two-phase batch peer warmup for a set of cache keys.
//
//  1. Discovery (tiny) — ask each peer "which of these N keys do you have?" via a
//     single /_cache/has request per peer. No value data transferred.
//  2. Fetch (targeted) — for each key, pull the value from the peer with the highest
//     remaining TTL (freshest copy) via /_cache/get.
//
// cacheEndpoint is the namespace used when storing entries locally (e.g. "labels",
// "query_range"). For a fleet of P peers and K keys this costs P+K' network round-trips
// instead of the naive P×K approach (K' ≤ K = keys covered by peers).
// Returns the set of keys that were successfully warmed from peers.
func (p *Proxy) fetchCacheKeysFromPeers(ctx context.Context, cacheEndpoint string, cacheKeys []string, ttl time.Duration) map[string]bool {
	if p.peerCache == nil || len(cacheKeys) == 0 {
		return nil
	}
	peers := p.peerCache.Peers()
	if len(peers) == 0 {
		return nil
	}

	type peerResult struct {
		addr     string
		presence map[string]cache.PeerKeyPresence
	}
	ch := make(chan peerResult, len(peers))
	for _, peerAddr := range peers {
		addr := strings.TrimSpace(peerAddr)
		if addr == "" {
			ch <- peerResult{}
			continue
		}
		go func(a string) {
			hasCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			ch <- peerResult{addr: a, presence: p.queryPeerHas(hasCtx, a, cacheKeys)}
		}(addr)
	}

	// bestPeer[key] = addr with the highest remaining TTL for that key.
	bestTTL := make(map[string]int64, len(cacheKeys))
	bestPeer := make(map[string]string, len(cacheKeys))
	for range peers {
		pr := <-ch
		if pr.presence == nil {
			continue
		}
		for key, info := range pr.presence {
			if info.OK && info.TTLMs > bestTTL[key] {
				bestTTL[key] = info.TTLMs
				bestPeer[key] = pr.addr
			}
		}
	}

	// Phase 2: fetch values only for keys we need, from the best peer.
	warmed := make(map[string]bool, len(cacheKeys))
	for _, key := range cacheKeys {
		addr, ok := bestPeer[key]
		if !ok {
			continue // no peer has this key
		}
		getCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		endpoint := fmt.Sprintf("http://%s/_cache/get?key=%s", addr, url.QueryEscape(key))
		req, err := http.NewRequestWithContext(getCtx, http.MethodGet, endpoint, nil)
		if err != nil {
			cancel()
			continue
		}
		if p.peerAuthToken != "" {
			req.Header.Set("X-Peer-Token", p.peerAuthToken)
		}
		req.Header.Set("Accept-Encoding", "zstd, gzip")
		resp, err := p.client.Do(req)
		if err != nil {
			cancel()
			continue
		}
		var body []byte
		if resp.StatusCode == http.StatusOK {
			if decodeCompressedHTTPResponse(resp, p.decodedBodyLimit()) == nil {
				body, _ = readBodyLimited(resp.Body, 4<<20)
			}
		}
		resp.Body.Close()
		cancel()
		if len(body) == 0 {
			continue
		}
		p.setEndpointReadCacheWithTTL(cacheEndpoint, key, body, ttl)
		warmed[key] = true
	}
	return warmed
}

// labelWarmupWindow carries the metadata needed to warm one Grafana time-window preset.
type labelWarmupWindow struct {
	window   time.Duration
	startStr string
	endStr   string
	cacheKey string
	req      *http.Request // the /labels request the window stands for
}

// warmLabelWindows pre-populates the label cache for the standard Grafana time presets.
// Windows whose cache entry still has more than minRemaining TTL are skipped.
//
// VL queries cover each full preset window, the same as synchronous user requests,
// so a warmed entry is complete for its range. When scaleTTLByWindow is set, entries
// are written with the window-scaled TTL that handleLabels compares against
// (metadataWindowTTL); otherwise with ttl as given (short startup TTL).
//
// Peer-first strategy (batch, two-phase):
//  1. Discovery — send one /_cache/has request per peer with all stale window keys.
//     This is metadata-only (no value transfer) and costs P requests for P peers.
//  2. Fetch — pull values from the best (freshest) peer for each window that a peer
//     has cached, costing at most W requests for W windows.
//
// Only windows not covered by any peer fall through to VL queries.
//
// belowRange, when positive, restricts the pass to presets shorter than it
// (the startup warm-up stays below the long-range threshold); 0 warms every
// preset.
func (p *Proxy) warmLabelWindows(ctx context.Context, minRemaining, ttl time.Duration, scaleTTLByWindow bool, belowRange time.Duration) {
	nowNs := time.Now().UnixNano()

	// Build metadata for all windows and filter out locally-fresh entries and
	// windows whose last warm failed and are still backing off.
	stale := make([]labelWarmupWindow, 0, len(labelWarmupWindows))
	for _, window := range labelWarmupWindows {
		if belowRange > 0 && window >= belowRange {
			continue
		}
		if !p.labelWarmBackoff.ready(window, time.Now()) {
			continue
		}
		bs, be := bucketMetadataTime(nowNs-int64(window), nowNs)
		startStr := strconv.FormatInt(bs, 10)
		endStr := strconv.FormatInt(be, 10)
		rawQ := "start=" + startStr + "&end=" + endStr + "&query=%2A"
		req, err := http.NewRequest("GET", "/loki/api/v1/labels?"+rawQ, nil)
		if err != nil {
			continue
		}
		cacheKey := p.canonicalReadCacheKey("labels", "", req)
		if _, remaining, _, ok := p.endpointReadCacheEntry(ctx, "labels", cacheKey); ok && remaining > minRemaining {
			continue // still sufficiently fresh
		}
		stale = append(stale, labelWarmupWindow{window: window, startStr: startStr, endStr: endStr, cacheKey: cacheKey, req: req})
	}
	if len(stale) == 0 {
		return
	}

	// Phase 1+2: batch peer discovery + targeted fetch.
	// One /_cache/has request per peer covers all stale keys; then one /_cache/get
	// per covered key from the best peer. Total: P + W' requests (W' ≤ W).
	staleKeys := make([]string, len(stale))
	for i, w := range stale {
		staleKeys[i] = w.cacheKey
	}
	warmedFromPeer := p.fetchCacheKeysFromPeers(ctx, "labels", staleKeys, ttl)

	// Phase 3: fetch remaining stale windows from VL over the full preset window.
	for _, w := range stale {
		if warmedFromPeer[w.cacheKey] {
			p.log.Debug("label cache window warmed from peer", "window", w.window)
			continue
		}
		if !p.metadataScanLimiter.backendHealthy(ctx) {
			// Background work yields to a backend that is short of memory or
			// select slots; the next tick retries.
			p.log.Debug("label cache warmup deferred: backend busy", "window", w.window)
			return
		}

		// Same budget as refreshLabelsCacheAsync: a full-range 7d scan may need more
		// than a few seconds; ctx still bounds the whole warm pass. The scan is
		// background inventory work: it is skipped, not queued, when every
		// metadata-scan slot is busy.
		// It runs as the /labels request it stands for, so the inventory
		// buckets and field-name entries it fills carry the same tenant and
		// scope as those of a user request without a tenant header.
		// The warm answer serves the window's next near-now request within
		// -metadata-max-staleness from the start of this read, so the read
		// skips the short-lived exact-window field-name cache like a refresh.
		fetchCtx, fetchCancel := context.WithTimeout(context.WithValue(withBackgroundInventory(ctx), origRequestKey, w.req), 60*time.Second)
		fetchCtx = context.WithValue(fetchCtx, labelCacheBypassKey{}, true)
		readStarted := time.Now()
		// The window's end is rounded up to its cache key's bucket (up to six
		// hours ahead for the 7-day preset). VictoriaLogs is read only up to
		// now, as the /labels request of a user at this moment reads it; that
		// request's key is the same.
		readEnd := w.endStr
		if endNs, ok := parseLokiTimeToUnixNano(w.endStr); ok && endNs > readStarted.UnixNano() {
			readEnd = strconv.FormatInt(readStarted.UnixNano(), 10)
		}
		labels, fetchErr := p.fetchScopedLabelNames(fetchCtx, "*", w.startStr, readEnd, "", false)
		fetchCancel()
		if fetchErr != nil {
			if ctx.Err() != nil {
				// The pass ran out of budget, which says nothing about this
				// window; leave its schedule alone.
				p.log.Debug("label cache warmup pass ended", "window", w.window, "err", fetchErr)
				return
			}
			if isHeavyQueryQueueFull(fetchErr) {
				// Skipped because the limiter was closed: the scans it did
				// run stay cached, and the next jittered tick continues.
				p.log.Debug("label cache warmup skipped: metadata-scan limiter closed", "window", w.window)
				continue
			}
			// A window that fails (timeout under contention, a busy slot) is
			// not retried on every tick: with many replicas ticking in step,
			// that was a synchronized storm of full-retention scans.
			_, interval, _ := p.labelKeepWarmSchedule()
			delay := p.labelWarmBackoff.failed(w.window, time.Now(), interval)
			p.log.Debug("label cache warmup failed", "window", w.window, "retry_in", delay, "err", fetchErr)
			continue
		}
		p.labelWarmBackoff.succeeded(w.window)
		labels = p.lokiLabelListing(fetchCtx, labels)
		entryTTL := ttl
		if scaleTTLByWindow {
			entryTTL = metadataWindowTTL(w.startStr, w.endStr, ttl)
		}
		p.storeLabelsCache("labels", w.cacheKey, labels, entryTTL)
		// Stored above, so the record never runs ahead of the answer.
		p.recordMetadataEdgeRead(w.cacheKey, readStarted)
		p.log.Debug("label cache warmed from VL", "window", w.window)
	}
}

// labelKeepWarmSchedule returns the keep-warm base TTL, tick interval and skip
// threshold. The base is the per-instance labels TTL (-labels-cache-ttl) that
// handleLabels scales and compares against: refresh at 75% of it, skip entries
// with more than 40% of it remaining.
func (p *Proxy) labelKeepWarmSchedule() (ttl, interval, skipIfRemaining time.Duration) {
	ttl = p.cacheTTLLabels
	if ttl <= 0 {
		ttl = CacheTTLs["labels"]
	}
	return ttl, ttl * 3 / 4, ttl * 2 / 5
}

// presetLabelWarmAllowed reports whether the preset windows are warmed:
// without an org the warm-up scans carry no tenant to filter on, so in label
// mode and in strict tenant routing (which refuses an absent org) they would
// only run unfiltered under allow-global.
func (p *Proxy) presetLabelWarmAllowed() bool {
	return p.labelsCacheWarm && ((p.tenantLabel == "" && !p.strictTenantRouting) || p.allowGlobalTenant)
}

// startLabelCacheKeepWarmLoop runs warmLabelWindows periodically so that label
// cache entries for standard Grafana presets never go cold when there are no user
// queries, and the metadata inventory's warm horizon (warmInventoryHorizon) on
// the same ticks, plus a first warm a few seconds after a new tenant or label
// name is recorded. The schedule comes from labelKeepWarmSchedule.
// The goroutine exits when p.keepWarmStop is closed (via Shutdown).
func (p *Proxy) startLabelCacheKeepWarmLoop() {
	ttl, interval, skipIfRemaining := p.labelKeepWarmSchedule()
	stop := p.keepWarmStop // closed by Shutdown
	var kick chan struct{}
	var resume chan *inventoryWarmTarget
	if p.inventoryWarm != nil {
		resume = p.inventoryWarm.resume
		kick = p.inventoryWarm.kick
	}
	p.keepWarmWG.Add(1)
	go func() {
		defer p.keepWarmWG.Done()
		timer := time.NewTimer(labelKeepWarmDelay(interval))
		defer timer.Stop()
		if kick != nil {
			// The learned tenants kept by the fleet (index store: memory, disk,
			// then the peers) are warmed from startup, after a jitter that
			// spreads replicas started together.
			restore := time.NewTimer(inventoryWarmKickDelay())
			select {
			case <-stop:
				restore.Stop()
				return
			case <-restore.C:
			}
			p.restoreInventoryWarmTenants(context.Background())
		}
		// run is one warm pass, ended when Shutdown closes stop.
		run := func(pass func(context.Context)) {
			ctx, cancel := context.WithTimeout(context.Background(), interval)
			defer cancel()
			go func() {
				select {
				case <-stop:
					cancel()
				case <-ctx.Done():
				}
			}()
			pass(ctx)
		}
		for {
			select {
			case <-stop:
				return
			case target := <-resume:
				run(func(ctx context.Context) { p.resumeInventoryWarm(ctx, target) })
			case <-kick:
				delay := time.NewTimer(inventoryWarmKickDelay())
				select {
				case <-stop:
					delay.Stop()
					return
				case <-delay.C:
				}
				run(func(ctx context.Context) { p.warmInventoryHorizon(ctx, true) })
			case <-timer.C:
				run(func(ctx context.Context) {
					p.restoreInventoryWarmTenants(ctx)
					if p.presetLabelWarmAllowed() {
						p.warmLabelWindows(ctx, skipIfRemaining, ttl, true, 0)
					}
					p.warmInventoryHorizon(ctx, false)
				})
				timer.Reset(labelKeepWarmDelay(interval))
			}
		}
	}()
}

// labelKeepWarmDelay jitters the keep-warm interval by up to a quarter either
// way. Replicas started together would otherwise tick in step forever and send
// their full-retention inventory scans to VictoriaLogs at the same moment.
func labelKeepWarmDelay(interval time.Duration) time.Duration {
	if interval <= 0 {
		return interval
	}
	spread := interval / 2
	if spread <= 0 {
		return interval
	}
	return interval - interval/4 + time.Duration(rand.Int64N(int64(spread)))
}

// labelWarmBackoffMax caps how long a failing preset window waits between warm
// attempts.
const labelWarmBackoffMax = time.Hour

// labelWarmBackoff delays the next warm attempt of a preset window after a
// failure: the first retry waits one keep-warm interval, then twice that,
// doubling up to labelWarmBackoffMax; a success resets the window.
type labelWarmBackoff struct {
	mu       sync.Mutex
	failures map[time.Duration]int
	nextTry  map[time.Duration]time.Time
}

func newLabelWarmBackoff() *labelWarmBackoff {
	return &labelWarmBackoff{failures: map[time.Duration]int{}, nextTry: map[time.Duration]time.Time{}}
}

// ready reports whether window may be warmed at now.
func (b *labelWarmBackoff) ready(window time.Duration, now time.Time) bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return !now.Before(b.nextTry[window])
}

// failed records a failed warm of window and returns the delay before the
// next attempt.
func (b *labelWarmBackoff) failed(window time.Duration, now time.Time, base time.Duration) time.Duration {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures[window]++
	delay := base
	if delay <= 0 {
		delay = time.Minute
	}
	for i := 1; i < b.failures[window] && delay < labelWarmBackoffMax; i++ {
		delay *= 2
	}
	if delay > labelWarmBackoffMax {
		delay = labelWarmBackoffMax
	}
	b.nextTry[window] = now.Add(delay)
	return delay
}

// succeeded clears the backoff of window.
func (b *labelWarmBackoff) succeeded(window time.Duration) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.failures, window)
	delete(b.nextTry, window)
}

// jsonSafeLabel returns l as encoding/json would write it: each invalid UTF-8
// byte becomes U+FFFD. A valid label is returned as it is.
func jsonSafeLabel(l string) string {
	if utf8.ValidString(l) {
		return l
	}
	return string([]rune(l))
}

// storeLabelsCache writes the label names of one listing of the whole
// requested window as the cached answer for cacheKey, replacing what the key
// held: Loki lists the labels of the streams with data in the requested
// window only, so a label whose last stream left the window is dropped at the
// next listing instead of being kept by a union with older answers
// (quality/label-cache-aged-labels-kept). Every caller lists the whole window
// (handleLabels, its background refresh, the keep-warm loop), and the
// metadata inventory under them is exact per window. An empty listing is
// stored too, with the negative TTL like handleLabels' empty answer, so it
// replaces a list that no longer holds.
func (p *Proxy) storeLabelsCache(endpoint, cacheKey string, labels []string, ttl time.Duration) {
	set := make(map[string]struct{}, len(labels))
	for _, l := range labels {
		// The cached answer is JSON, which writes each invalid UTF-8 byte as
		// U+FFFD. A raw label and the replaced form of the same label must be one
		// entry, and the order must be the order of what is written, so labels
		// are normalised the way the encoder would write them before they are
		// deduplicated and sorted. (Loki's labels are protobuf strings, always
		// valid UTF-8, and it returns them in sort.Strings byte order.)
		set[jsonSafeLabel(l)] = struct{}{}
	}
	all := make([]string, 0, len(set))
	for l := range set {
		all = append(all, l)
	}
	sort.Strings(all)
	p.setMetadataListCache(endpoint, cacheKey, lokiLabelsResponse(all), len(all), ttl)
}

// A positive stream selector must not select a different stream whose row
// has structured metadata with the same field name. Declared columns keep
// their configured column semantics.
func (p *Proxy) labelValuesSelector(query string) string {
	if p.supportsStreamMetadataEndpoints() {
		if field, value := exactLabelPredicate(query); value != "" && !slices.Contains(p.declaredLabelFields, field) {
			return streamEqualityText(field, value)
		}
	}
	return query
}
