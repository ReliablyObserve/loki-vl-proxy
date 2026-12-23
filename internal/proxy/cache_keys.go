package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// labelMetadataCacheKeyVersion versions the cache keys of /labels,
// /label/{name}/values and their merged answers. The same key addresses the
// memory, disk (L2) and peer (L3) tiers and the stale-on-error lookup, so
// bumping it makes entries written by older binaries unreachable everywhere.
// "@full-range-form-v5": earlier responses included data for empty lists.
// Inventory entries store names independently of the response envelope and
// retain the v4 corrections to stored label names (and the "+stream-names" fence below).
// "@full-range-form-v4": older binaries trimmed a trailing underscore from a stored label name and collapsed a
// double-underscore wrapper under -label-style=underscores (`a_` as `a`, `__name__` as `_name`), where Loki keeps both.
// "+stream-names" (appended to the form version): older binaries renamed a stream label's name as they rename a stored field's (`a__b` as `a_b`, `a_`
// as `a`, `__x` as `_x`), where Loki keeps every stream label under the name it was pushed with.
// "@full-range-form-v3": older binaries cached answers covering only the most recent
// minutes (names) or hours (values) of the requested range. '@' cannot appear
// in a Loki label name or in an encoded query string, so versioned keys never
// collide with unversioned ones. The form version also fences entries written
// by POST requests whose body parameters were absent from the key.
const labelMetadataCacheKeyVersion = "@full-range-form-v5+stream-names"

// labelParamsIgnoredCacheKeyVersion follows labelMetadataCacheKeyVersion in the
// /labels and /label/{name}/values keys of a proxy that ignores the browse
// parameters (-label-browse-extensions off, the Loki-compatible profile): such
// keys no longer carry limit, offset, search or q, so a request with them and
// one without share one entry. Keys with the extensions on are unchanged.
const labelParamsIgnoredCacheKeyVersion = "@params-ignored-v1"

// volumeCacheKeyVersion: "@bytes-form-v3" fences the trimmed label names of older binaries (labelMetadataCacheKeyVersion).
// Older binaries cached volumes as line counts stamped
// at bucket starts; volumes are now bytes stamped like Loki. The form version
// fences entries written under URL-only POST identities.
const volumeCacheKeyVersion = "@bytes-form-v3+stream-names"

// indexStatsCacheKeyVersion fences URL-only POST identities, which could omit
// a selector or window and collide with a different request's response.
const indexStatsCacheKeyVersion = "@form-v1"

// logLineCacheKeyVersion versions the cache keys of log query responses and
// query_range windows, which the disk (L2) and peer (L3) tiers keep for up to
// a day. "line-v7": older binaries trimmed a trailing underscore from a stored label name and collapsed a
// double-underscore wrapper under -label-style=underscores (labelMetadataCacheKeyVersion). "line-v6": older binaries also hid a stored level beside a JSON line
// holding a level key when the row stores fields beside its line
// (storesFieldsBesideLine). "line-v5": older binaries also exposed an unlisted
// projected level field from JSON/logfmt extraction-list lines and their range
// metrics. v3 had already fenced wrapped _msg and missing-message placeholder
// responses.
const logLineCacheKeyVersion = "line-v7+stream-names"

// detectedMetadataCacheKeyVersion versions the cache keys of /detected_fields,
// /detected_field/{name}/values and /detected_labels. "@detected-level-form-v3" fences the trimmed label names of
// older binaries (labelMetadataCacheKeyVersion). "@detected-level-form-v2":
// older binaries listed detected_level with parsers and the stored level
// values, and hid a detected_level stream label. The form version also fences
// entries written under URL-only POST identities.
const detectedMetadataCacheKeyVersion = "@detected-level-form-v3+stream-names"

// seriesCacheKeyVersion versions the cache keys of /series answers: "@label-names-v1" fences the trimmed label names
// of older binaries, "+stream-names" the renamed stream label names (labelMetadataCacheKeyVersion).
const seriesCacheKeyVersion = "@label-names-v1+stream-names"

// detectedFieldsVersion fences both the scan and the reply for /detected_fields.
// Older answers typed bare zero as a duration or missed the extracted suffix.
const detectedFieldsVersion = "@integer-zero-v2"

// The Loki profile's sampled answer must never share a cache entry with an
// index-enriched answer from older binaries or other metadata profiles.
const sampledFieldCacheKeyVersion = "@detected-fields-sample-v3"

func (p *Proxy) sampledFieldCacheVersion(r *http.Request, endpoint string) string {
	if (endpoint != "detected_fields" && endpoint != "detected_field_values") || !p.fieldsSampleOnly(r.Context()) {
		return ""
	}
	if endpoint == "detected_fields" {
		version := sampledFieldCacheKeyVersion + ":" + strconv.Itoa(min(p.detectedFieldsLineLimit(r), p.limits().DetectedScanLines))
		if r.FormValue("line_limit") != "" {
			version += ":exact"
		}
		return version
	}
	scanLimit := min(parseDetectedLineLimit(r), detectedFieldsSampleLimit)
	return sampledFieldCacheKeyVersion + ":" + strconv.Itoa(min(scanLimit, p.limits().DetectedScanLines))
}

func (p *Proxy) exactFieldSampleWindow(endpoint string, r *http.Request) bool {
	return endpoint == "detected_fields" && r.FormValue("line_limit") != "" && p.fieldsSampleOnly(r.Context())
}

// A previous indexed replica could also populate a plain answer during a
// background refresh. Isolate all its value responses, including peer hits.
func (p *Proxy) requestReadCacheVersion(endpoint string) string {
	if endpoint == "label_values" && p != nil && p.labelValuesIndexedCache {
		return labelMetadataCacheKeyVersion + "+indexed-case-v2"
	}
	return readCacheKeyVersion(endpoint)
}

// readCacheKeyVersion returns the key version segment for endpoint, if any.
func readCacheKeyVersion(endpoint string) string {
	switch endpoint {
	case "label_inventory":
		return "@full-range-form-v4+stream-names"
	case "labels", "label_values":
		return labelMetadataCacheKeyVersion
	case "volume", "volume_range":
		return volumeCacheKeyVersion
	case "index_stats":
		return indexStatsCacheKeyVersion
	case "detected_fields":
		return detectedMetadataCacheKeyVersion + detectedFieldsVersion
	case "detected_field_values", "detected_labels":
		return detectedMetadataCacheKeyVersion
	case "series":
		return seriesCacheKeyVersion
	default:
		return ""
	}
}

func endpointForReadCacheKey(cacheKey string) string {
	switch {
	case strings.HasPrefix(cacheKey, "labels:"):
		return "labels"
	case strings.HasPrefix(cacheKey, "label_values:"):
		return "label_values"
	case strings.HasPrefix(cacheKey, "index_stats:"):
		return "index_stats"
	case strings.HasPrefix(cacheKey, "volume_range:"):
		return "volume_range"
	case strings.HasPrefix(cacheKey, "volume:"):
		return "volume"
	case strings.HasPrefix(cacheKey, "detected_fields:"):
		return "detected_fields"
	case strings.HasPrefix(cacheKey, "detected_field_values:"):
		return "detected_field_values"
	case strings.HasPrefix(cacheKey, "detected_labels:"):
		return "detected_labels"
	default:
		return ""
	}
}

func (p *Proxy) canonicalReadCacheKey(endpoint, orgID string, r *http.Request, extraParts ...string) string {

	var authScope string
	var exactWindow bool
	if r != nil {
		authScope = p.fingerprintFromCtx(r.Context(), r)
		if version := p.sampledFieldCacheVersion(r, endpoint); version != "" {
			extraParts = append(extraParts, version)
			exactWindow = p.exactFieldSampleWindow(endpoint, r)
		}
	}
	if memoKey, ok := buildCanonicalReadCacheMemoKey(endpoint, orgID, r, extraParts); ok && p != nil {
		memoKey.authScope = authScope
		p.readCacheKeyMemoMu.RLock()
		if cached, hit := p.readCacheKeyMemo[memoKey]; hit {
			p.readCacheKeyMemoMu.RUnlock()
			return cached
		}
		p.readCacheKeyMemoMu.RUnlock()

		if authScope != "" {
			extraParts = append(extraParts, "auth:"+authScope)
		}
		computed := p.computeCanonicalReadCacheKey(endpoint, orgID, r, exactWindow, p.ignoresLabelBrowseParams(endpoint), extraParts...)
		if fence := p.readCacheKeyTTLFence(endpoint); fence != "" {
			computed += fence
		}
		computed += readKeyRegexpExactFence(r)
		p.readCacheKeyMemoMu.Lock()
		if p.readCacheKeyMemo == nil {
			p.readCacheKeyMemo = make(map[canonicalReadCacheMemoKey]string, 2048)
		} else if len(p.readCacheKeyMemo) >= maxReadCacheKeyMemoEntries {
			// Empty the map in place: Handler.State holds the same map, and a
			// new map would leave it pinning the full old one for the
			// process lifetime.
			clear(p.readCacheKeyMemo)
		}
		p.readCacheKeyMemo[memoKey] = computed
		p.readCacheKeyMemoMu.Unlock()
		return computed
	}
	if authScope != "" {
		extraParts = append(extraParts, "auth:"+authScope)
	}
	key := p.computeCanonicalReadCacheKey(endpoint, orgID, r, exactWindow, p.ignoresLabelBrowseParams(endpoint), extraParts...)
	if fence := p.readCacheKeyTTLFence(endpoint); fence != "" {
		key += fence
	}
	return key + readKeyRegexpExactFence(r)
}

// ignoresLabelBrowseParams reports whether endpoint is a label endpoint whose
// handler reads no browse parameter, so its cache key must not either.
func (p *Proxy) ignoresLabelBrowseParams(endpoint string) bool {
	return p != nil && (endpoint == "labels" || endpoint == "label_values") && !p.labelBrowseExtensions()
}

func buildCanonicalReadCacheMemoKey(endpoint, orgID string, r *http.Request, extraParts []string) (canonicalReadCacheMemoKey, bool) {
	// POST identity includes form-body parameters absent from this URL-only memo.
	if r == nil || r.Method == http.MethodPost || len(extraParts) > 1 {
		return canonicalReadCacheMemoKey{}, false
	}
	key := canonicalReadCacheMemoKey{
		endpoint: endpoint,
		orgID:    orgID,
		rawQuery: r.URL.RawQuery,
	}
	if len(extraParts) == 1 {
		key.extra = strings.TrimSpace(extraParts[0])
	}
	return key, true
}

func (p *Proxy) computeCanonicalReadCacheKey(endpoint, orgID string, r *http.Request, exactWindow, ignoreBrowse bool, extraParts ...string) string {
	params := readCacheRequestParams(r)
	normalizeReadCacheParams(endpoint, params, exactWindow, ignoreBrowse)
	return p.readCacheKeyFromParams(endpoint, orgID, r, params, ignoreBrowse, extraParts...)
}

// readCacheRequestParams is a copy of the request's parameters as the read
// cache keys read them.
func readCacheRequestParams(r *http.Request) url.Values {
	params := r.URL.Query()
	if r.Method == http.MethodPost {
		// Match FormValue's body-before-URL precedence, including partial forms
		// on parse errors. Normalize a copy so handlers still see the raw form.
		_ = r.ParseForm()
		params = make(url.Values, len(r.Form))
		for name, values := range r.Form {
			params[name] = append([]string(nil), values...)
		}
	}
	return params
}

// readCacheKeyFromParams is computeCanonicalReadCacheKey after the window
// normalisation: the endpoint's own parameter forms, the key version, the
// extra parts and the encoded parameters.
func (p *Proxy) readCacheKeyFromParams(endpoint, orgID string, r *http.Request, params url.Values, ignoreBrowse bool, extraParts ...string) string {
	switch endpoint {
	case "detected_fields", "detected_field_values", "detected_labels":
		params.Set("limit", strconv.Itoa(parseDetectedLineLimit(r)))
	}
	if endpoint == "volume_range" {
		if step := strings.TrimSpace(params.Get("step")); step != "" {
			params.Set("step", formatVLStep(step))
		}
	}

	parts := make([]string, 0, 5+len(extraParts))
	parts = append(parts, endpoint, orgID)
	if version := p.requestReadCacheVersion(endpoint); version != "" {
		parts = append(parts, version)
	}
	if ignoreBrowse {
		parts = append(parts, labelParamsIgnoredCacheKeyVersion)
	}
	for _, part := range extraParts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		parts = append(parts, part)
	}
	parts = append(parts, params.Encode())
	return strings.Join(parts, ":")
}

// bucketMetadataTime rounds a nanosecond timestamp down to the nearest bucket
// boundary, matching the split-interval cache-key strategy used by Loki's
// queryrange middleware. This prevents every dashboard reload at a slightly
// different time from generating a new cache key: Grafana already rounds to
// 5-minute intervals at the browser level; we mirror that for label/value
// metadata so the proxy response cache achieves a high hit rate.
//
// Bucket sizes (anchored to the interval between start and end):
//   - interval ≤  6h → 5-minute buckets  (matches Grafana's browser rounding)
//   - interval ≤ 48h → 1-hour  buckets
//   - interval  > 48h → 6-hour  buckets
func bucketMetadataTime(startNs, endNs int64) (bucketedStartNs, bucketedEndNs int64) {
	const (
		ns5m  = int64(5 * time.Minute)
		ns1h  = int64(time.Hour)
		ns6h  = int64(6 * time.Hour)
		ns48h = int64(48 * time.Hour)
	)
	interval := endNs - startNs
	var bucket int64
	switch {
	case interval <= ns6h*1:
		bucket = ns5m
	case interval <= ns48h:
		bucket = ns1h
	default:
		bucket = ns6h
	}
	bucketedStartNs = (startNs / bucket) * bucket
	// Round end UP, not down. Rounding both ends down loses the most recent
	// (bucket-1) of data — for a 12h window with a 1h bucket that's up to
	// 59 minutes of recent logs the user expected to see. Drilldown panels
	// then render "No data" while a sibling 6h or 24h tab works because the
	// 6h bucket size is 5m (small loss) and 24h still covers older data
	// outside the gap. Rounding end UP guarantees the recent window is
	// always covered; VL caps any "future" end to wall-clock now so we
	// never fetch beyond the present.
	bucketedEndNs = ((endNs + bucket - 1) / bucket) * bucket
	return bucketedStartNs, bucketedEndNs
}

// fieldNamesCacheBucket is the granularity used to bucket raw timestamps in
// detected_fields / detected_labels cache keys. A 5-minute bucket matches
// Grafana's browser-level time rounding so repeated reloads within the same
// window produce identical cache keys.
const fieldNamesCacheBucket = 5 * time.Minute

// bucketTimestampString rounds the raw Loki timestamp string ts down to the
// nearest bucket boundary and returns it as a decimal nanosecond string.
// ts may be a Unix nanosecond integer or an RFC3339Nano string. Returns ts
// unchanged if it cannot be parsed.
func bucketTimestampString(ts string, bucket time.Duration) string {
	if ts == "" || bucket <= 0 {
		return ts
	}
	ns, ok := parseLokiTimeToUnixNano(ts)
	if !ok {
		return ts
	}
	b := bucket.Nanoseconds()
	return strconv.FormatInt((ns/b)*b, 10)
}

// normalizeReadCacheParams rewrites params into the form a read cache key
// encodes. ignoreBrowse drops the browse parameters the handler does not read.
func normalizeReadCacheParams(endpoint string, params url.Values, exactWindow, ignoreBrowse bool) {
	if params == nil {
		return
	}
	startRaw := strings.TrimSpace(firstNonEmpty(params.Get("start"), params.Get("from")))
	endRaw := strings.TrimSpace(firstNonEmpty(params.Get("end"), params.Get("to")))

	// For label/value metadata endpoints, bucket start/end to reduce cache misses
	// from the sliding dashboard time window. Raw query and instant endpoints are
	// left unmodified — only metadata responses benefit from time-bucketed keys.
	switch endpoint {
	case "labels", "label_values", "detected_fields", "detected_field_values", "detected_labels":
		if startNs, ok1 := parseLokiTimeToUnixNano(startRaw); ok1 && !exactWindow {
			if endNs, ok2 := parseLokiTimeToUnixNano(endRaw); ok2 && endNs > startNs {
				bs, be := bucketMetadataTime(startNs, endNs)
				startRaw = strconv.FormatInt(bs, 10)
				endRaw = strconv.FormatInt(be, 10)
			}
		}
	}

	if startRaw != "" {
		params.Set("start", startRaw)
	}
	params.Del("from")
	if endRaw != "" {
		params.Set("end", endRaw)
	}
	params.Del("to")

	if search := strings.TrimSpace(firstNonEmpty(params.Get("search"), params.Get("q"))); search != "" {
		params.Set("search", search)
	}
	params.Del("q")
	params.Del("line_limit")
	if ignoreBrowse {
		params.Del("limit")
		params.Del("offset")
		params.Del("search")
	}

	switch endpoint {
	case "labels", "label_values", "index_stats", "volume", "volume_range", "detected_fields", "detected_field_values", "detected_labels":
		if query := strings.TrimSpace(params.Get("query")); query == "" {
			params.Set("query", "*")
		} else {
			params.Set("query", query)
		}
	}
}

func (p *Proxy) setJSONCacheWithTTL(cacheKey string, ttl time.Duration, value interface{}) {
	p.setEndpointJSONCacheWithTTL(endpointForReadCacheKey(cacheKey), cacheKey, ttl, value)
}

func (p *Proxy) setEndpointJSONCacheWithTTL(endpoint, cacheKey string, ttl time.Duration, value interface{}) {
	if p == nil || p.cache == nil {
		return
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return
	}
	p.setEndpointReadCacheWithTTL(endpoint, cacheKey, encoded, ttl)
}

// setLocalReadCacheWithTTL stores response bodies for handlers that only read
// cache entries via GetWithTTL, which is intentionally L1-only. Writing those
// entries to disk or peer write-through adds churn without creating a fallback
// path the handlers actually use.
func (p *Proxy) setLocalReadCacheWithTTL(cacheKey string, value []byte, ttl time.Duration) {
	if p == nil || p.cache == nil {
		return
	}
	p.cache.SetLocalOnlyWithTTL(cacheKey, value, ttl)
}

func (p *Proxy) setEndpointReadCacheWithTTL(endpoint, cacheKey string, value []byte, ttl time.Duration) {
	if p == nil || p.cache == nil {
		return
	}
	if p.endpointUsesSharedReadCache(endpoint) {
		p.cache.SetWithTTL(cacheKey, value, ttl)
		return
	}
	p.cache.SetLocalOnlyWithTTL(cacheKey, value, ttl)
}

func (p *Proxy) endpointReadCacheEntry(ctx context.Context, endpoint, cacheKey string) ([]byte, time.Duration, string, bool) {
	body, ttl, _, tier, ok := p.endpointReadCacheEntryAge(ctx, endpoint, cacheKey)
	return body, ttl, tier, ok
}

// endpointReadCacheEntryAge is endpointReadCacheEntry plus the entry's age on
// this replica (-1 when unknown), see cache.GetSharedWithAge.
func (p *Proxy) endpointReadCacheEntryAge(ctx context.Context, endpoint, cacheKey string) ([]byte, time.Duration, time.Duration, string, bool) {
	if p == nil || p.cache == nil || strings.TrimSpace(cacheKey) == "" {
		return nil, 0, 0, "", false
	}
	if p.endpointUsesSharedReadCache(endpoint) {
		return p.cacheGetSharedWithAge(ctx, p.cache, cacheKey)
	}
	body, ttl, age, ok := p.cacheGetWithAge(ctx, p.cache, cacheKey)
	if !ok {
		return nil, 0, 0, "", false
	}
	return body, ttl, age, "l1_memory", true
}

func (p *Proxy) staleEndpointCacheEntry(ctx context.Context, endpoint, cacheKey string) ([]byte, time.Duration, string, bool) {
	if p == nil || p.cache == nil || strings.TrimSpace(cacheKey) == "" {
		return nil, 0, "", false
	}
	// An expired empty label list is a negative entry, not a last known-good
	// answer: skip it so disk (or the error) answers during a backend outage.
	var usable func([]byte) bool
	if endpoint == "labels" || endpoint == "label_values" {
		usable = func(body []byte) bool { return !metadataListPayloadEmpty(body) }
	}
	if p.endpointUsesSharedReadCache(endpoint) {
		return p.cacheGetRecoverableStale(ctx, p.cache, cacheKey, usable)
	}
	body, ttl, ok := p.cacheGetStale(ctx, p.cache, cacheKey)
	if !ok || (usable != nil && !usable(body)) {
		return nil, 0, "", false
	}
	return body, ttl, "l1_memory", true
}

// staleResponseHeader marks a response served from an expired cache entry after
// a backend failure. The compatibility-edge cache and the multi-tenant merge
// cache never store such responses, so the stale answer is not re-served as
// fresh once the backend recovers.
const staleResponseHeader = "X-Proxy-Stale-Response"

// markStaleResponse sets staleResponseHeader and, like the Drilldown partial
// response path, Cache-Control: no-store so HTTP caches in front of the proxy do
// not keep the stale body either.
func markStaleResponse(h http.Header) {
	h.Set(staleResponseHeader, "true")
	h.Set("Cache-Control", "no-store")
}

func (p *Proxy) serveStaleReadCacheOnError(ctx context.Context, w http.ResponseWriter, endpoint, cacheKey string, started time.Time, err error) bool {
	// A rejected query is not a backend outage: answer it, never mask it.
	if isUpstreamQueryRejected(err) {
		return false
	}
	body, remaining, tier, ok := p.staleEndpointCacheEntry(ctx, endpoint, cacheKey)
	if !ok || len(body) == 0 {
		return false
	}
	if strings.TrimSpace(w.Header().Get("Content-Type")) == "" {
		w.Header().Set("Content-Type", cachedJSONContentType(endpoint))
	}
	markStaleResponse(w.Header())
	_, _ = w.Write(body)
	if p.metrics != nil {
		p.metrics.RecordRequest(endpoint, http.StatusOK, time.Since(started))
	}
	staleFor := time.Duration(0)
	if remaining < 0 {
		staleFor = -remaining
	}
	p.log.Warn(
		"serving stale cached response after backend failure",
		"endpoint", endpoint,
		"cache_key", cacheKey,
		"cache_tier", tier,
		"stale_for", staleFor.String(),
		"error", err,
	)
	return true
}

func (p *Proxy) refreshDetectedFieldsCacheAsync(orgID, cacheKey, query, start, end string, lineLimit int, savedReq *http.Request) {
	refreshKey := "refresh:detected_fields:" + cacheKey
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
			// Bypass inner detected-fields cache so this goroutine fetches fresh data
			// from VL rather than re-using the stale result from the original request.
			ctx = context.WithValue(ctx, detectedFieldsRefreshKey{}, true)
			// Its field_names call over the requested range is background
			// inventory work: skipped, not queued, when the scan slots are busy.
			ctx = withBackgroundInventory(ctx)
			fields, _, detectErr := p.detectFields(ctx, query, start, end, lineLimit)
			if detectErr != nil {
				return nil, detectErr
			}
			payload := detectedFieldsPayload(fields) // the handler's answer, limit only with fields
			// Window-scaled TTL, matching the handler's staleness comparison.
			p.setEndpointJSONCacheWithTTL("detected_fields", cacheKey, metadataWindowTTL(start, end, p.endpointTTL("detected_fields")), payload)
			return nil, nil
		})
		if err != nil {
			p.log.Debug("background detected_fields refresh failed", "cache_key", cacheKey, "error", err)
		}
	}()
}

func (p *Proxy) refreshDetectedLabelsCacheAsync(orgID, cacheKey, query, start, end string, lineLimit int, savedReq *http.Request) {
	refreshKey := "refresh:detected_labels:" + cacheKey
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
			labels, _, detectErr := p.detectLabels(ctx, query, start, end, lineLimit)
			if detectErr != nil {
				return nil, detectErr
			}
			payload := map[string]interface{}{
				"status":         "success",
				"data":           labels,
				"detectedLabels": labels,
				"limit":          lineLimit,
			}
			p.setEndpointJSONCacheWithTTL("detected_labels", cacheKey, metadataWindowTTL(start, end, p.endpointTTL("detected_labels")), payload)
			return nil, nil
		})
		if err != nil {
			p.log.Debug("background detected_labels refresh failed", "cache_key", cacheKey, "error", err)
		}
	}()
}

func (p *Proxy) refreshDetectedFieldValuesCacheAsync(orgID, cacheKey, fieldName, query, start, end string, lineLimit int, savedReq *http.Request) {
	refreshKey := "refresh:detected_field_values:" + cacheKey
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
			values, err := p.resolveDetectedFieldValues(ctx, fieldName, query, start, end, lineLimit, true)
			if err != nil {
				return nil, err
			}
			if values == nil {
				values = []string{}
			}

			payload := map[string]interface{}{
				"status": "success",
				"data":   values,
				"values": values,
				"limit":  lineLimit,
			}
			p.setEndpointJSONCacheWithTTL("detected_field_values", cacheKey, metadataWindowTTL(start, end, p.endpointTTL("detected_field_values")), payload)
			return nil, nil
		})
		if err != nil {
			p.log.Debug("background detected_field_values refresh failed", "cache_key", cacheKey, "field", fieldName, "error", err)
		}
	}()
}

func (p *Proxy) resolveDetectedFieldValues(ctx context.Context, fieldName, query, start, end string, lineLimit int, relaxOnEmpty bool) ([]string, error) {
	// Bound the ENTIRE resolve under a single budget. VL has no internal
	// timeout, and even the "native" paths can take 10s+ when a parser filter
	// in the query forces full-line evaluation. Single Drilldown panel must
	// never block past drilldownScanTimeout (default 5s) — on budget
	// exhaustion we return empty and rely on the empty-cache guard so the
	// next request retries with a fresh budget.
	scanCtx, scanCancel := p.withDrilldownScanTimeout(ctx)
	defer scanCancel()
	var (
		values  []string
		errVals error
	)
	// detected_level is derived per sampled line; no stored column holds it.
	derivedLevel := fieldName == detectedLevelLabel
	nativeField, nativeOK := "", false
	// An alias (-field-mapping-label-mode alias and both) is a stream label where
	// the stream holds its field and a parsed label where it does not: the field's
	// values are the parsed ones the scan reads, not the stored field's.
	if !derivedLevel && !p.labelTranslator.isAliasLabel(fieldName) {
		var resolveErr error
		nativeField, nativeOK, resolveErr = p.resolveNativeDetectedField(scanCtx, query, start, end, fieldName)
		// Naming the stored column is a shortcut to the same values the scan below reads: a failed lookup sends
		// the request to that scan, which is a required read and fails the request when the backend is down. A
		// request that ended (cancelled or past its deadline) has no scan left to run.
		if resolveErr != nil && scanCtx.Err() != nil {
			return p.detectedValuesReadFailed(ctx, scanCtx, resolveErr, "detected_field_values_native")
		}
		nativeOK = nativeOK && resolveErr == nil
	}
	if nativeOK {
		values, errVals = p.fetchNativeFieldValues(scanCtx, query, start, end, nativeField, lineLimit)
		if errVals == nil && len(values) == 0 {
			// Keep Drilldown UX non-empty for synthetic/derived labels when native values are empty.
			values = nil
		}
		if drilldownScanBudgetSpent(ctx, scanCtx, errVals) {
			p.observeInternalOperation(ctx, "drilldown_scan_timeout", "detected_field_values_native", 0)
			keepAnswerNearNow(ctx)
			return []string{}, nil
		}
	}
	if values == nil && errVals == nil {
		_, fieldValues, detectErr := p.detectFields(scanCtx, query, start, end, min(lineLimit, detectedFieldsSampleLimit))
		if detectErr != nil {
			return p.detectedValuesReadFailed(ctx, scanCtx, detectErr, "detected_field_values_detect_fields")
		}
		values = fieldValues[fieldName]
	}
	if errVals != nil {
		return nil, errVals
	}
	if !derivedLevel && len(values) == 0 && scanCtx.Err() == nil {
		// A stream label is no log field: its values come from the labels. This read decides the answer when the
		// fields hold none, so its failure fails the request.
		labelValues, labelErr := p.detectedLabelValuesForField(scanCtx, fieldName, query, start, end, lineLimit)
		if labelErr != nil {
			return p.detectedValuesReadFailed(ctx, scanCtx, labelErr, "detected_field_values_labels")
		}
		values = labelValues
	}
	if relaxOnEmpty && len(values) == 0 && scanCtx.Err() == nil {
		if relaxed := relaxedFieldDetectionQuery(query); relaxed != "" && relaxed != query {
			p.observeInternalOperation(ctx, "discovery_fallback", "detected_field_values_relaxed_after_empty", 0)
			return p.resolveDetectedFieldValues(ctx, fieldName, relaxed, start, end, lineLimit, false)
		}
	}
	// Last resort: field is inside JSON or logfmt _msg (not VL-indexed) and was
	// not found by scan or relaxed-query. Only reached when no relaxed query is
	// available (relaxOnEmpty=false or query already relaxed).
	if len(values) == 0 && scanCtx.Err() == nil {
		unpacked, unpackErr := p.fetchUnpackedFieldValues(scanCtx, query, start, end, fieldName, lineLimit)
		if unpackErr != nil {
			// The only read that can find a field inside the line: its failure is not "no values".
			return p.detectedValuesReadFailed(ctx, scanCtx, unpackErr, "detected_field_values_unpacked")
		}
		values = unpacked
	}
	if scanCtx.Err() != nil && len(values) == 0 {
		p.observeInternalOperation(ctx, "drilldown_scan_timeout", "detected_field_values_overall", 0)
	}
	if scanCtx.Err() != nil {
		// A scan the budget cut may have read part of the lines: the answer
		// is no settled one (answer_cache_settled.go).
		keepAnswerNearNow(ctx)
	}
	if values == nil {
		values = []string{}
	}
	return values, nil
}

// detectedValuesReadFailed is the answer of a values resolve whose read failed: the documented empty answer when
// the read ran out of -drilldown-scan-timeout while the backend and the request are alive, the error otherwise.
func (p *Proxy) detectedValuesReadFailed(ctx, scanCtx context.Context, err error, op string) ([]string, error) {
	if drilldownScanBudgetSpent(ctx, scanCtx, err) {
		p.observeInternalOperation(ctx, "drilldown_scan_timeout", op, 0)
		keepAnswerNearNow(ctx)
		return []string{}, nil
	}
	return nil, err
}

// withDrilldownScanTimeout returns a context bounded by drilldownScanTimeout
// (or the original context if 0 / unset / already deadlined sooner).
func (p *Proxy) withDrilldownScanTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if p == nil || p.drilldownScanTimeout <= 0 {
		return ctx, func() {}
	}
	deadline, ok := ctx.Deadline()
	if ok && time.Until(deadline) <= p.drilldownScanTimeout {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, p.drilldownScanTimeout)
}

// drilldownScanBudgetSpent reports whether err is the Drilldown scan budget running out (-drilldown-scan-timeout):
// the scan context hit its deadline while the request's own context is still alive. A cancelled request and a
// call that hit -backend-timeout are failures and stay errors.
func drilldownScanBudgetSpent(reqCtx, scanCtx context.Context, err error) bool {
	return isContextDeadlineErr(err) && reqCtx.Err() == nil && errors.Is(scanCtx.Err(), context.DeadlineExceeded)
}

func isContextDeadlineErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

// A Drilldown result can change after a write to an existing stream.
// Check the entry age even when the response cache above this one missed.
func (p *Proxy) freshDrilldownEntry(r *http.Request, endpoint, key string, ttl time.Duration) ([]byte, time.Duration, bool) {
	body, remaining, age, _, hit := p.endpointReadCacheEntryAge(r.Context(), endpoint, key)
	if hit && p.shouldBypassStaleEntry(endpoint, ttl, remaining, age, r) {
		p.noteFreshnessBypass(endpoint, key)
		return nil, 0, false
	}
	return body, remaining, hit
}
