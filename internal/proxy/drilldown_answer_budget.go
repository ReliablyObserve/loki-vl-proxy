package proxy

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/clientprofile"
)

// Drilldown answer budget: the last answer of a moved Logs Drilldown window.
//
// Logs Drilldown asks for its windows relative to now ("last 3h"), so each
// visit and each refresh moves start and end, and the response cache key of
// the metadata endpoints moves with them (5-minute buckets at most). Every
// such request was a miss that waited for VictoriaLogs: with VictoriaLogs
// answering in 4 s, the landing page's service list (/index/volume) took 4 to
// 8 s and every chart waited behind it.
//
// With -drilldown-max-staleness > 0, every answer a Drilldown request gets
// from VictoriaLogs for labels, label values, detected labels, detected
// fields, volume and index stats is also kept as the last answer of its
// request identity: tenant, auth scope, endpoint, every parameter but the
// window, and the window's length. The entry holds the start of the
// VictoriaLogs read behind it and the window it answered, so a disk or peer
// copy carries its age and any replica can use it after a restart or
// rollout. A later Drilldown request of the same identity that misses the
// response cache (or bypasses a near-now entry) starts its read detached and
// waits at most -drilldown-answer-budget for it: in time, the exact answer;
// otherwise the last answer, when
//   - the read behind it started at most the tenant's staleness bound ago
//     (and not in the future beyond the clock tolerance),
//   - the request ends within the bound of now, at or after the answered
//     window's end and at most the bound later (both ends moved forward by no
//     more than the bound; the length is part of the identity), and
//   - no delete was requested for the tenant after that read started.
//
// Such an answer carries X-Proxy-Stale-Response, so the compatibility-edge
// and multi-tenant merge caches never keep it, and it is never stored under
// the new window's key. The read completes in the background (one per cache
// key, at most -drilldown-max-background-refreshes at once per replica and
// half of them per tenant, within the background timeout, cancelled at
// Shutdown) and stores the exact answer for the next request. An empty answer
// is never kept as a last answer, so an empty success is never served stale.
//
// A request of a list endpoint (labels, label values, detected labels, detected
// fields) whose window length has no usable last answer may use the last
// answer of a shorter Drilldown time range of the same view whose window lies
// inside the request's (the time picker moved from 15m to 3h): read within
// the bound, ending at most the bound before the request's end. It lists part
// of what the request's window holds, so it is written with Loki's warnings
// field ("still loading, refresh to see more") as well as
// X-Proxy-Stale-Response, never stored under any key, and the request's own
// read completes in the background as above. Volume and index stats, whose
// numbers a shorter window lowers, never use it.
// Without a usable last answer the request waits for VictoriaLogs as before.
// Requests of other clients are unchanged (-metadata-max-staleness still
// covers their near-now label answers).

const (
	// drilldownLastAnswerPrefix starts the key of a last-answer entry; older
	// builds never read it.
	drilldownLastAnswerPrefix = "ddlast:v1:"
	// drilldownDeletedPrefix starts the key of a tenant's last delete request.
	drilldownDeletedPrefix = "ddlast:deleted:"
	// drilldownLastAnswerMagic heads an encoded last answer.
	drilldownLastAnswerMagic = "DDL1"
	// drilldownPartialWarning is the warning of an answer that lists only part
	// of its window (the last answer of a shorter time range of the view).
	drilldownPartialWarning = "still loading, refresh to see more"
	// drilldownClockTolerance is how far in the future a read start written by
	// another replica may be (clock skew) and still be used.
	drilldownClockTolerance = 2 * time.Second
	// limitDrilldownMaxStaleness is the per-tenant form of
	// -drilldown-max-staleness: accepted in -tenant-limits and
	// -tenant-default-limits, never published (Loki has no such limit).
	limitDrilldownMaxStaleness = "drilldown_max_staleness"
)

// drilldownLastAnswerRef addresses the last answer of one Drilldown request.
// ok is false when the request may not use or keep one.
type drilldownLastAnswerRef struct {
	ok             bool
	endpoint       string
	key            string // last-answer entry key
	orgID          string
	startNs, endNs int64 // the request's window
	bound          time.Duration
	// span is the window's length in seconds, the dd_span parameter of key.
	span int64
	// atOnce answers a usable last answer at once, without waiting
	// -drilldown-answer-budget for the read, which then runs behind
	// (detected_labels: its whole-window answer is never shared by a moved
	// window, so every refresh would otherwise wait the budget).
	atOnce bool
}

// drilldownContainedSpans are the lengths of Grafana's quick time ranges, in
// seconds: a request of a longer range may use the last answer of a shorter
// one inside its window.
var drilldownContainedSpans = []struct {
	seconds int64
	param   string // "dd_span=" and the seconds
}{
	{604800, "dd_span=604800"}, {172800, "dd_span=172800"}, {86400, "dd_span=86400"}, {43200, "dd_span=43200"},
	{21600, "dd_span=21600"}, {10800, "dd_span=10800"}, {3600, "dd_span=3600"}, {1800, "dd_span=1800"},
	{900, "dd_span=900"}, {300, "dd_span=300"},
}

// drilldownListEndpoint reports an endpoint whose answer is a list a shorter
// window can only shorten: its last answer may stand in, marked partial.
func drilldownListEndpoint(endpoint string) bool {
	return drilldownListIndex(endpoint) >= 0
}

// drilldownListIndex numbers the list endpoints (-1 for the others).
func drilldownListIndex(endpoint string) int {
	switch endpoint {
	case "labels":
		return 0
	case "label_values":
		return 1
	case "detected_labels":
		return 2
	case "detected_fields":
		return 3
	}
	return -1
}

// noteDrilldownListRead adds the time of a Drilldown list read of endpoint
// to its recent read time: halfway from the recent time to this read's.
func (p *Proxy) noteDrilldownListRead(endpoint string, took time.Duration) {
	i := drilldownListIndex(endpoint)
	if i < 0 || took <= 0 {
		return
	}
	recent := &p.metadataEdges.ddListRead[i]
	for {
		old := recent.Load()
		next := int64(took)
		if old > 0 {
			next = old + (int64(took)-old)/2
		}
		if recent.CompareAndSwap(old, max(next, 1)) {
			return
		}
	}
}

// drilldownListReadsSlow reports whether a shorter range's answer may be
// needed for endpoint: before its first read on this replica, or while its
// recent reads take at least half of -drilldown-answer-budget. Only then does
// a request look the shorter ranges up, so a replica whose VictoriaLogs
// answers within the budget makes no lookup for them.
func (p *Proxy) drilldownListReadsSlow(endpoint string) bool {
	i := drilldownListIndex(endpoint)
	if i < 0 {
		return false
	}
	recent := p.metadataEdges.ddListRead[i].Load()
	return recent == 0 || time.Duration(recent) >= p.drilldownAnswerBudget/2
}

// drilldownLastAnswerFor returns the last-answer reference of r: a request of
// the Logs Drilldown app to one tenant, with an explicit window ending within
// the tenant's staleness bound of now, while that bound is above 0.
func (p *Proxy) drilldownLastAnswerFor(r *http.Request, endpoint, orgID string, extraParts ...string) drilldownLastAnswerRef {
	if p == nil || p.cache == nil || p.drilldownMaxStaleness <= 0 || hasMultiTenantOrgID(orgID) {
		return drilldownLastAnswerRef{}
	}
	if clientprofile.Detect(r.Header).Surface != clientprofile.SurfaceDrilldown {
		return drilldownLastAnswerRef{}
	}
	bound := p.drilldownMaxStalenessFor(orgID)
	if bound <= 0 {
		return drilldownLastAnswerRef{}
	}
	params := readCacheRequestParams(r)
	startNs, ok1 := parseLokiTimeToUnixNano(strings.TrimSpace(firstNonEmpty(params.Get("start"), params.Get("from"))))
	endNs, ok2 := parseLokiTimeToUnixNano(strings.TrimSpace(firstNonEmpty(params.Get("end"), params.Get("to"))))
	if !ok1 || !ok2 || endNs <= startNs {
		return drilldownLastAnswerRef{}
	}
	if time.Since(time.Unix(0, endNs)) > bound {
		// A historic window reads settled data; it is never answered stale.
		return drilldownLastAnswerRef{}
	}
	ignoreBrowse := p.ignoresLabelBrowseParams(endpoint)
	normalizeReadCacheParams(endpoint, params, true, ignoreBrowse)
	for _, name := range []string{"start", "end", "from", "to", "time"} {
		params.Del(name)
	}
	// The window's length, to the second: Drilldown's relative ranges keep it.
	span := (endNs - startNs + int64(time.Second)/2) / int64(time.Second)
	parts := append([]string(nil), extraParts...)
	if scope := p.shortLabelRequestScope(endpoint, orgID, r); scope != "" {
		parts = append(parts, scope)
	}
	if version := p.sampledFieldCacheVersion(r, endpoint); version != "" {
		parts = append(parts, version)
	}
	if authScope := p.fingerprintFromCtx(r.Context(), r); authScope != "" {
		parts = append(parts, "auth:"+authScope)
	}
	spanText := strconv.FormatInt(span, 10)
	params.Set("dd_span", spanText)
	key := drilldownLastAnswerPrefix + p.readCacheKeyFromParams(endpoint, orgID, r, params, ignoreBrowse, parts...) + p.readCacheKeyTTLFence(endpoint)
	return drilldownLastAnswerRef{ok: true, endpoint: endpoint, key: key, orgID: orgID, startNs: startNs, endNs: endNs, bound: bound, span: span}
}

// drilldownMaxStalenessFor is -drilldown-max-staleness for orgID: the
// tenant's drilldown_max_staleness, then the default tenant limits, then the
// flag. 0 turns stale answers off for the tenant.
func (p *Proxy) drilldownMaxStalenessFor(orgID string) time.Duration {
	bound := p.drilldownMaxStaleness
	p.configMu.RLock()
	v, ok := p.tenantLimits[strings.TrimSpace(orgID)][limitDrilldownMaxStaleness]
	if !ok {
		v, ok = p.tenantDefaultLimits[limitDrilldownMaxStaleness]
	}
	p.configMu.RUnlock()
	if ok {
		// Validated at startup (validateTenantLimitOverrides).
		if d, err := tenantLimitDuration(v); err == nil {
			bound = d
		}
	}
	return bound
}

// encodeDrilldownLastAnswer frames body with the start of the VictoriaLogs
// read behind it and the window it answers.
// A body too large to frame (beyond math.MaxInt) is not kept: nil.
func encodeDrilldownLastAnswer(readStart time.Time, startNs, endNs int64, body []byte) []byte {
	const head = len(drilldownLastAnswerMagic) + 24
	if len(body) > math.MaxInt-head {
		return nil
	}
	out := make([]byte, 0, head+len(body))
	out = append(out, drilldownLastAnswerMagic...)
	out = binary.BigEndian.AppendUint64(out, uint64(readStart.UnixNano()))
	out = binary.BigEndian.AppendUint64(out, uint64(startNs))
	out = binary.BigEndian.AppendUint64(out, uint64(endNs))
	return append(out, body...)
}

// drilldownLastAnswer is a decoded last answer.
type drilldownLastAnswer struct {
	readStart      time.Time
	startNs, endNs int64
	body           []byte
}

func decodeDrilldownLastAnswer(raw []byte) (drilldownLastAnswer, bool) {
	const head = len(drilldownLastAnswerMagic) + 24
	if len(raw) <= head || string(raw[:len(drilldownLastAnswerMagic)]) != drilldownLastAnswerMagic {
		return drilldownLastAnswer{}, false
	}
	b := raw[len(drilldownLastAnswerMagic):]
	return drilldownLastAnswer{
		readStart: time.Unix(0, int64(binary.BigEndian.Uint64(b[0:8]))),
		startNs:   int64(binary.BigEndian.Uint64(b[8:16])),
		endNs:     int64(binary.BigEndian.Uint64(b[16:24])),
		body:      raw[head:],
	}, true
}

// storeDrilldownLastAnswer keeps body as the last answer of ref, read from
// VictoriaLogs starting at readStart. Empty answers are not kept. The entry
// goes through the endpoint's cache tiers (memory, disk, peers) and lives as
// long as the tenant's bound.
//
// A last answer is never replaced by a poorer one: when the entry this replica
// holds is still within the bound and lists every item of body and more (a
// label, value or field body lacks) and no delete was requested since, it
// is kept. Within the bound the newer
// read can only lack items by reading less than the older one did, and a
// stale answer must never list less than an exact one did.
func (p *Proxy) storeDrilldownLastAnswer(ref drilldownLastAnswerRef, readStart time.Time, body []byte) {
	if ref.ok && !readStart.IsZero() {
		p.noteDrilldownListRead(ref.endpoint, time.Since(readStart))
	}
	if !ref.ok || readStart.IsZero() || drilldownAnswerEmpty(ref.endpoint, body) {
		return
	}
	if raw, ok := p.cache.GetLocal(ref.key); ok {
		if old, ok := decodeDrilldownLastAnswer(raw); ok && time.Since(old.readStart) <= ref.bound && drilldownAnswerPoorer(ref.endpoint, body, old.body) &&
			!p.drilldownDeletedAfter(context.Background(), ref.orgID, old.readStart) {
			p.observeInternalOperation(context.Background(), "drilldown_answer", "kept_richer", 0)
			return
		}
	}
	if enc := encodeDrilldownLastAnswer(readStart, ref.startNs, ref.endNs, body); enc != nil {
		p.setEndpointReadCacheWithTTL(ref.endpoint, ref.key, enc, ref.bound)
	}
}

// storeAndWriteJSONAnswer stores value as endpoint's answer under cacheKey
// and writes it, as setEndpointJSONCacheWithTTL and writeJSON do; for a
// request with a last-answer reference it encodes value once and keeps the
// bytes as the last answer too.
func (p *Proxy) storeAndWriteJSONAnswer(w http.ResponseWriter, ref drilldownLastAnswerRef, readStart time.Time, endpoint, cacheKey string, ttl time.Duration, value any) {
	if !ref.ok {
		p.setEndpointJSONCacheWithTTL(endpoint, cacheKey, ttl, value)
		p.writeJSON(w, value)
		return
	}
	body, err := json.Marshal(value)
	if err != nil {
		p.writeJSON(w, value)
		return
	}
	p.setEndpointReadCacheWithTTL(endpoint, cacheKey, body, ttl)
	p.storeDrilldownLastAnswer(ref, readStart, body)
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}

// drilldownAnswerEmpty reports an answer that lists nothing: such an answer
// is never kept or served as a last answer (data may not have been
// searchable yet, as for stale-on-error).
func drilldownAnswerEmpty(endpoint string, body []byte) bool {
	switch endpoint {
	case "labels", "label_values":
		return metadataListPayloadEmpty(body)
	case "detected_labels":
		var v struct {
			DetectedLabels []json.RawMessage `json:"detectedLabels"`
		}
		return json.Unmarshal(body, &v) != nil || len(v.DetectedLabels) == 0
	case "detected_fields":
		var v struct {
			Fields []json.RawMessage `json:"fields"`
		}
		return json.Unmarshal(body, &v) != nil || len(v.Fields) == 0
	case "volume":
		var v struct {
			Data struct {
				Result []json.RawMessage `json:"result"`
			} `json:"data"`
		}
		return json.Unmarshal(body, &v) != nil || len(v.Data.Result) == 0
	case "index_stats":
		var v struct {
			Entries int64 `json:"entries"`
		}
		return json.Unmarshal(body, &v) != nil || v.Entries == 0
	}
	return true
}

// drilldownAnswerItems lists the items of a list answer (label names, label
// values, detected label or field names); ok is false for other endpoints and
// bodies it cannot read.
func drilldownAnswerItems(endpoint string, body []byte) ([]string, bool) {
	switch endpoint {
	case "labels", "label_values":
		var v struct {
			Data []string `json:"data"`
		}
		if json.Unmarshal(body, &v) != nil {
			return nil, false
		}
		return v.Data, true
	case "detected_labels":
		var v struct {
			DetectedLabels []struct {
				Label string `json:"label"`
			} `json:"detectedLabels"`
		}
		if json.Unmarshal(body, &v) != nil {
			return nil, false
		}
		out := make([]string, 0, len(v.DetectedLabels))
		for _, l := range v.DetectedLabels {
			out = append(out, l.Label)
		}
		return out, true
	case "detected_fields":
		var v struct {
			Fields []struct {
				Label string `json:"label"`
			} `json:"fields"`
		}
		if json.Unmarshal(body, &v) != nil {
			return nil, false
		}
		out := make([]string, 0, len(v.Fields))
		for _, f := range v.Fields {
			out = append(out, f.Label)
		}
		return out, true
	}
	return nil, false
}

// drilldownAnswerPoorer reports a list answer that lists a strict subset of
// the items of old.
func drilldownAnswerPoorer(endpoint string, body, old []byte) bool {
	items, ok1 := drilldownAnswerItems(endpoint, body)
	oldItems, ok2 := drilldownAnswerItems(endpoint, old)
	if !ok1 || !ok2 || len(items) >= len(oldItems) {
		return false
	}
	held := make(map[string]struct{}, len(oldItems))
	for _, item := range oldItems {
		held[item] = struct{}{}
	}
	for _, item := range items {
		if _, ok := held[item]; !ok {
			return false
		}
	}
	return true
}

// noteDrilldownDelete records that a delete was requested for orgID: last
// answers read before it are not served. The record goes to every tier, so
// peers see it too.
func (p *Proxy) noteDrilldownDelete(orgID string) {
	if p == nil || p.cache == nil || p.drilldownMaxStaleness <= 0 {
		return
	}
	bound := max(p.drilldownMaxStaleness, p.drilldownMaxStalenessFor(orgID))
	p.cache.SetWithTTL(drilldownDeletedPrefix+orgID, []byte(strconv.FormatInt(time.Now().UnixNano(), 10)), bound)
}

// drilldownDeletedAfter reports whether a delete was requested for orgID
// after at.
func (p *Proxy) drilldownDeletedAfter(ctx context.Context, orgID string, at time.Time) bool {
	raw, _, _, _, ok := p.cacheGetSharedWithAge(ctx, p.cache, drilldownDeletedPrefix+orgID)
	if !ok {
		return false
	}
	ns, err := strconv.ParseInt(string(raw), 10, 64)
	return err != nil || !time.Unix(0, ns).Before(at)
}

// usableDrilldownLastAnswer returns the last answer of ref when it may answer
// the request now (see the file comment).
func (p *Proxy) usableDrilldownLastAnswer(ctx context.Context, ref drilldownLastAnswerRef) (drilldownLastAnswer, bool) {
	raw, _, _, _, hit := p.endpointReadCacheEntryAge(ctx, ref.endpoint, ref.key)
	if !hit {
		return drilldownLastAnswer{}, false
	}
	last, ok := decodeDrilldownLastAnswer(raw)
	if !ok || !drilldownLastAnswerFits(ref, last, time.Now()) || drilldownAnswerEmpty(ref.endpoint, last.body) {
		return drilldownLastAnswer{}, false
	}
	if p.drilldownDeletedAfter(ctx, ref.orgID, last.readStart) {
		return drilldownLastAnswer{}, false
	}
	return last, true
}

// containedDrilldownLastAnswer returns the last answer of a shorter time range
// of ref's view whose window lies inside ref's window (see the file comment),
// trying the longest range first.
func (p *Proxy) containedDrilldownLastAnswer(ctx context.Context, ref drilldownLastAnswerRef) (drilldownLastAnswer, bool) {
	if !p.drilldownListReadsSlow(ref.endpoint) {
		return drilldownLastAnswer{}, false
	}
	now := time.Now()
	at, end := drilldownSpanParamAt(ref)
	if at < 0 {
		return drilldownLastAnswer{}, false
	}
	for _, shorter := range drilldownContainedSpans {
		if shorter.seconds >= ref.span {
			continue
		}
		raw, _, _, _, hit := p.endpointReadCacheEntryAge(ctx, ref.endpoint, ref.key[:at]+shorter.param+ref.key[end:])
		if !hit {
			continue
		}
		last, ok := decodeDrilldownLastAnswer(raw)
		if !ok || !drilldownContainedAnswerFits(ref, last, now) || drilldownAnswerEmpty(ref.endpoint, last.body) {
			continue
		}
		if p.drilldownDeletedAfter(ctx, ref.orgID, last.readStart) {
			continue
		}
		return last, true
	}
	return drilldownLastAnswer{}, false
}

// drilldownSpanParamAt is where ref's key holds its dd_span parameter
// ([at, end)), for the keys of the same view at the shorter Drilldown ranges
// (ref's key with that parameter replaced): -1 for endpoints other than lists,
// and when the parameter is not found exactly once. It ends at the next
// parameter (&), part (:), the answer TTL fence (@ttl=) or the key's end;
// encoded values hold none of these.
func drilldownSpanParamAt(ref drilldownLastAnswerRef) (int, int) {
	if !drilldownListEndpoint(ref.endpoint) || ref.span <= 0 {
		return -1, -1
	}
	const name = "dd_span="
	at, atEnd := -1, -1
	for from := 0; ; {
		k := strings.Index(ref.key[from:], name)
		if k < 0 {
			break
		}
		i := from + k
		from = i + 1
		end := i + len(name)
		var v int64
		for end < len(ref.key) && ref.key[end] >= '0' && ref.key[end] <= '9' && v <= ref.span {
			v = v*10 + int64(ref.key[end]-'0')
			end++
		}
		if v != ref.span || end == i+len(name) || i == 0 || (ref.key[i-1] != '&' && ref.key[i-1] != ':') {
			continue
		}
		if end < len(ref.key) && ref.key[end] != '&' && ref.key[end] != ':' && ref.key[end] != '@' {
			continue
		}
		if at >= 0 {
			return -1, -1
		}
		at, atEnd = i, end
	}
	return at, atEnd
}

// drilldownContainedKeys are the last-answer keys of ref's view at the
// shorter Drilldown ranges, longest first, in the order
// containedDrilldownLastAnswer looks them up.
func drilldownContainedKeys(ref drilldownLastAnswerRef) []string {
	at, end := drilldownSpanParamAt(ref)
	if at < 0 {
		return nil
	}
	var out []string
	for _, shorter := range drilldownContainedSpans {
		if shorter.seconds < ref.span {
			out = append(out, ref.key[:at]+shorter.param+ref.key[end:])
		}
	}
	return out
}

// drilldownContainedAnswerFits applies the time conditions of a shorter
// range's last answer: read within the bound (and not in the future beyond the
// clock tolerance), its window inside the request's, ending at most the bound
// before the request's end.
func drilldownContainedAnswerFits(ref drilldownLastAnswerRef, last drilldownLastAnswer, now time.Time) bool {
	age := now.Sub(last.readStart)
	if age > ref.bound || age < -drilldownClockTolerance {
		return false
	}
	behind := ref.endNs - last.endNs
	return last.startNs >= ref.startNs && last.endNs > last.startNs && behind >= 0 && behind <= int64(ref.bound)
}

// drilldownLastAnswerFits applies the time conditions: read within the bound
// (and not in the future beyond the clock tolerance), and the request's window
// moved forward from the answered one by at most the bound.
func drilldownLastAnswerFits(ref drilldownLastAnswerRef, last drilldownLastAnswer, now time.Time) bool {
	age := now.Sub(last.readStart)
	if age > ref.bound || age < -drilldownClockTolerance {
		return false
	}
	moved := ref.endNs - last.endNs
	movedStart := ref.startNs - last.startNs
	return moved >= 0 && moved <= int64(ref.bound) && movedStart >= 0 && movedStart <= int64(ref.bound)
}

// drilldownRefreshPlan is what a Drilldown request with a usable last answer
// does about its read.
type drilldownRefreshPlan int

const (
	drilldownRefreshStart drilldownRefreshPlan = iota // start the detached read (or join it, same key)
	drilldownRefreshStale                             // a read of the same view runs for another window: answer stale at once
	drilldownRefreshBusy                              // no room: wait for VictoriaLogs as without the last answer
)

// drilldownRefreshFor decides the read of a request of view (its last-answer
// key) whose response cache key is cacheKey. One detached read runs per view:
// a request of the same window joins it, a request of a moved window (an
// exact-window key, as volume and index stats have) answers from the last
// answer at once and starts nothing, so reloads never pile reads up. A new
// read needs room in the replica's and the tenant's share of
// -drilldown-max-background-refreshes; concurrent starts may pass the check
// together, so the share can be passed by the few requests that raced for its
// last slot.
func (p *Proxy) drilldownRefreshFor(view, cacheKey, orgID string) drilldownRefreshPlan {
	s := &p.metadataEdges
	s.mu.Lock()
	defer s.mu.Unlock()
	if running, ok := s.ddInflight[view]; ok {
		if running.cacheKey == cacheKey {
			return drilldownRefreshStart
		}
		return drilldownRefreshStale
	}
	if p.drilldownRoomLocked(orgID) {
		// The view reads now: a queued read of it is not needed any more.
		delete(s.ddQueue, view)
		return drilldownRefreshStart
	}
	return drilldownRefreshBusy
}

// drilldownRoomLocked reports room for one more detached read of orgID in the
// replica's and the tenant's share of -drilldown-max-background-refreshes.
// The caller holds metadataEdges.mu.
func (p *Proxy) drilldownRoomLocked(orgID string) bool {
	s := &p.metadataEdges
	limit := p.drilldownMaxBackgroundRefreshes
	return limit <= 0 || (len(s.ddInflight) < limit && s.ddTenantInflight[orgID] < max(1, (limit+1)/2))
}

// drilldownInflight is the detached read running for a view.
type drilldownInflight struct {
	cacheKey, orgID string
}

// trackDrilldownRefresh counts the detached read of view (for cacheKey) as
// running until the returned func is called.
func (p *Proxy) trackDrilldownRefresh(view, cacheKey, orgID string) func() {
	s := &p.metadataEdges
	s.mu.Lock()
	if s.ddInflight == nil {
		s.ddInflight = map[string]drilldownInflight{}
		s.ddTenantInflight = map[string]int{}
	}
	if _, dup := s.ddInflight[view]; dup {
		// Two reads of one view raced past the check: count the first only.
		s.mu.Unlock()
		return func() {}
	}
	s.ddInflight[view] = drilldownInflight{cacheKey: cacheKey, orgID: orgID}
	s.ddTenantInflight[orgID]++
	s.mu.Unlock()
	return func() { p.releaseDrilldownRefresh(view, orgID) }
}

// releaseDrilldownRefresh ends the count of view's detached read and gives the
// room to the newest queued Drilldown chart read (drilldown_chart_queue.go).
func (p *Proxy) releaseDrilldownRefresh(view, orgID string) {
	s := &p.metadataEdges
	s.mu.Lock()
	delete(s.ddInflight, view)
	if s.ddTenantInflight[orgID]--; s.ddTenantInflight[orgID] <= 0 {
		delete(s.ddTenantInflight, orgID)
	}
	s.mu.Unlock()
	p.dispatchDrilldownQueue()
}

// serveDrilldownLastAnswer answers a Drilldown request that missed (or
// bypassed) the response cache within -drilldown-answer-budget, when ref has
// a usable last answer: the exact answer if answer finishes in time,
// otherwise the last answer marked stale while answer completes in the
// background. answer reads VictoriaLogs, stores the response cache entry and
// the last answer, and returns the body; cacheKey is the response cache key
// (one refresh per key). served false and no error leave the request to the
// synchronous read.
func (p *Proxy) serveDrilldownLastAnswer(w http.ResponseWriter, r *http.Request, ctx context.Context, ref drilldownLastAnswerRef, cacheKey string, started time.Time, answer func(context.Context) ([]byte, error)) metadataEdgeAnswer {
	if !ref.ok {
		return metadataEdgeAnswer{}
	}
	last, ok := p.usableDrilldownLastAnswer(ctx, ref)
	partial := false
	if !ok {
		if last, ok = p.containedDrilldownLastAnswer(ctx, ref); !ok {
			return metadataEdgeAnswer{}
		}
		partial = true
	}
	var results <-chan singleflight.Result
	switch p.drilldownRefreshFor(ref.key, cacheKey, ref.orgID) {
	case drilldownRefreshBusy:
		p.observeInternalOperation(ctx, "drilldown_answer", "busy", time.Since(started))
		return metadataEdgeAnswer{}
	case drilldownRefreshStart:
		results = p.startDetachedRefresh(ctx, r, cacheKey, "metadata_edge_refresh", p.drilldownReadTimeout(), func(refreshCtx context.Context) (any, error) {
			defer p.trackDrilldownRefresh(ref.key, cacheKey, ref.orgID)()
			return answer(refreshCtx)
		})
		if results == nil {
			return metadataEdgeAnswer{}
		}
		if ref.atOnce && !partial {
			// Only a moved window of the same length is answered at once; a
			// longer range answered from a shorter one still waits the budget.
			break
		}
		budget := time.NewTimer(max(p.drilldownAnswerBudget, 0))
		defer budget.Stop()
		select {
		case res := <-results:
			if !isDetectedFieldsPartial(res.Err) {
				return p.writeDrilldownResult(w, ctx, ref.endpoint, started, res.Val, res.Err)
			}
			// A read the scan budget cut lists less than the last answer:
			// the last answer stands.
			results = nil
		case <-r.Context().Done():
			return metadataEdgeAnswer{served: true}
		case <-budget.C:
		}
	}
	staleness := time.Since(last.readStart)
	if staleness > ref.bound && results != nil {
		// The wait used up the rest of the bound: answer exactly.
		select {
		case res := <-results:
			return p.writeDrilldownResult(w, ctx, ref.endpoint, started, res.Val, res.Err)
		case <-r.Context().Done():
			return metadataEdgeAnswer{served: true}
		}
	}
	w.Header().Set("Content-Type", cachedJSONContentType(ref.endpoint))
	markStaleResponse(w.Header())
	outcome := "stale"
	if partial {
		// Part of the window only: say so in the answer, as a partial chart does.
		_, _ = w.Write(withLokiWarning(last.body, drilldownPartialWarning))
		outcome = "partial"
	} else {
		_, _ = w.Write(last.body)
	}
	p.metrics.RecordRequest(ref.endpoint, http.StatusOK, time.Since(started))
	p.observeInternalOperation(ctx, "drilldown_answer", outcome, time.Since(started))
	p.observeInternalOperation(ctx, "drilldown_answer_staleness", ref.endpoint, staleness)
	return metadataEdgeAnswer{served: true}
}

// isDetectedFieldsPartial reports a detached read whose scan the budget cut.
func isDetectedFieldsPartial(err error) bool {
	var partial detectedFieldsPartial
	return errors.As(err, &partial)
}

func (p *Proxy) writeDrilldownResult(w http.ResponseWriter, ctx context.Context, endpoint string, started time.Time, val any, err error) metadataEdgeAnswer {
	var partial detectedFieldsPartial
	if errors.As(err, &partial) {
		// A read the scan budget cut: its answer with Loki's warnings field,
		// kept by no cache.
		w.Header().Set("Content-Type", "application/json")
		markStaleResponse(w.Header())
		_, _ = w.Write(partial.body)
		p.metrics.RecordRequest(endpoint, http.StatusOK, time.Since(started))
		p.observeInternalOperation(ctx, "drilldown_answer", "partial", time.Since(started))
		return metadataEdgeAnswer{served: true}
	}
	if err != nil {
		return metadataEdgeAnswer{err: err}
	}
	body, _ := val.([]byte)
	w.Header().Set("Content-Type", cachedJSONContentType(endpoint))
	_, _ = w.Write(body)
	p.metrics.RecordRequest(endpoint, http.StatusOK, time.Since(started))
	p.observeInternalOperation(ctx, "drilldown_answer", "exact", time.Since(started))
	return metadataEdgeAnswer{served: true}
}

// observeDrilldownWait counts a Drilldown request that waited for
// VictoriaLogs because no last answer could answer it.
func (p *Proxy) observeDrilldownWait(ctx context.Context, ref drilldownLastAnswerRef, started time.Time) {
	if ref.ok {
		p.observeInternalOperation(ctx, "drilldown_answer", "waited", time.Since(started))
	}
}

// drilldownReadTimeout bounds a Drilldown request's detached read: the
// backend timeout the request itself has, so a read that outlives its request
// is never cut shorter than it would have run in the request (the label
// background timeout, 10 s, cut slow listings before they stored an answer).
func (p *Proxy) drilldownReadTimeout() time.Duration {
	if d := p.backendTimeout(); d > 0 {
		return d
	}
	return 2 * time.Minute
}
