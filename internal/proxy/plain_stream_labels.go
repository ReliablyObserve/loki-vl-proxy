package proxy

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// A parser stage never overwrites a label the entry has from its stream in
// Loki: the parsed key is renamed name_extracted and a later filter, grouping
// or unwrap on the plain name reads the stream value. VictoriaLogs' parsers
// overwrite the stored field, so the translator reads the stored value aside
// for the stream label names this returns (translate.WithStreamLabels).
// VictoriaLogs' Loki push API also stores a JSON line's key over the stream
// label of the same name at ingest, so a parser-free metric query restores the
// names it groups by from _stream first, without the tenant's listing. A
// parser query that names no stream label of the tenant outside its selector
// keeps its plain translation and so the Drilldown fast paths that match it.

const (
	// streamLabelNamesWindow is the recent window the tenant's stream label
	// names are listed over (through the metadata inventory, whose sealed
	// buckets /labels shares). A stream label that only older data has keeps
	// the plain translation.
	streamLabelNamesWindow = time.Hour
	// streamLabelNamesTTL is how long the names are served before a refresh.
	streamLabelNamesTTL = time.Minute
	// streamLabelNamesRetry spaces refreshes after a failed or timed out one.
	streamLabelNamesRetry = 30 * time.Second
	// streamLabelNamesMaxTenants bounds the per-tenant (and auth scope) entries.
	streamLabelNamesMaxTenants = 1024
)

// streamLabelNamesState holds the last known stream label names per tenant and
// auth scope. A query never waits for a listing: it reads the last known names
// (none before the first refresh finished, which is the plain translation)
// and, when they are older than the TTL, starts one single-flight background
// refresh.
type streamLabelNamesState struct {
	mu        sync.Mutex
	byKey     map[streamLabelNamesKey]*streamLabelNamesEntry
	mentioned map[string]map[string]bool // query text -> identifiers it names (mentionedNames)
	grouping  map[string][]string        // query text -> names it groups by (groupingNames)
	refreshes int                        // started, for tests
	base      context.Context
	stop      context.CancelFunc
	wg        sync.WaitGroup // running refreshes
	// afterFirstRead, for tests, runs when a request has read the names for the first time, before it goes on.
	afterFirstRead func()
}

// stopStreamLabelNames cancels the running refreshes, starts no more and waits
// for them (Proxy.Shutdown).
func (p *Proxy) stopStreamLabelNames() {
	st := &p.streamLabelNames
	st.mu.Lock()
	if st.base == nil {
		st.base, st.stop = context.WithCancel(context.Background())
	}
	st.stop()
	st.mu.Unlock()
	st.wg.Wait()
}

type streamLabelNamesEntry struct {
	names      []string
	fresh      time.Time // last successful refresh
	tried      time.Time // last refresh start
	refreshing bool
}

var (
	parserKeywordRE = regexp.MustCompile(`\|\s*(json|logfmt|unpack|regexp|pattern)\b`)
	// rangeFunctionRE finds a range aggregation: a metric query reads its
	// grouping names from the stored fields even without a parser stage.
	rangeFunctionRE  = regexp.MustCompile(`\b(?:count_over_time|rate|bytes_over_time|bytes_rate|(?:sum|avg|min|max|first|last|stddev|stdvar|quantile|absent)_over_time|rate_counter)\s*\(`)
	queryStringRE    = regexp.MustCompile("\"(?:[^\"\\\\]|\\\\.)*\"|`[^`]*`")
	queryTemplateRE  = regexp.MustCompile(`\{\{[^}]*\}\}`)
	queryStreamSelRE = regexp.MustCompile(`\{[^{}]*\}`)
	queryIdentRE     = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_.-]*`)
	plainLabelNameRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]*$`)
)

// plainStreamLabelNames returns the label names whose stored value the
// translation reads aside as the stream's (Loki-compatible profile, and only
// for a query a client request runs). A query with a parser stage gets the
// tenant's stream label names it mentions outside its selectors and string
// literals. A parser-free metric query gets the names it groups by
// (by (...)), whatever the tenant's listing holds: the translation restores
// them from _stream, a name the stream lacks keeps its stored field, so the
// answer, the translation and every cache key are the same on every replica
// from the first request on.
func (p *Proxy) plainStreamLabelNames(ctx context.Context, query string) []string {
	return p.plainStreamLabelNamesFrom(ctx, query, p.tenantStreamLabelNames)
}

// plainStreamLabelNamesFrom is plainStreamLabelNames with the tenant's stream label names read by known: the
// translation's tenantStreamLabelNames, or the lowering shadow's knownTenantStreamLabelNames, which starts no refresh.
func (p *Proxy) plainStreamLabelNamesFrom(ctx context.Context, query string, known func(context.Context) []string) []string {
	if ctx.Value(origRequestKey) == nil || !p.lokiCompatibleProfile() {
		return nil
	}
	// The grouping key has to survive the parser on the first request,
	// including on replicas without a tenant label listing yet.
	if isBareLevelCount(query) {
		lt := p.labelsFor(ctx)
		if lt.ToVL("level") == "level" && !lt.isAliasLabel("level") {
			return []string{"level"}
		}
	}
	if !parserKeywordRE.MatchString(query) {
		if !rangeFunctionRE.MatchString(query) {
			return nil
		}
		return p.streamLabelNames.groupingNames(p.labelsFor(ctx), query, restorableName)
	}
	knownNames := known(ctx)
	candidate := false
	for _, name := range knownNames {
		if strings.Contains(query, name) {
			candidate = true
			break
		}
	}
	if !candidate {
		return nil
	}
	mentioned := p.streamLabelNames.mentionedNames(query)
	var out []string
	for _, name := range knownNames {
		// An alias's stream label lives in its mapped field, which no parser
		// overwrites: the plain translation reads it (alias and both modes).
		if mentioned[name] && !p.labelTranslator.isAliasLabel(name) {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// restorableName reports whether a grouping name can be read from _stream:
// a plain Loki label name stored under the same name, no derived label, and no
// name the detected_level derivation reads as stored.
func restorableName(lt *LabelTranslator, name string) bool {
	return plainLabelNameRE.MatchString(name) && name != "service_name" && name != detectedLevelLabel &&
		!slices.Contains(translate.DetectedLevelFieldNames, name) && lt.ToVL(name) == name
}

// groupingByRE finds a `by (...)` grouping (vector or range aggregation).
var groupingByRE = regexp.MustCompile(`\bby\s*\(([^()]*)\)`)

// groupingNames returns the sorted names the query groups by outside its
// stream selectors and string literals, that keep(lt, name) accepts, memoized per
// query text like mentionedNames and per scope of the aliases lt learned
// (label_alias_scopes.go), which keep reads.
func (st *streamLabelNamesState) groupingNames(lt *LabelTranslator, query string, keep func(*LabelTranslator, string) bool) []string {
	key := query + lt.aliasMemoKey()
	st.mu.Lock()
	names, ok := st.grouping[key]
	st.mu.Unlock()
	if ok {
		return names
	}
	seen := map[string]bool{}
	stripped := queryStreamSelRE.ReplaceAllString(queryStringRE.ReplaceAllString(query, `""`), "")
	for _, m := range groupingByRE.FindAllStringSubmatch(stripped, -1) {
		for _, name := range strings.Split(m[1], ",") {
			if name = strings.TrimSpace(name); name != "" && !seen[name] && keep(lt, name) {
				seen[name] = true
				names = append(names, name)
			}
		}
	}
	sort.Strings(names)
	st.mu.Lock()
	if st.grouping == nil || len(st.grouping) >= mentionedNamesMax {
		st.grouping = make(map[string][]string, 64)
	}
	st.grouping[key] = names
	st.mu.Unlock()
	return names
}

// forgetTenants drops the tenants' stream label names (a tenant-map reload):
// they were listed under the earlier routing.
func (st *streamLabelNamesState) forgetTenants() {
	st.mu.Lock()
	st.byKey = nil
	st.mu.Unlock()
}

// forgetGroupings drops the memo of groupingNames (a field-mapping reload).
func (st *streamLabelNamesState) forgetGroupings() {
	st.mu.Lock()
	st.grouping = nil
	st.mu.Unlock()
}

// mentionedNamesMax bounds the per-query memo of mentionedNames.
const mentionedNamesMax = 1024

// mentionedNames returns the identifiers the query names outside its stream
// selectors and string literals, and inside label_format / line_format
// templates. A request is translated more than once (the response and
// translation cache keys) and Grafana repeats its queries, so the scan is
// memoized per query text.
func (st *streamLabelNamesState) mentionedNames(query string) map[string]bool {
	st.mu.Lock()
	m, ok := st.mentioned[query]
	st.mu.Unlock()
	if ok {
		return m
	}
	m = map[string]bool{}
	for _, id := range queryIdentRE.FindAllString(queryStreamSelRE.ReplaceAllString(queryStringRE.ReplaceAllString(query, `""`), ""), -1) {
		m[id] = true
	}
	// A label_format or line_format template reads a label as {{.name}}.
	for _, tmpl := range queryTemplateRE.FindAllString(query, -1) {
		for _, id := range queryIdentRE.FindAllString(tmpl, -1) {
			m[id] = true
		}
	}
	st.mu.Lock()
	if st.mentioned == nil || len(st.mentioned) >= mentionedNamesMax {
		st.mentioned = make(map[string]map[string]bool, 64)
	}
	st.mentioned[query] = m
	st.mu.Unlock()
	return m
}

// knownTenantStreamLabelNames is the tenant's stream label names as last known, read without starting a refresh or
// counting an internal operation: the lowering shadow reads the names the request's translation has just read,
// and must not change what the proxy asks VictoriaLogs or records. It reads and keeps the request's names as
// tenantStreamLabelNames does (streamLabelNamesView).
func (p *Proxy) knownTenantStreamLabelNames(ctx context.Context) []string {
	routing := p.routingForContext(ctx)
	key := streamLabelNamesKey{namespace: routing.namespace, org: getOrgID(ctx)}
	view := routing.streamNames
	if names, ok := view.load(key); ok {
		return names
	}
	st := &p.streamLabelNames
	st.mu.Lock()
	var names []string
	if e := st.byKey[key]; e != nil {
		names = e.names
	}
	st.mu.Unlock()
	return p.keepStreamLabelNames(view, key, names)
}

// streamLabelNamesKey is the entry of a tenant. The names only change the
// query sent to VictoriaLogs, never what is returned, so they are keyed by
// tenant and shared across auth scopes; the routing namespace keeps a request
// routed before a tenant-map reload apart from the tenant's new routing
// (ReloadTenantMap also drops the names).
type streamLabelNamesKey struct{ namespace, org string }

func (p *Proxy) streamLabelNamesKey(ctx context.Context) streamLabelNamesKey {
	return streamLabelNamesKey{namespace: p.routingForContext(ctx).namespace, org: getOrgID(ctx)}
}

// streamLabelNamesView is the tenant's stream label names one request reads, read once: every key and translation of
// the request (its nested requests and missing ranges included) reads the same names, even when the listing its first
// read started lands while it runs. Read apart, the keys read before the listing landed and the ones read after it
// named different translations: a cold replica kept the steps and answers of one request under both, and which ones
// held the names depended on when the listing landed (semantics/logfmt-identity-without-busy-nested-range).
type streamLabelNamesView struct {
	pin atomic.Pointer[streamLabelNamesPin]
}

// streamLabelNamesPin is the names a request read first, for the tenant entry it read them from.
type streamLabelNamesPin struct {
	key   streamLabelNamesKey
	names []string
}

// load is the view's names for key, when the request has read them.
func (v *streamLabelNamesView) load(key streamLabelNamesKey) ([]string, bool) {
	if v == nil {
		return nil, false
	}
	if pin := v.pin.Load(); pin != nil && pin.key == key {
		return pin.names, true
	}
	return nil, false
}

// keep stores names as the request's names for key unless it read them already, and returns the names it holds and
// whether this was the request's first read.
func (v *streamLabelNamesView) keep(key streamLabelNamesKey, names []string) ([]string, bool) {
	if v == nil {
		return names, false
	}
	for {
		cur := v.pin.Load()
		if cur != nil && cur.key == key {
			return cur.names, false
		}
		if v.pin.CompareAndSwap(cur, &streamLabelNamesPin{key: key, names: names}) {
			return names, true
		}
	}
}

// keepStreamLabelNames is the request's names for key, names when this is its first read.
func (p *Proxy) keepStreamLabelNames(view *streamLabelNamesView, key streamLabelNamesKey, names []string) []string {
	names, first := view.keep(key, names)
	if first && p.streamLabelNames.afterFirstRead != nil {
		p.streamLabelNames.afterFirstRead()
	}
	return names
}

// tenantStreamLabelNames returns the tenant's recent stream label names whose
// translation is the identity (a name VictoriaLogs stores under another name is
// not read as a stream value) and that are no derived label, as last known when
// the request first read them (streamLabelNamesView, with
// knownTenantStreamLabelNames). Each read still starts a refresh when one is due.
// It never blocks on VictoriaLogs.
func (p *Proxy) tenantStreamLabelNames(ctx context.Context) []string {
	routing := p.routingForContext(ctx)
	key := streamLabelNamesKey{namespace: routing.namespace, org: getOrgID(ctx)}
	return p.keepStreamLabelNames(routing.streamNames, key, p.liveTenantStreamLabelNames(ctx, key))
}

// liveTenantStreamLabelNames is tenantStreamLabelNames as the replica knows them now: it starts a refresh when one is
// due, and counts a cold or stale read.
func (p *Proxy) liveTenantStreamLabelNames(ctx context.Context, key streamLabelNamesKey) []string {
	st := &p.streamLabelNames
	now := time.Now()
	st.mu.Lock()
	if st.byKey == nil {
		st.byKey = map[streamLabelNamesKey]*streamLabelNamesEntry{}
	}
	if st.base == nil {
		st.base, st.stop = context.WithCancel(context.Background())
	}
	e := st.byKey[key]
	if e == nil {
		if len(st.byKey) >= streamLabelNamesMaxTenants {
			for k := range st.byKey {
				delete(st.byKey, k)
				break
			}
		}
		e = &streamLabelNamesEntry{}
		st.byKey[key] = e
	}
	names := e.names
	due := !e.refreshing && now.Sub(e.fresh) >= streamLabelNamesTTL && now.Sub(e.tried) >= streamLabelNamesRetry && st.base.Err() == nil
	if due {
		e.refreshing, e.tried = true, now
		st.refreshes++
		st.wg.Add(1)
	}
	cold := e.fresh.IsZero()
	st.mu.Unlock()
	if due {
		go p.refreshStreamLabelNames(withProxyOwnWork(context.WithoutCancel(ctx)), key, e)
	}
	if cold {
		p.observeInternalOperation(ctx, "stream_label_names", "cold_fallback", 0)
	} else if due {
		p.observeInternalOperation(ctx, "stream_label_names", "stale", 0)
	}
	return names
}

// refreshStreamLabelNames lists the stream label names over the recent window
// and stores them in e while e is still key's entry (ReloadTenantMap drops the
// entries a refresh may still be listing for).
//
// The refresh is the proxy's own work, not the request's that started it: it
// runs detached from that request, one at a time per tenant, and no query waits
// for it. So it gets the background timeout every other detached metadata
// refresh gets (labelBackgroundTimeout), not a deadline a client could feel: a
// listing is several VictoriaLogs calls, and a deadline near one call's normal
// time (it was 1 s) cut the listing off and abandoned its calls in flight.
// Shutdown cancels it, which is not a failure.
//
// The listing is one stream_field_names call over the hour, not the bucket
// inventory's pieces (five-minute and minute buckets, up to 16 calls on a cold
// replica): one call per tenant per refresh bounds the refresh's VictoriaLogs
// cost, and the pieces charged the request that started the refresh with them.
func (p *Proxy) refreshStreamLabelNames(ctx context.Context, key streamLabelNamesKey, e *streamLabelNamesEntry) {
	started := time.Now()
	defer p.streamLabelNames.wg.Done()
	ctx, cancel := context.WithTimeout(context.WithValue(ctx, quietUpstreamFailuresKey{}, true), p.labelBackgroundTimeout())
	defer cancel()
	defer context.AfterFunc(p.streamLabelNames.base, cancel)()
	end := started.Truncate(time.Minute)
	params := url.Values{}
	params.Set("query", "*")
	params.Set("start", strconv.FormatInt(end.Add(-streamLabelNamesWindow).UnixNano(), 10))
	params.Set("end", strconv.FormatInt(end.UnixNano(), 10))
	items, err := p.fetchVLListingOnce(ctx, "/select/logsql/stream_field_names", params)
	names := listingValues(items)
	lt := p.labelsFor(ctx)
	if err == nil {
		lt.LearnStreamFieldAliases(names)
	}
	var usable []string
	for _, n := range names {
		if plainLabelNameRE.MatchString(n) && n != "service_name" && n != detectedLevelLabel && lt.ToVL(n) == n {
			usable = append(usable, n)
		}
	}
	st := &p.streamLabelNames
	st.mu.Lock()
	if st.byKey[key] == e {
		e.refreshing = false
		if err == nil {
			e.names, e.fresh = usable, time.Now()
		}
	}
	st.mu.Unlock()
	outcome := "refresh"
	switch {
	case err != nil && p.streamLabelNames.base.Err() != nil:
		// Shutdown stopped it: the proxy's own cancel, not a failure.
		outcome = "refresh_canceled"
	case err != nil:
		outcome = "refresh_error"
		reason := streamLabelNamesRefreshReason(err)
		p.log.Warn("stream label names refresh failed; queries keep the last known names", "error", err, "reason", reason, "duration", time.Since(started))
		p.observeInternalOperation(ctx, "stream_label_names_refresh_error", reason, time.Since(started))
	}
	p.observeInternalOperation(ctx, "stream_label_names", outcome, time.Since(started))
}

// streamLabelNamesRefreshReason names why a refresh of the stream label names failed, the outcome of
// operation="stream_label_names_refresh_error", so an operator can tell the proxy's own limits from VictoriaLogs:
//
//   - admission_queue_full: the heavy-query or metadata-scan cap had no slot within its queue wait;
//   - admission_wait: the refresh's time ran out while it waited for such a slot;
//   - breaker_open: the circuit breaker refused the call;
//   - timeout: the refresh's time (the background timeout) or the HTTP client's ran out during the VictoriaLogs call;
//   - canceled: the call was cancelled otherwise;
//   - backend_status: VictoriaLogs answered an error status;
//   - transport: the call failed on the connection;
//   - other: anything else, such as an answer that does not decode.
func streamLabelNamesRefreshReason(err error) string {
	var waited *admissionWaitError
	var status *upstreamStatusError
	var netErr net.Error
	queueFull := false
	if typed, ok := lokierr.As(err); ok {
		// The proxy's own cap names its flag; a VictoriaLogs 429 is a backend status.
		_, _, ownLimit := typed.Limit()
		queueFull = typed.Kind() == lokierr.KindQueueFull && ownLimit
	}
	switch {
	case queueFull:
		return "admission_queue_full"
	case errors.As(err, &waited):
		return "admission_wait"
	case errors.Is(err, errBreakerOpen):
		return "breaker_open"
	case errors.As(err, &status):
		return "backend_status"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case netErr != nil:
		return "transport"
	}
	return "other"
}

// quietUpstreamFailuresKey marks a context whose upstream failures are logged
// below warning level (the refresh logs one line for the whole listing).
type quietUpstreamFailuresKey struct{}

// responseNamesCacheKey is the part of a response cache key that stands for the
// stream label names a query was translated with: an answer made with the plain
// translation (names not known yet) must not be served once the names are known.
func (p *Proxy) responseNamesCacheKey(r *http.Request, query string) string {
	if names := p.plainStreamLabelNames(r.Context(), query); len(names) > 0 {
		return streamLabelsCacheKey(names)
	}
	return ""
}

// streamLabelsCacheKey keys a translation by the names it was made for.
func streamLabelsCacheKey(names []string) string {
	return "\x00sl:" + strings.Join(names, ",")
}

// isBareLevelCount scopes the stream-tag restoration to sums that only
// group by level. Restoring it before deriving detected_level would change
// that label, and filters and later stages can observe parser collisions.
func isBareLevelCount(q string) bool {
	if !strings.Contains(q, "level") || !containsWord(q, "logfmt", spelledOtherwise(q)) {
		return false
	}
	e, ok := sharedLogQLExpr(q)
	if !ok {
		return false
	}
	v, ok := e.(*logql.VectorAggregation)
	if !ok || v.Op != logql.VectorSum || v.Grouping == nil || v.Grouping.Without || len(v.Grouping.Labels) != 1 || v.Grouping.Labels[0] != "level" {
		return false
	}
	a, ok := v.Inner.(*logql.RangeAggregation)
	if !ok || a.Op != logql.RangeCountOverTime || a.Grouping != nil {
		return false
	}
	l, ok := a.Inner.(*logql.LogQuery)
	if !ok || len(l.Pipeline) != 1 {
		return false
	}
	p, ok := l.Pipeline[0].(*logql.ParserStage)
	return ok && p.Type == logql.ParserLogfmt && !p.Strict && !p.KeepEmpty && len(p.Fields) == 0 && p.Param == ""
}
