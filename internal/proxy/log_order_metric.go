package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
)

// A complete read proves the writer order of contributing groups.
// Only one timestamp qualifies for the compact pair cache.
type orderMetric struct {
	selector, group, value, field, fn, source string
	from, to                                  time.Time
	step, window                              time.Duration
	hint                                      orderReadHint
	discover                                  bool
	allowExtrema                              bool
}

func (p *Proxy) orderMetricFor(r *http.Request, query string, instant bool) (orderMetric, bool) {
	m, ok := jsonPickShape(query)
	if !ok {
		return m, false
	}
	e := p.logOrder.evidence
	if e.groups == nil && e.field != "" {
		// Without a manifest the timestamp and population are unknown until
		// the bounded VL response has proved a complete page.
		m.discover = true
		if !m.bounds(r, instant) {
			return m, false
		}
		// Only skip windows wholly before the sender's event-time bound.
		// Never infer a bound from an earlier missing position or a cache miss.
		return m, e.metricSince.IsZero() || !m.to.Before(e.metricSince)
	}
	hint, known := e.hints[orderDigest([3]string{getOrgID(r.Context()), m.source, m.value})]
	if (instant || m.group != "") && known && hint.rows == 0 && e.field == "" {
		// Multiple archived timestamps disable the single-group size hint.
		// Verify each timestamp against its own sealed group instead.
		m.discover = true
		return m, m.bounds(r, instant)
	}
	m.hint = hint
	return m, m.hint.rows >= 2 && m.bounds(r, instant)
}

func jsonPickShape(query string) (orderMetric, bool) {
	var m orderMetric
	x, ok := sharedLogQLExpr(query)
	if !ok {
		return m, false
	}
	a, ok := x.(*logql.RangeAggregation)
	if !ok || a.Offset != "" || a.HasParam || a.RangeDuration <= 0 {
		return m, false
	}
	switch a.Op {
	case logql.RangeFirstOverTime:
		m.fn = "first"
	case logql.RangeLastOverTime:
		m.fn = "last"
	default:
		return m, false
	}
	l, ok := a.Inner.(*logql.LogQuery)
	if !ok || l.Selector == nil || len(l.Selector.Matchers) != 1 || len(l.Pipeline) < 2 {
		return m, false
	}
	label := l.Selector.Matchers[0]
	if label.Op != logql.MatchEq || label.Value == "" {
		return m, false
	}
	n := len(l.Pipeline)
	parser, ok := l.Pipeline[n-2].(*logql.ParserStage)
	if !ok || parser.Type != logql.ParserJSON || len(parser.Fields) != 0 || parser.Param != "" {
		return m, false
	}
	u, ok := l.Pipeline[n-1].(*logql.UnwrapStage)
	if !ok || u.Converter != "" || u.Label == label.Name || u.Label == "" || u.Label[0] == '_' {
		return m, false
	}
	base := *l
	base.Pipeline = l.Pipeline[:n-2]
	if !orderMetricFilters(base.Pipeline) {
		return m, false
	}
	if a.Grouping != nil {
		if a.Grouping.Without || len(a.Grouping.Labels) != 1 {
			return m, false
		}
		m.group = a.Grouping.Labels[0]
		if m.group == u.Label || strings.HasPrefix(m.group, "__") {
			return m, false
		}
	}
	m.selector, m.source, m.value, m.field, m.window = base.String(), label.Name, label.Value, u.Label, a.RangeDuration
	return m, true
}

func orderMetricFilters(stages []logql.Stage) bool {
	for _, stage := range stages {
		if _, ok := stage.(*logql.LineFilterStage); !ok {
			return false
		}
	}
	return true
}

func (m *orderMetric) bounds(r *http.Request, instant bool) bool {
	var err error
	if instant {
		if r.FormValue("time") == "" {
			return false
		}
		m.from, err = parseTimestamp(r.FormValue("time"))
		m.to = m.from
	} else {
		if r.FormValue("start") == "" || r.FormValue("end") == "" {
			return false
		}
		m.from, err = parseTimestamp(r.FormValue("start"))
		if err != nil {
			return false
		}
		m.to, err = parseTimestamp(r.FormValue("end"))
		var ok bool
		m.step, ok = parsePositiveStepDuration(r.FormValue("step"))
		if !ok || m.step <= 0 || m.step%time.Millisecond != 0 || m.from.UnixNano()%int64(m.step) != 0 || m.to.UnixNano()%int64(m.step) != 0 {
			return false
		}
	}
	ts := time.Unix(0, m.hint.stamp)
	if !instant {
		if _, pointsErr := metricEvalPointCount(m.from, m.to, m.step); pointsErr != nil {
			return false
		}
	}
	return err == nil && !m.to.Before(m.from) && (m.discover || (ts.After(m.from.Add(-m.window)) && !ts.After(m.to)))
}

// A verified tie needs the complete group and the caller's final step.
func (p *Proxy) orderIndependentSteps(r *http.Request, query string, step time.Duration) bool {
	if !queryStepsShape(query, step) {
		return false
	}
	if p.logOrder == nil || p.logOrder.evidence == nil {
		return true
	}
	_, eligible := p.orderMetricFor(r, query, false)
	return !eligible
}

// Ungrouped JSON metrics may finish before the grouped stats route.
// Capture the same request accounting as the ordered evaluator.
func (p *Proxy) handleUngroupedOrderMetric(w http.ResponseWriter, r *http.Request, start time.Time, query string, isRange bool) bool {
	m, ok := p.eligibleOrderMetric(r, query, !isRange)
	if !ok || m.group != "" {
		return false
	}
	sc := &statusCapture{ResponseWriter: w, code: http.StatusOK}
	if !p.serveVerifiedSamples(sc, r, m) {
		return false
	}
	endpoint := "query"
	if isRange {
		endpoint = "query_range"
	}
	status := unwrapRecordedStatus(r.Context(), sc.code)
	p.recordRangeRequest(r.Context(), endpoint, status, time.Since(start))
	p.queryTracker.Record(endpoint, query, time.Since(start), status >= 400)
	return true
}

func (p *Proxy) eligibleOrderMetric(r *http.Request, query string, instant bool) (orderMetric, bool) {
	if p.logOrder == nil || p.logOrder.evidence == nil || p.streamResponse || statsNative(r.Context()) || p.coldRouter != nil || queryStepsRunFor(r) != nil {
		return orderMetric{}, false
	}
	return p.orderMetricFor(r, query, instant)
}

func (p *Proxy) serveOrderMetric(w http.ResponseWriter, r *http.Request, query string, instant bool) bool {
	m, ok := p.eligibleOrderMetric(r, query, instant)
	// Ungrouped requests have already had their one verification attempt.
	if !ok || m.group == "" {
		return false
	}
	// The grouped evaluator can reduce oversized ties at VL. Ungrouped
	// reads and the raw verification helper never use this projection.
	m.allowExtrema = m.discover && p.logOrder.evidence.groups == nil
	return p.serveVerifiedSamples(w, r, m)
}

func (p *Proxy) serveVerifiedSamples(w http.ResponseWriter, r *http.Request, m orderMetric) bool {
	limit := m.hint.rows + 1
	if m.discover {
		limit = min(p.logOrder.historyPages, LogOrderVerificationPages())
		if limit < 3 {
			return false
		}
	}
	o := p.orderObservation(m.selector, limit)
	budget, err := p.manualMetricRowBudget()
	if o == nil || o.parsed || o.drop != "" || err != nil || limit > budget || limit > p.logOrder.historyPages || limit > o.rowsAllowed+1 {
		return false
	}
	tenantLimit := p.requestQueryLimits(r.Context()).MaxEntriesLimitPerQuery
	if tenantLimit > 0 && limit > tenantLimit {
		return false
	}
	if !m.discover {
		// The manifest counts distinct entries. Identical deliveries can
		// fill that many physical rows before the last distinct entry.
		// Allow one bounded page including the completeness sentinel.
		// The decoder only compacts complete pages before verification.
		o.limit = min(o.rowsAllowed+1, min(p.logOrder.historyPages, budget))
		if tenantLimit > 0 {
			o.limit = min(o.limit, tenantLimit)
		}
	}
	key, ttl := m.pairKey(p, r)
	var pair *verifiedMetricSamples
	if key != "" {
		if b, _, _, ok := p.cacheGetWithAge(r.Context(), p.cache, key); ok && len(b) == 16 {
			pair = &verifiedMetricSamples{pair: b}
		}
	}
	hit := pair != nil
	if !hit {
		pair, err = m.readPair(p, r, o, budget)
		if err != nil {
			p.writeErr(w, r.Context(), err)
			return true
		}
		if pair == nil {
			return false
		}
	}
	if m.discover {
		m.hint.stamp = pair.stamp
	}
	b, err := m.answer(p, r, pair)
	if err != nil {
		p.writeErr(w, r.Context(), err)
		return true
	}
	if !hit && key != "" && r.Context().Err() == nil {
		p.setLocalReadCacheWithTTL(key, pair.pair, ttl)
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
	return true
}

// VL accepts writes directly, including rows for a settled window.
// Bound both result layers to the same short burst as absence hints.
func (p *Proxy) orderResultTTL(endpoint string) time.Duration {
	ttl := p.compatAnswerTTL(endpoint)
	if ttl > time.Second {
		return time.Second
	}
	return ttl
}

func (m orderMetric) pairKey(p *Proxy, r *http.Request) (string, time.Duration) {
	endpoint := "query_range"
	if m.step == 0 {
		endpoint = "query"
	}
	if m.discover || m.source != m.group || r.Method != http.MethodGet || p.cache == nil || requestEndsWithin(r, endpoint, max(p.queryRangeFreshness, p.recentTailRefreshWindow)) {
		return "", 0
	}
	org := getOrgID(r.Context())
	key := p.queryRangeCacheKey(r, m.selector)
	scope := orderDigest([]any{key, org, p.answerEpochs.epoch(org).gen, m.field, m.group, m.from.UnixNano(), m.to.UnixNano(), int64(m.step), int64(m.window), int64(p.orderResultTTL(endpoint))})
	return fmt.Sprintf("order-pair:v2:%x", scope), p.orderResultTTL(endpoint)
}

func (m orderMetric) supportsTimestampGroups(o *logOrderObservation) bool {
	if !m.discover {
		return false
	}
	if m.step == 0 {
		return true
	}
	return m.group != "" && !o.filtered
}

type metricReadHints struct {
	absent, recount string
	ttl             time.Duration
}

// Both hints live only in local memory for a historical burst. A missing
// position applies to one exact window. A successful size may guide a
// shifted read, but the result must be proved again from current data.
func (m orderMetric) readHints(p *Proxy, r *http.Request, o *logOrderObservation, key string, span time.Duration, count bool, budget, tenantLimit int) metricReadHints {
	var h metricReadHints
	if p.cache == nil {
		return h
	}
	endpoint := "query_range"
	if m.step == 0 {
		endpoint = "query"
	}
	if requestEndsWithin(r, endpoint, max(time.Second, p.queryRangeFreshness, p.recentTailRefreshWindow)) {
		return h
	}
	h.ttl = p.orderResultTTL(endpoint)
	if h.ttl <= 0 {
		return h
	}
	h.absent = fmt.Sprintf("order-absent:v1:%x", orderDigest([]any{key, p.queryRangeCacheKey(r, m.selector), int64(h.ttl)}))
	if count && m.allowExtrema && !o.filtered && o.canSplitMetricWindow(budget, tenantLimit) {
		h.recount = fmt.Sprintf("order-recount:v1:%x:%d:%s", o.metricScope, span, m.group)
	}
	return h
}

func (m orderMetric) readPair(p *Proxy, r *http.Request, o *logOrderObservation, budget int) (*verifiedMetricSamples, error) {
	ctx := r.Context()
	q, err := p.translateQueryWithContext(ctx, m.selector)
	if err != nil {
		return nil, nil
	}
	start := m.from.Add(-m.window + 1)
	params := url.Values{"query": {q}, "limit": {strconv.Itoa(o.limit)}, "start": {start.UTC().Format(time.RFC3339Nano)}, "end": {m.to.Add(1).UTC().Format(time.RFC3339Nano)}}
	o.allowTimes = m.supportsTimestampGroups(o)
	// Only concurrent, identically scoped reads may share the decoded group.
	// Verify the same field once. Each caller projects independently.
	org := getOrgID(ctx)
	tenantLimit := p.requestQueryLimits(ctx).MaxEntriesLimitPerQuery
	// VL receives [start, to+1ns). Compare the full interval to the
	// admission threshold, including the final nanosecond.
	span := m.to.Add(1).Sub(start)
	count := p.needsRawMetricCount(q, span)
	reuse := m.discover && r.Method == http.MethodGet && r.Header.Get("Cache-Control") == "" && r.Header.Get("Pragma") == ""
	scope := orderDigest([]any{org, count, budget, tenantLimit, p.contextScopeFingerprint(ctx), p.answerEpochs.epoch(org).gen, m.selector, m.field, m.allowExtrema, reuse, o.allowTimes, m.step > 0, o.keyBytes, o.rowsAllowed, p.limits().BufferedBackendBodyBytes})
	key := fmt.Sprintf("order-read:v4:%x", orderDigest([]any{scope, params.Encode()}))
	var hints metricReadHints
	if reuse {
		o.metricScope = scope
		hints = m.readHints(p, r, o, key, span, count, budget, tenantLimit)
	}
	if hints.absent != "" {
		if _, ok := p.cache.Peek(hints.absent); ok {
			return nil, p.precheckRawMetricRows(ctx, q, params, span, budget)
		}
	}
	if hints.recount != "" {
		if result, e := m.recountExtrema(p, r, params, o, hints.recount, key, budget, tenantLimit); e != nil || result != nil {
			return result, e
		}
	}
	// Both calls use the raw selector endpoint. Request-specific parser
	// and unwrap counters run on the separate stats endpoints. The guard
	// covers the first call, so acquire it again before a second call.
	proofRequest := &http.Request{Header: r.Header}
	_, _, _, v, err := p.coalescer.DoValueWithGuardCtx(ctx, key, p.breaker.Allow, func(callCtx context.Context) (*http.Response, error) {
		var edge *metricWindowEdge
		if count {
			if o.canSplitMetricWindow(budget, tenantLimit) {
				edge = &metricWindowEdge{maxRead: o.metricReadBudget(budget, tenantLimit)}
			}
			if err := p.checkRawMetricCount(callCtx, q, params, budget, edge); err != nil {
				return nil, err
			}
		}
		g, err := m.readWindow(p, proofRequest.WithContext(callCtx), o, params, edge, scope, count, o.metricReadBudget(budget, tenantLimit))
		if err != nil {
			return nil, err
		}
		return &http.Response{StatusCode: http.StatusOK, Body: g}, nil
	})
	if errors.Is(err, mw.ErrGuardRejected) {
		return nil, errBreakerOpen
	}
	if err != nil {
		return nil, err
	}
	g, _ := v.(*orderMetricGroup)
	if g == nil {
		return nil, nil
	}
	if g.overflowRows > 0 {
		result, e := m.tryExtrema(p, r, params, o, g, budget, tenantLimit)
		if result != nil && e == nil && hints.recount != "" && g.overflowRows > 2*o.rowsAllowed && ctx.Err() == nil {
			p.setLocalReadCacheWithTTL(hints.recount, []byte(strconv.Itoa(g.overflowRows)), hints.ttl)
		}
		return result, e
	}
	if len(g.groups) > 0 {
		return m.projectWindow(g.groups, o.keyBytes), nil
	}
	if g.absent {
		return m.projectAbsent(ctx, p, g, o.keyBytes, hints.absent, hints.ttl), nil
	}
	if m.discover && len(g.rows) == 0 {
		return &verifiedMetricSamples{series: map[string]manualSeriesSamples{}}, nil
	}
	m.hint.stamp = g.stamp
	if m.source != m.group {
		return m.project(g.labels, g.rows, g.pos, g.numbers, o.keyBytes), nil
	}
	pair := make([]byte, 16)
	binary.BigEndian.PutUint64(pair, g.numbers[g.pos[0]])
	binary.BigEndian.PutUint64(pair[8:], g.numbers[g.pos[len(g.pos)-1]])
	return &verifiedMetricSamples{stamp: g.stamp, pair: pair}, nil
}

func (m orderMetric) projectWindow(groups []*orderMetricGroup, budget int) *verifiedMetricSamples {
	if m.step > 0 {
		return m.projectRangeTimes(groups, budget)
	}
	return m.projectTimes(groups, budget)
}

func (m orderMetric) projectAbsent(ctx context.Context, p *Proxy, g *orderMetricGroup, budget int, absenceKey string, ttl time.Duration) *verifiedMetricSamples {
	// Preserve the shared negative hint for an unordered page with
	// different numbers. It only skips another probe, never supplies
	// a winner. This caller can still prove its own projection.
	different := slices.ContainsFunc(g.numbers, func(n uint64) bool { return n != g.numbers[0] })
	if different && absenceKey != "" && ctx.Err() == nil {
		p.setLocalReadCacheWithTTL(absenceKey, []byte{1}, ttl)
	}
	if m.group == "" || len(g.rows) == 0 || different && m.group == m.source {
		return nil
	}
	return m.projectTimes([]*orderMetricGroup{g}, budget)
}

type orderMetricGroup struct {
	overflowRows  int
	overflowBatch uint64
	readKey       string
	overflowHint  string
	retryWindow   *metricWindowEdge
	groups        []*orderMetricGroup
	absent        bool
	stamp         int64
	labels        map[string]string
	rows          []any
	pos           []byte
	numbers       []uint64
}

func (g *orderMetricGroup) SharedValue() any         { return g }
func (g *orderMetricGroup) Read([]byte) (int, error) { return 0, io.EOF }
func (g *orderMetricGroup) Close() error             { return nil }

func (o *logOrderObservation) canSplitMetricWindow(budget, tenantLimit int) bool {
	return o.allowTimes && o.limit == o.rowsAllowed+1 && budget >= 2*o.rowsAllowed && (tenantLimit <= 0 || tenantLimit >= 2*o.rowsAllowed)
}

// The operator's per-read budget may fit both partitions and a
// sentinel. The ordinary 65-page budget still requires separate reads.
func (o *logOrderObservation) metricReadBudget(budget, tenantLimit int) int {
	e := o.index.evidence
	archiveOnly := e.groups != nil && e.field == ""
	positionsOnly := e.groups == nil && e.field != ""
	if o.filtered || !archiveOnly && !positionsOnly {
		return 0
	}
	if tenantLimit > 0 {
		budget = min(budget, tenantLimit)
	}
	return min(budget, o.index.historyPages)
}

type metricReadPartition struct {
	cut      string
	newest   int
	overflow bool
}

func (o *logOrderObservation) acceptMetricRow(stamp string) bool {
	part := o.partition
	if part == nil {
		return o.count < o.rowsAllowed
	}
	if o.count == 0 && part.cut == "" {
		part.cut = stamp
	}
	if stamp == part.cut {
		part.newest++
		part.overflow = part.newest > o.rowsAllowed
	} else {
		part.overflow = o.count-part.newest >= o.rowsAllowed
	}
	return !part.overflow
}

type metricWindowEdge struct {
	maxRead int
	rows    int
	newest  time.Time
}

// A count can suggest a cut, never a result. Both halves must independently
// fit a complete observation. Keep a single byte budget across both reads.
func (m orderMetric) readWindow(p *Proxy, r *http.Request, o *logOrderObservation, params url.Values, edge *metricWindowEdge, scope [32]byte, counted bool, readBudget int) (*orderMetricGroup, error) {
	remaining := int64(p.limits().BufferedBackendBodyBytes) + 1
	// A short range has no count or known seam. With an explicit two-page
	// budget, bound the first timestamp seen and all other rows separately.
	// No VL ordering is assumed. The sentinel and byte cap still apply.
	if !counted && m.step > 0 && o.allowTimes && o.limit == o.rowsAllowed+1 {
		maxRows := 2*o.rowsAllowed + 1
		if readBudget >= maxRows {
			o.partition = &metricReadPartition{}
			o.limit = maxRows
			params = maps.Clone(params)
			params.Set("limit", strconv.Itoa(maxRows))
		}
	}
	// The count has already enforced the manual row limit. If even two
	// complete partitions cannot fit, decline verification before fetching
	// any rows. The caller may still verify a bounded aggregate.
	if edge != nil && edge.rows > 2*o.rowsAllowed {
		return newExtremaBatch(edge.rows), nil
	}
	if edge == nil || edge.rows <= o.rowsAllowed || !edge.newest.After(m.from.Add(-m.window+1)) || edge.newest.After(m.to) {
		if counted && !p.breaker.Allow() {
			return nil, errBreakerOpen
		}
		return m.readGroup(p, r, o, params, &remaining, false)
	}
	if edge.rows < edge.maxRead {
		return m.readAdmittedWindow(p, r, o, params, edge)
	}
	cut := edge.newest.UTC().Format(time.RFC3339Nano)
	left, right := maps.Clone(params), maps.Clone(params)
	left.Set("end", cut)
	right.Set("start", cut)
	a := *o
	a.multipleTimes = true
	newest, err := m.sharedNewest(p, r, *o, right, scope, remaining)
	if err != nil || newest == nil || newest.group.stamp != edge.newest.UnixNano() || edge.rows-len(newest.group.rows) > o.rowsAllowed {
		return nil, err
	}
	remaining = newest.remaining
	if !p.breaker.Allow() {
		return nil, errBreakerOpen
	}
	older, err := m.readGroup(p, r, &a, left, &remaining, false)
	if err != nil || older == nil || len(older.groups) == 0 || a.stream != newest.stream || a.count+len(newest.group.rows) != edge.rows {
		return nil, err
	}
	last := older.groups[len(older.groups)-1]
	if last.stamp/int64(time.Millisecond) >= edge.newest.UnixMilli() || !maps.Equal(last.labels, newest.group.labels) {
		return nil, nil
	}
	older.groups = append(older.groups, newest.group)
	return older, nil
}

// Read exactly the estimated rows and one sentinel. Reject a changed
// count or seam, even when both partitions would still fit. Each side
// has its original independent row cap and the same shared byte cap.
func (m orderMetric) readCombinedWindow(p *Proxy, r *http.Request, o logOrderObservation, params url.Values, edge *metricWindowEdge, remaining *int64) (*orderMetricGroup, error) {
	o.multipleTimes = true
	o.partition = &metricReadPartition{cut: strconv.FormatInt(edge.newest.UnixNano(), 10)}
	o.limit = edge.rows + 1
	q := maps.Clone(params)
	q.Set("limit", strconv.Itoa(o.limit))
	g, err := m.readGroup(p, r, &o, q, remaining, false)
	// A late arrival can move a large tie into the older partition.
	// Either side still needs the same bounded reduction.
	if err == nil && o.partition.overflow {
		return newExtremaBatch(edge.rows), nil
	}
	if err != nil || g == nil || len(g.groups) < 2 || o.count != edge.rows {
		return nil, err
	}
	// Preserve the older partition's independent verification rule.
	older := g.groups[:len(g.groups)-1]
	if len(older) > 1 && !slices.ContainsFunc(older, func(group *orderMetricGroup) bool { return len(group.pos) > 1 }) {
		return nil, nil
	}
	newest := g.groups[len(g.groups)-1]
	// Range callers validate each projected winner independently. Keep
	// instant reads on their separate complete-permutation contract.
	if newest.stamp != edge.newest.UnixNano() || len(newest.rows) != o.partition.newest || (m.step == 0 && len(newest.pos) != len(newest.rows)) {
		return nil, nil
	}
	return g, nil
}

// Different lookbacks can overlap on the same newest timestamp. Share
// only the live read. The caller still checks its own total, seam, stream
// and remaining byte budget before reading the rest of the window.
type newestMetricRead struct {
	group     *orderMetricGroup
	stream    string
	remaining int64
}

func (g *newestMetricRead) SharedValue() any         { return g }
func (g *newestMetricRead) Read([]byte) (int, error) { return 0, io.EOF }
func (g *newestMetricRead) Close() error             { return nil }

func (m orderMetric) sharedNewest(p *Proxy, r *http.Request, o logOrderObservation, params url.Values, scope [32]byte, remaining int64) (*newestMetricRead, error) {
	key := fmt.Sprintf("order-newest:v1:%x", orderDigest([]any{scope, params.Encode()}))
	_, _, _, v, err := p.coalescer.DoValueWithGuardCtx(r.Context(), key, p.breaker.Allow, func(ctx context.Context) (*http.Response, error) {
		o.multipleTimes = true
		g, err := m.readGroup(p, r.WithContext(ctx), &o, params, &remaining, true)
		if err != nil {
			return nil, err
		}
		var page *newestMetricRead
		if g != nil && len(g.pos) > 0 {
			page = &newestMetricRead{g, o.stream, remaining}
		}
		return &http.Response{StatusCode: http.StatusOK, Body: page}, nil
	})
	page, _ := v.(*newestMetricRead)
	return page, err
}

func (m orderMetric) readGroup(p *Proxy, r *http.Request, o *logOrderObservation, params url.Values, remaining *int64, single bool) (*orderMetricGroup, error) {
	ctx := r.Context()
	resp, err := p.vlPostInner(ctx, "/select/logsql/query", params)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, p.redactedBackendStatusError("backend returned", resp.StatusCode, body)
	}
	limited := &io.LimitedReader{R: resp.Body, N: *remaining}
	initial := limited.N
	streams, _, err := p.readStreamsWithOrder(o, ctx, limited, m.selector, "", true, true, false)
	*remaining = limited.N
	if e := checkManualMetricRead(ctx, limited); e != nil {
		return nil, e
	}
	if err != nil {
		return nil, err
	}
	// An empty successful VL body proves the complete selector window
	// empty. A nonempty body that decoded to no rows is not evidence.
	if m.discover && limited.N == initial && ctx.Err() == nil {
		return &orderMetricGroup{}, nil
	}
	if o.invalid || o.count < 1 || o.count >= o.limit || len(streams) != 1 {
		return nil, nil
	}
	if single {
		// fullOrderKeys checks the timestamp on every tuple. An insertion
		// after the cut must invalidate the entire newest partition.
		stamp, err := strconv.ParseInt(o.stamp, 10, 64)
		if err != nil || len(o.raw) != o.count {
			return nil, nil
		}
		m.hint.stamp = stamp
		return m.verifyPair(p, r, o, streams[0]), nil
	}
	if o.multipleTimes {
		return m.verifyTimes(p, r, o, streams[0]), nil
	}
	if m.discover {
		stamp, err := strconv.ParseInt(o.stamp, 10, 64)
		if err != nil || o.count < 2 || !time.Unix(0, stamp).After(m.from.Add(-m.window)) || time.Unix(0, stamp).After(m.to) {
			return nil, nil
		}
		m.hint.stamp = stamp
	} else if o.stamp != strconv.FormatInt(m.hint.stamp, 10) {
		return nil, nil
	}
	return m.verifyPair(p, r, o, streams[0]), nil
}

func (m orderMetric) verifyPair(p *Proxy, r *http.Request, o *logOrderObservation, stream map[string]any) *orderMetricGroup {
	labels, _ := stream["stream"].(map[string]string)
	rows, _ := stream["values"].([]any)
	if _, exists := labels[m.field]; labels[m.source] != m.value || exists || len(rows) != o.count {
		return nil
	}
	if keys, _ := fullOrderKeys(labels, rows, o.stamp, o.keyBytes); keys == nil {
		return nil
	}
	archive := o.index.evidence.groups[orderGroup(getOrgID(r.Context()), o.stamp, labels)]
	if !m.discover && len(archive) != m.hint.rows {
		return nil
	}
	if o.filtered && len(rows) < len(archive) {
		archive = filteredArchive(rows, archive)
	}
	if o.index.evidence.groups != nil && len(archive) != len(rows) {
		return nil
	}
	var rankStorage [len(tiedPageRanks) - 1]uint64
	var ranks []uint64
	position := ""
	if m.discover && o.multipleTimes && len(rows) <= len(rankStorage) {
		position = o.index.evidence.field
		ranks = rankStorage[:len(rows)]
	}
	numbers := make([]uint64, len(rows))
	for i, row := range rows {
		tuple := row.([]any)
		line, ok := tuple[1].(string)
		extra := tuple[2].(map[string]any)
		if _, collision := extra["structuredMetadata"].(map[string]string)[m.field]; !ok || collision {
			return nil
		}
		v, rank := inspectOrderFields(line, m.field, position)
		if !v.valid() {
			return nil
		}
		numbers[i] = v.number
		if ranks != nil {
			if !rank.valid() {
				ranks = nil
			} else {
				ranks[i] = rank.number
			}
		}
	}
	if m.discover && !o.multipleTimes && archive == nil && positionsAbsent(rows, o.index.evidence.field) {
		// The shared reader cannot decide whether a tie matters. Two
		// projections of this page can have different sets of winners.
		// Leave positions empty and check every projected series below.
		return &orderMetricGroup{absent: true, stamp: m.hint.stamp, labels: labels, rows: rows, numbers: numbers}
	}
	pos := o.metricPositions(p, r, rows, archive, ranks)
	if len(pos) != len(rows) && (!o.multipleTimes || archive != nil) {
		return nil
	}
	return &orderMetricGroup{stamp: m.hint.stamp, labels: labels, rows: rows, pos: pos, numbers: numbers}
}

func (o *logOrderObservation) metricPositions(p *Proxy, r *http.Request, rows []any, archive [][32]byte, ranks []uint64) []byte {
	// A singleton needs no permutation, but its archive identity still matters.
	if o.multipleTimes && len(rows) == 1 && archive == nil {
		return orderRanks(ranks)
	}
	// Only the permutation survives a request. Count, read, conversion,
	// label validation and projection still run against the current data.
	if len(rows) < 8 || len(rows) > o.rowsAllowed || len(archive) != len(rows) || len(o.raw) != len(rows) || o.filtered || o.metricScope == ([32]byte{}) || o.index.evidence.field != "" {
		return o.verifiedPositions(p, r, rows, archive, ranks)
	}
	key := o.metricRankKey(archive)
	slot := &o.index.metricRanks[int(key[0])%len(o.index.metricRanks)]
	if hit := slot.Load(); hit != nil && hit.key == key {
		o.index.proofHit.Add(1)
		return slices.Clone(hit.pos)
	}
	pos := o.verifiedPositions(p, r, rows, archive, ranks)
	if len(pos) == len(rows) && r.Context().Err() == nil {
		o.index.proofStored.Add(1)
		slot.Store(&metricRankMemo{key: key, pos: slices.Clone(pos)})
	}
	return pos
}

// A local direct-mapped table bounds residency regardless of tenant count.
// A different physical row, row order or archive publication is a miss.
type metricRankMemo struct {
	key [32]byte
	pos []byte
}

func (o *logOrderObservation) metricRankKey(archive [][32]byte) [32]byte {
	h := sha256.New()
	h.Write(o.metricScope[:])
	// A single timestamp is sorted by message for presentation. The
	// same raw page in a split window retains backend order instead.
	if o.multipleTimes {
		h.Write([]byte{1})
	}
	for i := range archive {
		h.Write(o.raw[i][:])
		h.Write(archive[i][:])
	}
	var key [32]byte
	h.Sum(key[:0])
	return key
}

func positionsAbsent(rows []any, field string) bool {
	for _, row := range rows {
		_, _, absent := inspectMessagePosition(row.([]any)[1].(string), field)
		if !absent {
			return false
		}
	}
	return len(rows) > 0
}

type verifiedMetricSamples struct {
	stamp   int64
	pair    []byte
	series  map[string]manualSeriesSamples
	ordered []bareParserMetricSeries
}

func (m orderMetric) sample(labels map[string]string, v uint64) manualSeriesSamples {
	return manualSeriesSamples{Metric: labels, Samples: []rangeMetricSample{{ts: m.hint.stamp, value: float64(v)}}}
}

// Traverse the proven writer permutation before projecting the metric.
// An absent grouping label yields a single empty label set. With no by
// clause all labels except the unwrapped value identify a sample.
func (m orderMetric) project(base map[string]string, rows []any, pos []byte, numbers []uint64, budget int) *verifiedMetricSamples {
	series := make(map[string]manualSeriesSamples)
	if !m.projectInto(series, base, rows, pos, numbers, budget) {
		return nil
	}
	return &verifiedMetricSamples{stamp: m.hint.stamp, series: series}
}

// Visit verified rows from the requested end. For unranked groups every
// contribution at the winning timestamp must agree for each output label.
func (m orderMetric) projectInto(series map[string]manualSeriesSamples, base map[string]string, rows []any, pos []byte, numbers []uint64, budget int) bool {
	if len(numbers) != len(rows) || len(pos) != 0 && len(pos) != len(rows) {
		return false
	}
	// Only grouped rows can reuse parsed labels. Full identities escape
	// into the output and must remain independent.
	var scratch map[string]string
	var previous string
	var present bool
	for j := range rows {
		i := j
		if len(pos) > 0 {
			k := j
			if m.fn == "last" {
				k = len(pos) - 1 - j
			}
			i = int(pos[k])
		}
		labels := m.rowLabels(base, rows[i], numbers[i], scratch)
		if labels == nil {
			return false
		}
		var key string
		if m.group != "" {
			scratch = labels
			v, found := labels[m.group]
			// The preceding row already proved this exact identity, including
			// the difference between a missing label and the empty value.
			if len(pos) > 0 && j > 0 && v == previous && found == present {
				continue
			}
			previous, present = v, found
			key = "{}"
			if found {
				key = canonicalLabelsKeyOfSorted([][2]string{{m.group, v}})
			}
		} else {
			key = canonicalLabelsKey(labels)
		}
		// LogOrderKeyBytes bounds one identity. LogOrderRows already
		// bounds the total number of projected identities on this page.
		if len(key) > budget {
			return false
		}
		if prior, found := series[key]; found {
			if len(pos) == 0 && prior.Samples[0].ts == m.hint.stamp && prior.Samples[0].value != float64(numbers[i]) {
				return false
			}
			continue
		}
		if len(pos) == 0 && m.group == "" {
			return false
		}
		if m.group != "" {
			labels = map[string]string{}
			if present {
				labels[m.group] = previous
			}
		}
		series[key] = m.sample(labels, numbers[i])
	}
	return true
}

func (m orderMetric) answer(p *Proxy, r *http.Request, samples *verifiedMetricSamples) ([]byte, error) {
	ctx := r.Context()
	if samples.ordered != nil {
		if limit := p.manualSeriesLimit(ctx); limit > 0 && len(samples.ordered) > limit {
			return nil, newSeriesLimitError(ctx, limit)
		}
		spec := bareParserMetricCompatSpec{funcName: m.fn + "_over_time", rangeWindow: m.window}
		at := m.from.UnixNano()
		return buildBoundedBareParserMetric(ctx, samples.ordered, at, at, int64(time.Second), spec, false)
	}
	series := samples.series
	if series == nil {
		selected := samples.pair
		if m.fn == "last" {
			selected = selected[8:]
		}
		series = map[string]manualSeriesSamples{"one": m.sample(map[string]string{m.group: m.value}, binary.BigEndian.Uint64(selected))}
	}
	if m.step == 0 {
		return buildManualRangeMetricVectorContext(ctx, m.fn, 0, series, m.from, m.window, p.manualSeriesLimit(ctx))
	}
	return buildManualRangeMetricMatrixContext(ctx, m.fn, 0, series, m.from, m.to, m.step, m.window, p.manualSeriesLimit(ctx))
}

// Partition a complete instant selector. Presentation sorting is skipped
// for this read so every raw digest still belongs to the corresponding tuple.
func (m orderMetric) verifyTimes(p *Proxy, r *http.Request, o *logOrderObservation, stream map[string]any) *orderMetricGroup {
	rows, _ := stream["values"].([]any)
	if !o.allowTimes || len(rows) != o.count || len(o.raw) != len(rows) {
		return nil
	}
	type batch struct {
		rows []any
		raw  [][32]byte
	}
	byTime := make(map[int64]*batch)
	var times []int64
	for i, row := range rows {
		tuple, _ := row.([]any)
		if len(tuple) != 3 {
			return nil
		}
		s, _ := tuple[0].(string)
		ns, err := strconv.ParseInt(s, 10, 64)
		if err != nil || ns <= m.from.Add(-m.window).UnixNano() || ns > m.to.UnixNano() {
			return nil
		}
		b := byTime[ns]
		if b == nil {
			b = &batch{}
			byTime[ns] = b
			times = append(times, ns)
		}
		b.rows = append(b.rows, row)
		b.raw = append(b.raw, o.raw[i])
	}
	slices.Sort(times)
	out := &orderMetricGroup{}
	verifiedTie := false
	for i, ns := range times {
		if i > 0 && ns/int64(time.Millisecond) == times[i-1]/int64(time.Millisecond) {
			return nil
		}
		b := byTime[ns]
		part := *o
		part.stamp, part.count, part.raw = strconv.FormatInt(ns, 10), len(b.rows), b.raw
		m.hint.stamp = ns
		g := m.verifyPair(p, r, &part, map[string]any{"stream": stream["stream"], "values": b.rows})
		if g == nil {
			return nil
		}
		verifiedTie = verifiedTie || len(g.pos) > 1
		out.groups = append(out.groups, g)
	}
	if !verifiedTie && len(times) > 1 {
		return nil
	}
	return out
}

// A range cannot reuse the instant winner across steps. Pick one
// verified value per timestamp and series, then let the existing window
// evaluator decide when that timestamp enters and leaves each step.
func (m orderMetric) projectRangeTimes(groups []*orderMetricGroup, budget int) *verifiedMetricSamples {
	out := &verifiedMetricSamples{series: make(map[string]manualSeriesSamples)}
	for _, g := range groups {
		m.hint.stamp = g.stamp
		if len(g.pos) != len(g.rows) {
			continue // validate after all proven samples have been projected
		}
		point := m.project(g.labels, g.rows, g.pos, g.numbers, budget)
		if point == nil {
			return nil
		}
		for key, entry := range point.series {
			if prior, ok := out.series[key]; ok {
				entry.Samples = append(prior.Samples, entry.Samples...)
			}
			out.series[key] = entry
		}
	}
	for _, g := range groups {
		if len(g.pos) != len(g.rows) && !m.coveredByVerifiedSamples(out.series, g, budget) {
			return nil
		}
	}
	return out
}

// An earlier sample still in the final window wins first over this tie
// whenever the tie is visible. A later sample already present at the
// first step similarly wins last. Check every projected identity.
func (m orderMetric) coveredByVerifiedSamples(series map[string]manualSeriesSamples, g *orderMetricGroup, budget int) bool {
	if m.step <= 0 || m.group == "" || len(g.pos) != 0 || len(series) == 0 {
		return false
	}
	cut := m.to.Add(-m.window).UnixNano()
	covered := make(map[string]manualSeriesSamples, len(series))
	for key, prior := range series {
		for _, sample := range prior.Samples {
			if m.fn == "first" && sample.ts > cut && sample.ts < g.stamp ||
				m.fn == "last" && sample.ts <= m.from.UnixNano() && sample.ts > g.stamp {
				covered[key] = prior
				break
			}
		}
	}
	m.hint.stamp = g.stamp
	n := len(covered)
	return n > 0 && m.projectInto(covered, g.labels, g.rows, nil, g.numbers, budget) && len(covered) == n
}

// Process the winning edge first. A later group cannot displace an
// already selected sample, but it must still pass conversion checks.
func (m orderMetric) projectTimes(groups []*orderMetricGroup, budget int) *verifiedMetricSamples {
	if m.discover && m.group == "" && m.step == 0 && !slices.ContainsFunc(groups, func(g *orderMetricGroup) bool { return len(g.pos) != len(g.rows) }) {
		return m.orderedProjection(groups, budget)
	}
	if m.source != "" && m.group == m.source && !strings.HasSuffix(m.field, extractedSuffix) && !strings.HasSuffix(m.source, extractedSuffix) {
		return m.projectStream(groups, budget)
	}
	out := &verifiedMetricSamples{series: make(map[string]manualSeriesSamples)}
	unranked := false
	for i := range groups {
		j := i
		if m.fn == "last" {
			j = len(groups) - 1 - i
		}
		g := groups[j]
		unranked = unranked || len(g.pos) == 0
		m.hint.stamp = g.stamp
		if !m.projectInto(out.series, g.labels, g.rows, g.pos, g.numbers, budget) {
			return nil
		}
	}
	// A missing grouping label sorts before named values in Loki, while
	// the generic vector encoder sorts its serialized key last. Keep the
	// original evaluator for mixed identities on the unranked path.
	if unranked && len(out.series) > 1 {
		if _, absent := out.series["{}"]; absent {
			return nil
		}
	}
	return out
}

// A selector equality fixes the only output label. verifyPair has
// already excluded the numeric field from both stream and metadata.
// Still walk every JSON document: sanitized names can shadow that field
// and an error in an older row must invalidate the entire projection.
func (m orderMetric) projectStream(groups []*orderMetricGroup, budget int) *verifiedMetricSamples {
	labels := map[string]string{m.group: m.value}
	key := canonicalLabelsKey(labels)
	if len(key) > budget || len(groups) == 0 {
		return nil
	}
	for _, g := range groups {
		if g.labels[m.source] != m.value || g.labels[errorLabel] != "" || len(g.numbers) != len(g.rows) {
			return nil
		}
		for i, row := range g.rows {
			tuple := row.([]any)
			fields := tuple[2].(map[string]any)["structuredMetadata"].(map[string]string)
			if fields[errorLabel] != "" || !m.validStreamSample(tuple[1].(string), g.numbers[i]) {
				return nil
			}
		}
	}
	winner := groups[0]
	if m.fn == "last" {
		winner = groups[len(groups)-1]
	}
	var idx byte
	switch {
	case len(winner.numbers) == 0:
		return nil
	case len(winner.pos) == 0:
		for _, v := range winner.numbers[1:] {
			if v != winner.numbers[0] {
				return nil
			}
		}
	case len(winner.pos) != len(winner.rows):
		return nil
	case m.fn == "last":
		idx = winner.pos[len(winner.pos)-1]
	default:
		idx = winner.pos[0]
	}
	m.hint.stamp = winner.stamp
	return &verifiedMetricSamples{series: map[string]manualSeriesSamples{key: m.sample(labels, winner.numbers[idx])}}
}

func (m orderMetric) validStreamSample(line string, number uint64) bool {
	var first string
	var found bool
	err := unwrapWalkJSON([]byte(line), "", 0, func(name, value string) {
		if !found && name == m.field {
			first, found = value, true
		}
	})
	return err == nil && found && first == strconv.FormatUint(number, 10)
}

func (m orderMetric) rowLabels(base map[string]string, row any, number uint64, labels map[string]string) map[string]string {
	tuple := row.([]any)
	fields := tuple[2].(map[string]any)["structuredMetadata"].(map[string]string)
	if labels == nil {
		labels = maps.Clone(base)
	} else {
		clear(labels)
		maps.Copy(labels, base)
	}
	maps.Copy(labels, fields)
	if !unwrapParseLine(&logql.ParserStage{Type: logql.ParserJSON}, tuple[1].(string), labels, map[string]bool{}, false, false, nil) || labels[errorLabel] != "" || labels[m.field] != strconv.FormatUint(number, 10) {
		return nil
	}
	delete(labels, m.field)
	return labels
}

// For an instant vector, equal label sets are adjacent after sorting.
// Keep no concatenated keys. Equal sets retain the first row visited
// from the requested edge. Only fully verified groups enter this path.
func (m orderMetric) orderedProjection(groups []*orderMetricGroup, budget int) *verifiedMetricSamples {
	type point struct {
		labels orderedLabelSet
		metric map[string]string
		stamp  int64
		number uint64
	}
	count := 0
	for _, g := range groups {
		count += len(g.rows)
	}
	points := make([]point, 0, count)
	for i := range groups {
		j := i
		if m.fn == "last" {
			j = len(groups) - 1 - i
		}
		g := groups[j]
		if len(g.numbers) != len(g.rows) {
			return nil
		}
		for k := range g.pos {
			idx := k
			if m.fn == "last" {
				idx = len(g.pos) - 1 - k
			}
			n := g.pos[idx]
			metric := m.rowLabels(g.labels, g.rows[n], g.numbers[n], nil)
			// Match the ordered JSON evaluator’s field count ceiling.
			if metric == nil || len(metric) > 1024 {
				return nil
			}
			// Only individual components are compared. No composite identity is stored.
			for name, v := range metric {
				if len(name)+len(v) > budget {
					return nil
				}
			}
			points = append(points, point{prepareLabelOrder(metric), metric, g.stamp, g.numbers[n]})
		}
	}
	slices.SortStableFunc(points, func(a, b point) int { return a.labels.compare(b.labels) })
	out := &verifiedMetricSamples{ordered: make([]bareParserMetricSeries, 0, len(points))}
	for i, row := range points {
		if i > 0 && points[i-1].labels.compare(row.labels) == 0 {
			continue
		}
		out.ordered = append(out.ordered, bareParserMetricSeries{metric: row.metric, samples: []bareParserMetricSample{{tsNanos: row.stamp, value: float64(row.number)}}})
	}
	return out
}
