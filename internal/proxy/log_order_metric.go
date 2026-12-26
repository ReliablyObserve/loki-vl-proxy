package proxy

import (
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// Only a single archived group within the requested read qualifies.
// Its writer order, not the presentation order of a log page, selects
// both samples. No raw messages or metadata are stored in the pair cache.
type orderMetric struct {
	selector, group, value, field, fn string
	from, to                          time.Time
	step, window                      time.Duration
	hint                              orderReadHint
}

func (p *Proxy) orderMetricFor(r *http.Request, query string, instant bool) (orderMetric, bool) {
	var m orderMetric
	x, ok := sharedLogQLExpr(query)
	if !ok {
		return m, false
	}
	a, ok := x.(*logql.RangeAggregation)
	if !ok || a.Grouping == nil || a.Grouping.Without || len(a.Grouping.Labels) != 1 || a.Offset != "" || a.HasParam || a.RangeDuration <= 0 {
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
	if label.Op != logql.MatchEq || label.Value == "" || label.Name != a.Grouping.Labels[0] {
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
	for _, stage := range base.Pipeline {
		if _, ok := stage.(*logql.LineFilterStage); !ok {
			return m, false
		}
	}
	m.selector, m.group, m.value, m.field, m.window = base.String(), label.Name, label.Value, u.Label, a.RangeDuration
	m.hint = p.logOrder.evidence.hints[orderDigest([3]string{getOrgID(r.Context()), label.Name, label.Value})]
	return m, m.hint.rows >= 2 && m.bounds(r, instant)
}

func orderMetricExtraStep(r *http.Request) bool {
	raw, moved := stepAlignedRawEnd(r)
	if !moved {
		return false
	}
	end, ok := parseLokiTimeToUnixNano(raw)
	aligned, valid := parseLokiTimeToUnixNano(r.FormValue("end"))
	return ok && valid && end > aligned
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
		if orderMetricExtraStep(r) {
			m.to = m.to.Add(m.step)
		}
	}
	ts := time.Unix(0, m.hint.stamp)
	if !instant {
		if _, pointsErr := metricEvalPointCount(m.from, m.to, m.step); pointsErr != nil {
			return false
		}
	}
	return err == nil && !m.to.Before(m.from) && ts.After(m.from.Add(-m.window)) && !ts.After(m.to)
}

// A verified tie needs the complete group and the caller's final step.
func (p *Proxy) orderIndependentSteps(r *http.Request, query string, step time.Duration) bool {
	if !queryStepsShape(query, step) {
		return false
	}
	if p.logOrder == nil || p.logOrder.evidence == nil || len(p.logOrder.evidence.hints) == 0 {
		return true
	}
	_, eligible := p.orderMetricFor(r, query, false)
	return !eligible
}

func (p *Proxy) serveOrderMetric(w http.ResponseWriter, r *http.Request, query string, instant bool) bool {
	if p.logOrder == nil || p.logOrder.evidence == nil || len(p.logOrder.evidence.hints) == 0 || p.streamResponse || statsNative(r.Context()) || p.coldRouter != nil || queryStepsRunFor(r) != nil {
		return false
	}
	m, ok := p.orderMetricFor(r, query, instant)
	if !ok {
		return false
	}
	limit := m.hint.rows + 1
	o := p.orderObservation(m.selector, limit)
	budget, err := p.manualMetricRowBudget()
	if o == nil || o.parsed || o.drop != "" || err != nil || limit > budget || limit > p.logOrder.historyPages || limit > o.rowsAllowed+1 {
		return false
	}
	if k := p.requestQueryLimits(r.Context()).MaxEntriesLimitPerQuery; k > 0 && limit > k {
		return false
	}
	key, ttl := m.pairKey(p, r)
	var pair []byte
	if key != "" {
		if b, _, _, ok := p.cacheGetWithAge(r.Context(), p.cache, key); ok && len(b) == 16 {
			pair = b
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
	selected := pair
	if m.fn == "last" {
		selected = pair[8:]
	}
	b, err := m.answer(p, r, float64(binary.BigEndian.Uint64(selected)))
	if err != nil {
		p.writeErr(w, r.Context(), err)
		return true
	}
	if !hit && key != "" && r.Context().Err() == nil {
		p.setLocalReadCacheWithTTL(key, pair, ttl)
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
	return true
}

func (m orderMetric) pairKey(p *Proxy, r *http.Request) (string, time.Duration) {
	endpoint := "query_range"
	if m.step == 0 {
		endpoint = "query"
	}
	if r.Method != http.MethodGet || p.cache == nil || requestEndsWithin(r, endpoint, max(p.queryRangeFreshness, p.recentTailRefreshWindow)) {
		return "", 0
	}
	org := getOrgID(r.Context())
	key := p.queryRangeCacheKey(r, m.selector)
	scope := orderDigest([]any{key, org, p.answerEpochs.epoch(org).gen, m.field, m.group, m.from.UnixNano(), m.to.UnixNano(), int64(m.step), int64(m.window), int64(p.compatAnswerTTL(endpoint))})
	return fmt.Sprintf("order-pair:v1:%x", scope), p.compatAnswerTTL(endpoint)
}

func (m orderMetric) readPair(p *Proxy, r *http.Request, o *logOrderObservation, budget int) ([]byte, error) {
	ctx := r.Context()
	q, err := p.translateQueryWithContext(ctx, m.selector)
	if err != nil {
		return nil, nil
	}
	start := m.from.Add(-m.window + 1)
	params := url.Values{"query": {q}, "limit": {strconv.Itoa(o.limit)}, "start": {start.UTC().Format(time.RFC3339Nano)}, "end": {m.to.Add(1).UTC().Format(time.RFC3339Nano)}}
	if err = p.precheckRawMetricRows(ctx, q, params, m.to.Sub(start), budget); err != nil {
		return nil, err
	}
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, p.redactedBackendStatusError("backend returned", resp.StatusCode, body)
	}
	limited := &io.LimitedReader{R: resp.Body, N: int64(p.limits().BufferedBackendBodyBytes) + 1}
	streams, _, err := p.readStreamsWithOrder(o, ctx, limited, m.selector, "", true, true, false)
	if e := checkManualMetricRead(ctx, limited); e != nil {
		return nil, e
	}
	if err != nil {
		return nil, err
	}
	if o.invalid || o.count < 1 || o.count >= o.limit || len(streams) != 1 || o.stamp != strconv.FormatInt(m.hint.stamp, 10) {
		return nil, nil
	}
	return m.verifyPair(p, r, o, streams[0]), nil
}

func (m orderMetric) verifyPair(p *Proxy, r *http.Request, o *logOrderObservation, stream map[string]any) []byte {
	labels, _ := stream["stream"].(map[string]string)
	rows, _ := stream["values"].([]any)
	if labels[m.group] != m.value || labels[m.field] != "" || len(rows) != o.count {
		return nil
	}
	if keys, _ := fullOrderKeys(labels, rows, o.stamp, o.keyBytes); keys == nil {
		return nil
	}
	archive := o.index.evidence.groups[orderGroup(getOrgID(r.Context()), o.stamp, labels)]
	if len(archive) != m.hint.rows {
		return nil
	}
	if o.filtered && len(rows) < len(archive) {
		archive = filteredArchive(rows, archive)
	}
	if len(archive) != len(rows) {
		return nil
	}
	numbers := make([]uint64, len(rows))
	for i, row := range rows {
		tuple := row.([]any)
		line, ok := tuple[1].(string)
		extra := tuple[2].(map[string]any)
		if _, collision := extra["structuredMetadata"].(map[string]string)[m.field]; !ok || collision {
			return nil
		}
		v, valid := messagePosition(line, m.field)
		if !valid {
			return nil
		}
		numbers[i] = v
	}
	pos := o.verifiedPositions(p, r, rows, archive)
	if len(pos) != len(rows) {
		return nil
	}
	pair := make([]byte, 16)
	binary.BigEndian.PutUint64(pair, numbers[pos[0]])
	binary.BigEndian.PutUint64(pair[8:], numbers[pos[len(pos)-1]])
	return pair
}

func (m orderMetric) answer(p *Proxy, r *http.Request, v float64) ([]byte, error) {
	ctx := r.Context()
	series := map[string]manualSeriesSamples{"one": {Metric: map[string]string{m.group: m.value}, Samples: []rangeMetricSample{{ts: m.hint.stamp, value: v}}}}
	if m.step == 0 {
		return buildManualRangeMetricVectorContext(ctx, m.fn, 0, series, m.from, m.window, p.manualSeriesLimit(ctx))
	}
	return buildManualRangeMetricMatrixContext(ctx, m.fn, 0, series, m.from, m.to, m.step, m.window, p.manualSeriesLimit(ctx))
}
