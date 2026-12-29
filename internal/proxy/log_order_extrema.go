package proxy

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
)

// This is an aggregate, not a larger history page. Bound the number of
// intermediate positions before grouping and return at most one page of
// extrema. Every input row participates in both validity and count checks.
func (m orderMetric) extremaQuery(base, position string, rows, limit int) string {
	for _, name := range []string{position, m.field, m.group, m.source} {
		if name == "" || name[0] == '_' || strings.HasPrefix(name, "p_") || name == "detected_level" || !isValidLabelName(name) || strings.HasSuffix(name, extractedSuffix) {
			return ""
		}
	}
	if rows > limit*limit || position == m.field || position == m.group || position == m.source || strings.Contains(base, "|") {
		return ""
	}
	// The grammar extracts only literal top-level fields. Missing or
	// malformed captures invalidate the whole reduction, never just a row.
	bad := []string{`NOT _lvp_valid:*`, `NOT p_` + position + `:*`, `NOT p_` + m.field + `:*`}
	group := `p_` + m.group
	names := []string{position, m.field}
	if m.group != m.source {
		names = append(names, m.group)
		bad = append(bad, `NOT `+group+`:*`, strconv.Quote(m.group)+`:*`)
	}
	for _, name := range names {
		key := `"` + name + `":`
		// The flat grammar forbids whitespace around the colon, nested
		// objects and escaped quotes. Only a member can contain this exact
		// token. Check each key separately so two distinct keys never collide.
		bad = append(bad, logsqlTwiceFilter([]string{key}))
	}
	input := base + " | limit " + strconv.Itoa(rows+1) +
		` | fields _time,_stream,_stream_id,_msg,` + strconv.Quote(m.field) + "," + strconv.Quote(m.group) +
		extremaFields(names)
	invalid := "(" + strings.Join(bad, " OR ") + " OR " + strconv.Quote(m.field) + ":*)"
	extrema := `, row_min(p_` + position + `,_lvp_v) as lo, row_max(p_` + position + `,_lvp_v) as hi | limit ` + strconv.Itoa(limit+1)
	// Grouping by the physical source keeps all positions together. The
	// exact distinct count can verify uniqueness in the same aggregation.
	// Parsed labels may split a duplicate between two groups, so they
	// still require grouping by position before projection.
	if m.group == m.source {
		counts := " count() as n, count() if " + invalid + " as invalid"
		return input + " | copy p_" + m.field + " as _lvp_v | stats by (_time,_stream,_stream_id)" + counts +
			", count_uniq(p_" + position + ") as positions" + extrema
	}
	// Mark bad rows before dropping the message. Keep only the bounded
	// projection while counting occurrences per timestamp and position.
	// A duplicate reaches at least two in some output group even if its
	// other occurrence has a different label. Reject the entire answer.
	return input + " | format if " + invalid + ` "1" as _lvp_bad` +
		" | copy " + group + " as g, p_" + m.field + " as _lvp_v" +
		" | fields _time,_stream,_stream_id,p_" + position + ",g,_lvp_v,_lvp_bad" +
		" | running_stats by (_time,p_" + position + ") count() as _lvp_seen" +
		" | stats by (_time,_stream,_stream_id,g) count() as n, max(_lvp_seen) as dup, count() if (_lvp_bad:*) as invalid" + extrema
}

// extremaFields validates a compact flat object and projects its position,
// sample and optional grouping label in the same pass. The first member
// must capture the opening brace. Later members must start with a comma.
// Match requested keys before the generic member. A generic match cannot
// supply a required field. The caller separately rejects repeated keys.
func extremaFields(names []string) string {
	const integer = `(?:0|[1-9][0-9]*)`
	const number = `(?:0|[1-9][0-9]{0,18})`
	const text = `[^"\\[:cntrl:]]*`
	const other = `"[A-Za-z][A-Za-z0-9_]*":(?:"` + text + `"|` + integer + `)`
	var members, alternatives strings.Builder
	for i, name := range names {
		quoted, bare := number, number
		if i == 2 {
			quoted, bare = text, integer
		}
		// Prefer a quoted position and label, and a bare numeric
		// sample. Accept the other encoding without rounding it.
		main, alt := "p_"+name, "_lvp_alt_"+name
		q, n := main, alt
		if i == 1 {
			q, n = alt, main
		}
		members.WriteString(`"` + name + `":(?:"(?P<` + q + `>` + quoted + `)"|(?P<` + n + `>` + bare + `))|`)
		alternatives.WriteString(` | format if (` + alt + `:*) "<` + alt + `>" as ` + main)
	}
	pattern := `^(?:(?:(?P<_lvp_valid>^\{)|,)(?:` + members.String() + other + `))+\}$`
	return " | extract_regexp " + strconv.Quote(pattern) + alternatives.String()
}

type metricExtremaRow struct {
	Time                                        string `json:"_time"`
	Stream                                      string `json:"_stream"`
	ID                                          string `json:"_stream_id"`
	G, N, Dup, Positions, Invalid, Lo, Hi, Seen string
}

func (row metricExtremaRow) value(fn string, n int) (uint64, bool) {
	var lo, hi struct {
		V string `json:"_lvp_v"`
	}
	if json.Unmarshal([]byte(row.Lo), &lo) != nil || json.Unmarshal([]byte(row.Hi), &hi) != nil {
		return 0, false
	}
	v, err := strconv.ParseUint(lo.V, 10, 64)
	if err != nil {
		return 0, false
	}
	last, err := strconv.ParseUint(hi.V, 10, 64)
	if err != nil || n == 1 && v != last {
		return 0, false
	}
	if fn == "last" {
		v = last
	}
	return v, true
}

func (m orderMetric) canReduceExtrema(o *logOrderObservation, rows, budget, tenantLimit int) bool {
	return m.allowExtrema && !o.filtered && rows < budget && (tenantLimit <= 0 || rows < tenantLimit)
}

func (m orderMetric) validPositions(row metricExtremaRow) bool {
	if m.group == m.source {
		return row.Positions == row.N
	}
	return row.G != "" && row.Dup == "1"
}

func (m orderMetric) validExtremaStream(stream string) bool {
	labels := parseStreamLabels(stream)
	_, fieldCollision := labels[m.field]
	_, groupCollision := labels[m.group]
	return labels[m.source] == m.value && !fieldCollision && (m.source == m.group || !groupCollision) && labels[errorLabel] == ""
}

func (m orderMetric) decodeExtrema(body []byte, expected, limit, keyBytes int) *verifiedMetricSamples {
	return m.decodeExtremaWindow(body, expected, limit, keyBytes, nil, "")
}

func (m orderMetric) decodeExtremaWindow(body []byte, expected, limit, keyBytes int, retry *metricWindowEdge, seen string) *verifiedMetricSamples {
	newestRows := 0
	out := &verifiedMetricSamples{series: make(map[string]manualSeriesSamples)}
	scanner := bufio.NewScanner(bytes.NewReader(body))
	var stream, streamLabels string
	total, groups := 0, 0
	for scanner.Scan() {
		groups++
		var row metricExtremaRow
		if groups > limit || json.Unmarshal(scanner.Bytes(), &row) != nil || row.ID == "" || row.Invalid != "0" || !m.validPositions(row) {
			return nil
		}
		if seen != "" && row.Seen != seen {
			return nil
		}
		if stream == "" {
			stream, streamLabels = row.ID, row.Stream
		}
		if stream != row.ID || streamLabels != row.Stream || !m.validExtremaStream(row.Stream) {
			return nil
		}
		n, err := strconv.Atoi(row.N)
		if err != nil || n < 1 || n > expected-total {
			return nil
		}
		total += n
		at, err := time.Parse(time.RFC3339Nano, row.Time)
		if err != nil || !at.After(m.from.Add(-m.window)) || at.After(m.to) {
			return nil
		}
		if retry != nil {
			if at.After(retry.newest) {
				return nil
			}
			if at.Equal(retry.newest) {
				newestRows += n
			}
		}
		m.hint.stamp = at.UnixNano()
		group := row.G
		if m.group == m.source {
			group = m.value
		}
		metric := map[string]string{m.group: group}
		key := canonicalLabelsKey(metric)
		if len(key) > keyBytes {
			return nil
		}
		v, valid := row.value(m.fn, n)
		if !valid {
			return nil
		}
		entry := m.sample(metric, v)
		if prior, ok := out.series[key]; ok {
			entry.Samples = append(prior.Samples, entry.Samples...)
		}
		out.series[key] = entry
	}
	// Even an equal total can hide a replacement that now fits the raw
	// window. Recheck the actual overflow across all parsed labels.
	if retry != nil && !retry.overflows(newestRows, limit) {
		return nil
	}
	if scanner.Err() != nil || total != expected {
		return nil
	}
	return out.orderedExtrema()
}

// Loki's metric grid uses milliseconds. Two distinct timestamps mapping
// to one millisecond require the ordinary evaluator.
func (out *verifiedMetricSamples) orderedExtrema() *verifiedMetricSamples {
	for _, entry := range out.series {
		slices.SortFunc(entry.Samples, func(a, b rangeMetricSample) int {
			return cmp.Compare(a.ts, b.ts)
		})
		for i := 1; i < len(entry.Samples); i++ {
			if entry.Samples[i-1].ts/1e6 >= entry.Samples[i].ts/1e6 {
				return nil
			}
		}
	}
	return out
}

func (e *metricWindowEdge) overflows(newest, limit int) bool {
	return newest > 0 && (newest > limit || e.rows-newest > limit)
}

// A batch belongs to one shared admission result. A new count starts a
// new batch even if a previous read is still in flight with the same count.
// Direct writes to VL can replace a winner without changing that count.
var extremaBatchID atomic.Uint64

func newExtremaBatch(rows int) *orderMetricGroup {
	return &orderMetricGroup{overflowRows: rows, overflowBatch: extremaBatchID.Add(1)}
}

// Keep the caller's byte cap and one overflow byte when the pooled
// coalescer reader has a different default limit.
type extremaBody struct {
	io.Reader
	io.Closer
	bound int64
}

func (b *extremaBody) BodyLimit() int64 { return b.bound }

// A hint can bound the work of a new request. Only the fresh aggregate
// can prove the result. Drop a missed hint before regular admission so
// small windows and refusals do not keep paying for failed speculation.
func (m orderMetric) recountExtrema(p *Proxy, r *http.Request, params url.Values, o *logOrderObservation, hintKey, readKey string, budget, tenantLimit int) (*verifiedMetricSamples, error) {
	b, ok := p.cache.Peek(hintKey)
	if !ok {
		return nil, nil
	}
	rows, err := strconv.Atoi(string(b))
	if err != nil || rows <= 2*o.rowsAllowed || !m.canReduceExtrema(o, rows, budget, tenantLimit) {
		return nil, nil
	}
	batch := &orderMetricGroup{overflowRows: rows, readKey: readKey}
	result, err := m.reduceExtrema(p, r, params, o, batch)
	if result == nil && err == nil {
		p.cache.Invalidate(hintKey)
	}
	return result, err
}

const extremaTotal = " | total_stats sum(n) as seen"

func (m orderMetric) reduceExtrema(p *Proxy, r *http.Request, params url.Values, o *logOrderObservation, batch *orderMetricGroup) (*verifiedMetricSamples, error) {
	rows := batch.overflowRows
	query := m.extremaQuery(params.Get("query"), o.index.evidence.field, rows, o.rowsAllowed)
	if query == "" {
		return nil, nil
	}
	// The admission key already scopes tenant, limits, time, selector, epoch
	// and unwrap field. Grouping changes the proof, first vs last does not.
	key := fmt.Sprintf("order-extrema:v1:%d:%s", batch.overflowBatch, m.group)
	seen := ""
	if batch.readKey != "" {
		// The input limit includes one extra row. Sum all group sizes at
		// VL, then require both the VL total and the independently decoded
		// total to equal the proposed size. The output also has a sentinel.
		seen = strconv.Itoa(rows)
		query += extremaTotal
		key = fmt.Sprintf("order-extrema-recount:v1:%s:%s:%s", batch.readKey, m.group, seen)
	}
	bound := int64(p.limits().BufferedBackendBodyBytes)
	status, _, body, err := p.coalescer.DoWithGuardCtx(r.Context(), key, p.breaker.Allow, func(ctx context.Context) (*http.Response, error) {
		q := url.Values{"query": {query}, "start": {params.Get("start")}, "end": {params.Get("end")}, "limit": {strconv.Itoa(o.rowsAllowed + 1)}}
		resp, err := p.vlPostInner(ctx, "/select/logsql/query", q)
		if err == nil && bound > 0 {
			resp.Body = &extremaBody{Reader: io.LimitReader(resp.Body, bound+1), Closer: resp.Body, bound: bound + 1}
		}
		return resp, err
	})
	if errors.Is(err, mw.ErrGuardRejected) {
		return nil, errBreakerOpen
	}
	if err != nil {
		return nil, err
	}
	if _, err := limitedMemoryBody(body, bound); err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, p.redactedBackendStatusError("backend returned", status, body)
	}
	if batch.retryWindow == nil && seen == "" {
		return m.decodeExtrema(body, rows, o.rowsAllowed, o.keyBytes), nil
	}
	return m.decodeExtremaWindow(body, rows, o.rowsAllowed, o.keyBytes, batch.retryWindow, seen), nil
}

// A previous overflow only chooses which read to try first. A count and
// timestamp cannot prove that the rows, their positions or their values
// are unchanged. Never share an answer or a batch ID through this hint.
func (m orderMetric) readAdmittedWindow(p *Proxy, r *http.Request, o *logOrderObservation, params url.Values, edge *metricWindowEdge) (*orderMetricGroup, error) {
	key := ""
	if m.allowExtrema && o.metricScope != ([32]byte{}) && p.cache != nil {
		key = fmt.Sprintf("order-overflow:v1:%x:%d:%d", o.metricScope, edge.rows, edge.newest.UnixNano())
		if _, ok := p.cache.Peek(key); ok {
			g := newExtremaBatch(edge.rows)
			g.retryWindow = edge
			return g, nil
		}
	}
	g, err := m.fetchAdmittedWindow(p, r, o, params, edge)
	if err == nil && g != nil && g.overflowRows > 0 {
		g.overflowHint = key
	}
	return g, err
}

func (m orderMetric) fetchAdmittedWindow(p *Proxy, r *http.Request, o *logOrderObservation, params url.Values, edge *metricWindowEdge) (*orderMetricGroup, error) {
	if !p.breaker.Allow() {
		return nil, errBreakerOpen
	}
	remaining := int64(p.limits().BufferedBackendBodyBytes) + 1
	return m.readCombinedWindow(p, r, *o, params, edge, &remaining)
}

func (m orderMetric) tryExtrema(p *Proxy, r *http.Request, params url.Values, o *logOrderObservation, batch *orderMetricGroup, budget, tenantLimit int) (*verifiedMetricSamples, error) {
	if !m.canReduceExtrema(o, batch.overflowRows, budget, tenantLimit) {
		return nil, nil
	}
	samples, err := m.reduceExtrema(p, r, params, o, batch)
	if err != nil {
		return nil, err
	}
	if samples != nil {
		if batch.overflowHint != "" && r.Context().Err() == nil {
			endpoint := "query"
			if m.step > 0 {
				endpoint = "query_range"
			}
			if ttl := p.orderResultTTL(endpoint); ttl > 0 {
				p.setLocalReadCacheWithTTL(batch.overflowHint, []byte{1}, ttl)
			}
		}
		return samples, nil
	}
	// A changed layout may now fit both raw partitions. Retry once with
	// their original bounds, never repeat a rejected reduction.
	if batch.retryWindow == nil {
		return nil, nil
	}
	raw, err := m.fetchAdmittedWindow(p, r, o, params, batch.retryWindow)
	if err != nil || raw == nil || len(raw.groups) == 0 {
		return nil, err
	}
	return m.projectWindow(raw.groups, o.keyBytes), nil
}
