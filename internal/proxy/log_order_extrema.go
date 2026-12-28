package proxy

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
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
	// Restrict extraction to flat objects with literal keys and no escapes.
	// Unsupported representations need the ordinary conversion/error path.
	const member = `"[A-Za-z][A-Za-z0-9_]*":("[^"\\[:cntrl:]]*"|0|[1-9][0-9]*)`
	// Use a capture rather than a regexp filter. On VL 1.56, preparing
	// the Unicode complement as a filter costs more than the entire scan.
	// The fields stage drops any input marker and unpack_json prefixes keys.
	// Keep invalid rows in the aggregate so even one makes it ineligible.
	const flat = `^(?P<_lvp_valid>\{)` + member + `(,` + member + `)*\}$`
	const number = `"^(0|[1-9][0-9]{0,18})$"`
	bad := []string{`NOT _lvp_valid:*`, `NOT p_` + position + `:~` + number, `NOT p_` + m.field + `:~` + number}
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
		` | unpack_json result_prefix "p_" | extract_regexp ` + strconv.Quote(flat)
	counts := ` count() as n, count() if (` + strings.Join(bad, " OR ") + ` OR ` + strconv.Quote(m.field) + `:*) as invalid`
	extrema := `, row_min(p_` + position + `,_lvp_v) as lo, row_max(p_` + position + `,_lvp_v) as hi | limit ` + strconv.Itoa(limit+1)
	// Grouping by the physical source keeps all positions together. The
	// exact distinct count can verify uniqueness in the same aggregation.
	// Parsed labels may split a duplicate between two groups, so they
	// still require grouping by position before projection.
	if m.group == m.source {
		return input + " | copy p_" + m.field + " as _lvp_v | stats by (_time,_stream,_stream_id)" + counts +
			", count_uniq(p_" + position + ") as positions" + extrema
	}
	return input + " | stats by (_time,_stream,_stream_id,p_" + position + ")" + counts +
		", min(" + group + ") as g, min(p_" + m.field + ") as _lvp_v" +
		" | stats by (_time,_stream,_stream_id,g) sum(n) as n, max(n) as dup, sum(invalid) as invalid" + extrema
}

type metricExtremaRow struct {
	Time                                  string `json:"_time"`
	Stream                                string `json:"_stream"`
	ID                                    string `json:"_stream_id"`
	G, N, Dup, Positions, Invalid, Lo, Hi string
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
	if scanner.Err() != nil || total != expected {
		return nil
	}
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

func (m orderMetric) reduceExtrema(p *Proxy, r *http.Request, params url.Values, o *logOrderObservation, rows int) (*verifiedMetricSamples, error) {
	query := m.extremaQuery(params.Get("query"), o.index.evidence.field, rows, o.rowsAllowed)
	if query == "" {
		return nil, nil
	}
	if !p.breaker.Allow() {
		return nil, errBreakerOpen
	}
	q := url.Values{"query": {query}, "start": {params.Get("start")}, "end": {params.Get("end")}, "limit": {strconv.Itoa(o.rowsAllowed + 1)}}
	resp, err := p.vlPostInner(r.Context(), "/select/logsql/query", q)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := readBodyLimited(resp.Body, int64(p.limits().BufferedBackendBodyBytes))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, p.redactedBackendStatusError("backend returned", resp.StatusCode, body)
	}
	return m.decodeExtrema(body, rows, o.rowsAllowed, o.keyBytes), nil
}
