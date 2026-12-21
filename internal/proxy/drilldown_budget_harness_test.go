package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/capability"
)

// The Drilldown request budget harness (registry drilldown/page-request-budgets).
// A whole proxy runs inside a testing/synctest bubble: its clock is virtual, so
// every VictoriaLogs call takes exactly ddCallLatency (4 s, the per-call latency
// of a slow federated VictoriaLogs select) and a request's serial rounds and
// answer time are exact multiples of it, at no wall-clock cost. The bubble's
// clock starts at 2000-01-01 00:00:00 UTC; a scenario first sleeps to ddEpoch
// (2026-01-01, so timestamps have the 19 digits of real requests) and then to
// the position in the hour and UTC day it runs at, so where "now" lies is pinned.
//
// VictoriaLogs is ddFakeVL, an in-memory backend behind ddLatencyTransport (no
// sockets, which a bubble cannot wait on). It answers every endpoint a
// Drilldown page reaches from its rows, with VictoriaLogs' response shapes; it
// reads only the filters that select rows (stream and field equality and
// regexps), which is all the call counts depend on.

// ddCallLatency is the virtual latency of every VictoriaLogs call.
const ddCallLatency = 4 * time.Second

// ddRow is one stored log row.
type ddRow struct {
	ts     int64
	msg    string
	stream map[string]string
	fields map[string]string
}

func (r ddRow) get(name string) (string, bool) {
	switch name {
	case "_msg":
		return r.msg, true
	case "_time":
		return time.Unix(0, r.ts).UTC().Format(time.RFC3339Nano), true
	case "_stream":
		return r.streamText(), true
	}
	if v, ok := r.stream[name]; ok {
		return v, true
	}
	v, ok := r.fields[name]
	return v, ok
}

func (r ddRow) streamText() string {
	keys := make([]string, 0, len(r.stream))
	for k := range r.stream {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	pairs := make([]string, len(keys))
	for i, k := range keys {
		pairs[i] = k + "=" + strconv.Quote(r.stream[k])
	}
	return "{" + strings.Join(pairs, ",") + "}"
}

// ddFakeVL is the in-memory VictoriaLogs.
type ddFakeVL struct {
	mu      sync.Mutex
	rows    []ddRow // ascending by ts
	unknown map[string]int
	reCache map[string]*regexp.Regexp
}

func (f *ddFakeVL) add(rows ...ddRow) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rows = append(f.rows, rows...)
	sort.SliceStable(f.rows, func(i, j int) bool { return f.rows[i].ts < f.rows[j].ts })
}

// ddFilter is one row filter read from a LogsQL query.
type ddFilter struct {
	name, op, value string
	negate          bool
}

var (
	ddStreamPair = regexp.MustCompile(`([A-Za-z_][A-Za-z0-9_.]*)\s*(=~|!~|!=|=)\s*"((?:[^"\\]|\\.)*)"`)
	ddFieldPair  = regexp.MustCompile(`(^|[\s(!-])([A-Za-z_][A-Za-z0-9_.]*|"[^"]+"):(=|~|)\s*"((?:[^"\\]|\\.)*)"`)
	ddStatsBy    = regexp.MustCompile(`stats\s+by\s*\(([^)]*)\)`)
	ddStatsAs    = regexp.MustCompile(`([a-z_]+)\(([^)]*)\)\s+as\s+("?[A-Za-z0-9_:.]+"?)`)
	ddLimitPipe  = regexp.MustCompile(`\|\s*limit\s+(\d+)`)
)

// filters reads the row filters of the query's filter part (before its first
// pipe): {k="v"} stream filters and k:="v", k:"v", k:~"re" field filters,
// negated by a leading ! or -. A part holding "or" is read as no filter: the
// harness never needs an alternative to select rows.
func ddFilters(query string) []ddFilter {
	head := query
	depth := 0
	for i := 0; i < len(head); i++ {
		switch head[i] {
		case '"':
			for i++; i < len(head) && head[i] != '"'; i++ {
				if head[i] == '\\' {
					i++
				}
			}
		case '(', '{':
			depth++
		case ')', '}':
			depth--
		case '|':
			if depth == 0 {
				head = head[:i]
			}
		}
	}
	lower := strings.ToLower(head)
	if strings.Contains(lower, " or ") {
		return nil
	}
	var out []ddFilter
	if open := strings.Index(head, "{"); open >= 0 {
		if end := strings.Index(head[open:], "}"); end > 0 {
			for _, m := range ddStreamPair.FindAllStringSubmatch(head[open:open+end], -1) {
				out = append(out, ddFilter{name: m[1], op: m[2], value: ddUnquote(m[3])})
			}
			head = head[:open] + head[open+end+1:]
		}
	}
	for _, m := range ddFieldPair.FindAllStringSubmatch(head, -1) {
		op := "="
		switch m[3] {
		case "~":
			op = "~"
		case "":
			op = ":"
		}
		out = append(out, ddFilter{name: strings.Trim(m[2], `"`), op: op, value: ddUnquote(m[4]), negate: strings.ContainsAny(m[1], "!-")})
	}
	return out
}

func ddUnquote(s string) string {
	if u, err := strconv.Unquote(`"` + s + `"`); err == nil {
		return u
	}
	return s
}

func (f *ddFakeVL) re(expr string) *regexp.Regexp {
	if f.reCache == nil {
		f.reCache = map[string]*regexp.Regexp{}
	}
	if re, ok := f.reCache[expr]; ok {
		return re
	}
	re, err := regexp.Compile(expr)
	if err != nil {
		re = regexp.MustCompile(regexp.QuoteMeta(expr))
	}
	f.reCache[expr] = re
	return re
}

func (f *ddFakeVL) keep(r ddRow, filters []ddFilter) bool {
	for _, flt := range filters {
		v, has := r.get(flt.name)
		var ok bool
		switch flt.op {
		case "=", ":":
			ok = has && v == flt.value || !has && flt.value == ""
		case "!=":
			ok = (!has || v != flt.value) && (has || flt.value != "")
		case "=~":
			ok = f.re("^(?:" + flt.value + ")$").MatchString(v)
		case "!~":
			ok = !f.re("^(?:" + flt.value + ")$").MatchString(v)
		case "~":
			ok = has && f.re(flt.value).MatchString(v)
		}
		if ok == flt.negate {
			return false
		}
	}
	return true
}

// ddTime reads a VictoriaLogs time parameter: Unix seconds (with a fraction),
// nanoseconds or RFC 3339.
func ddTime(s string, def int64) int64 {
	if s == "" {
		return def
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		if n < 1e12 {
			return n * int64(time.Second)
		}
		return n
	}
	if x, err := strconv.ParseFloat(s, 64); err == nil {
		return int64(x * float64(time.Second))
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UnixNano()
	}
	return def
}

func ddDuration(s string) int64 {
	if s == "" {
		return 0
	}
	if d, err := time.ParseDuration(s); err == nil {
		return int64(d)
	}
	if x, err := strconv.ParseFloat(s, 64); err == nil {
		return int64(x * float64(time.Second))
	}
	for _, u := range []struct {
		suffix string
		d      time.Duration
	}{{"d", 24 * time.Hour}, {"w", 7 * 24 * time.Hour}} {
		if n, err := strconv.ParseFloat(strings.TrimSuffix(s, u.suffix), 64); err == nil && strings.HasSuffix(s, u.suffix) {
			return int64(n * float64(u.d))
		}
	}
	return 0
}

// matching returns the rows of [start, end) the query's filters keep.
func (f *ddFakeVL) matching(form map[string][]string) []ddRow {
	get := func(k string) string {
		if v := form[k]; len(v) > 0 {
			return v[0]
		}
		return ""
	}
	end := ddTime(get("end"), ddTime(get("time"), time.Now().UnixNano()+1))
	start := ddTime(get("start"), 0)
	filters := ddFilters(get("query"))
	lo := sort.Search(len(f.rows), func(i int) bool { return f.rows[i].ts >= start })
	var out []ddRow
	for _, r := range f.rows[lo:] {
		if r.ts >= end {
			break
		}
		if f.keep(r, filters) {
			out = append(out, r)
		}
	}
	return out
}

// ddStat is one stats function of a query: its name, argument and result name.
type ddStat struct{ fn, arg, as string }

func ddStats(query string) (by []string, stats []ddStat) {
	i := strings.LastIndex(query, "stats")
	if i < 0 {
		return nil, nil
	}
	tail := query[i:]
	if m := ddStatsBy.FindStringSubmatch(tail); m != nil {
		for _, f := range strings.Split(m[1], ",") {
			if f = strings.Trim(strings.TrimSpace(f), `"`); f != "" {
				by = append(by, f)
			}
		}
	}
	for _, m := range ddStatsAs.FindAllStringSubmatch(tail, -1) {
		stats = append(stats, ddStat{fn: m[1], arg: m[2], as: strings.Trim(m[3], `"`)})
	}
	if len(stats) == 0 {
		stats = []ddStat{{fn: "count", as: "count(*)"}}
	}
	return by, stats
}

// group splits rows by the by-fields (a _time:<step> field buckets by time).
func ddGroup(rows []ddRow, by []string) (keys []string, groups map[string][]ddRow, labels map[string]map[string]string) {
	groups, labels = map[string][]ddRow{}, map[string]map[string]string{}
	for _, r := range rows {
		lbl := map[string]string{}
		parts := make([]string, 0, len(by))
		for _, b := range by {
			name, step, isTime := strings.Cut(b, ":")
			if name == "_time" && isTime {
				s := ddDuration(step)
				if s <= 0 {
					s = int64(time.Hour)
				}
				v := time.Unix(0, r.ts-((r.ts%s)+s)%s).UTC().Format(time.RFC3339)
				lbl["_time"] = v
				parts = append(parts, v)
				continue
			}
			v, _ := r.get(name)
			lbl[name] = v
			parts = append(parts, name+"="+v)
		}
		k := strings.Join(parts, "\x00")
		if _, ok := groups[k]; !ok {
			keys = append(keys, k)
			labels[k] = lbl
		}
		groups[k] = append(groups[k], r)
	}
	sort.Strings(keys)
	return keys, groups, labels
}

func ddStatValue(st ddStat, rows []ddRow) string {
	switch st.fn {
	case "sum_len":
		n := 0
		for _, r := range rows {
			v, _ := r.get(strings.TrimSpace(st.arg))
			n += len(v)
		}
		return strconv.Itoa(n)
	case "count_uniq":
		seen := map[string]bool{}
		for _, r := range rows {
			v, _ := r.get(strings.TrimSpace(st.arg))
			seen[v] = true
		}
		return strconv.Itoa(len(seen))
	}
	return strconv.Itoa(len(rows))
}

func (f *ddFakeVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	f.mu.Lock()
	defer f.mu.Unlock()
	form := r.Form
	query := form.Get("query")
	switch r.URL.Path {
	case "/health":
		_, _ = w.Write([]byte("OK"))
		return
	case "/metrics":
		_, _ = w.Write([]byte("vm_app_version{version=\"victoria-logs-20251124-000000-tags-v1.54.0-0-g0\",short_version=\"v1.54.0\"} 1\n"))
		return
	case "/select/logsql/query":
		rows := f.matching(form)
		w.Header().Set("Content-Type", "application/stream+json")
		if strings.Contains(query, "| stats") || strings.Contains(query, "|stats") {
			by, stats := ddStats(query)
			keys, groups, labels := ddGroup(rows, by)
			for _, k := range keys {
				obj := map[string]string{}
				for n, v := range labels[k] {
					obj[n] = v
				}
				for _, st := range stats {
					obj[st.as] = ddStatValue(st, groups[k])
				}
				b, _ := json.Marshal(obj)
				_, _ = w.Write(append(b, '\n'))
			}
			return
		}
		limit, _ := strconv.Atoi(form.Get("limit"))
		if m := ddLimitPipe.FindStringSubmatch(query); m != nil {
			if n, _ := strconv.Atoi(m[1]); limit <= 0 || n < limit {
				limit = n
			}
		}
		desc := strings.Contains(query, "desc")
		for i := 0; i < len(rows) && (limit <= 0 || i < limit); i++ {
			row := rows[i]
			if desc {
				row = rows[len(rows)-1-i]
			}
			obj := map[string]string{"_time": time.Unix(0, row.ts).UTC().Format(time.RFC3339Nano), "_msg": row.msg, "_stream": row.streamText(), "_stream_id": fmt.Sprintf("%016x", len(row.streamText()))}
			for k, v := range row.stream {
				obj[k] = v
			}
			for k, v := range row.fields {
				obj[k] = v
			}
			b, _ := json.Marshal(obj)
			_, _ = w.Write(append(b, '\n'))
		}
		return
	case "/select/logsql/hits":
		rows := f.matching(form)
		step := ddDuration(form.Get("step"))
		if step <= 0 {
			step = int64(time.Hour)
		}
		offset := ddDuration(form.Get("offset"))
		keys, groups, labels := ddGroup(rows, form["field"])
		hits := []any{}
		for _, k := range keys {
			var ts []string
			var vals []int
			last := int64(-1 << 62)
			for _, row := range groups[k] {
				b := row.ts + offset
				b = b - ((b%step)+step)%step - offset
				if len(vals) == 0 || b != last {
					ts = append(ts, time.Unix(0, b).UTC().Format(time.RFC3339Nano))
					vals = append(vals, 0)
					last = b
				}
				vals[len(vals)-1]++
			}
			hits = append(hits, map[string]any{"fields": labels[k], "timestamps": ts, "values": vals, "total": len(groups[k])})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"hits": hits})
		return
	case "/select/logsql/stats_query", "/select/logsql/stats_query_range":
		rows := f.matching(form)
		by, stats := ddStats(query)
		ranged := r.URL.Path == "/select/logsql/stats_query_range"
		step := ddDuration(form.Get("step"))
		if step <= 0 {
			step = int64(time.Minute)
		}
		keys, groups, labels := ddGroup(rows, by)
		result := []any{}
		at := float64(ddTime(form.Get("time"), ddTime(form.Get("end"), time.Now().UnixNano()))) / 1e9
		for _, k := range keys {
			for _, st := range stats {
				metric := map[string]string{"__name__": st.as}
				for n, v := range labels[k] {
					metric[n] = v
				}
				if !ranged {
					result = append(result, map[string]any{"metric": metric, "value": []any{at, ddStatValue(st, groups[k])}})
					continue
				}
				var values []any
				var bucket []ddRow
				flush := func(b int64) {
					if len(bucket) > 0 {
						values = append(values, []any{float64(b) / 1e9, ddStatValue(st, bucket)})
					}
				}
				cur := int64(-1 << 62)
				for _, row := range groups[k] {
					b := row.ts - ((row.ts%step)+step)%step
					if b != cur {
						flush(cur)
						bucket, cur = nil, b
					}
					bucket = append(bucket, row)
				}
				flush(cur)
				result = append(result, map[string]any{"metric": metric, "values": values})
			}
		}
		kind := "vector"
		if ranged {
			kind = "matrix"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": kind, "result": result}})
		return
	case "/select/logsql/field_names", "/select/logsql/stream_field_names",
		"/select/logsql/field_values", "/select/logsql/stream_field_values", "/select/logsql/streams":
		rows := f.matching(form)
		hits := map[string]int64{}
		field := form.Get("field")
		for _, row := range rows {
			switch r.URL.Path {
			case "/select/logsql/stream_field_names":
				for k := range row.stream {
					hits[k]++
				}
			case "/select/logsql/field_names":
				hits["_msg"]++
				hits["_stream"]++
				hits["_time"]++
				for k := range row.stream {
					hits[k]++
				}
				for k := range row.fields {
					hits[k]++
				}
			case "/select/logsql/stream_field_values":
				if v, ok := row.stream[field]; ok {
					hits[v]++
				}
			case "/select/logsql/field_values":
				if v, ok := row.get(field); ok {
					hits[v]++
				}
			case "/select/logsql/streams":
				hits[row.streamText()]++
			}
		}
		items := make([]vlValueHits, 0, len(hits))
		for v, h := range hits {
			items = append(items, vlValueHits{Value: v, Hits: h})
		}
		sortVLValueHits(items)
		if limit, _ := strconv.Atoi(form.Get("limit")); limit > 0 && len(items) > limit {
			items = items[:limit]
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"values": items})
		return
	case "/select/logsql/facets":
		rows := f.matching(form)
		perField := map[string]map[string]int{}
		for _, row := range rows {
			for _, kv := range []map[string]string{row.stream, row.fields} {
				for k, v := range kv {
					if perField[k] == nil {
						perField[k] = map[string]int{}
					}
					perField[k][v]++
				}
			}
		}
		names := make([]string, 0, len(perField))
		for k := range perField {
			names = append(names, k)
		}
		sort.Strings(names)
		facets := []any{}
		for _, k := range names {
			vals := []any{}
			for v, n := range perField[k] {
				vals = append(vals, map[string]any{"field_value": v, "hits": n})
			}
			facets = append(facets, map[string]any{"field_name": k, "values": vals})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"facets": facets})
		return
	}
	if f.unknown == nil {
		f.unknown = map[string]int{}
	}
	f.unknown[r.URL.Path]++
	http.NotFound(w, r)
}

// ddRequestKey marks a page request's context with its index, so the
// VictoriaLogs calls it starts are told apart from other requests' and from
// background work (whose contexts do not derive from a request's).
type ddRequestKey struct{}

// ddSpan is one VictoriaLogs call.
type ddSpan struct {
	probe       bool
	path, query string
	start, end  time.Time
	request     int // the page request that started it; -1 for background work
}

// ddLatencyTransport serves VictoriaLogs selects from the fake after
// ddCallLatency of virtual time (other paths after 5 ms) and records each
// call.
type ddLatencyTransport struct {
	vl      http.Handler
	latency time.Duration
	mu      sync.Mutex
	spans   []ddSpan
	// inflight counts the selects being served; lastEnd is when the last one
	// ended (quiet reports VictoriaLogs idle).
	inflight int
	lastEnd  time.Time
	// down answers every call with a transport error (VictoriaLogs unreachable).
	down bool
}

func (t *ddLatencyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	began := time.Now()
	id := -1
	if v, ok := req.Context().Value(ddRequestKey{}).(int); ok {
		id = v
	}
	latency := t.latency
	if strings.HasPrefix(req.URL.Path, "/select/") {
		t.mu.Lock()
		t.inflight++
		t.mu.Unlock()
		defer func() {
			t.mu.Lock()
			t.inflight--
			t.lastEnd = time.Now()
			t.mu.Unlock()
		}()
	}
	if !strings.HasPrefix(req.URL.Path, "/select/") {
		// /health and /metrics: no query to run, answered at once even by a
		// slow federated select tier.
		latency = 5 * time.Millisecond
	}
	select {
	case <-time.After(latency):
	case <-req.Context().Done():
		t.record(req, began, id)
		return nil, req.Context().Err()
	}
	t.record(req, began, id)
	t.mu.Lock()
	down := t.down
	t.mu.Unlock()
	if down {
		return nil, fmt.Errorf("dial tcp: connection refused")
	}
	rec := httptest.NewRecorder()
	t.vl.ServeHTTP(rec, req)
	res := rec.Result()
	res.Body = io.NopCloser(bytes.NewReader(rec.Body.Bytes()))
	res.Request = req
	return res, nil
}

// Only the periodic worker's exact feature requests have their own budget.
// A page request, even with identical parameters, always pays for its reads.
func ddFeatureProbe(req *http.Request, id int) bool {
	if id != -1 || req.Method != http.MethodGet {
		return false
	}
	for _, g := range capability.Gates() {
		if p := g.Probe; p != nil && g.Kind != capability.Safety && req.URL.Path == p.Path && req.URL.RawQuery == p.Values().Encode() {
			return true
		}
	}
	return false
}

func (t *ddLatencyTransport) record(req *http.Request, began time.Time, id int) {
	q := req.URL.Query().Get("query")
	if q == "" && req.Body != nil && req.GetBody != nil {
		if body, err := req.GetBody(); err == nil {
			b, _ := io.ReadAll(body)
			_ = body.Close()
			if vals, err := url.ParseQuery(string(b)); err == nil {
				q = vals.Get("query")
			}
		}
	}
	probe := ddFeatureProbe(req, id)
	t.mu.Lock()
	t.spans = append(t.spans, ddSpan{probe: probe, path: req.URL.Path, query: q, start: began, end: time.Now(), request: id})
	t.mu.Unlock()
}

// quiet reports that no select is being served and none ended within the
// last ddQuietFor.
func (t *ddLatencyTransport) quiet() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.inflight == 0 && time.Since(t.lastEnd) >= ddQuietFor
}

// ddQuietFor is how long VictoriaLogs must stay idle before a load's settle
// window ends; ddMaxSettle bounds the wait (a load whose background work never
// goes quiet fails the gate).
const (
	ddQuietFor  = 5 * time.Second
	ddMaxSettle = 20 * time.Minute
)

// settle lets the background work of a load run: at least settle, then until
// VictoriaLogs is quiet, so a chain of background reads is counted whole by
// the load that set it off and never straddles the end of the window.
func (r *ddReplica) settle(t testing.TB, settle time.Duration) {
	t.Helper()
	time.Sleep(settle)
	deadline := time.Now().Add(ddMaxSettle)
	for !r.transport.quiet() {
		if time.Now().After(deadline) {
			t.Fatalf("VictoriaLogs did not go quiet within %s of the load's settle window", ddMaxSettle)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// take returns the calls recorded since the last take.
func (t *ddLatencyTransport) take() []ddSpan {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.spans
	t.spans = nil
	return s
}

// ddDepth is the longest chain of calls each starting when or after the one
// before ended: the serial VictoriaLogs rounds.
func ddDepth(spans []ddSpan) int {
	sorted := append([]ddSpan(nil), spans...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].end.Before(sorted[j].end) })
	best := make([]int, len(sorted))
	out := 0
	for i := range sorted {
		best[i] = 1
		for j := 0; j < i; j++ {
			if !sorted[j].end.After(sorted[i].start) && best[j]+1 > best[i] {
				best[i] = best[j] + 1
			}
		}
		out = max(out, best[i])
	}
	return out
}

// ddDefaults is the proxy configuration of a shipped replica with every flag at
// its default (testdata/drilldown_gate_defaults.json, kept equal to the flags
// by cmd/proxy TestDrilldownGateDefaultsMatchFlags).
type ddDefaults struct {
	Config Config `json:"config"`
	Cache  struct {
		TTL              time.Duration `json:"ttl"`
		MaxEntries       int           `json:"max_entries"`
		MaxBytes         int           `json:"max_bytes"`
		CompatMaxEntries int           `json:"compat_max_entries"`
		CompatMaxBytes   int           `json:"compat_max_bytes"`
	} `json:"cache"`
}

func ddLoadDefaults(t testing.TB) ddDefaults {
	t.Helper()
	b, err := os.ReadFile("testdata/drilldown_gate_defaults.json")
	if err != nil {
		t.Fatal(err)
	}
	var d ddDefaults
	if err := json.Unmarshal(b, &d); err != nil {
		t.Fatal(err)
	}
	return d
}

// ddReplica is one proxy replica of a scenario, built inside the bubble.
type ddReplica struct {
	nextID    int // request ids are unique over the replica's life
	p         *Proxy
	mux       *http.ServeMux
	transport *ddLatencyTransport
	closers   []func()
}

// ddNewReplica starts a replica with the shipped defaults, modified by tune.
func ddNewReplica(t testing.TB, d ddDefaults, vl http.Handler, tune func(*Config)) *ddReplica {
	t.Helper()
	cfg := d.Config
	cfg.BackendURL = "http://victorialogs.invalid"
	cfg.LogLevel = "error"
	cfg.DebugVLCallsHeader = true
	c := cache.NewWithMaxBytes(d.Cache.TTL, d.Cache.MaxEntries, d.Cache.MaxBytes)
	cfg.Cache = c
	closers := []func(){c.Close}
	if d.Cache.CompatMaxBytes > 0 {
		cc := cache.NewWithMaxBytes(d.Cache.TTL, d.Cache.CompatMaxEntries, d.Cache.CompatMaxBytes)
		cfg.CompatCache = cc
		closers = append(closers, cc.Close)
	}
	if tune != nil {
		tune(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	tr := &ddLatencyTransport{vl: vl, latency: ddCallLatency}
	counter, ok := p.client.Transport.(*vlCallCounter)
	if !ok {
		t.Fatalf("the backend client's transport is %T, want the call counter", p.client.Transport)
	}
	counter.inner = tr
	if p.metadataScanLimiter != nil {
		// The admission jitter spreads replicas' scans; one replica at a
		// pinned clock needs none, and the counts stay reproducible.
		p.metadataScanLimiter.jitter = func() time.Duration { return 0 }
	}
	// The start-up of cmd/proxy: the release check, the start-up work
	// (warm-ups), the capability re-probe loop.
	if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
		t.Fatal(err)
	}
	p.Init()
	p.StartBackendCapabilityLoop()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	return &ddReplica{p: p, mux: mux, transport: tr, closers: closers}
}

// close shuts the replica down and returns the metadata scans still counted
// in flight ten minutes after: a scan that took a slot of the scan limiter and
// never gave it back. Its load poller would keep polling (and the bubble would
// never end), so the count is cleared once read.
func (r *ddReplica) close() (leakedScans int) {
	_ = r.p.Shutdown(context.Background())
	for _, c := range r.closers {
		c()
	}
	if l := r.p.metadataScanLimiter; l != nil {
		// Work that outlived Shutdown gives its slot back when it ends.
		for wait := 0; wait < 10; wait++ {
			l.mu.Lock()
			n := l.inFlight
			l.mu.Unlock()
			if n == 0 {
				break
			}
			time.Sleep(time.Minute)
		}
		l.mu.Lock()
		leakedScans, l.inFlight = l.inFlight, 0
		l.mu.Unlock()
		time.Sleep(2 * l.poll) // the poller's next tick sees none in flight and ends
	}
	return leakedScans
}

// ddRequest is one request a Drilldown page sends.
type ddRequest struct {
	name   string
	path   string
	params map[string]string
	// content marks a request whose answer the page draws (not a config read).
	content bool
}

// ddResult is what one request cost.
type ddResult struct {
	Name      string
	Status    int
	Calls     int // VictoriaLogs selects the request started, before or after its answer, within the settle window
	Rounds    int // serial VictoriaLogs rounds of those calls
	AnswerAt  time.Duration
	content   bool
	paths     []string
	abandoned int // calls cancelled the instant they started
	// background is, on the first result of a load only, the VictoriaLogs
	// selects no request of the load started (an asynchronous cache refresh, a
	// prefetch) that the replica sent while the load ran and settled.
	background int
	probes     int    // independent feature checks during this load, reported separately
	body       string // the answer
}

// serve sends one request at the virtual now with index id.
func (r *ddReplica) serve(id int, req ddRequest) (int, int, string) {
	q := make([]string, 0, len(req.params))
	keys := make([]string, 0, len(req.params))
	for k := range req.params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		q = append(q, k+"="+url.QueryEscape(req.params[k]))
	}
	hr := httptest.NewRequest(http.MethodGet, req.path+"?"+strings.Join(q, "&"), nil)
	hr.Header.Set("X-Scope-OrgID", "0")
	hr.Header.Set("X-Query-Tags", "Source=grafana-lokiexplore-app")
	hr.Header.Set("User-Agent", "Grafana/13.3.1")
	hr = hr.WithContext(context.WithValue(hr.Context(), ddRequestKey{}, id))
	rec := httptest.NewRecorder()
	r.mux.ServeHTTP(rec, hr)
	calls, _ := strconv.Atoi(rec.Header().Get(vlBackendCallsHeader))
	return rec.Code, calls, rec.Body.String()
}

// loadPage sends the page's requests at once, as the browser does, and
// returns each one's cost; it then lets the background work the page started
// run for settle.
func (r *ddReplica) loadPage(t testing.TB, reqs []ddRequest, settle time.Duration) []ddResult {
	t.Helper()
	_ = r.transport.take()
	began := time.Now()
	out := make([]ddResult, len(reqs))
	base := r.nextID
	r.nextID += len(reqs)
	var wg sync.WaitGroup
	for i, req := range reqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, _, body := r.serve(base+i, req)
			out[i] = ddResult{Name: req.name, Status: code, AnswerAt: time.Since(began), content: req.content}
			out[i].body = body
		}()
	}
	wg.Wait()
	r.settle(t, settle)
	spans := r.transport.take()
	for i := range out {
		// The rounds the answer waited for: the request's calls that ended
		// before it was answered.
		// Calls are every VictoriaLogs select the request started, before
		// or after its answer, within the settle window: a read left running
		// in the background costs VictoriaLogs as much as one the answer
		// waited for (without the /metrics reads of the load signals and
		// capability probes, whose timing follows their own schedules);
		// rounds are the serial depth of those that ended before the answer,
		// the ones it waited for.
		var waited []ddSpan
		out[i].Calls = 0
		answer := began.Add(out[i].AnswerAt)
		for _, s := range spans {
			if s.request != base+i || !strings.HasPrefix(s.path, "/select/") {
				continue
			}
			if !s.end.After(s.start) {
				// Cancelled the instant it started (its deadline fell at the
				// same virtual instant): net/http fails such a call before
				// VictoriaLogs serves it.
				out[i].abandoned++
				continue
			}
			out[i].Calls++
			out[i].paths = append(out[i].paths, s.path)
			if !s.end.After(answer) {
				waited = append(waited, s)
			}
		}
		out[i].Rounds = ddDepth(waited)
	}
	if len(out) > 0 {
		out[0].background, out[0].probes = ddBackgroundCounts(spans, base, len(reqs))
		if out[0].probes > 0 {
			t.Logf("Drilldown %s: %d independent capability selects during load and settle", out[0].Name, out[0].probes)
		}
	}
	return out
}

// Separate at most one round of scheduled probes per load. Any repeat,
// late read from an earlier request, prefetch or refresh costs the page.
func ddBackgroundCounts(spans []ddSpan, base, size int) (background, probes int) {
	seen := make(map[[2]string]bool)
	for _, s := range spans {
		if (s.request >= base && s.request < base+size) || !strings.HasPrefix(s.path, "/select/") || !s.end.After(s.start) {
			continue
		}
		if s.probe {
			key := [2]string{s.path, s.query}
			if !seen[key] {
				seen[key] = true
				probes++
				continue
			}
		}
		background++
	}
	return background, probes
}

// loadEach sends the page's requests one at a time, in page order, and returns
// each one's cost: the cost of the request itself, free of the order in which
// concurrent requests reach shared limits and shared calls.
func (r *ddReplica) loadEach(t testing.TB, reqs []ddRequest, settle time.Duration) []ddResult {
	t.Helper()
	out := make([]ddResult, 0, len(reqs))
	for _, req := range reqs {
		out = append(out, r.loadPage(t, []ddRequest{req}, settle)...)
	}
	return out
}

var ddGlobalsOnce sync.Once

// ddWarmGlobals makes the first use of the package's shared zstd encoder
// outside any bubble: the encoder builds its channels on first use, and a
// channel made inside one bubble may not be used from another.
func ddWarmGlobals() {
	ddGlobalsOnce.Do(func() {
		b := windowCacheEnc.EncodeAll([]byte("warm"), nil)
		_, _ = windowCacheDec.DecodeAll(b, nil)
	})
}

// conformance: drilldown/page-request-budgets
func TestDrilldownProbeAccounting(t *testing.T) {
	n := 0
	var spans []ddSpan
	for _, g := range capability.Gates() {
		p := g.Probe
		if p == nil || g.Kind == capability.Safety {
			continue
		}
		n++
		req := httptest.NewRequest(http.MethodGet, p.Path+"?"+p.Values().Encode(), nil)
		if !ddFeatureProbe(req, -1) || ddFeatureProbe(req, 0) {
			t.Fatalf("%s: wrong probe attribution", g.Name)
		}
		span := ddSpan{path: p.Path, query: p.Query, request: -1, probe: ddFeatureProbe(req, -1), end: time.Unix(1, 0)}
		spans = append(spans, span, span)
		req.Method = http.MethodPost
		if ddFeatureProbe(req, -1) {
			t.Fatalf("%s: POST counted as a probe", g.Name)
		}
		req.Method = http.MethodGet
		q := p.Values()
		q.Set("end", "1700000000")
		req.URL.RawQuery = q.Encode()
		if ddFeatureProbe(req, -1) {
			t.Fatalf("%s: background read on a different window counted as a probe", g.Name)
		}
	}
	// Include a refresh, a prior request, a foreground read and a health check.
	for _, id := range []int{-1, 0, 1} {
		spans = append(spans, ddSpan{path: "/select/logsql/query", request: id, end: time.Unix(1, 0)})
	}
	spans = append(spans, ddSpan{path: "/metrics", request: -1, end: time.Unix(1, 0)})
	if bg, probes := ddBackgroundCounts(spans, 1, 1); bg != n+2 || probes != n {
		t.Fatalf("background=%d probes=%d, want %d and %d", bg, probes, n+2, n)
	}
	if n == 0 {
		t.Fatal("no capability probes tested")
	}
}
