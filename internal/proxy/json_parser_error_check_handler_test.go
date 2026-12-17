package proxy

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// jsonMarkFakeVL plays VictoriaLogs for the JSON parser error check: a marked stats query answers its group and,
// when the fixture holds a line VictoriaLogs cannot vouch for, a marked group in that line's bucket; an unmarked one
// answers the group alone; a marked raw-row read carries the mark on that line; the lookup answers that line, the way
// the fixture says (Loki fails on it, Loki parses it, VictoriaLogs fails).
type jsonMarkFakeVL struct {
	mu      sync.Mutex
	line    string // the marked line's _msg; "" for none
	at      time.Time
	lookup  int // 0 answer, 1 VictoriaLogs fails, 2 answer a broken row, a row outside the window and then the line
	buckets int // marked buckets, one a minute from at; 0 is 1
	calls   []string
	lookups int
}

func newJSONMarkFakeVL(t *testing.T, fake *jsonMarkFakeVL) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		query := r.Form.Get("query")
		fake.mu.Lock()
		defer fake.mu.Unlock()
		if r.URL.Path == "/health" || r.URL.Path == "/metrics" {
			return
		}
		fake.calls = append(fake.calls, r.URL.Path+" "+query)
		marked := strings.Contains(query, jsonValidField)
		row := func(extra map[string]string) []byte {
			out := map[string]string{"_time": fake.at.UTC().Format(time.RFC3339Nano), "_stream": `{app="pay"}`, "app": "pay", "_msg": fake.line}
			for k, v := range extra {
				out[k] = v
			}
			b, _ := json.Marshal(out)
			return append(b, '\n')
		}
		switch r.URL.Path {
		case "/select/logsql/stats_query_range", "/select/logsql/stats_query":
			kind, point := "matrix", `"values":[[%d,"%s"]]`
			if r.URL.Path == "/select/logsql/stats_query" {
				kind, point = "vector", `"value":[%d,"%s"]`
			}
			pt := func(ts int64, v string) string {
				return strings.Replace(strings.Replace(point, "%d", strconv.FormatInt(ts, 10), 1), "%s", v, 1)
			}
			bucket := fake.at.Truncate(time.Minute).Unix()
			group := `{"metric":{"__name__":"c","_stream":"{app=\"pay\"}"},` + pt(bucket, "2") + `}`
			if marked {
				group = `{"metric":{"__name__":"c","_stream":"{app=\"pay\"}","` + jsonValidField + `":"1"},` + pt(bucket, "2") + `}`
				for b := 0; fake.line != "" && (b == 0 || b < fake.buckets); b++ {
					group += `,{"metric":{"__name__":"c","_stream":"{app=\"pay\"}","` + jsonValidField + `":""},` + pt(bucket+int64(60*b), "1") + `}`
				}
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"` + kind + `","result":[` + group + `]}}`))
		case "/select/logsql/query":
			if strings.Contains(query, "| filter NOT "+jsonValidField+":*") {
				fake.lookups++
				if fake.lookup == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if strings.HasSuffix(strings.TrimSpace(query), "| stats row_min(_time) as "+censusRowField) {
					// The oldest failing row (jsonOldest), as VictoriaLogs answers row_min: one row, its fields packed.
					oldest := ""
					if fake.line != "" && fake.lookup != 2 {
						oldest = strings.TrimSpace(string(row(nil)))
					}
					b, _ := json.Marshal(map[string]string{censusRowField: oldest})
					_, _ = w.Write(append(b, '\n'))
					return
				}
				if fake.lookup == 2 {
					_, _ = w.Write([]byte("not json\n"))
					_, _ = w.Write(row(map[string]string{"_time": fake.at.Add(-24 * time.Hour).UTC().Format(time.RFC3339Nano)}))
				}
				if fake.line != "" {
					_, _ = w.Write(row(nil))
				}
				return
			}
			if strings.Contains(query, "| limit ") && fake.line != "" {
				extra := map[string]string{}
				if strings.Contains(query, jsonErrorField) {
					extra[jsonErrorField] = "1"
				}
				_, _ = w.Write(row(extra))
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (f *jsonMarkFakeVL) snapshot() (calls []string, lookups int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...), f.lookups
}

// End to end through the handlers, on the stats route (step equal to the range) and the raw-row route (an instant
// query): a metric whose lines all parse sends its reads with the mark and nothing else, and a repeat sends the same
// reads; a line Loki's JSON parser rejects costs one lookup and answers
// Loki's 400 text, again on a repeat (an error is never cached); a mark Loki parses (`{ }`) costs a
// lookup and the stats answer read again unmarked, with the metric's own values; a lookup VictoriaLogs does not
// answer answers Loki's failed-backend 500, never a cached 200.
//
// conformance: semantics/json-parser-error-under-wrappers, semantics/pipeline-error-text-parity, status-400, loki_api_v1_query_range, loki_api_v1_query
func TestJSONParserErrorCheckHandlers(t *testing.T) {
	at := time.Unix(1700000000, 0)
	bad := at.Add(3*time.Minute + 7*time.Second)
	const query = `sort(rate({app="pay"} | json [1m]))`
	rangeReq := func() *http.Request {
		v := url.Values{"query": {query}, "start": {strconv.FormatInt(at.UnixNano(), 10)}, "end": {strconv.FormatInt(at.Add(10*time.Minute).UnixNano(), 10)}, "step": {"60"}}
		return httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil)
	}
	instantReq := func() *http.Request {
		v := url.Values{"query": {query}, "time": {strconv.FormatInt(bad.Add(30*time.Second).UnixNano(), 10)}}
		return httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?"+v.Encode(), nil)
	}
	serve := func(p *Proxy, req *http.Request) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		if strings.Contains(req.URL.Path, "query_range") {
			p.handleQueryRange(rec, req)
		} else {
			p.handleQuery(rec, req)
		}
		return rec
	}
	for _, route := range []struct {
		name string
		req  func() *http.Request
	}{{"stats", rangeReq}, {"raw rows", instantReq}} {
		t.Run(route.name+" clean", func(t *testing.T) {
			fake := &jsonMarkFakeVL{at: bad}
			p := newTestProxy(t, newJSONMarkFakeVL(t, fake).URL)
			first := serve(p, route.req())
			if first.Code != http.StatusOK {
				t.Fatalf("status %d: %s", first.Code, first.Body.String())
			}
			calls, lookups := fake.snapshot()
			if lookups != 0 || len(calls) == 0 {
				t.Fatalf("%d lookups, calls %q", lookups, calls)
			}
			for _, c := range calls {
				// Every read that unpacks the line carries the mark; the level-presence probe reads stored fields
				// and the line's text, not its JSON.
				if strings.Contains(c, "unpack_json") && !strings.Contains(c, jsonValidField) {
					t.Errorf("an unmarked read: %s", c)
				}
			}
			if again := serve(p, route.req()); again.Code != http.StatusOK || again.Body.String() != first.Body.String() {
				t.Errorf("repeat: %d %s", again.Code, again.Body.String())
			}
			// The repeat sends what the first request sent and nothing more (the route keeps no response for it
			// on main either): the mark adds no request on either.
			repeat, lookups := fake.snapshot()
			if lookups != 0 || len(repeat) > 2*len(calls) {
				t.Fatalf("repeat: %d lookups, calls %q", lookups, repeat)
			}
			for i, c := range repeat[len(calls):] {
				if c != calls[i] {
					t.Errorf("the repeat sent %s, the first request %s", c, calls[i])
				}
			}
		})
		t.Run(route.name+" Loki fails", func(t *testing.T) {
			fake := &jsonMarkFakeVL{at: bad, line: "plain text line"}
			p := newTestProxy(t, newJSONMarkFakeVL(t, fake).URL)
			for i := 1; i <= 2; i++ {
				rec := serve(p, route.req())
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
				}
				text := rec.Body.String()
				if !strings.HasPrefix(text, `pipeline error: 'JSONParserErr' for series: '{__error__="JSONParserErr", __error_details__="`) || !strings.Contains(text, `app="pay"`) {
					t.Errorf("text %q", text)
				}
				// A raw row's instant is read by the page alone; a stats bucket's span by its oldest-row read and the
				// page of that row's instant.
				want := 2 * i
				if strings.HasPrefix(route.name, "raw") {
					want = i
				}
				if _, lookups := fake.snapshot(); lookups != want {
					t.Errorf("request %d: %d lookup reads, want %d (an error is not cached)", i, lookups, want)
				}
			}
		})
		t.Run(route.name+" VictoriaLogs fails the lookup", func(t *testing.T) {
			fake := &jsonMarkFakeVL{at: bad, line: "plain text line", lookup: 1}
			p := newTestProxy(t, newJSONMarkFakeVL(t, fake).URL)
			for i := 1; i <= 2; i++ {
				if rec := serve(p, route.req()); rec.Code != http.StatusInternalServerError {
					t.Fatalf("request %d: status %d: %s", i, rec.Code, rec.Body.String())
				}
			}
			if _, lookups := fake.snapshot(); lookups < 2 {
				t.Errorf("%d lookups: the failed answer was cached", lookups)
			}
		})
	}
	t.Run("stats mark Loki parses", func(t *testing.T) {
		clean := &jsonMarkFakeVL{at: bad}
		want := serve(newTestProxy(t, newJSONMarkFakeVL(t, clean).URL), rangeReq())
		fake := &jsonMarkFakeVL{at: bad, line: `{ }`}
		p := newTestProxy(t, newJSONMarkFakeVL(t, fake).URL)
		got := serve(p, rangeReq())
		if got.Code != http.StatusOK || got.Body.String() != want.Body.String() {
			t.Fatalf("status %d: %s\nwant %s", got.Code, got.Body.String(), want.Body.String())
		}
		calls, lookups := fake.snapshot()
		marked, unmarked := 0, 0
		for _, c := range calls {
			if !strings.HasPrefix(c, "/select/logsql/stats_query") {
				continue
			}
			if strings.Contains(c, jsonValidField) {
				marked++
			} else {
				unmarked++
			}
		}
		// Each marked stats read (the metric's, and the level derivation's read of a stream without a level label)
		// is read again unmarked once; the lookup of their shared span is sent once: its oldest-row read, which a line
		// Loki parses decides nothing on, and one page.
		if lookups != 2 || marked == 0 || unmarked != marked {
			t.Errorf("%d lookup reads, %d marked and %d unmarked reads, want 2 lookup reads and one unmarked read per marked one: %q", lookups, marked, unmarked, calls)
		}
	})
}

// The lookup budget is the request's: marks in many buckets that Loki parses cost eight lookups, and the answer is
// sent without being kept. A lookup that answers rows the window does not hold reads past them. A binary operation
// of two checked operands, an unwrap operand beside a JSON one and a nan-only unwrap check join one check.
//
// conformance: semantics/json-parser-error-under-wrappers, loki_api_v1_query_range
func TestJSONParserErrorCheckBudgetAndShapes(t *testing.T) {
	at := time.Unix(1700000000, 0)
	bad := at.Add(3*time.Minute + 7*time.Second)
	rangeReq := func(q string) *http.Request {
		v := url.Values{"query": {q}, "start": {strconv.FormatInt(at.UnixNano(), 10)}, "end": {strconv.FormatInt(at.Add(20*time.Minute).UnixNano(), 10)}, "step": {"60"}}
		return httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil)
	}
	serve := func(p *Proxy, req *http.Request) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		p.handleQueryRange(rec, req)
		return rec
	}
	t.Run("budget", func(t *testing.T) {
		fake := &jsonMarkFakeVL{at: bad, line: `{ }`, buckets: 12}
		p := newTestProxy(t, newJSONMarkFakeVL(t, fake).URL)
		for i := 1; i <= 2; i++ {
			if rec := serve(p, rangeReq(`sort(rate({app="pay"} | json [1m]))`)); rec.Code != http.StatusOK {
				t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
			// Each lookup of the budget is its oldest-row read, which a line Loki parses decides nothing on, and one page.
			if _, lookups := fake.snapshot(); lookups != 2*i*DefaultJSONErrorCheckMaxLookups {
				t.Fatalf("request %d: %d lookup reads, want two per lookup of the budget %d per request (an uncertain answer is not cached)", i, lookups, DefaultJSONErrorCheckMaxLookups)
			}
		}
	})
	t.Run("lookup reads past rows outside the window", func(t *testing.T) {
		fake := &jsonMarkFakeVL{at: bad, line: "plain text line", lookup: 2}
		p := newTestProxy(t, newJSONMarkFakeVL(t, fake).URL)
		if rec := serve(p, rangeReq(`sort(rate({app="pay"} | json [1m]))`)); rec.Code != http.StatusBadRequest {
			t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
	})
	for _, q := range []string{
		`sort(rate({app="pay"} | JSON [1m]))`,
		`sort(sum by (detected_level) (count_over_time({app="pay"} | json [1m])))`,
		`max by (detected_level) (rate({app="pay"} | json [1m]))`,
		`rate({app="pay"} | json [1m]) + rate({app="pay"} | json [1m])`,
		`sum by (app) (sum_over_time({app="pay"} | logfmt | unwrap n [1m])) + sum by (app) (rate({app="pay"} | json [1m]))`,
		`sum by (app) (sum_over_time({app="pay"} | logfmt | unwrap n | __error__="" [1m])) + sum by (app) (rate({app="pay"} | json [1m]))`,
	} {
		t.Run(q, func(t *testing.T) {
			fake := &jsonMarkFakeVL{at: bad, line: "plain text line"}
			p := newTestProxy(t, newJSONMarkFakeVL(t, fake).URL)
			rec := serve(p, rangeReq(q))
			if rec.Code != http.StatusBadRequest || !strings.HasPrefix(rec.Body.String(), `pipeline error: 'JSONParserErr'`) {
				t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
		})
	}
}

// The memo of marked texts starts over when full, and keeps the stats and raw-row forms apart.
//
// conformance: semantics/json-parser-error-under-wrappers
func TestJSONMarkMemo(t *testing.T) {
	m := &jsonMarkMemo{entries: map[string]jsonMarkedText{}, max: 2}
	calls := 0
	mark := func(q string) (string, bool) { calls++; return q + "!", true }
	for _, q := range []string{"a", "b", "a", "c", "a"} {
		if got, ok := m.mark(q, false, "", mark); !ok || got != q+"!" {
			t.Fatalf("%s: %q %v", q, got, ok)
		}
	}
	if calls != 4 {
		t.Errorf("%d marks, want 4 (a, b, c, then a again after the memo started over)", calls)
	}
	if _, _ = m.mark("a", true, "", mark); calls != 5 {
		t.Errorf("the raw-row form shared the stats form's entry")
	}
	// A level derivation's read is several KiB: it is remembered too, within the byte budget; a text above
	// DefaultJSONErrorCheckMemoMaxTextBytes is marked each time, and a memo whose texts would pass maxBytes starts over.
	long := strings.Repeat("x", 8<<10)
	m = &jsonMarkMemo{entries: map[string]jsonMarkedText{}, max: 100, maxBytes: 40 << 10}
	calls = 0
	for i := 0; i < 3; i++ {
		m.mark(long, false, "", mark)
	}
	if calls != 1 {
		t.Errorf("an 8 KiB text marked %d times, want once", calls)
	}
	huge := strings.Repeat("y", DefaultJSONErrorCheckMemoMaxTextBytes+1)
	m.mark(huge, false, "", mark)
	m.mark(huge, false, "", mark)
	if calls != 3 {
		t.Errorf("a text above DefaultJSONErrorCheckMemoMaxTextBytes marked %d times in all, want 3 (it is not kept)", calls)
	}
	other := strings.Repeat("z", 16<<10)
	m.mark(other, false, "", mark) // 16 KiB + its mark: the budget of 40 KiB passes, the memo starts over
	m.mark(long, false, "", mark)
	if calls != 5 || m.bytes > m.maxBytes {
		t.Errorf("calls %d, bytes %d of %d: the memo did not start over at its byte budget", calls, m.bytes, m.maxBytes)
	}
}

// A raw-row read that meets a line Loki's JSON parser rejects ends at that line: the check answers Loki's 400 and
// the rest of the read is never taken (main read every row first: the buffered-body limit of a large window ended
// the read with a 500 where Loki answers its 400, and the answer waited for the whole body). A mark Loki parses
// (`{ }`) does not end it: the read goes on to the failing line behind it, and the answer is the same 400.
//
// conformance: semantics/json-parser-error-fail-fast, semantics/json-parser-error-under-wrappers
func TestJSONParserErrorEndsRawRowReadAtFirstFailingLine(t *testing.T) {
	const query = `stddev(count_over_time({app="pay"} | json [1m]))`
	at := time.Unix(1700000000, 0)
	for _, tc := range []struct {
		name string
		// firstLine is the line of the first marked row: a failing line, or one Loki parses.
		firstLine string
	}{
		{"failing line first", "level=info msg=plain"},
		{"parsed mark first", "{ }"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const rows = 40000
			var mu sync.Mutex
			written, lookups := 0, 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				q := r.Form.Get("query")
				row := func(i int, msg string, marked bool) []byte {
					out := map[string]string{"_time": at.Add(time.Duration(i) * time.Millisecond).UTC().Format(time.RFC3339Nano), "_stream": `{app="pay"}`, "app": "pay", "_msg": msg}
					if marked {
						out[jsonErrorField] = "1"
					}
					b, _ := json.Marshal(out)
					return append(b, '\n')
				}
				switch {
				case r.URL.Path == "/select/logsql/query" && strings.Contains(q, "| filter NOT "+jsonValidField+":*"):
					mu.Lock()
					lookups++
					mu.Unlock()
					// The lookup answers the stored row at the start of the marked span.
					if from, err := time.Parse(time.RFC3339Nano, r.Form.Get("start")); err == nil {
						i := int(from.Sub(at) / time.Millisecond)
						msg := tc.firstLine
						if i == 3 {
							msg = "level=info msg=later"
						}
						if i == 0 || i == 3 {
							_, _ = w.Write(row(i, msg, false))
						}
					}
				case r.URL.Path == "/select/logsql/query" && strings.Contains(q, "| limit "):
					for i := 0; i < rows; i++ {
						msg, marked := `{"a":1}`, false
						switch i {
						case 0:
							msg, marked = tc.firstLine, true
						case 3:
							msg, marked = "level=info msg=later", true
						}
						b := row(i, msg, marked)
						if _, err := w.Write(b); err != nil {
							return
						}
						mu.Lock()
						written += len(b)
						mu.Unlock()
						if i%256 == 0 {
							w.(http.Flusher).Flush()
						}
					}
				}
			}))
			t.Cleanup(srv.Close)
			p := newTestProxy(t, srv.URL)
			v := url.Values{"query": {query}, "time": {strconv.FormatInt(at.Add(30*time.Second).UnixNano(), 10)}}
			serve := func() (int, string) {
				rec := httptest.NewRecorder()
				p.handleQuery(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?"+v.Encode(), nil))
				return rec.Code, rec.Body.String()
			}
			if code, body := serve(); code != http.StatusBadRequest || !strings.Contains(body, "JSONParserErr") {
				t.Fatalf("status %d: %s", code, body)
			}
			mu.Lock()
			if full := rows * 120; written > full/4 {
				t.Errorf("the read took %d of about %d bytes: it must end at the first failing line", written, full)
			}
			if lookups == 0 || lookups > DefaultJSONErrorCheckMaxLookups {
				t.Errorf("%d lookups, want 1 to %d", lookups, DefaultJSONErrorCheckMaxLookups)
			}
			mu.Unlock()
			// An error is never cached or shared as an answer: a repeat and concurrent identical requests each
			// answer Loki's 400.
			var wg sync.WaitGroup
			answers := make([]int, 5)
			for i := range answers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					answers[i], _ = serve()
				}()
			}
			wg.Wait()
			for i, code := range answers {
				if code != http.StatusBadRequest {
					t.Errorf("repeat %d answered %d, want 400", i, code)
				}
			}
		})
	}
}

// A filter after a label_format reads the lookup on while a full page holds no failing row it keeps, and a page that
// ends inside one instant does not skip the rest of that instant: eight dropped rows fill the first page, the last of
// them at the instant the kept failing row shares, so the next page starts at that instant again and finds it (Loki
// answers 400). Without the kept row every page is dropped and the metric answers.
//
// conformance: semantics/parser-error-label-filter-after-format
func TestJSONErrorLookupPagesAtTiedInstant(t *testing.T) {
	at := time.Unix(1700000000, 0)
	bad := at.Add(3*time.Minute + 7*time.Second)
	tied := bad.Add(10 * time.Second)
	var rows []censusRow
	for i := 0; i < 7; i++ {
		rows = append(rows, censusRow{ts: bad.Add(time.Duration(i) * time.Second), app: "drop", line: "plain text line"})
	}
	rows = append(rows, censusRow{ts: tied, app: "drop", line: "plain text line"}, censusRow{ts: tied, app: "drop", line: "plain text line"})
	for _, tc := range []struct {
		name string
		kept bool
		want int
	}{{"kept failing row at the tied instant", true, http.StatusBadRequest}, {"every failing row dropped", false, http.StatusOK}} {
		t.Run(tc.name, func(t *testing.T) {
			stored := append([]censusRow(nil), rows...)
			if tc.kept {
				stored = append(stored, censusRow{ts: tied, app: "keep", line: "plain text line"})
			}
			// A template that reads the whole label map: the census refuses to group, so the lookup pages past the
			// tied instant.
			v := censusVL{rows: stored, at: bad}
			p := newTestProxy(t, v.serve(t))
			rec := censusQueryRange(p, `sum by (x) (count_over_time({app=~".+"} | json | label_format x="{{ index . \"app\" }}" | x="keep" [1m]))`, at)
			if rec.Code != tc.want {
				t.Fatalf("status %d (%d lookup pages), want %d: %s", rec.Code, v.count("page"), tc.want, rec.Body.String())
			}
			if tc.kept && !strings.Contains(rec.Body.String(), `x="keep"`) {
				t.Errorf("the error names %s, want the kept row's series", rec.Body.String())
			}
			if v.count("page") < 2 || v.count("names") != 0 {
				t.Errorf("reads %v, want the full first page read on and no census", v.reads)
			}
		})
	}
}

// censusRow is one stored line of censusVL: a line VictoriaLogs cannot parse as one JSON object.
type censusRow struct {
	ts   time.Time
	app  string
	line string
}

// censusVL plays VictoriaLogs for the JSON parser error check's lookups and census (jsonCensus): a lookup page, the
// field names, the groups (row_min of each) and the lines that open an object, of rows that all fail to parse; every
// other read goes to a jsonMarkFakeVL whose marked bucket is at.
type censusVL struct {
	inner *jsonMarkFakeVL
	rows  []censusRow
	at    time.Time
	mu    sync.Mutex
	reads []string
}

var (
	censusLimitRe   = regexp.MustCompile(`\| limit (\d+)`)
	censusGroupByRe = regexp.MustCompile(`\| stats by \(([^)]*)\) row_min\(_time\) as ` + censusRowField)
	censusObjectRe  = regexp.MustCompile(`^[ \t\r\n]*\{`)
)

func (v *censusVL) count(kind string) int {
	v.mu.Lock()
	defer v.mu.Unlock()
	n := 0
	for _, r := range v.reads {
		if r == kind {
			n++
		}
	}
	return n
}

func (v *censusVL) serve(t *testing.T) string {
	t.Helper()
	v.inner = &jsonMarkFakeVL{at: v.at, line: "plain text line"}
	inner := newJSONMarkFakeVL(t, v.inner)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		query := r.Form.Get("query")
		if r.URL.Path != "/select/logsql/query" || !strings.Contains(query, "| filter NOT "+jsonValidField+":*") {
			req, _ := http.NewRequestWithContext(r.Context(), r.Method, inner.URL+r.URL.RequestURI(), strings.NewReader(r.Form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
			return
		}
		start, _ := time.Parse(time.RFC3339Nano, r.Form.Get("start"))
		limit := 1 << 30
		if m := censusLimitRe.FindStringSubmatch(query); m != nil {
			limit, _ = strconv.Atoi(m[1])
		}
		objects := strings.Contains(query, "AND _msg:~")
		nonObjects := strings.Contains(query, "AND NOT _msg:~")
		var sel []map[string]string
		rows := append([]censusRow(nil), v.rows...)
		sort.SliceStable(rows, func(a, b int) bool { return rows[a].ts.Before(rows[b].ts) })
		for _, s := range rows {
			if s.ts.Before(start) || objects && !censusObjectRe.MatchString(s.line) || nonObjects && censusObjectRe.MatchString(s.line) {
				continue
			}
			sel = append(sel, map[string]string{"_time": s.ts.UTC().Format(time.RFC3339Nano), "_stream": `{app="` + s.app + `"}`, "app": s.app, "_msg": s.line})
		}
		kind := "page"
		var out []map[string]string
		switch m := censusGroupByRe.FindStringSubmatch(query); {
		case strings.HasSuffix(strings.TrimSpace(query), "| stats row_min(_time) as "+censusRowField):
			kind = "oldest"
			oldest := map[string]string{censusRowField: ""}
			if len(sel) > 0 {
				pick := sel[0]
				for _, row := range sel[1:] {
					if row["_time"] == pick["_time"] {
						pick = row // the stats read returns any row of the oldest instant: here the last one
					}
				}
				packed, _ := json.Marshal(pick)
				oldest[censusRowField] = string(packed)
			}
			out = []map[string]string{oldest}
		case strings.Contains(query, "| fields _time | limit "):
			kind = "probe"
			for _, row := range sel {
				out = append(out, map[string]string{"_time": row["_time"]})
			}
		case strings.HasSuffix(strings.TrimSpace(query), "| field_names"):
			kind = "names"
			out = []map[string]string{{"name": "_msg", "hits": "1"}, {"name": "_stream", "hits": "1"}, {"name": "_time", "hits": "1"}, {"name": "app", "hits": "1"}}
			if len(sel) == 0 {
				out = nil
			}
		case m != nil:
			kind = "groups"
			by := strings.Split(m[1], ", ")
			seen := map[string]bool{}
			for _, row := range sel { // oldest first: the first row of a group is its row_min
				var key strings.Builder
				for _, f := range by {
					key.WriteString(row[f] + "\x00")
				}
				if seen[key.String()] {
					continue
				}
				seen[key.String()] = true
				packed, _ := json.Marshal(row)
				group := map[string]string{censusRowField: string(packed)}
				for _, f := range by {
					group[f] = row[f]
				}
				out = append(out, group)
			}
		default:
			if objects {
				kind = "objects"
			}
			out = sel
		}
		v.mu.Lock()
		v.reads = append(v.reads, kind)
		v.mu.Unlock()
		for _, row := range out {
			if limit == 0 {
				break
			}
			limit--
			b, _ := json.Marshal(row)
			_, _ = w.Write(append(b, '\n'))
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func censusQueryRange(p *Proxy, query string, at time.Time) *httptest.ResponseRecorder {
	v := url.Values{"query": {query}, "start": {strconv.FormatInt(at.UnixNano(), 10)}, "end": {strconv.FormatInt(at.Add(10*time.Minute).UnixNano(), 10)}, "step": {"60"}}
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil))
	return rec
}

// TestJSONErrorCensusDecidesWithoutPaging: once a lookup page holds no failing line the pipeline keeps, the census
// decides on every failing line of the span in three reads (field names, groups, cut objects) instead of a page per
// eight lines: a filter that drops every failing line answers 200, one that keeps the latest failing line (a line
// with no object, or a cut object) fails on it, and more groups than -json-error-check-census-rows leave the marks
// unconfirmed as before the census (a fallback, no error of the bound's own). TestJSONErrorCensusReads holds the shapes the census refuses (they page as before).
func TestJSONErrorCensusDecidesWithoutPaging(t *testing.T) {
	at := time.Unix(1700000000, 0)
	bad := at.Add(3*time.Minute + 7*time.Second)
	var dropped []censusRow
	for i := 0; i < 40; i++ {
		dropped = append(dropped, censusRow{ts: bad.Add(time.Duration(i) * time.Second), app: "drop", line: "plain text line"})
	}
	late := bad.Add(5 * time.Minute)
	const keep = `sum by (x) (count_over_time({app=~".+"} | json | label_format x="{{ .app | ToUpper }}" | x="KEEP" [1m]))`
	for _, tc := range []struct {
		name  string
		query string
		extra []censusRow
		bound int
		want  int
		names string
		reads map[string]int
	}{
		{name: "every failing line dropped", query: keep, want: http.StatusOK, reads: map[string]int{"oldest": 1, "probe": 1, "page": 1, "names": 1, "groups": 1, "objects": 1}},
		{name: "the latest line kept", query: keep, extra: []censusRow{{ts: late, app: "keep", line: "another plain line"}}, want: http.StatusBadRequest, names: `x="KEEP"`, reads: map[string]int{"oldest": 1, "probe": 1, "page": 1, "names": 1, "groups": 1}},
		{name: "a cut object kept", query: keep, extra: []censusRow{{ts: late, app: "keep", line: ` {"app":"keep","method":"GE`}}, want: http.StatusBadRequest, names: `x="KEEP"`, reads: map[string]int{"oldest": 1, "probe": 1, "page": 1, "names": 1, "groups": 1, "objects": 1}},
		// The oldest failing line kept: one row_min read decides, with no page and no census.
		{name: "the oldest line kept", query: keep, extra: []censusRow{{ts: bad.Add(-time.Second), app: "keep", line: "the first plain line"}}, want: http.StatusBadRequest, names: `x="KEEP"`, reads: map[string]int{"oldest": 1, "probe": 0, "page": 1, "names": 0, "groups": 0, "objects": 0}},
		// Two kept lines of one instant: the stats read returns either, the page of that instant picks as a lookup does.
		{name: "a tie at the oldest instant", query: keep, extra: []censusRow{{ts: bad.Add(-time.Second), app: "keep", line: "the first plain line"}, {ts: bad.Add(-time.Second), app: "Keep", line: "the second plain line"}}, want: http.StatusBadRequest, names: `app="keep"`, reads: map[string]int{"oldest": 1, "probe": 0, "page": 1, "names": 0, "groups": 0, "objects": 0}},
		// More cut objects than the bound: one read that stops past the bound decides the fallback, before any page or
		// census read (the template route answers its prefix's error, as without the census).
		{name: "objects over the bound", query: keep, bound: 3, extra: []censusRow{{ts: late, app: "drop", line: `{"app":"drop","m":1`}, {ts: late.Add(time.Second), app: "drop", line: `{"app":"drop","m":2`}, {ts: late.Add(2 * time.Second), app: "drop", line: `{"app":"drop","m":3`}, {ts: late.Add(3 * time.Second), app: "drop", line: `{"app":"drop","m":4`}}, want: http.StatusBadRequest, names: "JSONParserErr", reads: map[string]int{"oldest": 1, "probe": 1, "page": 0, "names": 0, "groups": 0, "objects": 0}},
		// Over the bound the marks stay unconfirmed, as before the census: this template route answers its prefix's
		// pipeline error as it did (the JSON route answers without the error), never an error of the bound's own.
		{name: "groups over the bound", query: keep, bound: 1, extra: []censusRow{{ts: late, app: "other", line: "x"}}, want: http.StatusBadRequest, names: "JSONParserErr"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := censusVL{rows: append(append([]censusRow(nil), dropped...), tc.extra...), at: bad}
			p := newTestProxy(t, v.serve(t))
			if tc.bound > 0 {
				p.execLimits.JSONErrorCheckCensusRows = tc.bound
			}
			rec := censusQueryRange(p, tc.query, at)
			if rec.Code != tc.want {
				t.Fatalf("status %d (reads %v), want %d: %s", rec.Code, v.reads, tc.want, rec.Body.String())
			}
			if tc.names != "" && !strings.Contains(rec.Body.String(), tc.names) {
				t.Errorf("the answer %s does not name %s", rec.Body.String(), tc.names)
			}
			if hits := limitHitsByOutcome(t, p); (tc.bound > 0) != (hits["fallback"] == 1) || hits["answered"] != 0 {
				t.Errorf("limit hits %v, want one fallback hit only over the bound", hits)
			}
			if strings.Contains(rec.Body.String(), "limit reached") {
				t.Errorf("the census bound answered an error of its own: %s", rec.Body.String())
			}
			for kind, want := range tc.reads {
				if got := v.count(kind); got != want {
					t.Errorf("%d %s reads, want %d (reads %v)", got, kind, want, v.reads)
				}
			}
		})
	}
}

// TestJSONEarlyOldestDecidesBeforeTheStatsRead: on a range of at least -backend-heavy-query-min-range, the oldest
// failing row of the first window is read beside the metric's stats read (startJSONEarlyOldest). When Loki fails on
// it, the request answers Loki's 400 at once and stops the stats read, which here would take seconds; a clean range
// answers the metric's 200 after the same early read, which found no failing row.
// slowStatsJSONMarkFakeVL serves fake; with slow, its stats reads answer only after 5 s (or when cancelled).
func slowStatsJSONMarkFakeVL(t *testing.T, fake *jsonMarkFakeVL, slow bool) string {
	t.Helper()
	inner := newJSONMarkFakeVL(t, fake)
	outer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if slow && strings.HasPrefix(r.URL.Path, "/select/logsql/stats_query") {
			select {
			case <-time.After(5 * time.Second):
			case <-r.Context().Done():
				return
			}
		}
		body, _ := io.ReadAll(r.Body)
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, inner.URL+r.URL.RequestURI(), strings.NewReader(string(body)))
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(outer.Close)
	return outer.URL
}

// The early read's error is written before the metric's read is stopped, so the stopped read's own failure is not
// the request's: the error cache holds Loki's error and a repeat answers it without a VictoriaLogs call.
func TestJSONEarlyOldestErrorIsHeld(t *testing.T) {
	at := time.Unix(1700000000, 0)
	start := at.Add(30 * time.Second)
	fake := &jsonMarkFakeVL{at: at, line: "plain text line"}
	p, h := newFlightProxy(t, slowStatsJSONMarkFakeVL(t, fake, true), nil)
	p.backendHeavyQueryMinRange = 6 * time.Hour
	v := url.Values{"query": {`sort(rate({app="pay"} | json [1m]))`}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(start.Add(7*time.Hour).UnixNano(), 10)}, "step": {"60"}}
	send := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", "team-a")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	began := time.Now()
	first := send()
	if first.Code != http.StatusBadRequest {
		t.Fatalf("status %d, want 400: %s", first.Code, first.Body.String())
	}
	if took := time.Since(began); took > 3*time.Second {
		t.Errorf("answered in %v: the stats read was waited for", took)
	}
	before, _ := fake.snapshot()
	again := send()
	after, _ := fake.snapshot()
	if again.Code != http.StatusBadRequest || again.Body.String() != first.Body.String() {
		t.Fatalf("repeat %d %q, want the first answer %q", again.Code, again.Body.String(), first.Body.String())
	}
	if len(after) != len(before) {
		t.Errorf("the repeat read VictoriaLogs: %q", after[len(before):])
	}
}

// A request whose check decided a JSON parser error makes the next request of the same query and tenant send its
// early read at once; another query or tenant still waits jsonEarlyOldestDelay.
func TestJSONEarlyOldestAtOnceAfterARecentError(t *testing.T) {
	at := time.Unix(1700000000, 0)
	start := at.Add(30 * time.Second)
	const query = `sort(rate({app="pay"} | json [1m]))`
	fake := &jsonMarkFakeVL{at: at, line: "plain text line"}
	p, h := newFlightProxy(t, slowStatsJSONMarkFakeVL(t, fake, true), nil)
	p.backendHeavyQueryMinRange = 6 * time.Hour
	delay := func(q, tenant string) time.Duration {
		ctx := context.WithValue(context.Background(), orgIDKey, tenant)
		c := &unwrapCheck{query: q}
		return c.jsonEarlyDelay(ctx, p)
	}
	if d := delay(query, "team-a"); d != jsonEarlyOldestDelay {
		t.Fatalf("delay before an error %v", d)
	}
	v := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(start.Add(7*time.Hour).UnixNano(), 10)}, "step": {"60"}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "team-a")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status %d, want 400: %s", rec.Code, rec.Body.String())
	}
	if d := delay(query, "team-a"); d != 0 {
		t.Errorf("delay after the error %v, want 0", d)
	}
	if d := delay(`sort(rate({app="web"} | json [1m]))`, "team-a"); d != jsonEarlyOldestDelay {
		t.Errorf("another query's delay %v", d)
	}
	if d := delay(query, "team-b"); d != jsonEarlyOldestDelay {
		t.Errorf("another tenant's delay %v", d)
	}
}

func TestJSONEarlyOldestDecidesBeforeTheStatsRead(t *testing.T) {
	at := time.Unix(1700000000, 0)
	const query = `sort(rate({app="pay"} | json [1m]))`
	for _, tc := range []struct {
		name  string
		line  string
		want  int
		slow  bool
		early int
		held  bool
	}{
		{name: "the first window fails", line: "plain text line", want: http.StatusBadRequest, slow: true, early: 1},
		// A stats read that answers first without a mark (here at once, as from the proxy's window cache) stops the
		// early read before it is sent: no window holds a failing row. The early read's timer is held (it fires only
		// when the test fires it), so the stats read answers first however slow the run is.
		{name: "a clean range", line: "", want: http.StatusOK, held: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := at.Add(30 * time.Second) // the first window, (start-1m, start], holds the fake's line at `at`
			fake := &jsonMarkFakeVL{at: at, line: tc.line}
			p := newTestProxy(t, slowStatsJSONMarkFakeVL(t, fake, tc.slow))
			p.backendHeavyQueryMinRange = 6 * time.Hour
			var fire atomic.Pointer[func()]
			var stopped atomic.Bool
			if tc.held {
				p.jsonEarlyTimer = func(_ time.Duration, f func()) func() bool {
					fire.Store(&f)
					return func() bool { stopped.Store(true); return true }
				}
			}
			v := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(start.Add(7*time.Hour).UnixNano(), 10)}, "step": {"60"}}
			rec := httptest.NewRecorder()
			began := time.Now()
			p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil))
			took := time.Since(began)
			if rec.Code != tc.want {
				t.Fatalf("status %d, want %d: %s", rec.Code, tc.want, rec.Body.String())
			}
			if tc.want == http.StatusBadRequest {
				if !strings.HasPrefix(rec.Body.String(), `pipeline error: 'JSONParserErr' for series: '{__error__="JSONParserErr"`) || !strings.Contains(rec.Body.String(), `app="pay"`) {
					t.Errorf("text %q", rec.Body.String())
				}
				if took > 3*time.Second {
					t.Errorf("answered in %v: the stats read was waited for", took)
				}
			}
			if tc.held {
				f := fire.Load()
				if f == nil || !stopped.Load() {
					t.Fatalf("the early read's timer was not started (%v) or not stopped by the stats answer (%v)", f != nil, stopped.Load())
				}
				(*f)() // a timer that fires after its stop sends nothing
			}
			calls, _ := fake.snapshot()
			early := 0
			for _, c := range calls {
				if strings.HasSuffix(c, "| stats row_min(_time) as "+censusRowField) {
					early++
				}
			}
			if early != tc.early {
				t.Errorf("%d oldest-row reads, want %d: %q", early, tc.early, calls)
			}
		})
	}
}

// conformance: semantics/json-parser-error-fail-fast, quality/pipeline-error-series-chosen-at-random, semantics/pipeline-error-text-parity
func TestJSONRawMarkNamesFirstFailingStep(t *testing.T) {
	const query = `stddev(count_over_time({app="pay"} | json [5m]))`
	start := time.Unix(1700000000, 0)
	stamp := func(at time.Time) string { return at.UTC().Format(time.RFC3339Nano) }
	early, late := start.Add(-time.Minute), start.Add(3*time.Minute)
	row := func(at time.Time, pod string, marked bool) string {
		fields := map[string]string{"_time": stamp(at), "_stream": `{app="pay",pod="` + pod + `"}`, "app": "pay", "pod": pod, "_msg": "not json"}
		if marked {
			fields[jsonErrorField] = "1"
		}
		b, _ := json.Marshal(fields)
		return string(b)
	}
	var lookups atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/query" {
			return
		}
		_ = r.ParseForm()
		q := r.Form.Get("query")
		if !strings.Contains(q, "| filter NOT "+jsonValidField+":*") {
			// A raw read is unordered. The later stream happens to arrive first.
			_, _ = io.WriteString(w, row(late, "late", true)+"\n"+row(early, "early", true)+"\n")
			return
		}
		lookups.Add(1)
		from, _ := time.Parse(time.RFC3339Nano, r.Form.Get("start"))
		to, _ := time.Parse(time.RFC3339Nano, r.Form.Get("end"))
		answer := ""
		for _, x := range []struct {
			at  time.Time
			pod string
		}{{early, "early"}, {late, "late"}} {
			if !x.at.Before(from) && x.at.Before(to) {
				answer = row(x.at, x.pod, false)
				break
			}
		}
		if strings.Contains(q, "row_min(_time)") {
			_ = json.NewEncoder(w).Encode(map[string]string{censusRowField: answer})
		} else if answer != "" {
			_, _ = io.WriteString(w, answer+"\n")
		}
	}))
	defer srv.Close()
	p := newTestProxy(t, srv.URL)
	v := url.Values{"query": {query}, "start": {stamp(start)}, "end": {stamp(start.Add(time.Hour))}, "step": {"5"}}
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil))
	if n := lookups.Load(); n != 1 {
		t.Fatalf("want one confirmation of the early pod, got %d", n)
	}
	if rec.Code != 400 || !strings.Contains(rec.Body.String(), `pod="early"`) {
		t.Fatalf("want the first step error, got %d %s", rec.Code, rec.Body.String())
	}
}
