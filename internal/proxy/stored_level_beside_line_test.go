package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"

	fj "github.com/valyala/fastjson"
)

// Rows of a JSON line holding a level key beside a stored level field:
//   - record: a pipeline stores the record's attributes (attr.itemID,
//     code.line.number) and its level beside the line, the way Loki holds a
//     line with structured metadata; Loki shows level;
//   - projected: only the level is copied from the line (Loki holds the line
//     alone and shows no level);
//   - copied: every key of the line is copied into fields (likewise).
const (
	besideLineRecordRow = `{"_time":"2026-10-01T17:21:14Z","_msg":"{\"level\":\"warn\",\"msg\":\"request accepted\",\"seq\":\"7\"}",` +
		`"_stream":"{app=\"rec\"}","app":"rec","level":"warn","attr.itemID":"it-07","code.line.number":"101"}`
	besideLineProjectedRow = `{"_time":"2026-10-01T17:21:14Z","_msg":"{\"level\":\"warn\",\"msg\":\"request accepted\"}",` +
		`"_stream":"{app=\"proj\"}","app":"proj","level":"warn"}`
	besideLineCopiedRow = `{"_time":"2026-10-01T17:21:14Z","_msg":"{\"level\":\"warn\",\"msg\":\"request accepted\"}",` +
		`"_stream":"{app=\"copy\"}","app":"copy","level":"warn","msg":"request accepted"}`
)

func besideLineBackend(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		q := r.Form.Get("query")
		row := besideLineCopiedRow
		switch {
		case strings.Contains(q, `"rec"`):
			row = besideLineRecordRow
		case strings.Contains(q, `"proj"`):
			row = besideLineProjectedRow
		}
		if r.URL.Path == "/select/logsql/query" {
			_, _ = w.Write([]byte(row + "\n"))
			return
		}
		_, _ = w.Write([]byte(`{"values":[]}`))
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// A stored level beside a JSON line that holds a level key is the record's
// structured metadata when the row also stores fields that are no keys of the
// line (a pipeline writing the record's attributes beside the line): it shows
// in the log answer, with and without categorize-labels, on the buffered,
// streamed and windowed routes, and a filter on it keeps the line, as Loki
// answers the same record pushed as the line plus structured metadata. A level
// copied from the line alone, or with every other key of the line, stays
// hidden, as Loki holding the line alone shows no level.
//
// conformance: semantics/stored-level-hidden-beside-json-level-key, profiles/json-extraction-list-exposes-only-listed, loki_api_v1_query_range
func TestStoredLevelBesideJSONLevelKey(t *testing.T) {
	backend := besideLineBackend(t)
	for _, route := range []string{"buffered", "streamed", "windowed"} {
		p := lineFieldsProxy(t, backend, route)
		for _, tc := range []struct {
			app       string
			wantLevel bool
		}{
			{"rec", true},
			{"proj", false},
			{"copy", false},
		} {
			for _, categorize := range []bool{false, true} {
				rows := stageRows(t, p, `{app="`+tc.app+`"}`, categorize)
				if len(rows) != 1 {
					t.Fatalf("%s %s categorize=%v: %d rows", route, tc.app, categorize, len(rows))
				}
				shown := slices.Contains(rows[0].stream, "level") || slices.Contains(rows[0].sm, "level")
				if shown != tc.wantLevel {
					t.Errorf("%s %s categorize=%v: level shown %v, want %v: %+v", route, tc.app, categorize, shown, tc.wantLevel, rows[0])
				}
				if categorize && tc.wantLevel && !slices.Contains(rows[0].sm, "level") {
					t.Errorf("%s %s: level is not structured metadata: %+v", route, tc.app, rows[0])
				}
			}
			// A filter on the stored level keeps the line exactly when Loki shows the level.
			kept := len(stageRows(t, p, `{app="`+tc.app+`"} | level="warn"`, false))
			if want := map[bool]int{true: 1, false: 0}[tc.wantLevel]; kept != want {
				t.Errorf("%s %s | level=\"warn\": %d lines, want %d", route, tc.app, kept, want)
			}
		}
	}
}

// storesFieldsBesideLine reads only fields that are no keys of the line, no
// stream fields, no internal or level fields and no names the stages write.
//
// conformance: semantics/stored-level-hidden-beside-json-level-key
func TestStoresFieldsBesideLine(t *testing.T) {
	line := []byte(`{"level":"warn","msg":"m","obj":{"a":"b"},"o.k":"v"}`)
	stream := map[string]string{"app": "x"}
	keys := func(names ...string) func(func(string) bool) { return slices.Values(names) }
	e := &lineFieldExposure{}
	for _, tc := range []struct {
		fields []string
		want   bool
	}{
		{[]string{"_time", "_msg", "_stream", "app", "level", "detected_level", "msg"}, false},
		{[]string{"obj.a", "o.k"}, false},
		{[]string{"__lvp_window_phase", "__error__", "__lxsv_app"}, false},
		{[]string{"msg", "attr.itemID"}, true},
		{[]string{"code.line.number"}, true},
		{[]string{"attr"}, true},
	} {
		if got := e.storesFieldsBesideLine(line, keys(tc.fields...), stream); got != tc.want {
			t.Errorf("fields %v: %v, want %v", tc.fields, got, tc.want)
		}
		// The row-object reading answers the same, and so do the line keys built on it.
		obj := besideLineObject(t, tc.fields)
		if got := e.storesFieldsBesideLineFJ(line, obj, stream); got != tc.want {
			t.Errorf("fields %v: row object %v, want %v", tc.fields, got, tc.want)
		}
		if a, b := e.rowLineKeys(line, keys(tc.fields...), stream), e.rowLineKeysFJ(line, obj, stream); !maps.Equal(a, b) {
			t.Errorf("fields %v: line keys %v, row object %v", tc.fields, a, b)
		}
	}
	if e.storesFieldsBesideLineFJ([]byte("plain text"), besideLineObject(t, []string{"attr.x"}), stream) {
		t.Error("row object: a line that is no JSON object stores no field beside it")
	}
	if e.storesFieldsBesideLine([]byte("plain text"), keys("attr.x"), stream) {
		t.Error("a line that is no JSON object stores no field beside it")
	}
	if (*lineFieldExposure)(nil).storesFieldsBesideLine(line, keys("attr.x"), stream) {
		t.Error("no exposure reads no field")
	}
	declared := &lineFieldExposure{storedFieldsAreMetadata: true}
	if !declared.storesFieldsBesideLine(line, keys("msg"), stream) {
		t.Error("a declared structured-metadata store keeps the stored level as metadata whatever else the row holds")
	}
	if declared.storesFieldsBesideLine([]byte("plain text"), keys("attr.x"), stream) {
		t.Error("a line that is no JSON object stores no field beside it, declared or not")
	}
	written := &lineFieldExposure{names: exposedNames{namePos: map[string]int{"captured": 0}, n: 1}}
	if written.storesFieldsBesideLine(line, keys("captured"), stream) {
		t.Error("a name the stages write is no stored field")
	}
	// rowLineKeys drops level from a record row's line keys only.
	if keys := e.rowLineKeys(line, keys("attr.x"), stream); keys["msg"] || len(keys) != 3 {
		t.Errorf("record row line keys %v", keys)
	} else if _, ok := keys["level"]; ok {
		t.Errorf("record row keeps level: %v", keys)
	}
	if keys := e.rowLineKeys(line, keys("msg"), stream); len(keys) != 4 {
		t.Errorf("copied row line keys %v", keys)
	}
	// fjFieldNames stops when the consumer stops.
	var p fj.Parser
	row, err := p.Parse(`{"a":"1","b":"2","c":"3"}`)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for name := range fjFieldNames(row) {
		got = append(got, name)
		if len(got) == 2 {
			break
		}
	}
	if len(got) != 2 {
		t.Errorf("fjFieldNames yielded %v", got)
	}
	text, _ := p.Parse(`"text"`)
	if n := len(slices.Collect(fjFieldNames(text))); n != 0 {
		t.Errorf("a non-object row yielded %d names", n)
	}
}

// A bare-parser metric over a record row keeps the stored level as a series
// label, as Loki's series carry structured metadata; a row that copied the
// level from its line alone still leaves it out (the pinned projected rows).
//
// conformance: semantics/stored-level-hidden-beside-json-level-key, profiles/json-extraction-list-exposes-only-listed, loki_api_v1_query_range
func TestBareParserMetric_StoredLevelBesideLine(t *testing.T) {
	for _, tc := range []struct {
		name      string
		fields    map[string]string
		parser    string
		wantLevel string
	}{
		{"record, extraction list", map[string]string{"attr.itemID": "it-07"}, `json msg="msg"`, "info"},
		{"record, bare json", map[string]string{"attr.itemID": "it-07", "app": "projection"}, `json`, "info"},
		{"projected, extraction list", nil, `json msg="msg"`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := map[string]string{"_time": "1704067200000000000", "_stream": `{app="projection"}`,
				"_msg": `{"level":"info","msg":"hello"}`, "level": "info"}
			for k, v := range tc.fields {
				fields[k] = v
			}
			row, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			line := append(row, '\n')
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write(line)
			}))
			defer backend.Close()
			p := lineFieldsProxy(t, backend.URL, "buffered")
			baseQuery := `{app="projection"} | ` + tc.parser + ` | drop __error__`
			series, err := p.fetchBareParserMetricSeries(t.Context(),
				`count_over_time(`+baseQuery+` [1m])`,
				bareParserMetricCompatSpec{funcName: "count_over_time", baseQuery: baseQuery, rangeWindow: time.Minute},
				"1704067140000000000", "1704067260000000000")
			if err != nil || len(series) != 1 {
				t.Fatalf("series %+v %v", series, err)
			}
			if got := series[0].metric["level"]; got != tc.wantLevel {
				t.Errorf("level = %q, want %q: %+v", got, tc.wantLevel, series[0].metric)
			}
		})
	}
}

// hidesMetricRowLevel hides a range-metric row's stored level only when the
// line holds the key, no stream level exists and the row stores nothing
// beside its line.
//
// conformance: semantics/stored-level-hidden-beside-json-level-key
func TestHidesMetricRowLevel(t *testing.T) {
	e := &lineFieldExposure{}
	var p fj.Parser
	row := func(extra string) *fj.Value {
		v, err := p.Parse(`{"_msg":"{\"level\":\"warn\",\"msg\":\"m\"}","level":"warn"` + extra + `}`)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	for _, tc := range []struct {
		extra, level, stream string
		want                 bool
	}{
		{``, "warn", `{app="a"}`, true},
		// The window phase the proxy's own range-metric read adds is no field of the record.
		{`,"__lvp_window_phase":"22708499968"`, "warn", `{app="a"}`, true},
		{`,"attr.x":"1"`, "warn", `{app="a"}`, false},
		{``, "warn", `{app="a",level="warn"}`, false},
		{``, "", `{app="a"}`, false},
	} {
		if got := e.hidesMetricRowLevel(row(tc.extra), tc.level, tc.stream); got != tc.want {
			t.Errorf("extra %q level %q stream %s: %v, want %v", tc.extra, tc.level, tc.stream, got, tc.want)
		}
	}
	if (*lineFieldExposure)(nil).hidesMetricRowLevel(row(``), "warn", `{app="a"}`) {
		t.Error("no exposure hides no level")
	}
}

// besideLineObject is a VictoriaLogs row object holding the given field names.
func besideLineObject(t *testing.T, names []string) *fj.Object {
	t.Helper()
	fields := map[string]string{}
	for _, name := range names {
		fields[name] = "v"
	}
	raw, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	var p fj.Parser
	v, err := p.ParseBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	obj, err := v.Object()
	if err != nil {
		t.Fatal(err)
	}
	return obj
}

// besideLinePage is a VictoriaLogs page of n rows cycling through a record row (a field beside the line), a row
// that copied only its level from the line and a row that copied every key, each with a warn level, newest first.
func besideLinePage(n int, from time.Time) string {
	return besideLinePageEvery(n, from, 3)
}

// besideLinePageEvery is besideLinePage with one record row in every rows (at least 3): the others alternate between
// a row that copied only its level and one that copied every key of its line.
func besideLinePageEvery(n int, from time.Time, every int) string {
	var b strings.Builder
	for i := 0; i < n; i++ {
		ts := from.Add(-time.Duration(i) * time.Second).UTC().Format(time.RFC3339Nano)
		line := `{\"level\":\"warn\",\"msg\":\"request accepted\"}`
		kind := i % every
		if kind > 0 {
			kind = 1 + (kind-1)%2
		}
		switch kind {
		case 0:
			b.WriteString(`{"_time":"` + ts + `","_msg":"` + line + `","_stream":"{app=\"rec\"}","app":"rec","level":"warn","item_id":"it-1"}` + "\n")
		case 1:
			b.WriteString(`{"_time":"` + ts + `","_msg":"` + line + `","_stream":"{app=\"proj\"}","app":"proj","level":"warn"}` + "\n")
		default:
			b.WriteString(`{"_time":"` + ts + `","_msg":"` + line + `","_stream":"{app=\"copy\"}","app":"copy","level":"warn","msg":"request accepted"}` + "\n")
		}
	}
	return b.String()
}

// The refill of a level filter keeps exactly the rows the final classification keeps: a level the answer hides (a
// row that copied its level from the line alone, or with every other key) does not match the filter on any page, so
// the further pages fill the limit with rows whose level shows, with and without categorize-labels.
//
// conformance: semantics/level-filter-page-fills-short-beside-line, semantics/stored-level-hidden-beside-json-level-key, loki_api_v1_query_range
func TestLineFieldRefill_HiddenStoredLevelBesideLine(t *testing.T) {
	p := lineFieldsProxy(t, "http://127.0.0.1:1", "buffered")
	exposure := p.lineFieldExposure(`{app=~"rec|proj|copy"} | level="warn"`)
	if !exposure.filtersLineFields() {
		t.Fatal("the level filter filters line fields")
	}
	from := time.Date(2026, 10, 1, 17, 0, 0, 0, time.UTC)
	for _, levelAsLabel := range []bool{true, false} {
		const limit = 4
		pages := 0
		fetch := func(_ context.Context, params url.Values) (*http.Response, error) {
			pages++
			end, err := time.Parse(vlNanoTimeLayout, params.Get("end"))
			if err != nil {
				t.Fatalf("page end %q: %v", params.Get("end"), err)
			}
			n, _ := strconv.Atoi(params.Get("limit"))
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(besideLinePage(n, end.Add(-time.Nanosecond))))}, nil
		}
		out, err := p.refillLineFieldRows(t.Context(), strings.NewReader(besideLinePage(limit, from)), url.Values{"limit": {strconv.Itoa(limit)}},
			limit, false, exposure, levelAsLabel, fetch)
		if err != nil {
			t.Fatal(err)
		}
		rows := strings.Split(strings.TrimSpace(string(out)), "\n")
		if len(rows) != limit {
			t.Fatalf("levelAsLabel=%v: %d rows, want %d:\n%s", levelAsLabel, len(rows), limit, out)
		}
		for _, row := range rows {
			if !strings.Contains(row, `"app":"rec"`) {
				t.Errorf("levelAsLabel=%v: kept a row whose level the answer hides: %s", levelAsLabel, row)
			}
		}
		if pages == 0 {
			t.Errorf("levelAsLabel=%v: no further page read", levelAsLabel)
		}
	}
}

// BenchmarkFilterLineFieldPage_StoredLevelBesideLine is one refill page of a level filter over rows that store their
// level beside a JSON line holding a level key.
func BenchmarkFilterLineFieldPage_StoredLevelBesideLine(b *testing.B) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(time.Second, 10), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
	if err != nil {
		b.Fatal(err)
	}
	exposure := p.lineFieldExposure(`{app=~"rec|proj|copy"} | level="warn"`)
	page := besideLinePage(300, time.Date(2026, 10, 1, 17, 0, 0, 0, time.UTC))
	var out bytes.Buffer
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out.Reset()
		if _, _, _, _, _, err := p.filterLineFieldPage(strings.NewReader(page), nil, time.Time{}, 1000, exposure, true, &out); err != nil {
			b.Fatal(err)
		}
	}
}

// A level filter over streams that mix record rows with rows that only copied their level answers its limit with
// record rows on the buffered, streamed and windowed routes, with and without categorize-labels: every route's
// refill drops a row whose level the answer hides and reads further pages (VictoriaLogs answers each page with rows
// older than its end). The first read takes two refill pages up front (refillFirstPageLimit): one record row in
// three fills the limit with that one read; one in five reads further pages.
//
// conformance: semantics/level-filter-page-fills-short-beside-line, loki_api_v1_query_range
func TestLevelFilterRefill_HiddenStoredLevelOnEveryRoute(t *testing.T) {
	var every atomic.Int64
	var reads atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.URL.Path != "/select/logsql/query" {
			_, _ = w.Write([]byte(`{"values":[]}`))
			return
		}
		reads.Add(1)
		end, err := parseBesideLineBound(r.Form.Get("end"))
		if err != nil {
			t.Errorf("end %q: %v", r.Form.Get("end"), err)
		}
		n, _ := strconv.Atoi(r.Form.Get("limit"))
		_, _ = w.Write([]byte(besideLinePageEvery(n, end.Add(-time.Nanosecond), int(every.Load()))))
	}))
	t.Cleanup(backend.Close)
	for _, tc := range []struct {
		every     int64
		manyReads bool
	}{{3, false}, {5, true}} {
		every.Store(tc.every)
		testLevelFilterRefillOnEveryRoute(t, backend.URL, tc.every, tc.manyReads, &reads)
	}
}

func testLevelFilterRefillOnEveryRoute(t *testing.T, backendURL string, every int64, manyReads bool, reads *atomic.Int64) {
	t.Helper()
	for _, route := range []string{"buffered", "streamed", "windowed"} {
		p := lineFieldsProxy(t, backendURL, route)
		for _, categorize := range []bool{false, true} {
			reads.Store(0)
			q := url.Values{}
			q.Set("query", `{app=~"rec|proj|copy"} | level="warn"`)
			q.Set("start", "1790875260000000000")
			q.Set("end", "1790875860000000000")
			q.Set("limit", "10")
			req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+q.Encode(), nil)
			if categorize {
				req.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
			}
			w := httptest.NewRecorder()
			p.handleQueryRange(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("%s categorize=%v: status %d: %s", route, categorize, w.Code, w.Body.String())
			}
			var resp struct {
				Data struct {
					Result []struct {
						Stream map[string]string   `json:"stream"`
						Values [][]json.RawMessage `json:"values"`
					} `json:"result"`
				} `json:"data"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
				t.Fatalf("%s categorize=%v: %v", route, categorize, err)
			}
			lines := 0
			for _, s := range resp.Data.Result {
				if s.Stream["app"] != "rec" {
					t.Errorf("%s categorize=%v: a stream whose level the answer hides: %v", route, categorize, s.Stream)
				}
				lines += len(s.Values)
			}
			if lines != 10 {
				t.Errorf("every %d, %s categorize=%v: %d lines, want the limit of 10", every, route, categorize, lines)
			}
			if n := reads.Load(); (n > 1) != manyReads {
				t.Errorf("every %d, %s categorize=%v: %d VictoriaLogs reads, want more than one: %v", every, route, categorize, n, manyReads)
			}
		}
	}
}

// parseBesideLineBound reads a VictoriaLogs time bound: Unix nanoseconds or RFC 3339.
func parseBesideLineBound(v string) (time.Time, error) {
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		return time.Unix(0, n).UTC(), nil
	}
	return time.Parse(time.RFC3339Nano, v)
}

// The first read of a filtered log query takes up to two refill pages up front, inside the
// -label-filter-refill-max-pages budget, and a page that fills the limit early is still read to its end without
// decoding: a counting reader (the windowed route's row count, which decides whether a window was read in full)
// sees every row, and the kept rows are the first limit rows the filter keeps.
//
// conformance: semantics/level-filter-page-fills-short-beside-line
func TestRefillFirstPage_OverFetchWithinBudget(t *testing.T) {
	for _, tc := range []struct{ pages, limit, want int }{
		{8, 100, 300}, {2, 100, 300}, {1, 100, 200}, {0, 100, 100}, {8, 0, 0}, {8, 1, 3},
	} {
		p := &Proxy{labelFilterRefillMaxPages: tc.pages}
		if got := p.refillFirstPageLimit(tc.limit); got != tc.want {
			t.Errorf("pages %d, limit %d: first read %d rows, want %d", tc.pages, tc.limit, got, tc.want)
		}
	}
	p := lineFieldsProxy(t, "http://127.0.0.1:1", "buffered")
	// Only a level filter over rows whose stored level the answer can hide reads pages up front; any other
	// label filter, or a stage that reads the line's level, keeps the request's limit on its first read
	// (the windowed route's whole-limit window reads, TestQueryRangeWindow_FullLimitReadEdgeCases).
	for query, want := range map[string]bool{
		`{app=~"rec|proj|copy"} | level="warn"`:   true,
		`{app="rec"} | level=~"warn|error"`:       true,
		`{app="rec"} | json msg | level="warn"`:   true,
		`{app="rec"} | level=""`:                  false,
		`{app="rec"} | json | level="warn"`:       false,
		`{app="rec"} | json level | level="warn"`: false,
		`{app="rec"} | user="u1"`:                 false,
		`{app="rec"} | detected_level="warn"`:     false,
		o1Query:                                   false,
		`{app="rec"}`:                             false,
	} {
		if got := p.lineFieldExposure(query).filtersHiddenStoredLevel(); got != want {
			t.Errorf("%s: pages up front %v, want %v", query, got, want)
		}
	}
	exposure := p.lineFieldExposure(`{app=~"rec|proj|copy"} | level="warn"`)
	from := time.Date(2026, 10, 1, 17, 0, 0, 0, time.UTC)
	page := besideLinePage(30, from)
	counted := &lineCountingReader{r: strings.NewReader(page)}
	var out bytes.Buffer
	read, kept, _, _, _, err := p.filterLineFieldPage(counted, nil, time.Time{}, 4, exposure, true, &out)
	if err != nil {
		t.Fatal(err)
	}
	if kept != 4 || read != 10 || counted.rows() != 30 {
		t.Fatalf("kept %d after %d decoded rows, %d rows counted; want 4 kept after 10, 30 counted", kept, read, counted.rows())
	}
	if got, want := strings.SplitN(out.String(), "\n", 2)[0], strings.SplitN(page, "\n", 2)[0]; got != want {
		t.Fatalf("first kept row %q, want the page's first row %q", got, want)
	}
}
