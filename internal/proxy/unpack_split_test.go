package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The metrics over an unpack the split answers: a byte count bare or under a sum by labels, and a count or rate
// whose stages after the unpack read the replaced line or the parser error. Every other shape keeps its route.
//
// conformance: semantics/translator-writes-unpack-as-unpack-json
func TestUnpackSplitEligibility(t *testing.T) {
	for _, tc := range []struct {
		query string
		split bool
	}{
		{`bytes_over_time({job="pk"} | unpack [1m])`, true},
		{`bytes_rate({job="pk"} |= "a" | unpack | drop a [1m])`, true},
		{`sum by (app) (bytes_over_time({job="pk"} | unpack [5m]))`, true},
		{`count_over_time({job="pk"} | unpack != "k" [1m])`, true},
		{`rate({job="pk"} | unpack | __error__="" [1m])`, true},
		{`sum by (app) (count_over_time({job="pk"} | unpack |= "k" | drop b [1m]))`, true},
		// A sum with no label reads no line for the unpack; a count with nothing reading the line keeps its route.
		{`sum(bytes_over_time({job="pk"} | unpack [1m]))`, false},
		{`sum by () (bytes_over_time({job="pk"} | unpack [1m]))`, false},
		{`count_over_time({job="pk"} | unpack [1m])`, false},
		{`count_over_time({job="pk"} | unpack | drop a [1m])`, false},
		// Stages that read the promoted labels, another parser, an offset or a drop of a grouped label.
		{`bytes_over_time({job="pk"} | unpack | a="1" [1m])`, false},
		{`count_over_time({job="pk"} | unpack | __error__!="" [1m])`, false},
		{`bytes_over_time({job="pk"} | unpack | json [1m])`, false},
		{`bytes_over_time({job="pk"} | unpack | keep a [1m])`, false},
		{`bytes_over_time({job="pk"} | unpack [1m] offset 5m)`, false},
		{`sum by (app) (bytes_over_time({job="pk"} | unpack | drop app [1m]))`, false},
		{`sum without (app) (bytes_over_time({job="pk"} | unpack [1m]))`, false},
		{`max by (app) (bytes_over_time({job="pk"} | unpack [1m]))`, false},
		{`sum_over_time({job="pk"} | unpack | unwrap a [1m])`, false},
	} {
		plan, ok := compileOrderedMetric(tc.query, true)
		got := ok && plan.split == jsonSplitUnpack
		if got != tc.split {
			t.Errorf("%s: split %v, want %v", tc.query, got, tc.split)
		}
		if plan, ok := compileOrderedJSONMetric(tc.query); ok && plan.split == jsonSplitUnpack {
			t.Errorf("%s: compileOrderedJSONMetric returned an unpack split plan", tc.query)
		}
	}
}

// The line Loki's unpack leaves: the decoded string of the last top-level string `_entry`, else the line.
//
// conformance: semantics/translator-writes-unpack-as-unpack-json
func TestUnpackedLine(t *testing.T) {
	for line, want := range map[string]string{
		`{"_entry":"xéy","a":"1"}`:           "xéy",
		`{"_entry":"k","a":"1"}`:             "k",
		`{"_entry":"a","_entry":"bb"}`:       "bb",
		`{"_entry" : "spaced", "a" : "2"}`:   "spaced",
		`{"n":{"_entry":"deep"},"_entry":7}`: `{"n":{"_entry":"deep"},"_entry":7}`,
		`{"_entry":"","a":"3"}`:              "",
		`{"a":"plain line, no entry"}`:       `{"a":"plain line, no entry"}`,
		`{"_entry":"😀 pair"}`:                "😀 pair",
		`not json`:                           `not json`,
	} {
		if got := unpackedLine(line); got != want {
			t.Errorf("%s: %q, want %q", line, got, want)
		}
	}
}

// A byte count over an unpack adds the stats of the plain and packed lines to the raw rows of the buckets the stats
// count as holding one: a raw packed line counts the bytes of its decoded `_entry`, joins its stream's series, and a
// raw line Loki's unpack rejects answers Loki's pipeline error.
//
// conformance: semantics/translator-writes-unpack-as-unpack-json, semantics/unpack-parser-error-not-raised
func TestUnpackSplitAddsRawRows(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(2*time.Minute), s0.Add(3*time.Minute)
	const stream = `{app="a",level="info"}`
	bucket := s0.Add(2 * time.Minute).Unix()
	for _, tc := range []struct {
		name, raw string
		code      int
		want      string
	}{
		{"packed", `{"_entry":"aé"}`, http.StatusOK, "13"},
		{"rejected", `{"_entry":"cut`, http.StatusBadRequest, "JSONParserErr"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stats, rows atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				q := r.Form.Get("query")
				switch {
				case r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(q, jsonInvalidRowsName):
					stats.Add(1)
					m := fmt.Sprintf(`"_stream":%q,"level":"info"`, stream)
					fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[`+
						`{"metric":{"__name__":"c",%s},"values":[[%d,"10"]]},`+
						`{"metric":{"__name__":"__sample_count",%s},"values":[[%d,"1"]]},`+
						`{"metric":{"__name__":%q,%s},"values":[[%d,"1"]]}]}}`, m, bucket, m, bucket, jsonInvalidRowsName, m, bucket)
				case r.URL.Path == "/select/logsql/query" && strings.Contains(q, jsonRawField+":*"):
					rows.Add(1)
					fmt.Fprintf(w, `{"_time":%q,"_stream":%q,"_msg":%q,"level":"info"}`+"\n", s0.Add(150*time.Second).Format(time.RFC3339Nano), stream, tc.raw)
				}
			}))
			defer srv.Close()
			p := newFilterPushdownProxy(t, srv.URL)
			code, got, body := runSplitQuery(t, p, `bytes_over_time({app="a"} | unpack [1m])`, start, end, time.Minute)
			if code != tc.code {
				t.Fatalf("status %d %.300s, want %d", code, body, tc.code)
			}
			if stats.Load() != 1 || rows.Load() != 1 {
				t.Fatalf("%d stats reads and %d raw-row reads, want one of each", stats.Load(), rows.Load())
			}
			if code != http.StatusOK {
				if !strings.Contains(body, tc.want) {
					t.Fatalf("error %.300s, want %s", body, tc.want)
				}
				return
			}
			if len(got) != 1 {
				t.Fatalf("series %v: want the stream's one series", got)
			}
			for _, points := range got {
				if v := points[s0.Add(3*time.Minute).Unix()]; v != tc.want {
					t.Fatalf("points %v: want %s at the window holding both", points, tc.want)
				}
			}
		})
	}
}

// An unpack split keeps its settled steps: a window moved by a step reuses the steps it answered (a partial read),
// with the answer of a proxy that keeps none, and a stream without a level label answers one series whatever
// level key its raw line holds (the stats read groups it by stored level fields only).
//
// conformance: semantics/translator-writes-unpack-as-unpack-json, quality/query-range-settled-steps
func TestUnpackSplitKeepsSettledSteps(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	const stream = `{app="a"}`
	bucket := s0.Add(2 * time.Minute).Unix()
	var stats, rows atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		q := r.Form.Get("query")
		switch {
		case r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(q, jsonInvalidRowsName):
			stats.Add(1)
			m := fmt.Sprintf(`"_stream":%q`, stream)
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[`+
				`{"metric":{"__name__":"c",%s},"values":[[%d,"10"]]},`+
				`{"metric":{"__name__":"__sample_count",%s},"values":[[%d,"1"]]},`+
				`{"metric":{"__name__":%q,%s},"values":[[%d,"1"]]}]}}`, m, bucket, m, bucket, jsonInvalidRowsName, m, bucket)
		case r.URL.Path == "/select/logsql/query" && strings.Contains(q, jsonRawField+":*"):
			rows.Add(1)
			fmt.Fprintf(w, `{"_time":%q,"_stream":%q,"_msg":%q}`+"\n", s0.Add(150*time.Second).Format(time.RFC3339Nano), stream, `{"level":"error","_entry":"aé"}`)
		}
	}))
	defer srv.Close()
	on, off := newDLVBaselineProxy(t, srv.URL, false), newDLVBaselineProxy(t, srv.URL, false)
	for _, p := range []*Proxy{on, off} {
		p.storeBackendVersion("v1.50.0", "v1.50.0")
	}
	on.queryRangeExtentCache, on.queryRangeExtentCacheTTL = true, time.Hour
	query := `bytes_over_time({app="a"} | unpack [1m])`
	for _, shift := range []time.Duration{0, time.Minute} {
		start, end := s0.Add(time.Minute+shift), s0.Add(4*time.Minute+shift)
		target := "/loki/api/v1/query_range?" + url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)},
			"end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {"30"}}.Encode()
		wantRec, gotRec := doCompatProxyRequest(off, target, nil), doCompatProxyRequest(on, target, nil)
		if gotRec.Code != http.StatusOK || gotRec.Body.String() != wantRec.Body.String() {
			t.Fatalf("shift %s: %d %s, want %s", shift, gotRec.Code, gotRec.Body, wantRec.Body)
		}
		got := decodeExtractedMatrix(t, gotRec.Body.Bytes())
		if len(got) != 1 {
			t.Fatalf("shift %s: series %v, want the stream's one series", shift, got)
		}
		on.statsExtentStores.wait()
	}
	if queryStepsOutcomes(t, on)["partial"] == 0 {
		rec := httptest.NewRecorder()
		on.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		var lines []string
		for _, l := range strings.Split(rec.Body.String(), "\n") {
			if strings.Contains(l, "query_steps") {
				lines = append(lines, l)
			}
		}
		t.Fatalf("the moved window reused no settled step: %v", lines)
	}
}

// The split's request shapes reach VictoriaLogs as one classifying stats read: an instant query, a sum by labels, a
// line filter after the unpack (which keeps the raw-row lines), a step longer than the range (its window phase) and a
// count behind `__error__=""`; a line filter the split cannot write as a filter leaves the query to its route.
//
// conformance: semantics/translator-writes-unpack-as-unpack-json
func TestUnpackSplitRequestShapes(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	bucket := s0.Add(2 * time.Minute).Unix()
	var sent []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		q := r.Form.Get("query")
		if r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(q, jsonInvalidRowsName) {
			sent = append(sent, q)
			m := `"_stream":"{app=\"a\",level=\"info\"}","level":"info","app":"a"`
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[`+
				`{"metric":{"__name__":"c",%s},"values":[[%d,"10"]]},{"metric":{"__name__":"__sample_count",%s},"values":[[%d,"1"]]}]}}`, m, bucket, m, bucket)
		}
	}))
	defer srv.Close()
	for _, tc := range []struct {
		query, step, want string
		instant           bool
	}{
		{`bytes_over_time({app="a"} | unpack [1m])`, "", "sum_len(_msg)", true},
		{`sum by (app) (bytes_rate({app="a"} | unpack [1m]))`, "30", "stats by (app)", false},
		{`count_over_time({app="a"} | unpack != "k" [1m])`, "30", "| filter __vlr:* OR (NOT ~", false},
		{`count_over_time({app="a"} | unpack | __error__="" [1m])`, "180", "__lvp_window_phase", false},
	} {
		sent = nil
		p := newFilterPushdownProxy(t, srv.URL)
		params := url.Values{"query": {tc.query}}
		path := "/loki/api/v1/query_range?"
		if tc.instant {
			path = "/loki/api/v1/query?"
			params.Set("time", strconv.FormatInt(s0.Add(3*time.Minute).UnixNano(), 10))
		} else {
			params.Set("start", strconv.FormatInt(s0.Add(time.Minute).UnixNano(), 10))
			params.Set("end", strconv.FormatInt(s0.Add(4*time.Minute).UnixNano(), 10))
			params.Set("step", tc.step)
		}
		rec := doCompatProxyRequest(p, path+params.Encode(), nil)
		if rec.Code != http.StatusOK || len(sent) != 1 || !strings.Contains(sent[0], tc.want) {
			t.Errorf("%s: status %d %.200s, sent %q, want one read holding %q", tc.query, rec.Code, rec.Body, sent, tc.want)
		}
	}
	plan, ok := compileOrderedMetric(`count_over_time({app="a"} | unpack |> "<_> k" [1m])`, true)
	if ok && plan.split == jsonSplitUnpack {
		if _, written := unpackSplitLineFilter(plan); written {
			t.Error("a pattern filter after the unpack is written as a filter")
		}
	}
}

// A ranking over an unpack split is answered from the split and limited as Loki limits the whole query: a topk keeping
// fewer series than the limit answers although its operand holds more, and a sort holding more fails.
//
// conformance: semantics/translator-writes-unpack-as-unpack-json
func TestRankedUnpackSplitSeriesLimit(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(2*time.Minute), s0.Add(3*time.Minute)
	bucket := s0.Add(2 * time.Minute).Unix()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.URL.Path != "/select/logsql/stats_query_range" || !strings.Contains(r.Form.Get("query"), jsonInvalidRowsName) {
			return
		}
		var series []string
		for i, app := range []string{"a", "b", "c"} {
			m := fmt.Sprintf(`"_stream":%q`, `{app="`+app+`"}`)
			series = append(series,
				fmt.Sprintf(`{"metric":{"__name__":"c",%s},"values":[[%d,"%d"]]}`, m, bucket, 10*(i+1)),
				fmt.Sprintf(`{"metric":{"__name__":"__sample_count",%s},"values":[[%d,"1"]]}`, m, bucket))
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[%s]}}`, strings.Join(series, ","))
	}))
	defer srv.Close()
	for _, tc := range []struct {
		query string
		code  int
		want  []string
	}{
		{`topk(1, bytes_over_time({app=~"a|b|c"} | unpack [1m]))`, http.StatusOK, []string{`{app="c",detected_level="unknown",service_name="c"}`}},
		{`sort(bytes_over_time({app=~"a|b|c"} | unpack [1m]))`, http.StatusBadRequest, nil},
	} {
		t.Run(tc.query, func(t *testing.T) {
			p := newFilterPushdownProxy(t, srv.URL)
			p.maxStatsQuerySeries = 2
			code, got, body := runSplitQuery(t, p, tc.query, start, end, time.Minute)
			if code != tc.code {
				t.Fatalf("status %d %.300s, want %d", code, body, tc.code)
			}
			// The request counts once, under the status the client got.
			if got := downstreamRequestStatuses(p, "query_range"); len(got) != 1 || got[strconv.Itoa(tc.code)] != 1 {
				t.Fatalf("recorded requests by status %v, want one %d", got, tc.code)
			}
			if code != http.StatusOK {
				if !strings.Contains(body, "maximum number of series (2) reached") {
					t.Fatalf("error %.300s, want Loki's series limit", body)
				}
				return
			}
			if len(got) != len(tc.want) {
				t.Fatalf("series %v, want %v", got, tc.want)
			}
			for _, key := range tc.want {
				if _, ok := got[key]; !ok {
					t.Fatalf("series %v, want %v", got, tc.want)
				}
			}
		})
	}
}

// downstreamRequestStatuses is the proxy's client request counter of endpoint by status (/metrics).
func downstreamRequestStatuses(p *Proxy, endpoint string) map[string]int {
	rec := httptest.NewRecorder()
	p.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := map[string]int{}
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if !strings.HasPrefix(line, "loki_vl_proxy_requests_total{") || !strings.Contains(line, `direction="downstream"`) ||
			!strings.Contains(line, `endpoint="`+endpoint+`"`) {
			continue
		}
		at := strings.Index(line, `status="`)
		if at < 0 {
			continue
		}
		status := line[at+len(`status="`):]
		status = status[:strings.IndexByte(status, '"')]
		var v int
		fmt.Sscanf(line[strings.LastIndexByte(line, ' ')+1:], "%d", &v)
		if v > 0 { // the counter is pre-seeded with zeros
			out[status] += v
		}
	}
	return out
}

// conformance: semantics/unpack-parser-error-not-raised, quality/query-range-settled-steps
func TestUnpackSplitDisjointError(t *testing.T) {
	start := time.Unix(1700000400, 0).UTC()
	end := start.Add(2 * time.Minute)
	plan, ok := compileOrderedMetric(`sum by (app) (bytes_over_time({app="a"} | unpack [1m]))`, true)
	if !ok || plan.split != jsonSplitUnpack {
		t.Fatal("expected unpack split")
	}
	row := func(offset time.Duration, cluster string) string {
		stream := fmt.Sprintf(`{app="a",cluster="%s"}`, cluster)
		return fmt.Sprintf(`{"_time":%q,"_stream":%q,"_msg":"plain","__lvp_window_phase":"42"}`+"\n",
			start.Add(offset).Format(time.RFC3339Nano), stream)
	}
	first, last, gap := row(75*time.Second, "first"), row(95*time.Second, "last"), row(30*time.Second, "gap")
	for _, body := range []string{last + gap + first, first + gap + last} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprint(w, body)
		}))
		p := newFilterPushdownProxy(t, srv.URL)
		_, err := p.collectOrderedJSONRowSpans(t.Context(), plan, "*", [][2]time.Time{{start, end}}, start, end, 2*time.Minute)
		p.rangeMetricRowLimit = 1
		_, capped := p.collectOrderedJSONRowSpans(t.Context(), plan, "*", [][2]time.Time{{start, end}}, start, end, 2*time.Minute)
		srv.Close()
		if capped == nil || capped.Error() != manualRowLimitError(1).Error() {
			t.Fatalf("incomplete span must respect the row limit, got %v", capped)
		}
		if err == nil || !strings.Contains(err.Error(), `cluster="first"`) || strings.Contains(err.Error(), "window_phase") {
			t.Fatalf("expected the earliest visible error without the phase field, got %v", err)
		}
	}
}
