package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// A span read's pipeline error names the series Loki's first failing evaluation names: the earliest failing row
// whatever order VictoriaLogs returns the rows in, with the level the line was pushed with (a stored detected_level
// over the stream's level label) and a pushed level beside a level stream label as level_extracted. Held against
// Loki by TestStreamGroupedParsersMatchLoki (internal/querycorpus).
//
// conformance: semantics/two-parsers-keep-one, semantics/pipeline-error-text-parity, semantics/pipeline-error-series-outside-evaluated-windows, semantics/unpack-error-details-of-another-line
func TestOrderedJSONSpanErrorNamesEarliestFailingSeries(t *testing.T) {
	start := time.Unix(1700000400, 0).UTC()
	end := start.Add(2 * time.Minute)
	plan, ok := compileOrderedMetric(`sum by (level) (count_over_time({job="sg"} | json | logfmt [1m]))`, true)
	if !ok {
		t.Fatal("expected an ordered JSON plan")
	}
	row := func(offset time.Duration, app, fields string) string {
		stream := fmt.Sprintf(`{app="%s",job="sg",level="warn"}`, app)
		return fmt.Sprintf(`{"_time":%q,"_stream":%q,"_msg":"plain text line","app":%q,"job":"sg"%s}`+"\n",
			start.Add(offset).Format(time.RFC3339Nano), stream, app, fields)
	}
	first := row(75*time.Second, "first", `,"level":"meta","detected_level":"error"`)
	later := row(95*time.Second, "later", `,"level":"warn","detected_level":"warn"`)
	plain := row(100*time.Second, "plain", `,"level":"warn"`)
	for _, tc := range []struct {
		name, body string
		want       []string
		absent     []string
	}{
		{"earliest last", later + plain + first, []string{`app="first"`, `detected_level="error"`, `level_extracted="meta"`, `level="warn"`}, nil},
		{"earliest first", first + later + plain, []string{`app="first"`, `detected_level="error"`, `level_extracted="meta"`}, nil},
		{"stored equals the label", later + plain, []string{`app="later"`, `detected_level="warn"`}, []string{"level_extracted"}},
		{"no stored level", plain, []string{`app="plain"`, `detected_level="warn"`}, []string{"level_extracted"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			p := newFilterPushdownProxy(t, srv.URL)
			_, err := p.collectOrderedJSONRowSpans(t.Context(), plan, "*", [][2]time.Time{{start, end}}, start, end, time.Minute)
			if err == nil {
				t.Fatal("expected a pipeline error")
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Fatalf("error %q lacks %s", err, w)
				}
			}
			for _, a := range tc.absent {
				if strings.Contains(err.Error(), a) {
					t.Fatalf("error %q names %s", err, a)
				}
			}
		})
	}
}

// A failing row read before the span passes its row bound still fails the metric with Loki's pipeline error: the
// read answers the earliest failing row it holds when it passes the bound, so a busy window after the failing line
// answers the error at once, not the row limit.
//
// conformance: semantics/pipeline-error-series-outside-evaluated-windows, semantics/pipeline-error-text-parity
func TestOrderedJSONSpanErrorPastTheRowBound(t *testing.T) {
	start := time.Unix(1700000400, 0).UTC()
	end := start.Add(2 * time.Minute)
	plan, ok := compileOrderedMetric(`sum by (app) (count_over_time({app="a"} | json [1m]))`, true)
	if !ok {
		t.Fatal("expected an ordered JSON plan")
	}
	type line struct {
		at  time.Time
		msg string
	}
	lines := []line{{start.Add(61 * time.Second), "plain"}}
	for i := 0; i < 40; i++ {
		lines = append(lines, line{start.Add(62*time.Second + time.Duration(i)*time.Second), `{"k":"v"}`})
	}
	var reads int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.URL.Path != "/select/logsql/query" {
			http.Error(w, "unsupported", http.StatusBadRequest)
			return
		}
		reads++
		from, _ := time.Parse(time.RFC3339Nano, r.Form.Get("start"))
		to, _ := time.Parse(time.RFC3339Nano, r.Form.Get("end"))
		for _, l := range lines {
			if !l.at.Before(from) && l.at.Before(to) {
				_, _ = fmt.Fprintf(w, `{"_time":%q,"_stream":"{app=\"a\"}","_msg":%q,"app":"a"}`+"\n", l.at.Format(time.RFC3339Nano), l.msg)
			}
		}
	}))
	defer srv.Close()
	p := newFilterPushdownProxy(t, srv.URL)
	p.rangeMetricRowLimit = 8
	_, err := p.collectOrderedJSONRowSpans(t.Context(), plan, "*", [][2]time.Time{{start, end}}, start, end, time.Minute)
	if err == nil || !strings.Contains(err.Error(), "JSONParserErr") {
		t.Fatalf("expected the pipeline error, got %v", err)
	}
	t.Logf("%d row reads", reads)
}

// A filter on __error__ or __error_details__ reads the error a parser set, never a key of the line named alike: Loki's
// `| json | __error__!=""` drops a JSON line holding "__error__":"z" and keeps a line the parser rejects, a drop of
// __error__ drops the parser's error, and a series that keeps the key still carries it.
//
// conformance: semantics/json-key-named-error-label
func TestOrderedJSONErrorFilterReadsTheParsersError(t *testing.T) {
	for _, tc := range []struct {
		query, line string
		keep        bool
		wantErr     string
	}{
		{`rate({app="a"} | json | __error__!="" [1m])`, `{"__error__":"z","msg":"m"}`, false, ""},
		{`rate({app="a"} | json | __error__!="" [1m])`, `{"msg":"m"`, true, "JSONParserErr"},
		{`rate({app="a"} | json | __error__="" [1m])`, `{"__error__":"z","msg":"m"}`, true, "z"},
		{`rate({app="a"} | json | __error_details__!="" [1m])`, `{"__error_details__":"d"}`, false, ""},
		{`rate({app="a"} | json | drop __error__ | __error__!="" [1m])`, `{"msg":"m"`, false, ""},
		{`rate({app="a"} | json | keep msg | __error__!="" [1m])`, `{"msg":"m"`, true, "JSONParserErr"},
		// Without a parser error a sum keeps only its grouping, so the key named __error__ leaves no error behind.
		{`sum by (app) (count_over_time({app="a"} | json | __error__="" [1m]))`, `{"__error__":"z","msg":"m"}`, true, ""},
		{`sum(count_over_time({app="a"} | json | __error__="" [1m]))`, `{"__error__":"z","msg":"m"}`, true, ""},
		{`sum by (__error__) (count_over_time({app="a"} | json | __error__="" [1m]))`, `{"__error__":"z","msg":"m"}`, true, "z"},
		{`sum without (app) (count_over_time({app="a"} | json | __error__="" [1m]))`, `{"__error__":"z","msg":"m"}`, true, "z"},
		{`sum without (__error__) (count_over_time({app="a"} | json | __error__="" [1m]))`, `{"__error__":"z","msg":"m"}`, true, ""},
		{`sum by (app) (count_over_time({app="a"} | json | __error__!="" [1m]))`, `{"msg":"m"`, true, "JSONParserErr"},
	} {
		plan, ok := compileOrderedMetric(tc.query, true)
		if !ok {
			t.Fatalf("%s: expected an ordered JSON plan", tc.query)
		}
		labels, keep, err := plan.process(tc.line, map[string]string{"app": "a"})
		if err != nil || keep != tc.keep {
			t.Fatalf("%s on %s: keep %v err %v, want keep %v", tc.query, tc.line, keep, err, tc.keep)
		}
		if !keep {
			continue
		}
		if labels["__error__"] != tc.wantErr {
			t.Fatalf("%s on %s: __error__ %q, want %q", tc.query, tc.line, labels["__error__"], tc.wantErr)
		}
		for name := range labels {
			if strings.ContainsRune(name, 0) {
				t.Fatalf("%s on %s: internal key %q left in the labels", tc.query, tc.line, name)
			}
		}
	}
}
