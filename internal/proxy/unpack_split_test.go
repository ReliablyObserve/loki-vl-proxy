package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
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
