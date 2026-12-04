package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

// BenchmarkParsedValueRestrictionBuild is the per-request cost the restriction adds to a raw-row read before any
// VictoriaLogs call: the eligible filters, the escape classes and the typed filter pipe.
func BenchmarkParsedValueRestrictionBuild(b *testing.B) {
	p := &Proxy{labelTranslator: NewLabelTranslator(LabelStyleUnderscores, nil)}
	plan, ok := compileOrderedJSONMetric(`sum by (level, detected_level) (count_over_time({app="a"} | logfmt | ID="0xabc123" | drop __error__, __error_details__ [1m]))`)
	if !ok {
		b.Fatal("no plan")
	}
	b.ReportAllocs()
	for b.Loop() {
		if p.parsedValueRestriction(p.labelTranslator, plan) == nil {
			b.Fatal("no restriction")
		}
	}
}

// BenchmarkParsedValueRestrictionHandler runs the logs volume query of a logfmt selector whose lines VictoriaLogs and
// Loki read differently through the query_range handler, against the gzip fake VictoriaLogs, with no decoded-body cap
// (both builds answer). It reports the decoded bytes of the raw-row reads and the VictoriaLogs calls per request.
// rows=40 is a small selector, where the field names listing is a larger share of the work. escapes is the large
// selector where every line without the value holds no ID key and a \u001b colour code (logfmtKeyPattern).
func BenchmarkParsedValueRestrictionHandler(b *testing.B) {
	for _, tc := range []struct {
		name    string
		n       int
		escapes bool
	}{{"rows=40", 40, false}, {"rows=2000", 2000, false}, {"rows=2000/escapes", 2000, true}} {
		b.Run(tc.name, func(b *testing.B) {
			s0 := time.Unix(1700000400, 0).UTC()
			n := tc.n
			rows := restrictionRows(s0, n, "logfmt")
			for i := range rows { // spread over the 400 s the 2000 rows cover
				rows[i].ts = s0.Add(time.Duration(i) * 400 * time.Second / time.Duration(n))
				if tc.escapes && !strings.Contains(rows[i].msg, "ID=vvv") {
					msg := strings.Replace(rows[i].msg, "ID=other", "caller=other", 1)
					rows[i].msg = strings.Replace(msg, `msg="hello`, `msg="\u001b[0m hello`, 1)
				}
			}
			backend := newRestrictionBackend(b, rows)
			p := newRestrictionProxy(b, backend.url, 0)
			start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
			params := url.Values{
				"query": {`sum by (level, detected_level) (count_over_time({app="a"} | logfmt | ID="vvv" | drop __error__, __error_details__ [1m]))`},
				"start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {"60"},
			}
			target := "/loki/api/v1/query_range?" + params.Encode()
			backend.reset()
			b.ReportAllocs()
			for b.Loop() {
				rec := httptest.NewRecorder()
				p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, target, nil))
				if rec.Code != http.StatusOK {
					b.Fatalf("status %d: %s", rec.Code, rec.Body.String())
				}
			}
			backend.mu.Lock()
			b.ReportMetric(float64(backend.rawBytes)/float64(b.N), "rawB/op")
			b.ReportMetric(float64(len(backend.callPaths))/float64(b.N), "vlcalls/op")
			backend.mu.Unlock()
		})
	}
}

// BenchmarkParsedValueRestrictionLineKeys is the restriction with -json-line-fields-as-line-keys on: its build for a
// `| json` plan, and the logs volume of `| json | error_name="v"` over a selector of placeholder rows (a JSON line
// stored without its line) through the query_range handler, with no decoded-body cap. It reports the decoded bytes
// of the raw-row reads and the VictoriaLogs calls per request.
func BenchmarkParsedValueRestrictionLineKeys(b *testing.B) {
	const value = "TimeoutError"
	query := `sum by (level, detected_level) (count_over_time({k8s_cluster_name="cluster-a"} | json | error_name="` + value + `" [60s]))`
	b.Run("build", func(b *testing.B) {
		p := newVolumeProxy(b, "http://127.0.0.1:1", 0, true)
		plan, ok := compileOrderedJSONMetric(query)
		if !ok {
			b.Fatal("no plan")
		}
		b.ReportAllocs()
		for b.Loop() {
			_ = p.parsedValueRestriction(p.labelTranslator, plan)
		}
	})
	b.Run("handler", func(b *testing.B) {
		s0 := time.Unix(1700000400, 0).UTC()
		backend := newRestrictionBackend(b, placeholderVolumeRows(s0, value, 0))
		p := newVolumeProxy(b, backend.url, 0, true)
		start, end := s0.Add(10*time.Minute), s0.Add(10*time.Minute+3*time.Hour)
		params := url.Values{
			"query": {query},
			"start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {"60"},
		}
		target := "/loki/api/v1/query_range?" + params.Encode()
		backend.reset()
		b.ReportAllocs()
		for b.Loop() {
			rec := httptest.NewRecorder()
			p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, target, nil))
			if rec.Code != http.StatusOK {
				b.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
		}
		backend.mu.Lock()
		b.ReportMetric(float64(backend.rawBytes)/float64(b.N), "rawB/op")
		b.ReportMetric(float64(len(backend.callPaths))/float64(b.N), "vlcalls/op")
		backend.mu.Unlock()
	})
}
