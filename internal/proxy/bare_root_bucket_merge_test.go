package proxy

import (
	"context"
	stdjson "encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// The bucket merge of a range function at the root over a parser (bare_root_bucket_merge.go) against a reference
// written apart from the proxy, from LogQL's documented meaning: a series is the stream and every label the parser
// extracts less the unwrapped one, and the function is taken per series over the window (t-range, t] at every step. A
// window without a sample has no point. The reference is held to recorded Loki answers by the Loki differential of
// internal/querycorpus (TestBareRootBucketMergeMatchesLoki).

// lokiRootWindows is the reference: the series (their labels) and the function of each over every evaluation time.
func lokiRootWindows(s dynWindowScenario) map[string]map[int64]float64 {
	out := map[string]map[int64]float64{}
	for _, t := range s.times() {
		type sample struct {
			ts int64
			v  float64
		}
		perSeries := map[string][]sample{}
		for _, row := range s.rows {
			if row.TS <= t-int64(s.window) || row.TS > t {
				continue
			}
			labels := map[string]string{"app": "dw", "pod": streamLabel(row.Stream, "pod")}
			for k, v := range row.Labels {
				labels[k] = v
			}
			key := labelsSortedKey(labels)
			perSeries[key] = append(perSeries[key], sample{row.TS, row.Value})
		}
		for key, samples := range perSeries {
			sort.SliceStable(samples, func(i, j int) bool { return samples[i].ts < samples[j].ts })
			vs := make([]float64, len(samples))
			for i, sm := range samples {
				vs[i] = sm.v
			}
			var v float64
			switch s.fn {
			case "first_over_time":
				v = vs[0]
			case "last_over_time":
				v = vs[len(vs)-1]
			default:
				v = rangeFuncOf(s.fn, vs)
			}
			if out[key] == nil {
				out[key] = map[int64]float64{}
			}
			out[key][t] = v
		}
	}
	return out
}

// withoutDerivedLevel drops the labels the answer derives for every series and the reference does not model: the
// level fields of an entry and the service name.
func withoutDerivedLevel(got map[string]map[int64]float64) map[string]map[int64]float64 {
	out := map[string]map[int64]float64{}
	for key, points := range got {
		var kept []string
		for _, kv := range strings.Split(key, ",") {
			if strings.HasPrefix(kv, "detected_level=") || strings.HasPrefix(kv, "level=") || strings.HasPrefix(kv, "service_name=") {
				continue
			}
			kept = append(kept, kv)
		}
		out[strings.Join(kept, ",")] = points
	}
	return out
}

// hasSeriesTie reports two lines of one series at the same time with different values.
func hasSeriesTie(s dynWindowScenario) bool {
	seen := map[string]float64{}
	for _, row := range s.rows {
		labels := map[string]string{"app": "dw", "pod": streamLabel(row.Stream, "pod")}
		for k, v := range row.Labels {
			labels[k] = v
		}
		key := fmt.Sprintf("%s@%d", labelsSortedKey(labels), row.TS)
		if v, ok := seen[key]; ok && v != row.Value {
			return true
		}
		seen[key] = row.Value
	}
	return false
}

// TestBareRootBucketMergeMatchesReference: over generated rows and sliding windows (a range equal to the step, twice
// it, five times it, and one the step does not divide), first, last, avg, stddev, stdvar and sum over time at the root over
// a json or a logfmt parser answer the reference's series and values from one stats read, with no raw rows, on
// VictoriaLogs v1.49.0 and v1.56.0.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge, semantics/unwrap-bare-root-sum-series
func TestBareRootBucketMergeMatchesReference(t *testing.T) {
	fns := []string{"first_over_time", "last_over_time", "avg_over_time", "stddev_over_time", "stdvar_over_time", "sum_over_time"}
	for _, version := range []string{"v1.49.0", "v1.56.0"} {
		for _, parser := range []string{"json", "logfmt"} {
			for _, fn := range fns {
				name := fmt.Sprintf("%s/%s/%s", version, parser, fn)
				t.Run(name, func(t *testing.T) {
					rnd := rand.New(rand.NewSource(int64(len(name))*7919 + 17))
					for i := 0; i < 4; i++ {
						s := generateDynWindowScenario(rnd, "", "", fn, parser)
						s.bare = true
						if (fn == "first_over_time" || fn == "last_over_time") && hasSeriesTie(s) {
							// Lines of one series at the same time: Loki and VictoriaLogs each choose among them in an
							// order of their own (semantics/unwrap-first-last-under-aggregation), so the value is no
							// reference; the tie shapes are held by the Loki differential instead.
							continue
						}
						if i == 3 {
							s.window = s.step // a range equal to the step
						}
						emu := &vlemu.Emulator{T: t, Rows: s.rows, Field: "amount", Version: version}
						got, code, body := runDynWindowScenario(t, emu, s, Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
						if code != 200 {
							t.Fatalf("#%d %s: %d %s", i, s.query(), code, body)
						}
						if strings.Contains(body, dynamicSeriesHashLabel) {
							t.Fatalf("#%d %s: the answer names the series value: %.300s", i, s.query(), body)
						}
						compareDynWindows(t, fmt.Sprintf("#%d", i), s, withoutDerivedLevel(got), lokiRootWindows(s))
						requireRootBucketStatsRead(t, emu, fmt.Sprintf("#%d %s", i, s.query()))
					}
				})
			}
		}
	}
}

// The canonical value of a series holds the stream, the level fields and the parsed labels: a stored field of the
// selected rows outside them (structured metadata, which the raw evaluator exposes as a label), or one named like the
// unwrapped label, leaves the request to the raw evaluator.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootStoredFieldsHeld(t *testing.T) {
	for _, tc := range []struct {
		name         string
		fields, sfn  []string
		unwrap       string
		wantProceeds bool
	}{
		{"stream labels and VictoriaLogs' own", []string{"_time", "_msg", "_stream", "_stream_id", "app", "pod", "level", "detected_level"}, []string{"app", "pod"}, "amount", true},
		{"a stored level field", []string{"_time", "_msg", "_stream", "_stream_id", "app", "detected_level"}, []string{"app"}, "amount", true},
		{"structured metadata", []string{"_time", "_msg", "_stream", "_stream_id", "app", "trace_id"}, []string{"app"}, "amount", false},
		{"a stored field of the unwrapped name", []string{"_time", "_msg", "_stream", "_stream_id", "app", "amount"}, []string{"app", "amount"}, "amount", false},
		{"no rows", nil, nil, "amount", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seen []string
			var seenMu sync.Mutex
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				seenMu.Lock()
				seen = append(seen, r.URL.Path)
				seenMu.Unlock()
				names := tc.fields
				if r.URL.Path == "/select/logsql/stream_field_names" {
					names = tc.sfn
				}
				var b strings.Builder
				b.WriteString(`{"values":[`)
				for i, n := range names {
					if i > 0 {
						b.WriteByte(',')
					}
					fmt.Fprintf(&b, `{"value":%q,"hits":1}`, n)
				}
				b.WriteString(`]}`)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(b.String()))
			}))
			defer backend.Close()
			p := newTestProxy(t, backend.URL)
			from := time.Unix(1_800_000_000, 0)
			got := p.rootStoredFieldsHeld(context.Background(), `app:="a" | unpack_json | filter x`, from, from.Add(time.Hour), tc.unwrap)
			if got != tc.wantProceeds {
				t.Fatalf("rootStoredFieldsHeld = %v, want %v (calls %v)", got, tc.wantProceeds, seen)
			}
		})
	}
	// A failed probe is no proof: the request stays on the raw evaluator.
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "x", http.StatusInternalServerError) }))
	defer failing.Close()
	p := newTestProxy(t, failing.URL)
	if p.rootStoredFieldsHeld(context.Background(), `app:="a" | unpack_json`, time.Unix(1_800_000_000, 0), time.Unix(1_800_003_600, 0), "amount") {
		t.Fatal("a failed field_names call proved the stored fields")
	}
}

// What the profile reads from the pipeline decides whether the canonical value can name the series.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestPlainParserExposure(t *testing.T) {
	for _, tc := range []struct {
		name string
		e    *lineFieldExposure
		want bool
	}{
		{"no profile reading", nil, true},
		{"a full json", &lineFieldExposure{jsonAll: true}, true},
		{"a full logfmt", &lineFieldExposure{logfmtAll: true, logfmt: true}, true},
		{"the error filter of an unwrap", &lineFieldExposure{jsonAll: true, filters: []lineFieldFilter{{name: "__error__"}}}, true},
		{"an extraction list", &lineFieldExposure{jsonAll: true, extractions: []lineExtraction{{name: "a"}}}, false},
		{"a label filter", &lineFieldExposure{jsonAll: true, filters: []lineFieldFilter{{name: "status"}}}, false},
		{"a regexp", &lineFieldExposure{jsonAll: true, regexps: []*regexp.Regexp{regexp.MustCompile("a")}}, false},
		{"a label_format", &lineFieldExposure{jsonAll: true, labelFormats: []labelFormatTarget{{name: "a"}}}, false},
		{"a keep", &lineFieldExposure{jsonAll: true, kept: map[string]bool{"a": true}}, false},
		{"an unpack", &lineFieldExposure{jsonAll: true, unpack: true}, false},
		{"a placeholder line", &lineFieldExposure{jsonAll: true, placeholderLine: true}, false},
		{"no full parser", &lineFieldExposure{}, false},
		{"a list of plain keys", &lineFieldExposure{extractions: []lineExtraction{{name: "a", path: []string{"a"}}, {name: "b", path: []string{"b"}, logfmt: true}}}, true},
		{"a list and the error filter", &lineFieldExposure{extractions: []lineExtraction{{name: "a", path: []string{"a"}}}, filters: []lineFieldFilter{{name: "__error__"}}}, true},
		{"a list with an alias", &lineFieldExposure{extractions: []lineExtraction{{name: "a", path: []string{"x"}}}}, false},
		{"a list with a path", &lineFieldExposure{extractions: []lineExtraction{{name: "a", path: []string{"a", "b"}}}}, false},
		{"a list and a label filter", &lineFieldExposure{extractions: []lineExtraction{{name: "a", path: []string{"a"}}}, filters: []lineFieldFilter{{name: "a"}}}, false},
		{"a list and a keep", &lineFieldExposure{extractions: []lineExtraction{{name: "a", path: []string{"a"}}}, kept: map[string]bool{"a": true}}, false},
		{"a list and a regexp", &lineFieldExposure{extractions: []lineExtraction{{name: "a", path: []string{"a"}}}, regexps: []*regexp.Regexp{regexp.MustCompile("a")}}, false},
	} {
		if got := plainParserExposure(tc.e); got != tc.want {
			t.Errorf("%s: plainParserExposure = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// Every request the merge cannot hold is the raw evaluator's, with the same answer: a range shorter than the step, a
// profile other than Loki's, and any query the root identity does not name.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootBucketMergeLeavesWhatItCannotHold(t *testing.T) {
	lokiProfile := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	for _, tc := range []struct {
		name string
		cfg  Config
		edit func(*dynWindowScenario)
	}{
		{"a range shorter than the step", lokiProfile, func(s *dynWindowScenario) { s.window = s.step / 2 }},
		{"a profile other than Loki's", Config{LabelStyle: LabelStylePassthrough, MetadataFieldMode: MetadataFieldModeNative}, nil},
		{"lowering off", Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, DisableQueryPlanLowering: true}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rnd := rand.New(rand.NewSource(7))
			s := generateDynWindowScenario(rnd, "", "", "avg_over_time", "json")
			s.bare = true
			if tc.edit != nil {
				tc.edit(&s)
			}
			emu := &vlemu.Emulator{T: t, Rows: s.rows, Field: "amount", Version: "v1.56.0"}
			_, code, body := runDynWindowScenario(t, emu, s, tc.cfg)
			if code != 200 {
				t.Fatalf("%d %s", code, body)
			}
			for _, c := range emu.EndpointCalls("/select/logsql/stats_query_range") {
				if strings.Contains(c, dynamicSeriesHashLabel) {
					t.Fatalf("the merge read %s", c)
				}
			}
		})
	}
}

// A result over the series limit is answered as the raw evaluator answers it: the merge gives the request back, so
// its status and body (an error for an API client, the partial answer of a Drilldown request) are main's.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootBucketMergeSeriesLimitIsTheRawAnswer(t *testing.T) {
	base := time.Unix(1_800_000_000, 0).Truncate(time.Minute)
	var rows []vlemu.Row
	for i := 0; i < 700; i++ {
		ts := base.Add(time.Duration(i%50) * time.Second).UnixNano()
		labels := map[string]string{"req": fmt.Sprintf("r%04d", i)}
		rows = append(rows, vlemu.Row{TS: ts, Stream: `{app="dw",pod="a"}`, Labels: labels, Value: float64(i), Msg: fmt.Sprintf(`{"amount":%d,"req":"r%04d"}`, i, i)})
	}
	s := dynWindowScenario{fn: "avg_over_time", parser: "json", bare: true, window: 5 * time.Minute, step: time.Minute, start: base.Add(time.Minute).UnixNano(), end: base.Add(2 * time.Minute).UnixNano(), rows: rows}
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	run := func(lowering bool, headers map[string]string) (int, string, int) {
		backend := httptest.NewServer((&vlemu.Emulator{T: t, Rows: s.rows, Field: "amount", Version: "v1.56.0"}).Handler())
		defer backend.Close()
		c := cfg
		c.BackendURL, c.LogLevel, c.BackendMinVersion, c.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
		c.DisableQueryPlanLowering = !lowering
		c.MaxStatsQuerySeries = 500
		p, err := New(c)
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestProxy(p)
		if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
			t.Fatal(err)
		}
		params := url.Values{"query": {s.query()}, "start": {strconv.FormatInt(s.start/1e9, 10)}, "end": {strconv.FormatInt(s.end/1e9, 10)}, "step": {"60"}}
		h := map[string]string{"X-Scope-OrgID": "0"}
		for k, v := range headers {
			h[k] = v
		}
		res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+params.Encode(), h)
		return res.Code, res.Body.String(), 0
	}
	for name, headers := range map[string]map[string]string{
		"api client": nil,
		"drilldown":  {"X-Query-Tags": "Source=grafana-lokiexplore-app"},
	} {
		t.Run(name, func(t *testing.T) {
			wantCode, wantBody, _ := run(false, headers)
			gotCode, gotBody, _ := run(true, headers)
			var g, w any
			_ = stdjson.Unmarshal([]byte(gotBody), &g)
			_ = stdjson.Unmarshal([]byte(wantBody), &w)
			// The order of the series of a matrix is no part of the answer (the raw evaluator's is its read order).
			sortMatrix(g)
			sortMatrix(w)
			if gotCode != wantCode || !reflect.DeepEqual(g, w) {
				t.Fatalf("lowering on answers %d %.300s\nlowering off answers %d %.300s", gotCode, gotBody, wantCode, wantBody)
			}
		})
	}
}

// sortMatrix puts the series of a decoded matrix answer in the order of their labels.
func sortMatrix(v any) {
	top, _ := v.(map[string]any)
	data, _ := top["data"].(map[string]any)
	result, _ := data["result"].([]any)
	sort.Slice(result, func(i, j int) bool {
		a, _ := stdjson.Marshal(result[i].(map[string]any)["metric"])
		b, _ := stdjson.Marshal(result[j].(map[string]any)["metric"])
		return string(a) < string(b)
	})
}

// A window whose stats answer cannot fit the read's body limit goes to the raw evaluator before the read, and a
// verdict that sent a window there is kept, scoped like the metadata listings it comes from; a count that cannot be
// read, or an answer that fits, leaves the read to go on.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootProbeVerdicts(t *testing.T) {
	from := time.Unix(1_800_000_000, 0)
	to := from.Add(time.Hour)
	type backendCalls struct{ fields, streams, count int }
	serve := func(fieldHits int64, extraStored bool, count string, countStatus int) (*httptest.Server, *backendCalls) {
		calls := &backendCalls{}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/select/logsql/field_names":
				calls.fields++
				names := fmt.Sprintf(`{"value":"_msg","hits":%d},{"value":"app","hits":%d}`, fieldHits, fieldHits)
				if extraStored {
					names += fmt.Sprintf(`,{"value":"trace_id","hits":%d}`, fieldHits/2)
				}
				_, _ = w.Write([]byte(`{"values":[` + names + `]}`))
			case "/select/logsql/stream_field_names":
				calls.streams++
				_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
			default:
				calls.count++
				w.WriteHeader(countStatus)
				_, _ = w.Write([]byte(count + "\n"))
			}
		}))
		return srv, calls
	}
	probe := func(p *Proxy, agg string) string {
		return p.rootProbe(context.Background(), `app:="a" | unpack_json`, from, to, "amount", 66, agg)
	}
	t.Run("rows that cannot fill the answer need no count", func(t *testing.T) {
		srv, calls := serve(500, false, `{"u":"1"}`, 200)
		defer srv.Close()
		if v := probe(newTestProxy(t, srv.URL), avgBucketSum); v != "" || calls.count != 0 {
			t.Fatalf("verdict %q with %d count calls", v, calls.count)
		}
	})
	t.Run("many series do not fit and the verdict is kept", func(t *testing.T) {
		srv, calls := serve(300_000, false, `{"u":"54486"}`, 200)
		defer srv.Close()
		p := newTestProxy(t, srv.URL)
		if v := probe(p, avgBucketSum); v != rootTooLarge {
			t.Fatalf("verdict %q, want %q", v, rootTooLarge)
		}
		first := *calls
		if v := probe(p, avgBucketSum); v != rootTooLarge || *calls != first {
			t.Fatalf("a repeat sent calls: %+v then %+v (verdict %q)", first, *calls, v)
		}
		if v := probe(p, firstBucketStats); v != "" {
			t.Fatalf("one result per bucket fits, got %q", v)
		}
	})
	t.Run("stored fields the canonical value cannot hold are kept too", func(t *testing.T) {
		srv, calls := serve(1000, true, `{"u":"1"}`, 200)
		defer srv.Close()
		p := newTestProxy(t, srv.URL)
		if v := probe(p, avgBucketSum); v != rootLabelsUnproven {
			t.Fatalf("verdict %q", v)
		}
		first := *calls
		if v := probe(p, avgBucketSum); v != rootLabelsUnproven || *calls != first {
			t.Fatalf("a repeat sent calls: %+v then %+v", first, *calls)
		}
	})
	t.Run("a count that cannot be read leaves the read to go on, and is not kept", func(t *testing.T) {
		srv, calls := serve(300_000, false, `boom`, 500)
		defer srv.Close()
		p := newTestProxy(t, srv.URL)
		if v := probe(p, avgBucketSum); v != "" {
			t.Fatalf("verdict %q", v)
		}
		// Each probe sends the small first count (rootFirstTail) and the tail count, and keeps neither.
		if v := probe(p, avgBucketSum); v != "" || calls.count != 4 {
			t.Fatalf("verdict %q after %d count calls", v, calls.count)
		}
	})
	t.Run("a proceed is never kept", func(t *testing.T) {
		srv, calls := serve(500, false, `{"u":"1"}`, 200)
		defer srv.Close()
		p := newTestProxy(t, srv.URL)
		probe(p, avgBucketSum)
		probe(p, avgBucketSum)
		if calls.fields != 2 {
			t.Fatalf("%d field listings for two probes: a proceed was kept", calls.fields)
		}
	})
	t.Run("another tenant does not meet the verdict", func(t *testing.T) {
		srv, calls := serve(1000, true, `{"u":"1"}`, 200)
		defer srv.Close()
		p := newTestProxy(t, srv.URL)
		probe(p, avgBucketSum)
		other := context.WithValue(context.Background(), orgIDKey, "other")
		before := calls.fields
		p.rootProbe(other, `app:="a" | unpack_json`, from, to, "amount", 66, avgBucketSum)
		if calls.fields == before {
			t.Fatal("a verdict was read across tenants")
		}
	})
}

// requireRootBucketStatsRead distinguishes the first-window conversion check from a raw evaluator scan.
func requireRootBucketStatsRead(t *testing.T, emu *vlemu.Emulator, query string) {
	t.Helper()
	raw := emu.EndpointCalls("/select/logsql/query")
	if len(raw) > 1 || len(raw) == 1 && !strings.Contains(raw[0], `| filter __lvp_bad:="1"`) {
		t.Fatalf("%s: expected at most the first-window conversion check, got %v", query, raw)
	}
	if reads := emu.EndpointCalls("/select/logsql/stats_query_range"); len(reads) != 1 {
		t.Fatalf("%s: %d stats reads, want one: %v", query, len(reads), reads)
	}
}
