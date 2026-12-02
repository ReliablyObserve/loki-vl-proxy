package proxy

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sort"
	"strings"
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
// it, five times it, and one the step does not divide), first, last, avg, stddev and stdvar over time at the root over
// a json or a logfmt parser answer the reference's series and values from one stats read, with no raw rows, on
// VictoriaLogs v1.49.0 and v1.54.0.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootBucketMergeMatchesReference(t *testing.T) {
	fns := []string{"first_over_time", "last_over_time", "avg_over_time", "stddev_over_time", "stdvar_over_time"}
	for _, version := range []string{"v1.49.0", "v1.54.0"} {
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
						if raw := emu.EndpointCalls("/select/logsql/query"); len(raw) > 0 {
							t.Fatalf("#%d %s: read raw rows: %s", i, s.query(), raw[0])
						}
						if reads := emu.EndpointCalls("/select/logsql/stats_query_range"); len(reads) != 1 {
							t.Fatalf("#%d %s: %d stats reads, want one: %v", i, s.query(), len(reads), reads)
						}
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
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				seen = append(seen, r.URL.Path)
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
			emu := &vlemu.Emulator{T: t, Rows: s.rows, Field: "amount", Version: "v1.54.0"}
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
