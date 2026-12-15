package proxy

import (
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// The bucket merge names a key of a line that is named like a stream label name_extracted, whatever its value, as
// Loki and the raw evaluator do (bare_root_collision_line.go). The reference is the raw evaluator (lowering off) over
// the same rows, held to recorded Loki answers by TestBareRootBucketMergeLevelExtractedMatchesLoki.

// rootSeriesLabelSets is the label sets (sorted keys) of the series the query's answer holds, with lowering on (the
// bucket merge) or off (the raw evaluator).
func rootSeriesLabelSets(t *testing.T, s dynWindowScenario, lowering bool) []string {
	t.Helper()
	emu := &vlemu.Emulator{T: t, Rows: s.rows, Field: "amount", Version: "v1.56.0"}
	backend := httptest.NewServer(emu.Handler())
	defer backend.Close()
	c := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	c.BackendURL, c.LogLevel, c.BackendMinVersion, c.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	c.DisableQueryPlanLowering = !lowering
	p, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	params := url.Values{"query": {s.query()}, "start": {strconv.FormatInt(s.start/1e9, 10)}, "end": {strconv.FormatInt(s.end/1e9, 10)}, "step": {strconv.FormatInt(int64(s.step/time.Second), 10)}}
	res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+params.Encode(), map[string]string{"X-Scope-OrgID": "0"})
	if res.Code != 200 {
		t.Fatalf("%d %s", res.Code, res.Body.String())
	}
	if lowering && len(emu.EndpointCalls("/select/logsql/query")) > 0 {
		t.Fatalf("%s: the merge read raw rows", s.query())
	}
	var out []string
	for _, m := range parseMatrix(t, res.Body.Bytes()) {
		out = append(out, labelsSortedKey(m))
	}
	sort.Strings(out)
	return out
}

// collisionScenario is lines of the keys parsed on the stream, every line of one series.
func collisionScenario(fn, parser, stream string, parsed map[string]string) dynWindowScenario {
	base := time.Unix(1_800_000_000, 0).Truncate(time.Minute)
	var rows []vlemu.Row
	for i := 0; i < 12; i++ {
		row := dynWindowRow(base.Add(time.Duration(i)*10*time.Second).UnixNano(), "a", parser, parsed, float64(i+1))
		row.Stream = stream
		rows = append(rows, row)
	}
	return dynWindowScenario{fn: fn, parser: parser, bare: true, window: 2 * time.Minute, step: time.Minute,
		start: base.Add(2 * time.Minute).UnixNano(), end: base.Add(3 * time.Minute).UnixNano(), rows: rows}
}

// TestBareRootBucketMergeNamesCollidingKeys: a parsed key named like a stream label is name_extracted when it holds the
// stream label's value, as when it holds another, for each key that collides, over json and logfmt; a key that does
// not collide keeps its name, and a level with no stream label is the level label.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootBucketMergeNamesCollidingKeys(t *testing.T) {
	for _, tc := range []struct {
		name, stream string
		parsed       map[string]string
		has, lacks   []string
	}{
		{"level equal to the stream's", `{app="dw",pod="a",level="info"}`, map[string]string{"level": "info", "route": "/x"},
			[]string{"level=info", "level_extracted=info", "route=/x"}, nil},
		{"level other than the stream's", `{app="dw",pod="a",level="info"}`, map[string]string{"level": "warn", "route": "/x"},
			[]string{"level=info", "level_extracted=warn", "route=/x"}, nil},
		{"no collision", `{app="dw",pod="a",level="info"}`, map[string]string{"route": "/x"},
			[]string{"level=info", "route=/x"}, []string{"level_extracted", "route_extracted"}},
		{"several keys, one equal and one not", `{app="dw",pod="a",level="info"}`, map[string]string{"level": "info", "pod": "a", "app": "other"},
			[]string{"app=dw", "app_extracted=other", "pod=a", "pod_extracted=a", "level_extracted=info"}, nil},
		{"a stream label other than level", `{app="dw",pod="a"}`, map[string]string{"pod": "a", "route": "/x"},
			[]string{"pod=a", "pod_extracted=a", "route=/x"}, []string{"level_extracted"}},
		{"level with no stream label", `{app="dw",pod="a"}`, map[string]string{"level": "warn"},
			[]string{"level=warn"}, []string{"level_extracted"}},
	} {
		for _, parser := range []string{"json", "logfmt"} {
			for _, fn := range []string{"first_over_time", "last_over_time", "avg_over_time", "stddev_over_time", "stdvar_over_time", "max_over_time", "min_over_time"} {
				t.Run(tc.name+"/"+parser+"/"+fn, func(t *testing.T) {
					sets := rootSeriesLabelSets(t, collisionScenario(fn, parser, tc.stream, tc.parsed), true)
					if len(sets) != 1 {
						t.Fatalf("%d series, want one: %v", len(sets), sets)
					}
					labels := "," + sets[0] + ","
					for _, want := range tc.has {
						if !strings.Contains(labels, ","+want+",") {
							t.Errorf("series {%s} lacks %s", sets[0], want)
						}
					}
					for _, no := range tc.lacks {
						if strings.Contains(labels, ","+no) {
							t.Errorf("series {%s} holds %s", sets[0], no)
						}
					}
				})
			}
		}
	}
}

// TestBareRootBucketMergeLabelsMatchTheRawEvaluator: over rows that collide with the stream's labels or do not (a
// level, a pod and an app key, the stream's value on some lines and another on the rest, and a key of its own now
// and then), the series' label sets of the bucket merge are those of the raw evaluator.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootBucketMergeLabelsMatchTheRawEvaluator(t *testing.T) {
	streams := []string{`{app="dw",pod="a",level="info"}`, `{app="dw",pod="b"}`, `{app="dw",pod="c",level="error"}`}
	pickOf := func(i int, stream string) map[string]string {
		p := map[string]string{"route": []string{"/x", "/y"}[i%2]}
		if i%3 != 2 {
			p["level"] = []string{"info", "warn", "error"}[(i/3)%3]
		}
		if i%4 == 1 {
			p["pod"] = []string{"a", "b", "c"}[i%3]
		}
		if i%5 == 0 {
			p["app"] = []string{"dw", "x"}[(i/5)%2]
		}
		if i%7 == 6 {
			p["req"] = "r" + strconv.Itoa(i)
		}
		return p
	}
	for _, parser := range []string{"json", "logfmt"} {
		for _, fn := range []string{"first_over_time", "last_over_time", "avg_over_time", "stddev_over_time", "stdvar_over_time"} {
			t.Run(parser+"/"+fn, func(t *testing.T) {
				base := time.Unix(1_800_000_000, 0).Truncate(time.Minute)
				var rows []vlemu.Row
				for i := 0; i < 90; i++ {
					stream := streams[i%len(streams)]
					row := dynWindowRow(base.Add(time.Duration(i)*3*time.Second).UnixNano()+int64(i), "a", parser, pickOf(i, stream), float64(i+1))
					row.Stream = stream
					rows = append(rows, row)
				}
				s := dynWindowScenario{fn: fn, parser: parser, bare: true, window: 2 * time.Minute, step: time.Minute,
					start: base.Add(2 * time.Minute).UnixNano(), end: base.Add(4 * time.Minute).UnixNano(), rows: rows}
				on, off := rootSeriesLabelSets(t, s, true), rootSeriesLabelSets(t, s, false)
				if strings.Join(on, "\n") != strings.Join(off, "\n") {
					t.Fatalf("merge:\n%s\nraw:\n%s", strings.Join(on, "\n"), strings.Join(off, "\n"))
				}
			})
		}
	}
}
