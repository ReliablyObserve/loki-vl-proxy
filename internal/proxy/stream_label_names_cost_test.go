package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// costWorkload is one stream and the field names VictoriaLogs lists for it.
type costWorkload struct {
	name   string
	stream string // the _stream text
	names  string // the field name listing
	first  string // a stream label name to group and list values by
	labels []string
}

func costWorkloadOf(name string, labels []string) costWorkload {
	var stream, names []string
	for i, l := range labels {
		stream = append(stream, fmt.Sprintf("%s=%q", l, "v"+strconv.Itoa(i)))
		names = append(names, fmt.Sprintf(`{"value":%q,"hits":3}`, l))
	}
	stream = append(stream, `app="shop"`)
	names = append(names, `{"value":"app","hits":3}`)
	return costWorkload{name: name, stream: "{" + strings.Join(stream, ",") + "}",
		names: `{"values":[` + strings.Join(names, ",") + `]}`, first: labels[0], labels: labels}
}

// sameStreamNameCalls reports whether two runs made the VictoriaLogs calls the rule allows: every shape makes the same
// calls (first read, exact repeat, moved window) on the named stream and on the control. The label list and the label
// values fill their stored inventory in the background, so how many segments a read still has to fetch depends on
// whether that fill had finished (a loaded runner under -race decides it); for these two the first read and the repeat
// must be equal and a moved window must not read more than the first read did, after inventoryCallsFloor.
func sameStreamNameCalls(shape string, got, want [3]int) bool {
	if shape == "labels" || shape == "label values" {
		return got[0] == want[0] && got[1] == want[1] && got[2] <= got[0] && want[2] <= want[0]
	}
	return got == want
}

// inventoryCallsFloor settles the two shapes whose counts depend on the background inventory fill: while the named
// and the control run disagree on them, both are run again (twice at most) and each count is the lowest seen, the count
// of a read the fill did not add to. A read the name rule adds on its own path stays in every run and in the floor.
func inventoryCallsFloor(t *testing.T, got, want *costRun, rerun func() (costRun, costRun)) {
	t.Helper()
	shapes := []string{"labels", "label values"}
	agree := func() bool {
		for _, s := range shapes {
			if !sameStreamNameCalls(s, got.calls[s], want.calls[s]) {
				return false
			}
		}
		return true
	}
	lower := func(a, b [3]int) (m [3]int) {
		for i := range m {
			m[i] = min(a[i], b[i])
		}
		return m
	}
	for try := 0; try < 2 && !agree(); try++ {
		g, w := rerun()
		for _, s := range shapes {
			got.calls[s], want.calls[s] = lower(got.calls[s], g.calls[s]), lower(want.calls[s], w.calls[s])
		}
	}
}

// costRun is the answers and VictoriaLogs call counts of one workload: per request shape, the first read, the exact
// repeat and the window moved by five minutes.
type costRun struct {
	status map[string][3]int
	calls  map[string][3]int
	body   map[string][3]string
	plan   map[string]string // X-Loki-VL-Query-Plan-Lowering of the first read: on or off
	route  map[string]string // X-Loki-VL-Route of the first read ("" when no step route ran)
	// served is "native" when the first read was answered by the typed lowering (loki_vl_proxy_lowering_shadow_total
	// result="flipped" grew) and "delegated" when the string translator or the proxy's own evaluation answered it.
	served map[string]string
}

// flippedCount is the sum of loki_vl_proxy_lowering_shadow_total{result="flipped"} over the constructs.
func flippedCount(t *testing.T, p *Proxy) int {
	t.Helper()
	n := 0
	for k, v := range shadowCounts(t, p) {
		if strings.HasPrefix(k, shadowFlipped+" ") {
			n += v
		}
	}
	return n
}

// Keep both windows behind the seal boundary. Even with the same end,
// a minute can become cacheable between the named and control reads.
// Leave a partial five-minute bucket on each side of the window.
func streamCostWindowEnd() time.Time {
	return time.Now().Add(-metadataInventorySealLag - streamCostShift).Truncate(5 * time.Minute).Add(-time.Minute)
}

const streamCostShift = 5 * time.Minute

// runStreamNamesCost issues the shapes of the stream label names set against a proxy that reports each request's own
// VictoriaLogs calls (X-Loki-VL-Backend-Calls). A missing header fails the test: a missing count is not a zero.
func runStreamNamesCost(t *testing.T, end time.Time, w costWorkload) costRun {
	return runStreamNamesCostWith(t, end, w, true, true)
}

// runStreamNamesCostWith is runStreamNamesCost with the calls header on or off (off: the counts are zero) and the
// typed query-plan lowering on or off (off: every query goes to the string translator, the planner setting
// -query-plan-lowering=false).
func runStreamNamesCostWith(t *testing.T, end time.Time, w costWorkload, header, lowering bool) costRun {
	t.Helper()
	var backendCalls atomic.Int64
	backend := streamNamesBackendFor(t, w.stream, w.names, &backendCalls)
	defer backend.Close()
	p, err := New(Config{
		BackendURL: backend.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error", DisableQueryPlanLowering: !lowering,
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, DebugVLCallsHeader: header,
	})
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)

	window := func(shift time.Duration) url.Values {
		return url.Values{"start": {strconv.FormatInt(end.Add(shift-time.Hour).UnixNano(), 10)},
			"end": {strconv.FormatInt(end.Add(shift).UnixNano(), 10)}}
	}
	sel := `{app="shop"}`
	type shape struct {
		name, path string
		params     url.Values
		header     http.Header
	}
	shapes := []shape{
		{"logs", "/loki/api/v1/query_range", url.Values{"query": {sel}, "limit": {"100"}}, nil},
		{"grouped metric", "/loki/api/v1/query_range", url.Values{"query": {fmt.Sprintf("sum by (%s) (count_over_time(%s[1m]))", w.first, sel)}, "step": {"60"}}, nil},
		{"series", "/loki/api/v1/series", url.Values{"match[]": {sel}}, nil},
		{"labels", "/loki/api/v1/labels", url.Values{"query": {sel}}, nil},
		{"label values", "/loki/api/v1/label/" + w.first + "/values", url.Values{"query": {sel}}, nil},
		{"detected labels", "/loki/api/v1/detected_labels", url.Values{"query": {sel}}, http.Header{"X-Query-Tags": {"Source=grafana-lokiexplore-app"}}},
		{"volume", "/loki/api/v1/index/volume", url.Values{"query": {sel}}, nil},
		// The lowering covers a log query with a line filter natively; a parser stage and an unwrapped range
		// function are translated by the string translator or evaluated by the proxy (named in the route header).
		{"lowered logs", "/loki/api/v1/query_range", url.Values{"query": {sel + ` |= "x"`}, "limit": {"100"}}, nil},
		{"parser logs", "/loki/api/v1/query_range", url.Values{"query": {sel + " | json"}, "limit": {"100"}}, nil},
		{"unwrap metric", "/loki/api/v1/query_range", url.Values{"query": {fmt.Sprintf("sum by (%s) (sum_over_time(%s | json | unwrap n [1m]))", w.first, sel)}, "step": {"60"}}, nil},
		{"error", "/loki/api/v1/query_range", url.Values{"query": {"sum by ("}, "step": {"60"}}, nil},
	}
	run := costRun{status: map[string][3]int{}, calls: map[string][3]int{}, body: map[string][3]string{},
		plan: map[string]string{}, route: map[string]string{}, served: map[string]string{}}
	for _, s := range shapes {
		var st, cl [3]int
		var bd [3]string
		for i, shift := range []time.Duration{0, 0, streamCostShift} {
			flippedBefore := flippedCount(t, p)
			q := window(shift)
			for k, v := range s.params {
				q[k] = v
			}
			req := httptest.NewRequest(http.MethodGet, s.path+"?"+q.Encode(), nil)
			for k, v := range s.header {
				req.Header[k] = v
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			raw := rec.Header().Get("X-Loki-VL-Backend-Calls")
			n, err := strconv.Atoi(raw)
			if !header {
				n, err = 0, nil
			}
			if err != nil {
				t.Fatalf("%s %s: X-Loki-VL-Backend-Calls %q is missing or not a number", w.name, s.name, raw)
			}
			b, _ := io.ReadAll(rec.Result().Body)
			st[i], cl[i], bd[i] = rec.Code, n, string(b)
			if i == 0 {
				run.plan[s.name] = rec.Header().Get("X-Loki-VL-Query-Plan-Lowering")
				run.route[s.name] = rec.Header().Get("X-Loki-VL-Route")
				run.served[s.name] = "delegated"
				if flippedCount(t, p) > flippedBefore {
					run.served[s.name] = "native"
				}
			}
		}
		run.status[s.name], run.calls[s.name], run.body[s.name] = st, cl, bd
	}
	return run
}

// The stream label name rule adds no VictoriaLogs read: for every shape of the set, the first read, the exact repeat
// and the moved window make as many calls on a stream whose names Loki keeps as written (a__b, a_, __x, _x, Ab__C) as
// on a stream whose names no rule touches, and an exact repeat makes no more than the first read (none on the live stack, measured). The same holds for a high-cardinality set
// of 300 stream label names (the per-tenant alias budget is 16384 names, not reached here), and for an error (no call, same status). A
// redundant read on the rule's path changes a count and fails this test.
//
// conformance: semantics/stream-label-names-renamed, quality/query-range-settled-steps
func TestStreamLabelNamesAddNoBackendCalls(t *testing.T) {
	small := []string{"a__b", "a_", "__x", "_x", "Ab__C"}
	smallControl := []string{"pa", "pb", "pc", "pd", "pe"}
	var big, bigControl []string
	for i := 0; i < 300; i++ {
		big = append(big, fmt.Sprintf("k%03d__%s_", i, []string{"x", "y", "z"}[i%3]))
		bigControl = append(bigControl, fmt.Sprintf("kc%03d", i))
	}
	for _, c := range []struct {
		name            string
		named, control  []string
		answersAsPushed bool
	}{{"small", small, smallControl, true}, {"high-cardinality", big, bigControl, true}} {
		t.Run(c.name, func(t *testing.T) {
			end := streamCostWindowEnd()
			got := runStreamNamesCost(t, end, costWorkloadOf("named "+c.name, c.named))
			want := runStreamNamesCost(t, end, costWorkloadOf("control "+c.name, c.control))
			inventoryCallsFloor(t, &got, &want, func() (costRun, costRun) {
				return runStreamNamesCost(t, end, costWorkloadOf("named "+c.name, c.named)), runStreamNamesCost(t, end, costWorkloadOf("control "+c.name, c.control))
			})
			shapes := make([]string, 0, len(got.calls))
			for s := range got.calls {
				shapes = append(shapes, s)
			}
			sort.Strings(shapes)
			for _, s := range shapes {
				if !sameStreamNameCalls(s, got.calls[s], want.calls[s]) {
					t.Errorf("%s: VictoriaLogs calls (first, repeat, moved) %v on the named stream, %v on the control", s, got.calls[s], want.calls[s])
				}
				if got.status[s] != want.status[s] {
					t.Errorf("%s: status %v on the named stream, %v on the control", s, got.status[s], want.status[s])
				}
				if got.calls[s][1] > got.calls[s][0] {
					t.Errorf("%s: an exact repeat made %d VictoriaLogs calls, more than the first read's %d", s, got.calls[s][1], got.calls[s][0])
				}
				t.Logf("%-16s calls first/repeat/moved %v  control %v  status %v", s, got.calls[s], want.calls[s], got.status[s])
			}
			if got.status["error"][0] != http.StatusBadRequest || got.calls["error"][0] != 0 {
				t.Errorf("error: status %d with %d calls, want 400 with none", got.status["error"][0], got.calls["error"][0])
			}
			// The telemetry setting keeps the answer: with the calls header off the metadata answers are the same bytes.
			plain := runStreamNamesCostWith(t, end, costWorkloadOf("named "+c.name, c.named), false, true)
			for _, s := range []string{"series", "labels", "label values", "detected labels"} {
				if plain.body[s] != got.body[s] || plain.status[s] != got.status[s] {
					t.Errorf("%s: the answer differs with the calls header off", s)
				}
			}
			// The names come back as pushed, all 300 of them.
			var labels struct{ Data []string }
			if err := json.Unmarshal([]byte(got.body["labels"][0]), &labels); err != nil {
				t.Fatalf("labels body: %v", err)
			}
			have := map[string]bool{}
			for _, l := range labels.Data {
				have[l] = true
			}
			for _, l := range c.named {
				if !have[l] {
					t.Errorf("label %q is not listed as pushed (%d names listed)", l, len(labels.Data))
				}
			}
		})
	}
}

// The rule adds no VictoriaLogs read under either planner setting: with the typed query-plan lowering on (a log query
// with a line filter is lowered natively) and off (-query-plan-lowering=false: every query goes to the string
// translator, the rollback), every shape makes as many calls on the stream whose names Loki keeps as written as on the
// control stream, answers the same status, and answers an exact repeat with no more calls than the first read. The
// planner setting each read ran under (X-Loki-VL-Query-Plan-Lowering), whether the lowering answered it (native:
// loki_vl_proxy_lowering_shadow_total result="flipped" grew) or the string translator or the proxy's own evaluation did
// (delegated), and the step route (X-Loki-VL-Route, empty for these single-call reads) must be the same for the named
// stream and the control, so a name never moves a query between the native and the delegated path.
//
// conformance: semantics/stream-label-names-renamed
func TestStreamLabelNamesAddNoBackendCallsPlannerSettings(t *testing.T) {
	named := []string{"a__b", "a_", "__x", "_x", "Ab__C"}
	control := []string{"pa", "pb", "pc", "pd", "pe"}
	for _, lowering := range []bool{true, false} {
		mode := map[bool]string{true: "lowering on", false: "lowering off"}[lowering]
		t.Run(mode, func(t *testing.T) {
			end := streamCostWindowEnd()
			got := runStreamNamesCostWith(t, end, costWorkloadOf("named", named), true, lowering)
			want := runStreamNamesCostWith(t, end, costWorkloadOf("control", control), true, lowering)
			inventoryCallsFloor(t, &got, &want, func() (costRun, costRun) {
				return runStreamNamesCostWith(t, end, costWorkloadOf("named", named), true, lowering), runStreamNamesCostWith(t, end, costWorkloadOf("control", control), true, lowering)
			})
			for s := range got.calls {
				if !sameStreamNameCalls(s, got.calls[s], want.calls[s]) || got.status[s] != want.status[s] {
					t.Errorf("%s: calls %v status %v on the named stream, calls %v status %v on the control",
						s, got.calls[s], got.status[s], want.calls[s], want.status[s])
				}
				if got.plan[s] != want.plan[s] || got.route[s] != want.route[s] || got.served[s] != want.served[s] {
					t.Errorf("%s: plan %q route %q served %s on the named stream, plan %q route %q served %s on the control",
						s, got.plan[s], got.route[s], got.served[s], want.plan[s], want.route[s], want.served[s])
				}
				if !lowering && got.served[s] == "native" {
					t.Errorf("%s: answered by the lowering with -query-plan-lowering=false", s)
				}
				if got.calls[s][1] > got.calls[s][0] {
					t.Errorf("%s: an exact repeat made %d calls, more than the first read's %d", s, got.calls[s][1], got.calls[s][0])
				}
			}
			if lowering && got.served["lowered logs"] != "native" {
				t.Errorf("a log query with a line filter is expected to be lowered natively, it was %s", got.served["lowered logs"])
			}
			for _, s := range []string{"lowered logs", "parser logs", "unwrap metric", "logs", "grouped metric"} {
				t.Logf("%-15s %s: plan=%q served=%s route=%q calls first/repeat/moved %v status %v", mode, s, got.plan[s], got.served[s], got.route[s], got.calls[s], got.status[s])
			}
		})
	}
}
