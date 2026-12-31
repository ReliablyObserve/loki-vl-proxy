package proxy

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// The settled steps of an answer written in Loki's series order (Prometheus' label order: label by label, a set that
// is a prefix of another first) are merged in that order: the order is learned from an answer of several series and
// kept under :order-labels, apart from :order, which a binary that knows only the key text and fold orders reads. An
// :order written without :order-labels (by such a binary) allows the label order not.
//
// conformance: semantics/metric-series-order-label-prefix
func TestQueryStepsLearnLokiLabelOrder(t *testing.T) {
	series := func(metrics ...string) []*statsExtentSeries {
		out := make([]*statsExtentSeries, 0, len(metrics))
		for _, m := range metrics {
			out = append(out, &statsExtentSeries{metric: []byte(m)})
		}
		return out
	}
	// Loki's order; neither the key text's (`{}` last) nor the fold's (`b` before `aa`).
	loki := []string{`{}`, `{"aa":"1"}`, `{"b":"1"}`, `{"e":""}`}
	f := &statsExtentFragment{names: []string{"", "", "ordered-json-raw"}, series: series(loki...)}
	if got := queryStepsOrders(f); got != queryStepsOrderPrometheus {
		t.Fatalf("orders of Loki's answer: %b, want only the label order", got)
	}
	cc := cache.New(time.Minute, 100)
	defer cc.Close()
	p := &Proxy{cache: cc, queryRangeExtentCacheTTL: time.Minute}
	p.storeQueryStepsOrder("k", f)
	shuffled := series(loki[3], loki[1], loki[0], loki[2])
	order, ok := p.orderQuerySteps(context.Background(), "k", shuffled, queryStepsKeysOfAll(t, shuffled), nil)
	if !ok {
		t.Fatal("the learned label order does not merge")
	}
	for i, s := range order {
		if string(s.metric) != loki[i] {
			t.Fatalf("merged order %d: %s, want %s", i, s.metric, loki[i])
		}
	}
	if raw, _ := cc.Get("k:order"); string(raw) != "0" {
		t.Fatalf(":order %q: the orders an older binary knows hold no bit it does not", raw)
	}
	// An :order of an older binary, without :order-labels.
	cc.Invalidate("k:order-labels")
	again := series(loki[3], loki[1], loki[0], loki[2])
	if _, ok := p.orderQuerySteps(context.Background(), "k", again, queryStepsKeysOfAll(t, again), nil); ok {
		t.Fatal("an :order without :order-labels merged in the label order")
	}
}

// The evaluators write their series in Loki's order: the ordered JSON evaluator (buildOrderedJSONMetric) and the
// bucket matrix (hitsRangeMetricSeries), whose keys' text orders `{}` last and `_35402` before `_3540`.
//
// conformance: semantics/metric-series-order-label-prefix
func TestMetricWritersOrderSeriesAsLoki(t *testing.T) {
	labels := []map[string]string{{}, {"_3540": "", "x": "1"}, {"_35402": "", "x": "1"}, {"aa": "1"}, {"b": "1"}, {"e": ""}}
	at := time.Unix(1_800_000_000, 0)
	series := map[string]manualSeriesSamples{}
	for _, l := range labels {
		series[canonicalLabelsKey(l)] = manualSeriesSamples{Metric: l, Samples: []rangeMetricSample{{ts: at.Add(-30 * time.Second).UnixNano(), value: 1}}}
	}
	check := func(name string, metrics []map[string]string) {
		t.Helper()
		if len(metrics) != len(labels) {
			t.Fatalf("%s: %d series", name, len(metrics))
		}
		for i, m := range metrics {
			if canonicalLabelsKey(m) != canonicalLabelsKey(labels[i]) {
				t.Fatalf("%s: series %d is %v, want %v", name, i, m, labels[i])
			}
		}
	}
	rows, err := hitsRangeMetricSeries("count_over_time", series, at, at, time.Minute, time.Minute, 1<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	var got []map[string]string
	for _, r := range rows {
		got = append(got, r["metric"].(map[string]string))
	}
	check("bucket matrix", got)
	body, err := buildOrderedJSONMetric(context.Background(), &orderedJSONMetricPlan{function: "count_over_time", window: time.Minute}, series, at, at, time.Minute, true, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var resp struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatal(err)
	}
	got = got[:0]
	for _, r := range resp.Data.Result {
		got = append(got, r.Metric)
	}
	check("ordered JSON evaluator", got)
}

// queryStepsKeysOfAll are the keys of each series, as mergeQuerySteps reads them.
func queryStepsKeysOfAll(t *testing.T, order []*statsExtentSeries) []queryStepsSeriesKeys {
	t.Helper()
	keys := make([]queryStepsSeriesKeys, len(order))
	for i, s := range order {
		k, ok := queryStepsKeysOf(s.metric)
		if !ok {
			t.Fatalf("keys of %s", s.metric)
		}
		keys[i] = k
	}
	return keys
}

// The steps of a nested without over a bare logfmt (logfmtIdentityWithoutNestedStepsRoute) merge in Prometheus' label
// order, Loki's order of a matrix, whatever orders the answers so far allowed. Kept steps whose answers allowed both
// the fold and the label order, with fresh steps of a moved window alike in both (`/a`, `/p0`), hold series the two
// orders place apart (`/p10`: after `/p2` by the fold's lengths, before it by the labels): the nested route merges them
// in the label order, another route with the same learned orders refuses the merge (the whole window is evaluated).
//
// conformance: semantics/logfmt-identity-without-busy-nested-range
func TestNestedWithoutStepsMergeInLokiOrder(t *testing.T) {
	piece := func(route string, k int64, metrics ...string) *statsExtentFragment {
		f := &statsExtentFragment{from: k, to: k, names: []string{statsExtentBodyHead, statsExtentBodyTail, route, ""}}
		for _, m := range metrics {
			f.series = append(f.series, &statsExtentSeries{metric: []byte(m), points: []statsExtentPoint{{k: k, raw: []byte(`[1700000000,"1"]`)}}})
		}
		return f
	}
	for _, tc := range []struct {
		route string
		merge bool
	}{
		{logfmtIdentityWithoutNestedStepsRoute, true},
		{"ordered-json-raw", false},
	} {
		p := newExtentTestProxy(t, "http://127.0.0.1:1", true, 1<<20)
		ctx := context.Background()
		// The orders the kept answers allowed: the fold's and the labels'.
		p.cache.SetWithTTL("k:order", []byte(strconv.Itoa(queryStepsOrderFold)), time.Minute)
		p.cache.SetWithTTL("k:order-labels", []byte(strconv.Itoa(queryStepsOrderPrometheus)), time.Minute)
		old := piece(tc.route, 1, `{"path":"/p2"}`, `{"path":"/p10"}`)
		gap := piece(tc.route, 2, `{"path":"/a"}`, `{"path":"/p0"}`)
		if got := queryStepsOrders(gap); got&(queryStepsOrderFold|queryStepsOrderPrometheus) != queryStepsOrderFold|queryStepsOrderPrometheus {
			t.Fatalf("orders of the fresh answer: %b, want the fold's and the labels'", got)
		}
		body, ok := p.renderQuerySteps(ctx, "k", []*statsExtentFragment{old, gap}, []*statsExtentFragment{gap})
		if ok != tc.merge {
			t.Fatalf("%s: merged %v, want %v", tc.route, ok, tc.merge)
		}
		if !ok {
			continue
		}
		var got struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatalf("%s: %v: %s", tc.route, err, body)
		}
		want := []string{"/a", "/p0", "/p10", "/p2"}
		if len(got.Data.Result) != len(want) {
			t.Fatalf("%s: %d series, want %d: %s", tc.route, len(got.Data.Result), len(want), body)
		}
		for i, w := range want {
			if path := got.Data.Result[i].Metric["path"]; path != w {
				t.Fatalf("%s: series %d is %s, want %s (Prometheus' label order): %s", tc.route, i, path, w, body)
			}
		}
	}
}

// TestQueryStepsRunFoldsLeaf: a missing range of a nested without whose steps merge across the route's evaluators reads
// its leaf folded past the line ceiling, as the whole window does, so its steps merge with the kept ones; a missing range
// of any other query keeps its leaf unfolded, and a request the steps did not start folds as before.
//
// conformance: semantics/logfmt-identity-without-busy-nested-range
func TestQueryStepsRunFoldsLeaf(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  *queryStepsRun
		want bool
	}{
		{"no steps run", nil, true},
		{"the whole window", &queryStepsRun{query: `sum without (pod) (count_over_time({app="gs"} | logfmt [1m]))`}, true},
		{"a missing range of a nested without", &queryStepsRun{inner: true,
			query: `max by (path) (sum without (pod) (bytes_over_time({app="gs"} | logfmt [1m])))`}, true},
		{"a missing range of a nested without of a rate", &queryStepsRun{inner: true,
			query: `max by (path) (sum without (pod) (rate({app="gs"} | logfmt [1m])))`}, true},
		{"a missing range of a lone without", &queryStepsRun{inner: true,
			query: `sum without (pod) (count_over_time({app="gs"} | logfmt [1m]))`}, false},
		{"a missing range of an average of rates", &queryStepsRun{inner: true,
			query: `avg by (path) (sum without (pod) (rate({app="gs"} | logfmt [1m])))`}, false},
	} {
		if got := tc.run.foldsLeaf(); got != tc.want {
			t.Errorf("%s: foldsLeaf = %v, want %v", tc.name, got, tc.want)
		}
	}
}
