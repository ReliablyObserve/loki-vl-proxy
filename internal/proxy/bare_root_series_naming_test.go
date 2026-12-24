package proxy

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"slices"
	"testing"
	"time"
)

// Naming the series of a large root window side by side gives the series, keys and samples that naming them one by one
// does, with the keys Loki names alike (zone.code and zone_code on different lines) merged the same way.
//
// conformance: semantics/unwrap-bare-root-sum-series
func TestRootSeriesLabelsNamedSideBySideMatchOneByOne(t *testing.T) {
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/select/logsql/query" {
			return // no line holds two spellings
		}
		_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
	}))
	defer vl.Close()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	cfg.BackendURL, cfg.LogLevel = vl.URL, "error"
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	spec, ok := parseBareParserMetricCompatSpec(`sum_over_time({app="dw"} | json | unwrap n [20s])`)
	if !ok {
		t.Fatal("spec")
	}
	from := time.Unix(1000, 0)
	c := rootChunkRead{spec: spec, manualFunc: "sum", statsAggFunc: unwrapBucketAgg("sum"), base: `{app="dw"} | x`,
		startT: from.Add(20 * time.Second), endT: from.Add(20 * time.Second), step: 10 * time.Second, window: 20 * time.Second, bucket: 10 * time.Second}
	read := map[string]manualSeriesSamples{}
	for i := 0; i < 3*rootNamingParallelMin; i++ {
		value := fmt.Sprintf(`{__lvp_p_route="r%d",__lvp_p_status="%d",_stream="{app=\"dw\"}"}`, i%2500, 200+i%2)
		switch i % 7 {
		case 0: // two spellings of one label on different values: one Loki series, its buckets merged
			value = fmt.Sprintf(`{__lvp_p_zone.code="z%d",_stream="{app=\"dw\"}"}`, i%40)
		case 1:
			value = fmt.Sprintf(`{__lvp_p_zone_code="z%d",_stream="{app=\"dw\"}"}`, i%40)
		}
		e := read[value]
		e.Samples = append(e.Samples, rangeMetricSample{ts: int64(1000+10*(i%2)) * 1e9, value: float64(i % 13)})
		if len(e.Samples) == 2 && e.Samples[0].ts == e.Samples[1].ts {
			e.Samples = e.Samples[:1] // one sample per bucket
		}
		read[value] = e
	}
	run := func(procs int) map[string]manualSeriesSamples {
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(procs))
		out, ok := p.rootSeriesLabels(context.Background(), maps.Clone(read), c)
		if !ok {
			t.Fatalf("GOMAXPROCS %d: the raw evaluator would answer", procs)
		}
		return out
	}
	one, many := run(1), run(4)
	// Two canonical values of one series may hold a sample of one bucket each: their order is the map's, in both runs.
	for _, m := range []map[string]manualSeriesSamples{one, many} {
		for _, e := range m {
			slices.SortFunc(e.Samples, func(x, y rangeMetricSample) int {
				if x.ts != y.ts {
					return cmp.Compare(x.ts, y.ts)
				}
				return cmp.Compare(x.value, y.value)
			})
		}
	}
	if len(one) < 100 || !reflect.DeepEqual(one, many) {
		t.Fatalf("one by one %d series, side by side %d series, equal %v", len(one), len(many), reflect.DeepEqual(one, many))
	}
}
