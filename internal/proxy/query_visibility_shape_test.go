package proxy

import (
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// conformance: observability-slow-query-log
func TestQueryVisibilityShape(t *testing.T) {
	for _, tc := range []struct {
		query                      string
		root, inner                string
		functions                  []string
		window, offset, ahead, age time.Duration
	}{
		{query: `{app="stddev"} |= "rate([30d] offset 12h)" | json`, root: "logs"},
		{query: "42", root: "scalar"},
		{query: "vector(1)", root: "vector", functions: []string{"vector"}},
		{
			query: `stddev(count_over_time({env="production"} | json [5m]))`,
			root:  "stddev", inner: "count_over_time", functions: []string{"stddev", "count_over_time"},
			window: 5 * time.Minute, age: 5 * time.Minute,
		},
		{
			query: `label_replace(sum(rate({a="b"}[1h] offset 5m)), "dst", "count_over_time", "src", "(.*)")`,
			root:  "label_replace", inner: "rate", functions: []string{"label_replace", "sum", "rate"},
			window: time.Hour, offset: 5 * time.Minute, age: 65 * time.Minute,
		},
		{
			query: `sum(rate({a="x"}[1h])) / sum(rate({a="y"}[5m] offset 2h))`,
			root:  "binary", inner: "rate", functions: []string{"sum", "rate"},
			window: time.Hour, offset: 2 * time.Hour, age: 125 * time.Minute,
		},
		{
			query: `rate({a="b"}[5m] offset -3m) + bytes_rate({a="c"}[1m])`,
			root:  "binary", inner: "mixed", functions: []string{"rate", "bytes_rate"},
			window: 5 * time.Minute, ahead: -3 * time.Minute, age: 2 * time.Minute,
		},
		{
			query: `rate({a="x"}[5m] offset -10m)`,
			root:  "rate", inner: "rate", functions: []string{"rate"},
			window: 5 * time.Minute, ahead: -10 * time.Minute,
		},
	} {
		t.Run(tc.query, func(t *testing.T) {
			expr, ok := sharedLogQLExpr(tc.query)
			if !ok {
				t.Fatal("cannot read test query")
			}
			got := visibilityShapeOf(tc.query)
			nodes, depth := logqlpkg.Complexity(expr)
			if got.Function != tc.root || got.RangeFunction != tc.inner || !slices.Equal(got.Functions, tc.functions) || got.Nodes != nodes || got.Depth != depth ||
				got.Window != tc.window || got.Offset != tc.offset || got.OffsetMin != tc.ahead || got.Lookback != tc.age {
				t.Fatalf("shape %+v, want %+v with nodes=%d depth=%d", got, tc, nodes, depth)
			}
		})
	}
}

func TestQueryVisibilityShapeValidated(t *testing.T) {
	// Use a fresh validation key even when the suite repeats after a plan memo rotation.
	for _, fn := range []string{"count_over_time", "bytes_over_time", "bytes_rate", "rate"} {
		q := fmt.Sprintf(`%s({app="visibility-validated-%p"}[1m])`, fn, t)
		if v := cachedQueryValidation(q); v.msg != "" {
			t.Fatal(v.msg)
		}
		if got := visibilityShapeOf(q); got.Function != fn || got.RangeFunction != fn || got.Lookback != time.Minute {
			t.Fatalf("%s shape missing after validation: %+v", fn, got)
		}
	}
}

func TestQueryVisibilityShapeUsesCachedSpelling(t *testing.T) {
	const raw = `RATE({app="visibility-spelling"}[1m])`
	const canonical = `rate({app="visibility-spelling"}[1m])`
	if _, ok := sharedLogQLExpr(canonical); !ok {
		t.Fatal("cannot read test query")
	}
	requestTextCache.Store(raw, canonical)
	t.Cleanup(func() { requestTextCache.Delete(raw) })
	if got := visibilityShapeOf(raw); got.Function != "rate" || got.Lookback != time.Minute {
		t.Fatalf("missing normalized shape: %+v", got)
	}
	if _, ok := planMemoLoad(raw); ok {
		t.Fatal("observing the original text filled the plan memo")
	}
}

func TestQueryVisibilityShapeNoParse(t *testing.T) {
	const query = `sum(count_over_time({job="visibility-never-parsed"}[1m]))`
	if got := visibilityShapeOf(query); got.Function != "unknown" || got.Nodes != 0 || len(got.Functions) != 0 {
		t.Fatalf("unexpected shape for absent parse: %+v", got)
	}
	if _, ok := planMemoLoad(query); ok {
		t.Fatal("observing a miss populated the parse memo")
	}
}

func TestQueryVisibilityShapeOpaque(t *testing.T) {
	for _, name := range []string{"secret-name", "approx_topk"} {
		got := visibilityShapeFromExpr(&logqlpkg.OpaqueMetricExpr{Func: name, Raw: `secret(rate({app="private"}[7d]))`})
		if got.Window != 0 || got.RangeFunction != "" {
			t.Fatalf("interpreted opaque query text: %+v", got)
		}
		if name == "secret-name" && (got.Function != "other" || len(got.Functions) != 0) {
			t.Fatalf("exposed unbounded function: %+v", got)
		}
		if name == "approx_topk" && (got.Function != name || !slices.Equal(got.Functions, []string{name})) {
			t.Fatalf("lost allowlisted opaque name: %+v", got)
		}
	}
}

func TestQueryVisibilityShapeOverflow(t *testing.T) {
	got := visibilityShapeFromExpr(&logqlpkg.RangeAggregation{Op: logqlpkg.RangeRate, Inner: &logqlpkg.LogQuery{}, RangeDuration: math.MaxInt64, OffsetDuration: time.Second})
	if got.Lookback != math.MaxInt64 {
		t.Fatalf("wrapped lookback %v", got.Lookback)
	}
}

func TestQueryVisibilityShapeShared(t *testing.T) {
	const q = `sum by (app) (rate({job="visibility-shared"}[5m]))`
	e, ok := sharedLogQLEntry(q)
	if !ok {
		t.Fatal("cannot read test query")
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			got := visibilityShapeOf(q)
			if !slices.Equal(got.Functions, []string{"sum", "rate"}) {
				t.Errorf("shape %+v", got)
			}
		})
	}
	wg.Wait()
	if e.visibility.Load() == nil {
		t.Fatal("shape not cached")
	}
	if n := testing.AllocsPerRun(100, func() { visibilityShapeOf(q) }); n != 0 {
		t.Fatalf("cached observations allocated %v times per run", n)
	}
}

func BenchmarkQueryVisibilityShapeFirst(b *testing.B) {
	const query = `sum(rate({a="a"}[1h])) / sum(rate({a="b"}[5m] offset 2h))`
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		b.Fatal("cannot read query")
	}
	b.ReportAllocs()
	for b.Loop() {
		visibilityShapeFromExpr(expr)
	}
}

func BenchmarkQueryVisibilityShape(b *testing.B) {
	const query = `sum(rate({a="x"}[1h])) / sum(rate({a="y"}[5m] offset 2h))`
	if _, ok := sharedLogQLExpr(query); !ok {
		b.Fatal("cannot read query")
	}
	visibilityShapeOf(query)
	b.ReportAllocs()
	for b.Loop() {
		visibilityShapeOf(query)
	}
}
