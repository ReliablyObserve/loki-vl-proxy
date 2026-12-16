package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// logfmtIdentityGateBackend answers the identity route's reads for the line read's decisions: the listings name the
// fields stored (extra: a field the selection stores beside the line), the bound counts n distinct groups (n < 0: the
// count fails), the line read answers two groups of one series, and every call is logged by its kind.
func logfmtIdentityGateBackend(t *testing.T, n int, extra string) (*httptest.Server, func() map[string]int) {
	t.Helper()
	var mu sync.Mutex
	calls := map[string]int{}
	add := func(kind string) {
		mu.Lock()
		calls[kind]++
		mu.Unlock()
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		query := r.Form.Get("query")
		switch r.URL.Path {
		case "/select/logsql/field_names":
			add("listing")
			fields := `{"value":"_msg","hits":100},{"value":"app","hits":100}`
			if extra != "" {
				fields += `,{"value":"` + extra + `","hits":100}`
			}
			_, _ = w.Write([]byte(`{"values":[` + fields + `]}`))
		case "/select/logsql/stream_field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
		case "/select/logsql/stats_query_range":
			if strings.Contains(query, "| stats by (_stream, level, detected_level, _msg) count() as c") {
				add("line")
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[` +
					`{"metric":{"_stream":"{app=\"a\"}","_msg":"a=1 b=2"},"values":[[1799996400,"2"]]},` +
					`{"metric":{"_stream":"{app=\"a\"}","_msg":"b=2  a=1"},"values":[[1799996400,"3"],[1799996460,"1"]]}]}}`))
				return
			}
			add("screened")
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		case "/select/logsql/query":
			switch {
			case strings.Contains(query, "| stats count_uniq(_stream, level, detected_level, _msg) limit "):
				add("bound")
				if n < 0 {
					http.Error(w, "busy", http.StatusServiceUnavailable)
					return
				}
				fmt.Fprintf(w, `{"n":"%d"}`+"\n", n)
			case strings.Contains(query, "| uniq by (__lvp_sid, __lvp_d)"):
				add("probe")
			}
		default:
			http.NotFound(w, r)
		}
	}))
	return srv, func() map[string]int {
		mu.Lock()
		defer mu.Unlock()
		out := make(map[string]int, len(calls))
		for k, v := range calls {
			out[k] = v
		}
		return out
	}
}

// The line read answers a window whose distinct lines the bound proves within the series limit; a window with more,
// or whose bound cannot be read, is answered by the screened read, with no second listing of the span; a selection
// that stores a field beside the line is not answered by the route at all (neither read). Each decision is counted.
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels
func TestLogfmtIdentityLineReadGate(t *testing.T) {
	for _, c := range []struct {
		name    string
		n       int
		extra   string
		served  bool
		outcome string
		want    map[string]int
	}{
		{"within the limit", 2, "", true, "line", map[string]int{"listing": 1, "bound": 1, "line": 1}},
		{"at the limit", 500, "", true, "line", map[string]int{"listing": 1, "bound": 1, "line": 1}},
		{"past the limit", 501, "", true, "screened", map[string]int{"listing": 1, "bound": 1, "probe": 1, "screened": 1}},
		{"bound fails", -1, "", true, "bound_failed", map[string]int{"listing": 1, "bound": 1, "probe": 1, "screened": 1}},
		{"a field stored beside the line", 2, "trace_id", false, "", map[string]int{"listing": 1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, calls := logfmtIdentityGateBackend(t, c.n, c.extra)
			defer srv.Close()
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 500})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			const q = `count_over_time({app="a"} | logfmt [1m])`
			ctx := context.Background()
			plan := p.logfmtIdentityPlan(q)
			spec, ok := p.bareParserMetricSpec(p.labelsFor(ctx), q)
			if plan == nil || !ok {
				t.Fatal("the route does not take the query")
			}
			end := time.Unix(1_800_000_000, 0)
			spec, ok = resolveBareParserMetricRangeWindow(spec, fmt.Sprint(end.Add(-time.Hour).Unix()), fmt.Sprint(end.Unix()), "60")
			if !ok {
				t.Fatal("unresolved window")
			}
			series, served, err := p.fetchLogfmtIdentityBuckets(ctx, plan, spec, end.Add(-time.Hour).UnixNano(), end.UnixNano(), int64(time.Minute))
			if err != nil || served != c.served {
				t.Fatalf("served %v, err %v", served, err)
			}
			if got := calls(); fmt.Sprint(got) != fmt.Sprint(c.want) {
				t.Fatalf("calls %v, want %v", got, c.want)
			}
			if c.outcome != "" && internalOperationCount(p, logfmtIdentityLineOp, c.outcome) != 1 {
				t.Fatalf("decision %q not counted", c.outcome)
			}
			if c.outcome == "line" {
				// The two lines name one series ({a="1", b="2"}): their rows are summed per bucket.
				if len(series) != 1 {
					t.Fatalf("%d series: %v", len(series), series)
				}
				for _, s := range series {
					if s.Metric["a"] != "1" || s.Metric["b"] != "2" || len(s.Samples) != 2 || s.Samples[0].value != 5 || s.Samples[1].value != 1 {
						t.Fatalf("series %v", s)
					}
				}
			}
		})
	}
}

// A line read group's sample is its rows, or for a bytes function its rows times its line's bytes, summed over the
// groups of one series; a group whose line names __error__ answers Loki's pipeline error naming the earliest such
// group's series, after the series limit was held on the groups that name none; and the series limit is held on new
// series, not on groups.
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels
func TestLogfmtIdentityLineSeries(t *testing.T) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 500})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	ctx := context.Background()
	spec, ok := p.bareParserMetricSpec(p.labelsFor(ctx), `bytes_over_time({app="a"} | logfmt [1m])`)
	if !ok {
		t.Fatal("no spec")
	}
	fetchStart := time.Unix(1_800_000_000, 0)
	read := func(t *testing.T, bytesFunc bool, limit int, groups ...string) (map[string]manualSeriesSamples, error) {
		t.Helper()
		v, err := fj.Parse(`[` + strings.Join(groups, ",") + `]`)
		if err != nil {
			t.Fatal(err)
		}
		namer := p.newRootNamer(ctx, nil, spec)
		defer namer.close()
		return logfmtIdentityLineSeries(ctx, namer, p.newLogRowLevels(), v.GetArray(), fetchStart, time.Minute, bytesFunc, limit)
	}
	group := func(line string, at int64, rows int) string {
		return fmt.Sprintf(`{"metric":{"_stream":"{app=\"a\"}","_msg":%q},"values":[[%d,"%d"]]}`, line, at, rows)
	}
	at := fetchStart.Unix()
	one := []string{group("a=1", at, 2), group("a=1 ", at, 3), group("a=1", at+60, 1)}
	for _, c := range []struct {
		bytesFunc bool
		want      []float64
	}{{false, []float64{5, 1}}, {true, []float64{2*3 + 3*4, 3}}} {
		series, err := read(t, c.bytesFunc, 500, one...)
		if err != nil || len(series) != 1 {
			t.Fatalf("bytes %v: %v, %v", c.bytesFunc, series, err)
		}
		for _, s := range series {
			if len(s.Samples) != len(c.want) || s.Samples[0].value != c.want[0] || s.Samples[1].value != c.want[1] {
				t.Fatalf("bytes %v: samples %v, want %v", c.bytesFunc, s.Samples, c.want)
			}
			if c.bytesFunc != (len(s.PresentBuckets) == 2) {
				t.Fatalf("bytes %v: present buckets %v", c.bytesFunc, s.PresentBuckets)
			}
		}
	}
	// The earliest group naming __error__ answers; the others do not.
	_, err = read(t, false, 500, group("a=1", at, 1), group("__error__=second a=2", at+60, 1), group("__error__=first a=3", at, 1))
	if err == nil || !strings.Contains(err.Error(), "'first'") || strings.Contains(err.Error(), "second") {
		t.Fatalf("pipeline error: %v", err)
	}
	// Three groups naming two series fit a limit of two; three series do not.
	if _, err := read(t, false, 2, group("a=1", at, 1), group("a=1 ", at, 1), group("a=2", at, 1)); err != nil {
		t.Fatalf("two series at a limit of two: %v", err)
	}
	if _, err := read(t, false, 2, group("a=1", at, 1), group("a=2", at, 1), group("a=3", at, 1)); err == nil || !strings.Contains(err.Error(), "maximum number of series (2) reached") {
		t.Fatalf("three series at a limit of two: %v", err)
	}
}
