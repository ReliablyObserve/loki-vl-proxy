package querycorpus_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// TestNumericUnpackProjectionVLCost times VictoriaLogs' own query server (the serve oracle, test/oracle/vl, v1.54.0
// and v1.49.0) on the marked range read of numeric filter metrics, with the whole unpack and with the projected one,
// over LVP_VL_COST_ROWS json lines of 24 keys (default 200000). It checks that both answer the same points and logs
// the p50 of LVP_VL_COST_RUNS alternating runs (default 15). It runs with LVP_VL_COST=1 only: a measurement, not a gate.
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericUnpackProjectionVLCost(t *testing.T) {
	if os.Getenv("LVP_VL_COST") != "1" {
		t.Skip("set LVP_VL_COST=1 to time VictoriaLogs on the projected and the whole unpack")
	}
	rows := envInt("LVP_VL_COST_ROWS", 200000)
	runs := envInt("LVP_VL_COST_RUNS", 15)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	span := 6 * time.Hour
	data := make([]oraclerun.ServeRow, rows)
	methods := []string{"GET", "POST", "PUT", "DELETE"}
	for i := range data {
		line := fmt.Sprintf(`{"status":"%d","method":"%s","path":"/api/v1/items/%d","latency_ms":"%d","bytes":"%d","user":"u%d",`+
			`"region":"eu-%d","host":"h%d","trace":"%016x","span":"%08x","ua":"Mozilla/5.0 (X11; Linux x86_64) test/%d",`+
			`"ref":"https://example.test/p/%d","lang":"en","tls":"1.3","proto":"HTTP/2","cache":"miss","pod":"p-%d",`+
			`"node":"n-%d","zone":"z%d","ver":"v%d","retry":"%d","size":"%dKB","dur":"%dms","msg":"request served"}`,
			[]int{200, 201, 204, 301, 404, 500, 503}[i%7], methods[i%4], i%997, i%1500, i*7%65536, i%5000,
			i%3, i%40, uint64(i)*2654435761, i*40503, i%9, i%1000, i%60, i%12, i%3, i%5, i%2, i%64, i%900)
		data[i] = oraclerun.ServeRow{TS: start.Add(time.Duration(int64(span) * int64(i) / int64(rows))).UnixNano(),
			Stream: [][2]string{{"app", "gateway"}}, Fields: [][2]string{{"_msg", line}}}
	}
	type read struct{ name, whole, projected string }
	var reads []read
	for _, q := range []string{
		`sum by (method) (count_over_time({app="gateway"} | json | status >= 400 [1m]))`,
		`sum(count_over_time({app="gateway"} | json | status == 200 [1m]))`,
		`sum by (method) (count_over_time({app="gateway"} | json | size > 10KB [1m]))`,
	} {
		whole, projected := numericCountingTexts(t, q)
		reads = append(reads, read{q, whole, projected})
	}
	for _, prof := range diffProfiles() {
		srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), prof.modfile, []oraclerun.ServeDataSet{{Tenant: 0, Rows: data}})
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range reads {
			params := func(q string) url.Values {
				return url.Values{"query": {q}, "start": {start.Format(time.RFC3339Nano)}, "end": {start.Add(span).Format(time.RFC3339Nano)}, "step": {"60s"}}
			}
			var tw, tp []time.Duration
			var bw, bp string
			for i := 0; i < runs; i++ {
				d, body := timedPost(t, srv.URL+"/select/logsql/stats_query_range", params(r.whole))
				tw, bw = append(tw, d), body
				d, body = timedPost(t, srv.URL+"/select/logsql/stats_query_range", params(r.projected))
				tp, bp = append(tp, d), body
			}
			if !sameMatrix(t, bw, bp) {
				t.Errorf("%s %s: the projected read answers otherwise", prof.version, r.name)
			}
			w, p := p50(tw), p50(tp)
			t.Logf("%s rows=%d %s: whole p50 %v, projected p50 %v, projected/whole %.2f", prof.version, rows, r.name, w, p, float64(p)/float64(w))
		}
		srv.Stop()
	}
}

// numericCountingTexts are the marked range read of q with the whole unpack and with the projected one, built as the
// proxy builds them (internal/proxy/numeric_unpack_projection.go): the lowering's tree, the source error keys
// deleted, the flag pipes, the stats grouped by the flag.
func numericCountingTexts(t *testing.T, q string) (whole, projected string) {
	t.Helper()
	expr, err := logql.Parse(q)
	if err != nil {
		t.Fatal(err)
	}
	p, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		t.Fatal(err)
	}
	queryplan.Resolve(p)
	base, stats, ok := lower.StatsRead(p, lower.Profile{StreamIdentity: true})
	if !ok {
		t.Fatalf("%s: no stats read", q)
	}
	pipes := slices.Clone(base.Pipes)
	pipes = slices.Insert(pipes, 1, logsql.Pipe(logsql.PipeDelete{Labels: []string{"__error__", "__error_details__", "__preserve_error__"}}))
	flag := []logsql.Pipe{
		logsql.PipeFormat{Template: "0", ResultField: "__lvp_bad"},
		logsql.PipeFormat{Template: "1", ResultField: "__lvp_bad", If: logsql.AllOf{logsql.FieldFilter{Field: "__error__", Op: logsql.FieldOpAny},
			logsql.Exclude{Expr: logsql.FieldFilter{Field: "__preserve_error__", Op: logsql.FieldOpExact, Value: "true"}}}},
	}
	first := stats[0].(logsql.PipeStats)
	tail, ok := logsql.StatsReads(nil, first)
	if !ok {
		t.Fatalf("%s: stats reads", q)
	}
	first.By = append(slices.Clone(first.By), logsql.GroupKey{Field: "__lvp_bad"})
	read := logsql.Query{Filter: base.Filter, Pipes: append(pipes, flag...)}
	narrowed, ok := logsql.ProjectUnpack(read, tail)
	if !ok {
		t.Fatalf("%s: not projected", q)
	}
	read.Pipes = append(read.Pipes, first)
	narrowed.Pipes = append(narrowed.Pipes, first)
	return read.String(), narrowed.String()
}

// sameMatrix reports whether two stats_query_range answers hold the same series and points, in any order.
func sameMatrix(t *testing.T, a, b string) bool {
	t.Helper()
	norm := func(body string) []string {
		var answer struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
					Values [][2]any          `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal([]byte(body), &answer); err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, s := range answer.Data.Result {
			out = append(out, fmt.Sprint(s.Metric, s.Values))
		}
		slices.Sort(out)
		return out
	}
	return slices.Equal(norm(a), norm(b))
}

func timedPost(t *testing.T, u string, form url.Values) (time.Duration, string) {
	t.Helper()
	began := time.Now()
	resp, err := http.PostForm(u, form)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	return time.Since(began), string(body)
}

func p50(ds []time.Duration) time.Duration {
	s := slices.Clone(ds)
	slices.Sort(s)
	return s[len(s)/2]
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}
