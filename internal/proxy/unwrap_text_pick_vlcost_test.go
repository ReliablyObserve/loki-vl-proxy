package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// TestUnwrapTextPickVictoriaLogsCost measures what reading the picked value's text (unwrapTextQuery,
// firstTextBucketStats) costs against reading VictoriaLogs' converted value (unwrapTextPickOff), through the proxy's
// handlers in front of VictoriaLogs v1.54.0 and v1.49.0 (the serve oracle): 600,000 logfmt rows of eight streams with
// a key of their own (every line a series of a parser's identity) and values of up to 17 significant digits, the
// request time and VictoriaLogs' time of its calls, interleaved runs, the median and the 90th percentile. It records
// nothing; LVP_TEXT_PICK_VLCOST=1 runs it.
func TestUnwrapTextPickVictoriaLogsCost(t *testing.T) {
	if os.Getenv("LVP_TEXT_PICK_VLCOST") != "1" {
		t.Skip("a measurement: LVP_TEXT_PICK_VLCOST=1 runs it")
	}
	t.Cleanup(func() { unwrapTextPickOff = false })
	const n = 600_000
	end := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	first := end.Add(-2 * time.Hour)
	every := 2 * time.Hour / time.Duration(n)
	set := oraclerun.ServeDataSet{}
	for i := 0; i < n; i++ {
		s := i % 8
		v := strconv.FormatFloat(float64((i*7919)%997)/7, 'f', -1, 64)
		set.Rows = append(set.Rows, oraclerun.ServeRow{TS: first.Add(time.Duration(i) * every).UnixNano(),
			Stream: [][2]string{{"app", "uw"}, {"ns", []string{"x", "y"}[s%2]}, {"pod", string(rune('a' + s))}},
			Fields: [][2]string{{"_msg", "amount=" + v + " id=r" + strconv.Itoa(i) + " msg=paid"}}})
	}
	type shape struct{ query, step string }
	shapes := []shape{
		{`min_over_time({app="uw"} | logfmt | unwrap amount [1m]) by (pod)`, "60"},
		{`first_over_time({app="uw"} | logfmt | unwrap amount [1m]) by (pod)`, "60"},
		{`max by (pod) (min_over_time({app="uw"} | logfmt | unwrap amount [1m]))`, "60"},
		{`min(last_over_time({app="uw"} | logfmt | unwrap amount [1m]))`, "60"},
		{`max by (pod) (min_over_time({app="uw"} | logfmt | unwrap amount [5m]))`, "60"},
		{`last_over_time({app="uw"} | logfmt | unwrap amount [5m]) by (pod)`, "60"},
		// The bucket read of first and last under a vector aggregation keeps the text pick (a per-series bucket read).
		{`min(first_over_time({app="uw"} | logfmt | unwrap amount [5m]))`, "60"},
		{`max by (pod) (last_over_time({app="uw"} | logfmt | unwrap amount [5m]))`, "60"},
	}
	for _, v := range []struct{ version, modfile string }{{"v1.54.0", ""}, {"v1.49.0", "go.v1.49.0.mod"}} {
		srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{set})
		if err != nil {
			t.Fatal(err)
		}
		inner := levelSweepVLFront(v.version, srv.URL)
		var mu sync.Mutex
		var spent time.Duration
		calls := 0
		front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t0 := time.Now()
			inner.ServeHTTP(w, r)
			if strings.HasPrefix(r.URL.Path, "/select/logsql/") {
				mu.Lock()
				spent += time.Since(t0)
				calls++
				mu.Unlock()
			}
		}))
		run := func(sh shape, off bool) (time.Duration, time.Duration, int, int) {
			unwrapTextPickOff = off
			p, err := New(Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error", BackendMinVersion: "v1.40.0", BackendVersionCheckTimeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			spent, calls = 0, 0
			mu.Unlock()
			form := url.Values{"query": {sh.query}, "start": {end.Add(-time.Hour).Format(time.RFC3339)}, "end": {end.Format(time.RFC3339)}, "step": {sh.step}}.Encode()
			t0 := time.Now()
			res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+form, map[string]string{"X-Scope-OrgID": "0"})
			took := time.Since(t0)
			_ = p.Shutdown(context.Background())
			if res.Code != http.StatusOK {
				t.Fatalf("%s (text pick off %v): %d %.300s", sh.query, off, res.Code, res.Body.String())
			}
			mu.Lock()
			defer mu.Unlock()
			return took, spent, calls, res.Body.Len()
		}
		const rounds = 11
		var b strings.Builder
		for _, sh := range shapes {
			run(sh, true)
			run(sh, false)
			var base, head, baseVL, headVL []time.Duration
			var baseCalls, headCalls int
			for i := 0; i < rounds; i++ {
				for k := 0; k < 2; k++ {
					off := (i+k)%2 == 0
					d, vl, c, _ := run(sh, off)
					if off {
						base, baseVL, baseCalls = append(base, d), append(baseVL, vl), c
					} else {
						head, headVL, headCalls = append(head, d), append(headVL, vl), c
					}
				}
			}
			for _, d := range [][]time.Duration{base, head, baseVL, headVL} {
				sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
			}
			fmt.Fprintf(&b, "\n  %-76s step %2ss  base p50 %8s p90 %8s (VictoriaLogs p50 %8s, %d calls)  head p50 %8s p90 %8s (VictoriaLogs p50 %8s, %d calls)  p50 %+6.1f%%",
				sh.query, sh.step, base[rounds/2].Round(time.Microsecond), base[rounds*9/10].Round(time.Microsecond), baseVL[rounds/2].Round(time.Microsecond), baseCalls,
				head[rounds/2].Round(time.Microsecond), head[rounds*9/10].Round(time.Microsecond), headVL[rounds/2].Round(time.Microsecond), headCalls,
				100*(float64(head[rounds/2])-float64(base[rounds/2]))/float64(base[rounds/2]))
		}
		t.Logf("VictoriaLogs %s, %d rows, query_range 1h, %d runs each, interleaved:%s", v.version, n, rounds, b.String())
		front.Close()
		srv.Stop()
	}
}
