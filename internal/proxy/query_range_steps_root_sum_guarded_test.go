package proxy

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// A root sum over time after a label filter on a parsed value (`| status="500"`, written in the guarded form that
// marks the values Loki fails to convert) keeps its settled steps like the unfiltered shapes. A kept step was
// answered without a failed conversion in its window, so the error rows of a moved window lie in its gap, which the
// gap read finds and answers whole, as without the steps. An exact repeat reads VictoriaLogs 0 times and a moved
// window only its gap; every answer, a 400 included, equals the one the evaluator gives without the steps.
//
// conformance: quality/query-range-settled-steps
func TestQueryRangeStepsRootSumGuardedFilter(t *testing.T) {
	const query = `sum_over_time({app="dw"} | json route,status,amount | status="500" | unwrap amount [5m])`
	start := time.Unix(1_700_000_000, 0).UTC().Truncate(time.Hour)
	rowsOf := func(bad time.Duration) []vlemu.Row {
		var rows []vlemu.Row
		for i := -60; i < 450; i++ {
			for pod := 0; pod < 3; pod++ {
				v := 0.1*float64((i+60)%17) + 1e-7*float64(pod+1)
				rows = append(rows, dynWindowRow(start.Add(time.Duration(i)*10*time.Second).Add(time.Duration(pod)*time.Second).UnixNano(), "p"+strconv.Itoa(pod), "json",
					map[string]string{"route": []string{"a", "b", "c"}[(i+60+pod)%3], "status": []string{"200", "500"}[(i+60)%2]}, v))
			}
		}
		if bad != 0 {
			rows = append(rows, dynWindowRow(start.Add(bad).UnixNano(), "p0", "json", map[string]string{"route": "a", "status": "x7"}, 1))
		}
		return rows
	}
	for _, tc := range []struct {
		name string
		bad  time.Duration // a row whose status the comparison cannot convert; 0 for none
	}{
		{"clean data", 0},
		{"a value Loki fails to convert in the gap of a moved window", 62*time.Minute + 30*time.Second},
		{"a value Loki fails to convert inside the first window", 20*time.Minute + 5*time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int64
			emu := (&vlemu.Emulator{T: t, Rows: rowsOf(tc.bad), Field: "amount", Version: "v1.54.0"}).Handler()
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); emu.ServeHTTP(w, r) }))
			defer backend.Close()
			on, off := rootSumProxy(t, backend.URL, true), rootSumProxy(t, backend.URL, false)
			var sawPartial bool
			var cold int64
			for _, st := range []struct {
				shift time.Duration
				again bool // the exact repeat of the window before
			}{{0, false}, {0, true}, {time.Minute, false}, {3 * time.Minute, false}, {-time.Minute, false}} {
				w := extentWindow{start.Add(st.shift), start.Add(time.Hour + st.shift), 60 * time.Second}
				wantCode, want, _ := queryStepsGet(t, off, query, w)
				before := calls.Load()
				code, got, h := queryStepsGet(t, on, query, w)
				n := calls.Load() - before
				if code != wantCode || !bytes.Equal(got, want) {
					t.Fatalf("shift %v: %d %.300s\nwant %d %.300s", st.shift, code, got, wantCode, want)
				}
				trace := h.Get(vlStepsHeader)
				if st.shift == 0 && !st.again {
					cold = n
				}
				if strings.Contains(trace, "cache=partial") {
					sawPartial = true
					if tc.bad == 0 && n > cold {
						t.Fatalf("shift %v: a moved window made %d backend calls, a cold one %d", st.shift, n, cold)
					}
				}
				if tc.bad == 0 && st.again && (n != 0 || !strings.Contains(trace, "cache=hit")) {
					t.Fatalf("exact repeat: %d backend calls, steps %q", n, trace)
				}
				if tc.bad == 0 && strings.Contains(trace, "admission=evaluator") {
					t.Fatalf("shift %v: the filtered sum was not admitted: %q", st.shift, trace)
				}
			}
			if tc.bad == 0 && !sawPartial {
				t.Fatal("no moved window was answered from its kept steps")
			}
		})
	}
}
