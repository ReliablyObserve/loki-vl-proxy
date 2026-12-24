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

// A root sum over time of an extraction list whose window passes the stats read (the row evaluator answers it) keeps
// its settled steps once a window of it was seen to take that route: a moved window reads only its gap, an exact repeat
// nothing, and every answer, a late line in a settled block included once its steps are not kept, equals the one
// without the steps.
//
// conformance: quality/query-range-settled-steps
func TestQueryRangeStepsRootSumRowEvaluator(t *testing.T) {
	for _, tc := range []struct {
		name string
		bad  time.Duration // a row whose value Loki cannot convert, 0 for none
	}{{"clean data", 0}, {"a value Loki fails to convert in the gap of a moved window", 62*time.Minute + 30*time.Second}, {"a value Loki fails to convert inside the first window", 20*time.Minute + 5*time.Second}} {
		t.Run(tc.name, func(t *testing.T) { rootRowsRun(t, tc.bad) })
	}
}

func rootRowsRun(t *testing.T, bad time.Duration) {
	start := time.Unix(1_700_000_000, 0).UTC().Truncate(time.Hour)
	var rows []vlemu.Row
	const n = 1200
	span := int64(2 * time.Hour)
	for i := 0; i < n; i++ {
		rows = append(rows, dynWindowRow(start.UnixNano()-int64(time.Minute)+int64(i)*span/n+1, "a", "logfmt", map[string]string{"req": "r" + strconv.Itoa(i)}, float64(i%7)+0.1))
	}
	if bad != 0 {
		rows = append(rows, dynWindowRow(start.Add(bad).UnixNano(), "a", "logfmt", map[string]string{"req": "bad"}, 1))
		rows[len(rows)-1].Raw = "x7"
	}
	var calls atomic.Int64
	emu := listing(len(rows))((&vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}).Handler())
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); emu.ServeHTTP(w, r) }))
	defer backend.Close()
	// A stats answer bound under what the window's series need: the verdict is too large and the rows are read whole.
	old := maxStatsBucketResponseBytes
	maxStatsBucketResponseBytes = 500 << 10
	t.Cleanup(func() { maxStatsBucketResponseBytes = old })
	const query = `sum_over_time({app="dw"} | logfmt req,amount | unwrap amount [40s])`
	on, off := rootSumProxy(t, backend.URL, true), rootSumProxy(t, backend.URL, false)
	var sawHit, sawPartial bool
	for i, st := range []struct {
		shift time.Duration
		again bool
	}{{0, false}, {0, false}, {0, true}, {time.Minute, false}, {-time.Minute, false}, {2 * time.Minute, false}} {
		w := extentWindow{start.Add(st.shift), start.Add(time.Hour + st.shift), 20 * time.Second}
		wantCode, want, _ := queryStepsGet(t, off, query, w)
		before := calls.Load()
		code, got, h := queryStepsGet(t, on, query, w)
		n := calls.Load() - before
		if code != wantCode || !bytes.Equal(got, want) {
			t.Fatalf("step %d shift %v: %d %.300s\nwant %d %.300s", i, st.shift, code, got, wantCode, want)
		}
		trace := h.Get(vlStepsHeader)
		t.Logf("step %d shift %v: calls %d steps %q", i, st.shift, n, trace)
		if st.again && n != 0 {
			t.Fatalf("step %d: exact repeat made %d backend calls, steps %q", i, n, trace)
		}
		sawHit = sawHit || strings.Contains(trace, "cache=hit")
		if strings.Contains(trace, "cache=partial") {
			sawPartial = true
		}
	}
	if bad != 0 {
		return // an answer with a conversion error is Loki's 400 whole: it is never kept, equal to the uncached one above
	}
	if !sawHit || !sawPartial {
		t.Fatalf("hit %v partial %v: the row evaluator's settled steps were not kept and reused", sawHit, sawPartial)
	}
}
