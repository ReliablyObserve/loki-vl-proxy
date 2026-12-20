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

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// rootSumProxy is a proxy over backend with the bucket merge on and the settled steps on or off.
func rootSumProxy(t *testing.T, backendURL string, steps bool) *Proxy {
	t.Helper()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 1_000_000,
		QueryRangeExtentCache: steps, QueryRangeExtentCacheTTL: time.Hour, Cache: cache.NewWithMaxBytes(time.Minute, 100000, 256<<20)}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backendURL, "error", "v1.49.0", time.Second
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeTestProxy(p) })
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	p.debugVLCallsHeader = true
	return p
}

// A root sum over time (a bare parser or an extraction list of plain keys) keeps its settled steps like the
// extrema do: the bucket merge's per-bucket sums fold in time order from the first bucket of each step's window, so a
// step is the same number whichever request evaluated it. An exact repeat reads VictoriaLogs 0 times, a moved window
// reads its gap, and every answer is byte-equal to the one the evaluator gives without the steps.
//
// conformance: quality/query-range-settled-steps
func TestQueryRangeStepsRootSum(t *testing.T) {
	start := time.Unix(1_700_000_000, 0).UTC().Truncate(time.Hour)
	rowsOf := func(parser string) []vlemu.Row {
		var rows []vlemu.Row
		for i := -60; i < 450; i++ {
			for pod := 0; pod < 4; pod++ {
				// A float with a long fraction: the fold order is visible in the last digits.
				v := 0.1*float64((i+60)%17) + 1e-7*float64(pod+1)
				rows = append(rows, dynWindowRow(start.Add(time.Duration(i)*10*time.Second).Add(time.Duration(pod)*time.Second).UnixNano(), "p"+strconv.Itoa(pod), parser,
					map[string]string{"route": []string{"a", "b", "c"}[(i+60+pod)%3], "status": []string{"200", "500"}[(i+60)%2]}, v))
			}
		}
		return rows
	}
	for _, tc := range []struct {
		name, parser, query string
	}{
		{"bare json", "json", `sum_over_time({app="dw"} | json | unwrap amount [5m])`},
		{"json list of plain keys", "json", `sum_over_time({app="dw"} | json route,status,amount | unwrap amount [5m])`},
		{"json list with an alias", "json", `sum_over_time({app="dw"} | json route="route",status="status",amount="amount" | unwrap amount [5m])`},
		{"bare logfmt", "logfmt", `sum_over_time({app="dw"} | logfmt | unwrap amount [5m])`},
		{"logfmt list of plain keys", "logfmt", `sum_over_time({app="dw"} | logfmt route,status,amount | unwrap amount [5m])`},
	} {
		rows := rowsOf(tc.parser)
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int64
			emu := (&vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}).Handler()
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); emu.ServeHTTP(w, r) }))
			defer backend.Close()
			on, off := rootSumProxy(t, backend.URL, true), rootSumProxy(t, backend.URL, false)
			want := func(w extentWindow) []byte {
				code, body, _ := queryStepsGet(t, off, tc.query, w)
				if code != http.StatusOK || !bytes.Contains(body, []byte(`"values":[[`)) {
					t.Fatalf("uncached answer %d %.200s", code, body)
				}
				return body
			}
			type step struct {
				shift    time.Duration
				steps    string
				anyCalls bool
			}
			for _, st := range []step{
				{0, "cache=miss", true},
				{0, "cache=hit", false}, // the exact repeat reads nothing
				{time.Minute, "cache=partial", true},
				{2 * time.Minute, "cache=partial", true},
				{-time.Minute, "cache=partial", true},
				{30 * time.Second, "", true}, // another grid phase: its own steps
			} {
				w := extentWindow{start.Add(st.shift), start.Add(time.Hour + st.shift), 60 * time.Second}
				before := calls.Load()
				code, got, h := queryStepsGet(t, on, tc.query, w)
				n := calls.Load() - before
				if code != http.StatusOK || !bytes.Equal(got, want(w)) {
					t.Fatalf("shift %v: %d answer differs from the uncached one\n got %.300s", st.shift, code, got)
				}
				if trace := h.Get(vlStepsHeader); st.steps != "" && !strings.Contains(trace, st.steps) || strings.Contains(trace, "admission=evaluator") {
					t.Fatalf("shift %v: steps %q, want %q", st.shift, trace, st.steps)
				}
				if st.anyCalls != (n > 0) {
					t.Fatalf("shift %v: %d backend calls (steps %q)", st.shift, n, h.Get(vlStepsHeader))
				}
			}
		})
	}
}

// A step whose window holds a value the conversion rejects is never kept or merged: the gap that reads it answers the
// whole window again, and the answer is Loki's 400, as without the steps.
//
// conformance: quality/query-range-settled-steps
func TestQueryRangeStepsRootSumConversionError(t *testing.T) {
	for _, tc := range []struct {
		name, parser, query string
		rejects             bool // the uncached answer is Loki's 400 over the bad value
	}{
		{"json list", "json", `sum_over_time({app="dw"} | json route,amount | unwrap amount [5m])`, true},
		{"bare logfmt", "logfmt", `sum_over_time({app="dw"} | logfmt | unwrap amount [5m])`, true},
		// The emulator's lookup does not give the 400 of a listed logfmt value the conversion rejects: the uncached
		// answer here is a 200, and the steps must give the same one. The 400 of a listed logfmt value is held by the
		// recorded differential of semantics/unwrap-extraction-list-grouped-and-wide.
		{"logfmt list", "logfmt", `sum_over_time({app="dw"} | logfmt route,amount | unwrap amount [5m])`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Unix(1_700_000_000, 0).UTC().Truncate(time.Hour)
			var rows []vlemu.Row
			for i := -60; i < 450; i++ {
				rows = append(rows, dynWindowRow(start.Add(time.Duration(i)*10*time.Second).UnixNano(), "a", tc.parser, map[string]string{"route": []string{"a", "b"}[(i+60)%2]}, float64((i+60)%17)))
			}
			bad := vlemu.Row{TS: start.Add(62 * time.Minute).UnixNano(), Stream: `{app="dw",pod="a"}`, Msg: `{"amount":"x7","route":"a"}`, Raw: "x7"}
			if tc.parser == "logfmt" {
				bad.Msg = `amount=x7 route=a`
			}
			rows = append(rows, bad)
			backend := httptest.NewServer((&vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}).Handler())
			defer backend.Close()
			q := tc.query
			on, off := rootSumProxy(t, backend.URL, true), rootSumProxy(t, backend.URL, false)
			clean := extentWindow{start, start.Add(time.Hour), 10 * time.Second}
			if code, _, _ := queryStepsGet(t, on, q, clean); code != http.StatusOK {
				t.Fatalf("clean window: %d", code)
			}
			moved := extentWindow{start.Add(3 * time.Minute), start.Add(63 * time.Minute), 10 * time.Second}
			wantCode, want, _ := queryStepsGet(t, off, q, moved)
			gotCode, got, h := queryStepsGet(t, on, q, moved)
			if tc.rejects && wantCode != http.StatusBadRequest || gotCode != wantCode || !bytes.Equal(got, want) {
				t.Fatalf("moved over the bad value: %d %.200s, want %d %.200s", gotCode, got, wantCode, want)
			}
			if trace := h.Get(vlStepsHeader); tc.rejects && !strings.Contains(trace, "fallback=root_gap_error") {
				t.Fatalf("trace %q", trace)
			}
		})
	}
}

// The time chunks of a window too large for one stats read keep their steps under the bucket merge's route: the chunks
// hold every bucket from one read, so a moved window's gap merges with them, and any answer the merge cannot
// reproduce byte for byte is evaluated whole.
//
// conformance: quality/query-range-settled-steps
func TestQueryRangeStepsRootSumChunks(t *testing.T) {
	start := time.Unix(1_700_000_000, 0).UTC().Truncate(time.Hour)
	var rows []vlemu.Row
	const n = 1200
	span := int64(2 * time.Hour)
	for i := 0; i < n; i++ {
		rows = append(rows, dynWindowRow(start.UnixNano()-int64(time.Minute)+int64(i)*span/n+1, "a", "json", map[string]string{"req": "r" + strconv.Itoa(i)}, float64(i%7)+0.1))
	}
	var calls atomic.Int64
	emu := listing(len(rows))((&vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}).Handler())
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); emu.ServeHTTP(w, r) }))
	defer backend.Close()
	old := maxStatsBucketResponseBytes
	maxStatsBucketResponseBytes = 24 << 10
	t.Cleanup(func() { maxStatsBucketResponseBytes = old })
	q := `sum_over_time({app="dw"} | json | unwrap amount [40s])`
	on, off := rootSumProxy(t, backend.URL, true), rootSumProxy(t, backend.URL, false)
	partial := 0
	for i, shift := range []time.Duration{0, 0, time.Minute, -time.Minute, 2 * time.Minute} {
		w := extentWindow{start.Add(shift), start.Add(time.Hour + shift), 20 * time.Second}
		wantCode, want, _ := queryStepsGet(t, off, q, w)
		before := calls.Load()
		code, got, h := queryStepsGet(t, on, q, w)
		reads := calls.Load() - before
		if code != wantCode || !bytes.Equal(got, want) {
			t.Fatalf("run %d shift %v: %d answer differs from the uncached one", i, shift, code)
		}
		trace := h.Get(vlStepsHeader)
		switch {
		case i == 1 && (!strings.Contains(trace, "cache=hit") || reads != 0):
			t.Fatalf("exact repeat: %q, %d backend calls", trace, reads)
		case strings.Contains(trace, "cache=partial"):
			partial++
		case i > 1 && !strings.Contains(trace, "fallback="):
			t.Fatalf("run %d: %q", i, trace)
		}
		if strings.Contains(trace, "admission=evaluator") {
			t.Fatalf("run %d: chunked answer not admitted: %q", i, trace)
		}
	}
	if partial == 0 {
		t.Fatal("no moved window reused its steps")
	}
}

// A number applied to a root sum over time (`sum_over_time(...) * 2`) answers the sum as a request of its own, so the
// sum keeps its settled steps under the arithmetic: a moved window reads its gap and the answer equals the uncached one.
//
// conformance: quality/query-range-settled-steps
func TestQueryRangeStepsRootSumScalarOperand(t *testing.T) {
	start := time.Unix(1_700_000_000, 0).UTC().Truncate(time.Hour)
	var rows []vlemu.Row
	for i := -60; i < 450; i++ {
		rows = append(rows, dynWindowRow(start.Add(time.Duration(i)*10*time.Second).UnixNano(), "a", "json", map[string]string{"route": []string{"a", "b"}[(i+60)%2]}, 0.1*float64((i+60)%17)))
	}
	var calls atomic.Int64
	emu := (&vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}).Handler()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); emu.ServeHTTP(w, r) }))
	defer backend.Close()
	q := `sum_over_time({app="dw"} | json route,amount | unwrap amount [5m]) * 2`
	on, off := rootSumProxy(t, backend.URL, true), rootSumProxy(t, backend.URL, false)
	for i, shift := range []time.Duration{0, 0, time.Minute} {
		w := extentWindow{start.Add(shift), start.Add(time.Hour + shift), 60 * time.Second}
		_, want, _ := queryStepsGet(t, off, q, w)
		before := calls.Load()
		code, got, _ := queryStepsGet(t, on, q, w)
		reads := calls.Load() - before
		if code != http.StatusOK || !bytes.Equal(got, want) {
			t.Fatalf("run %d: %d answer differs from the uncached one", i, code)
		}
		if i == 1 && reads != 0 {
			t.Fatalf("exact repeat read the backend %d times", reads)
		}
	}
	if got := queryStepsOutcomes(t, on); got["partial"] == 0 {
		t.Fatalf("the moved window did not reuse the sum's steps: %v", got)
	}
}

// A logfmt min or max over time at the root keeps its steps with the evaluator: only the sum is admitted for logfmt
// (the extrema of a listed logfmt read are the listed-stats-read mechanism's).
//
// conformance: quality/query-range-settled-steps
func TestQueryRangeStepsRootLogfmtExtremaNotAdmitted(t *testing.T) {
	start := time.Unix(1_700_000_000, 0).UTC().Truncate(time.Hour)
	var rows []vlemu.Row
	for i := -60; i < 450; i++ {
		rows = append(rows, dynWindowRow(start.Add(time.Duration(i)*10*time.Second).UnixNano(), "a", "logfmt", map[string]string{"route": []string{"a", "b"}[(i+60)%2]}, float64((i+60)%17)))
	}
	backend := httptest.NewServer((&vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}).Handler())
	defer backend.Close()
	on := rootSumProxy(t, backend.URL, true)
	for _, fn := range []string{"max_over_time", "min_over_time"} {
		_, _, h := queryStepsGet(t, on, fn+`({app="dw"} | logfmt route,amount | unwrap amount [5m])`, extentWindow{start, start.Add(time.Hour), 60 * time.Second})
		if trace := h.Get(vlStepsHeader); !strings.Contains(trace, "admission=evaluator") {
			t.Fatalf("%s: steps %q, want the evaluator's", fn, trace)
		}
	}
}
