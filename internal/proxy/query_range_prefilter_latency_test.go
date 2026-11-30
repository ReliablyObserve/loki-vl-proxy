package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// slowVL answers windowed log queries after a fixed latency per call, the
// shape of a federated VictoriaLogs select that is slow but not loaded: a
// call costs the same however many run at once. /hits buckets its rows by
// step and offset the way VictoriaLogs does (bucket start = t truncated to
// the step after adding the offset, then minus the offset), clips them to
// [start, end) and labels each bucket by its start. selectorRows are what
// /hits counts (the prefilter asks for the stream selector only); rows are
// what a read returns (the whole query matches).
type slowVL struct {
	latency      time.Duration
	rows         []int64 // ascending: lines the query matches
	selectorRows []int64 // ascending: lines of the selected streams
	undecodable  map[int64]bool
	failOver     time.Duration // reads spanning more than this answer 503
	spanDelay    time.Duration // reads spanning more than one hour take this long first
	spanReads    atomic.Int64  // reads spanning more than one hour
	rowsReturned atomic.Int64  // rows the reads answered

	inflight, maxInflight atomic.Int64
	reads, hits           atomic.Int64
	mu                    sync.Mutex
	spans                 [][2]time.Time
}

func (f *slowVL) between(rows []int64, start, end int64) []int64 {
	lo := sort.Search(len(rows), func(i int) bool { return rows[i] >= start })
	hi := sort.Search(len(rows), func(i int) bool { return rows[i] >= end })
	return rows[lo:hi]
}

func (f *slowVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	n := f.inflight.Add(1)
	for {
		m := f.maxInflight.Load()
		if n <= m || f.maxInflight.CompareAndSwap(m, n) {
			break
		}
	}
	began := time.Now()
	time.Sleep(f.latency)
	f.inflight.Add(-1)
	f.mu.Lock()
	f.spans = append(f.spans, [2]time.Time{began, time.Now()})
	f.mu.Unlock()
	start, _ := strconv.ParseInt(r.Form.Get("start"), 10, 64)
	end, _ := strconv.ParseInt(r.Form.Get("end"), 10, 64)
	switch r.URL.Path {
	case "/select/logsql/query":
		f.reads.Add(1)
		if end-start > int64(time.Hour) {
			f.spanReads.Add(1)
			if f.spanDelay > 0 {
				select {
				case <-time.After(f.spanDelay):
				case <-r.Context().Done():
					return
				}
			}
		}
		if f.failOver > 0 && end-start > int64(f.failOver) {
			http.Error(w, "the request couldn't be executed in 30.000 seconds", http.StatusServiceUnavailable)
			return
		}
		limit, _ := strconv.Atoi(r.Form.Get("limit"))
		in := f.between(f.rows, start, end)
		forward := !strings.Contains(r.Form.Get("query"), "desc")
		w.Header().Set("Content-Type", "application/stream+json")
		f.rowsReturned.Add(int64(min(len(in), max(limit, 0))))
		for i := 0; i < len(in) && (limit <= 0 || i < limit); i++ {
			ts := in[len(in)-1-i]
			if forward {
				ts = in[i]
			}
			if f.undecodable[ts] {
				_, _ = w.Write([]byte("{\"_time\":\"not a time\"}\n"))
				continue
			}
			pod := ts % 3
			_, _ = fmt.Fprintf(w, "{\"_time\":%q,\"_msg\":\"line %d\",\"_stream\":\"{app=\\\"svc\\\",pod=\\\"%d\\\"}\",\"app\":\"svc\",\"pod\":\"%d\"}\n",
				time.Unix(0, ts).UTC().Format(time.RFC3339Nano), ts, pod, pod)
		}
	case "/select/logsql/hits":
		f.hits.Add(1)
		step, ok := parseVLDurationForTest(r.Form.Get("step"))
		if !ok || step <= 0 {
			http.Error(w, "bad step", http.StatusBadRequest)
			return
		}
		offset, _ := parseVLDurationForTest(r.Form.Get("offset"))
		var timestamps []string
		var values []int
		last := int64(0)
		for _, ts := range f.between(f.selectorRows, start, end) {
			b := ts + offset
			rem := b % step
			if rem < 0 {
				rem += step
			}
			b = b - rem - offset
			if len(values) == 0 || b != last {
				timestamps = append(timestamps, time.Unix(0, b).UTC().Format(time.RFC3339Nano))
				values = append(values, 0)
				last = b
			}
			values[len(values)-1]++
		}
		body := map[string]any{"hits": []any{}}
		if len(values) > 0 {
			body["hits"] = []any{map[string]any{"fields": map[string]string{}, "timestamps": timestamps, "values": values}}
		}
		_ = json.NewEncoder(w).Encode(body)
	default:
		http.NotFound(w, r)
	}
}

// depth is the longest chain of calls each starting after the previous one
// ended: the request's serial VictoriaLogs rounds.
func (f *slowVL) depth() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	spans := append([][2]time.Time(nil), f.spans...)
	sort.Slice(spans, func(i, j int) bool { return spans[i][1].Before(spans[j][1]) })
	best := make([]int, len(spans))
	out := 0
	for i := range spans {
		best[i] = 1
		for j := 0; j < i; j++ {
			if !spans[j][1].After(spans[i][0]) && best[j]+1 > best[i] {
				best[i] = best[j] + 1
			}
		}
		out = max(out, best[i])
	}
	return out
}

func (f *slowVL) resetCounts() {
	f.reads.Store(0)
	f.hits.Store(0)
	f.maxInflight.Store(0)
	f.mu.Lock()
	f.spans = nil
	f.mu.Unlock()
}

func parseVLDurationForTest(s string) (int64, bool) {
	if s == "" {
		return 0, true
	}
	if d, err := time.ParseDuration(s); err == nil {
		return d.Nanoseconds(), true
	}
	if v, err := strconv.ParseFloat(s, 64); err == nil {
		return int64(v * float64(time.Second)), true
	}
	return 0, false
}

// TestQueryRangePrefilterLatencyReport measures a windowed log query behind a
// slow VictoriaLogs: calls per request, serial rounds and wall time per range,
// for the production defaults and the operator knobs that change the prefilter
// and the read fan-out. The latency is scaled down (LVP_PREFILTER_LATENCY,
// default 100ms) together with the adaptive latency target and backoff, so
// the proxy behaves as it does at a 4s backend; wall time is reported in
// units of that latency and multiplied out to 4s. Run with
// LVP_PREFILTER_LATENCY_REPORT=1.
func TestQueryRangePrefilterLatencyReport(t *testing.T) {
	if os.Getenv("LVP_PREFILTER_LATENCY_REPORT") == "" {
		t.Skip("set LVP_PREFILTER_LATENCY_REPORT=1 to run the slow-backend report")
	}
	latency := 100 * time.Millisecond
	if v := os.Getenv("LVP_PREFILTER_LATENCY"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatal(err)
		}
		latency = d
	}
	scale := float64(latency) / float64(4*time.Second)
	scaled := func(d time.Duration) time.Duration { return time.Duration(float64(d) * scale) }

	now := time.Now().UTC()
	from := now.Add(-8 * 24 * time.Hour)
	every := func(perHour int, keep func(h int) bool) []int64 {
		var out []int64
		h := 0
		for ts := from.Truncate(time.Hour); ts.Before(now); ts = ts.Add(time.Hour) {
			if keep == nil || keep(h) {
				gap := time.Hour / time.Duration(perHour)
				for x := ts; x.Before(ts.Add(time.Hour)) && x.Before(now); x = x.Add(gap) {
					out = append(out, x.UnixNano())
				}
			}
			h++
		}
		return out
	}
	type profile struct {
		name           string
		rows, selector []int64
	}
	sparse := every(4, func(h int) bool { return h%4 == 0 })
	dense := every(3000, nil)
	profiles := []profile{
		{"sparse: 4 lines in every 4th hour", sparse, sparse},
		{"filtered: 10 matching of 3000 lines/h", every(10, nil), dense},
		{"dense: 3000 lines/h (first window fills)", dense, dense},
	}
	type knob struct {
		name string
		set  func(*Config)
	}
	knobs := []knob{
		{"default (span-max=24h)", func(*Config) {}},
		{"span-max=0 (window reads)", func(c *Config) { c.QueryRangeSpanMax = 0 }},
		{"span-max=0,prefilter-index-stats=false", func(c *Config) { c.QueryRangeSpanMax, c.QueryRangePrefilterIndexStats = 0, false }},
		{"span-max=0,split-interval=6h", func(c *Config) { c.QueryRangeSpanMax, c.QueryRangeSplitInterval = 0, 6*time.Hour }},
		{"span-max=0,split-interval=24h", func(c *Config) { c.QueryRangeSpanMax, c.QueryRangeSplitInterval = 0, 24*time.Hour }},
		{"span-max=0,stream-aware-batching=false", func(c *Config) { c.QueryRangeSpanMax, c.QueryRangeStreamAwareBatching = 0, false }},
		{"span-max=7d", func(c *Config) { c.QueryRangeSpanMax = 7 * 24 * time.Hour }},
		{"windowing=false", func(c *Config) { c.QueryRangeWindowingEnabled = false }},
		{"span-max=0,latency-target=6s,backoff=10s", func(c *Config) {
			c.QueryRangeSpanMax = 0
			c.QueryRangeLatencyTarget = scaled(6 * time.Second)
			c.QueryRangeLatencyBackoff = scaled(10 * time.Second)
		}},
	}
	ranges := []time.Duration{time.Hour, 3 * time.Hour, 6 * time.Hour, 24 * time.Hour, 7 * 24 * time.Hour}

	type row struct {
		profile, knob, rng                   string
		hits, reads, depth, inflight         int64
		wall                                 time.Duration
		repeatHits, repeatReads, repeatDepth int64
		repeatWall                           time.Duration
		lines                                int
		answer                               string
	}
	var mu sync.Mutex
	var rows []row
	t.Run("matrix", func(t *testing.T) {
		for _, pr := range profiles {
			for _, kn := range knobs {
				for _, rng := range ranges {
					pr, kn, rng := pr, kn, rng
					t.Run(pr.name+"/"+kn.name+"/"+rng.String(), func(t *testing.T) {
						t.Parallel()
						vl := &slowVL{latency: latency, rows: pr.rows, selectorRows: pr.selector}
						srv := httptest.NewServer(vl)
						defer srv.Close()
						cfg := Config{
							BackendURL:                       srv.URL,
							Cache:                            cache.New(60*time.Second, 50000),
							LogLevel:                         "error",
							QueryRangeWindowingEnabled:       true,
							QueryRangeSplitInterval:          time.Hour,
							QueryRangeMaxParallel:            2,
							QueryRangeAdaptiveParallel:       true,
							QueryRangeParallelMin:            2,
							QueryRangeParallelMax:            8,
							QueryRangeLatencyTarget:          scaled(1500 * time.Millisecond),
							QueryRangeLatencyBackoff:         scaled(3 * time.Second),
							QueryRangeAdaptiveCooldown:       scaled(30 * time.Second),
							QueryRangeErrorBackoffThreshold:  0.02,
							QueryRangeFreshness:              10 * time.Minute,
							QueryRangeHistoryCacheTTL:        24 * time.Hour,
							QueryRangePrefilterIndexStats:    true,
							QueryRangePrefilterMinWindows:    8,
							QueryRangeStreamAwareBatching:    true,
							QueryRangeExpensiveHitThreshold:  2000,
							QueryRangeExpensiveMaxParallel:   1,
							QueryRangeAlignWindows:           true,
							QueryRangeSpanMax:                24 * time.Hour,
							QueryRangeWindowTimeout:          scaled(20 * time.Second),
							BackendMaxConcurrentHeavyQueries: DefaultBackendMaxConcurrentHeavyQueries,
							BackendHeavyQueryQueueWait:       scaled(DefaultBackendHeavyQueryQueueWait),
						}
						kn.set(&cfg)
						p, err := New(cfg)
						if err != nil {
							t.Fatal(err)
						}
						defer func() { _ = p.Shutdown(t.Context()) }()
						ask := func(end time.Time) ([]string, time.Duration) {
							q := url.Values{}
							q.Set("query", `{app="svc"} |= "x"`)
							q.Set("start", strconv.FormatInt(end.Add(-rng).UnixNano(), 10))
							q.Set("end", strconv.FormatInt(end.UnixNano(), 10))
							q.Set("limit", "1000")
							req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+q.Encode(), nil)
							rec := httptest.NewRecorder()
							began := time.Now()
							p.handleQueryRange(rec, req)
							took := time.Since(began)
							if rec.Code != http.StatusOK {
								t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
							}
							var body struct {
								Data struct {
									Result []struct {
										Values [][]string `json:"values"`
									} `json:"result"`
								} `json:"data"`
							}
							_ = json.Unmarshal(rec.Body.Bytes(), &body)
							var got []string
							for _, s := range body.Data.Result {
								for _, v := range s.Values {
									got = append(got, v[0]+" "+v[1])
								}
							}
							sort.Strings(got)
							return got, took
						}
						got, wall := ask(now)
						// Loki's answer: the newest 1000 matching lines of [start, end).
						var want []string
						for _, ts := range vl.between(pr.rows, now.Add(-rng).UnixNano(), now.UnixNano()) {
							want = append(want, strconv.FormatInt(ts, 10)+" line "+strconv.FormatInt(ts, 10))
						}
						if len(want) > 1000 {
							want = want[len(want)-1000:]
						}
						sort.Strings(want)
						answer := "same"
						if strings.Join(got, "\n") != strings.Join(want, "\n") {
							answer = fmt.Sprintf("DIFF(%d vs %d)", len(got), len(want))
						}
						out := row{profile: pr.name, knob: kn.name, rng: rng.String(), lines: len(got), answer: answer,
							hits: vl.hits.Load(), reads: vl.reads.Load(), depth: int64(vl.depth()), inflight: vl.maxInflight.Load(), wall: wall}
						vl.resetCounts()
						// A refresh: the range moved by a minute, so the response
						// cache misses and only the window cache can help.
						_, out.repeatWall = ask(now.Add(time.Minute))
						out.repeatHits, out.repeatReads, out.repeatDepth = vl.hits.Load(), vl.reads.Load(), int64(vl.depth())
						mu.Lock()
						rows = append(rows, out)
						mu.Unlock()
					})
				}
			}
		}
	})
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].profile != rows[j].profile {
			return rows[i].profile < rows[j].profile
		}
		if rows[i].knob != rows[j].knob {
			return rows[i].knob < rows[j].knob
		}
		di, _ := time.ParseDuration(rows[i].rng)
		dj, _ := time.ParseDuration(rows[j].rng)
		return di < dj
	})
	at4s := func(d time.Duration) string {
		return fmt.Sprintf("%.0f s", d.Seconds()/scale)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "latency %s per call, reported at 4 s (x%.0f); limit 1000, backward, end = now\n", latency, 1/scale)
	fmt.Fprintln(&b, "| data | config | range | lines | answer vs Loki | /hits | reads | serial rounds | max in flight | wall @4s | refresh /hits | refresh reads | refresh rounds | refresh wall @4s |")
	fmt.Fprintln(&b, "|---|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, r := range rows {
		fmt.Fprintf(&b, "| %s | %s | %s | %d | %s | %d | %d | %d | %d | %s | %d | %d | %d | %s |\n",
			r.profile, r.knob, r.rng, r.lines, r.answer, r.hits, r.reads, r.depth, r.inflight, at4s(r.wall),
			r.repeatHits, r.repeatReads, r.repeatDepth, at4s(r.repeatWall))
	}
	t.Log("\n" + b.String())
	if out := os.Getenv("LVP_PREFILTER_LATENCY_OUT"); out != "" {
		if err := os.WriteFile(out, []byte(b.String()), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
