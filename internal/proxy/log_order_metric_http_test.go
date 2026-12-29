package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// Recorded via Loki 3.7.10 HTTP after one push and flush. One stream,
// five messages at the same nanosecond. Replay the VL rows backwards to
// distinguish writer order from display order. The unaligned end separates
// the frontend alignment profile from the default metric splitter.
//
// conformance: log-order-observation, semantics/verified-first-last
func TestLogOrderMetricHTTP(t *testing.T) {
	for _, aligned := range []bool{false, true} {
		for _, repeated := range []bool{false, true} {
			t.Run(fmt.Sprintf("aligned=%v/repeated=%v", aligned, repeated), func(t *testing.T) {
				checkLogOrderMetricHTTP(t, aligned, repeated)
			})
		}
	}
}

func checkLogOrderMetricHTTP(t *testing.T, aligned, repeated bool) {
	pathName := "testdata/log_order_metric_http.json"
	if aligned {
		pathName = "testdata/log_order_metric_aligned_http.json"
	}
	raw, err := os.ReadFile(pathName)
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Path   string
		Status int
		Result []any
	}
	if err = json.Unmarshal(raw, &cases); err != nil || len(cases) != 20 {
		t.Fatalf("recordings: %d %v", len(cases), err)
	}
	archive, rows := orderMetricHTTPInputs(t)
	limit := 6
	if repeated {
		// Redeliver all five lines. Keep the original Loki responses
		// and archive. Only the physical page needs more room.
		rows += rows
		limit = 11
	}
	path := filepath.Join(t.TempDir(), "archive.jsonl")
	if err = os.WriteFile(path, archive, 0600); err != nil {
		t.Fatal(err)
	}
	for _, off := range []bool{false, true} {
		t.Run(fmt.Sprintf("lowering=%v", !off), func(t *testing.T) {
			var reads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				reads.Add(1)
				if r.URL.Path != "/select/logsql/query" || r.FormValue("limit") != fmt.Sprint(limit) {
					t.Errorf("unexpected read %s limit=%s", r.URL.Path, r.FormValue("limit"))
				}
				_, _ = w.Write([]byte(rows))
			}))
			t.Cleanup(server.Close)
			p := newGuardTestProxy(t, Config{
				CompatCache: cache.New(time.Minute, 128),
				BackendURL:  server.URL, StreamFields: []string{"app"}, EmitStructuredMetadata: true,
				DisableQueryPlanLowering: off, AlignQueriesWithStep: aligned,
				LogOrderHistory: true, LogOrderHistoryMaxPages: limit,
				LogOrderArchive: path, LogOrderArchiveSHA256: fmt.Sprintf("%x", sha256.Sum256(archive)),
			})
			p.backendHeavyQueryMinRange = 24 * time.Hour
			mux := http.NewServeMux()
			p.RegisterProxyRoutes(mux)
			for repeat := 0; repeat < 2; repeat++ {
				for i, tc := range cases {
					req := httptest.NewRequest(http.MethodGet, tc.Path, nil)
					req.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
					req.Header.Set("X-Scope-OrgID", "1")
					rec := httptest.NewRecorder()
					mux.ServeHTTP(rec, req)
					var got struct{ Data struct{ Result []any } }
					if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != tc.Status || !reflect.DeepEqual(got.Data.Result, tc.Result) {
						t.Fatalf("repeat %d %s: got %d %s, want %d %v", repeat, tc.Path, rec.Code, rec.Body.String(), tc.Status, tc.Result)
					}
					wantReads := len(cases)
					if repeat == 0 {
						wantReads = i + 1
					}
					if int(reads.Load()) != wantReads {
						t.Fatalf("repeat %d %s: %d reads, want %d", repeat, tc.Path, reads.Load(), wantReads)
					}
				}
			}
		})
	}
}

func orderMetricHTTPInputs(t *testing.T) ([]byte, string) {
	t.Helper()
	var entries []map[string]any
	var reverse []string
	for i, v := range []int{41, 64, 87, 13, 36} {
		msg := fmt.Sprintf(`{"ms":%d,"bucket":%d}`, v, i%3)
		entries = append(entries, map[string]any{"line": msg, "metadata": map[string]string{"key": "fixed", "detected_level": "unknown"}})
		reverse = append(reverse, fmt.Sprintf(`{"_time":"%s","_stream":"{app=\"tie1\"}","_stream_id":"stream-1","_msg":%q,"key":"fixed"}`, time.Unix(1798294867, 1).UTC().Format(time.RFC3339Nano), msg))
	}
	slices.Reverse(reverse)
	archive, err := json.Marshal(map[string]any{"tenant": "1", "timestamp": "1798294867000000001", "stream": map[string]string{"app": "tie1", "service_name": "tie1"}, "entries": entries})
	if err != nil {
		t.Fatal(err)
	}
	return append(archive, '\n'), strings.Join(reverse, "\n") + "\n"
}

// Loki 3.7.10 returns buckets 0,1 for both picks on two distinct buckets.
// Supply the observed reverse stats order. No archive or extra read is needed.
//
// conformance: semantics/verified-first-last, metric-series-identity
func TestLogOrderMetricInstantBuckets(t *testing.T) {
	const result = `[{"metric":{"bucket":"0"},"value":[1798372063,"41"]},{"metric":{"bucket":"1"},"value":[1798372063,"64"]}]`
	var want []any
	if err := json.Unmarshal([]byte(result), &want); err != nil {
		t.Fatal(err)
	}
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		if r.URL.Path != "/select/logsql/stats_query" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"bucket":"1"},"value":[1798372062,"64"]},{"metric":{"bucket":"0"},"value":[1798372062,"41"]}]}}`))
	}))
	defer server.Close()
	for _, off := range []bool{false, true} {
		p := newGuardTestProxy(t, Config{BackendURL: server.URL, StreamFields: []string{"app"}, DisableQueryPlanLowering: off})
		mux := http.NewServeMux()
		p.RegisterProxyRoutes(mux)
		for _, fn := range []string{"first_over_time", "last_over_time"} {
			query := fn + `({app="tie0"} | json | unwrap ms [5m]) by (bucket)`
			for _, wrapper := range []string{"sort_desc(" + query + ")", "topk(2," + query + ")", strings.Replace(query, "by (bucket)", "without (bucket)", 1)} {
				if groupedInstantPick(wrapper) {
					t.Fatalf("unexpected ordering for %s", wrapper)
				}
			}
			req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?time=1798372063&query="+url.QueryEscape(query), nil)
			req.Header.Set("X-Scope-OrgID", "1")
			rec := httptest.NewRecorder()
			before := reads.Load()
			mux.ServeHTTP(rec, req)
			var got struct{ Data struct{ Result []any } }
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != 200 || !reflect.DeepEqual(got.Data.Result, want) || reads.Load() != before+1 {
				t.Fatalf("lowering=%v %s: %d %s, reads %d", !off, fn, rec.Code, rec.Body.String(), reads.Load()-before)
			}
		}
	}
}

// Replay Loki 3.7.10 over five tied rows. The VL page is in reverse
// writer order. No archive is mounted. Positions exceed float64 precision.
//
// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricPositionHTTP(t *testing.T) {
	stamp := time.Unix(1798376785, 1).UTC()
	var lines []string
	for i, v := range []int{41, 64, 87, 13, 36} {
		msg := fmt.Sprintf(`{"ms":%d,"bucket":%d,"seq":"%d"}`, v, i%3, 10000000000000001+7*i)
		lines = append(lines, fmt.Sprintf(`{"_time":"%s","_stream":"{app=\"tie1\"}","_stream_id":"stream-1","_msg":%q,"key":"fixed"}`, stamp.Format(time.RFC3339Nano), msg))
	}
	slices.Reverse(lines)
	replayPositionHTTP(t, "log_order_metric_position_http.json", 80, 6, []positionBatch{{stamp, lines}})
}

type positionBatch struct {
	at    time.Time
	lines []string
}

// Loki 3.7.10, one publication over a month. Each selected window
// contains at most one timestamp. The selector stays constant across days.
// The paired instant points include the first nanosecond after the open
// lower bound. Replay each VL group in reverse, including UTF-8 labels.
//
// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricCalendarHTTP(t *testing.T) {
	batches := calendarBatches([][2]int{{30, 5}, {14, 13}, {7, 2}, {5, 12}, {2, 30}, {1, 64}})
	replayPositionHTTP(t, "log_order_metric_calendar_http.json", 828, 65, batches)
}

// Loki 3.7.10, 7d windows. The middle batch lacks one position.
// Only the verified edge can supply a series. A missing grouping
// label (foo) also needs a verified winner.
//
// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricMultipleTimesHTTP(t *testing.T) {
	batches := calendarBatches([][2]int{{7, 2}, {14, 13}, {10, 3}})
	replayPositionHTTP(t, "log_order_metric_times_http.json", 18, 65, batches)
}

func calendarBatches(specs [][2]int) []positionBatch {
	var batches []positionBatch
	for _, spec := range specs {
		age, n := spec[0], spec[1]
		at := time.Unix(1798329600-int64(age)*86400, 1).UTC()
		batch := positionBatch{at: at}
		for j := n - 1; j >= 0; j-- {
			seq := fmt.Sprint(j)
			if age%2 != 0 {
				seq = fmt.Sprintf(`"%d"`, int64(1)<<53+int64(age*100+j))
			}
			msg := fmt.Sprintf(`{"ms":%d,"bucket":"%s","zone":"%s","seq":%s}`, (41+23*j+age)%97, []string{"a", "b", "c"}[j%3], []string{"東京", "Łódź"}[j%2], seq)
			if age == 10 && j == 0 {
				msg = strings.Replace(msg, `,"seq":0`, "", 1)
			}
			batch.lines = append(batch.lines, fmt.Sprintf(`{"_time":"%s","_stream":"{app=\"calendar\"}","_stream_id":"stream-1","_msg":%q,"key":"fixed"}`, at.Format(time.RFC3339Nano), msg))
		}
		batches = append(batches, batch)
	}
	return batches
}

func replayPositionHTTP(t *testing.T, file string, count, limit int, batches []positionBatch) {
	t.Helper()
	raw, err := os.ReadFile("testdata/" + file)
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Aligned bool
		Path    string
		Status  int
		Result  []any
	}
	if err = json.Unmarshal(raw, &cases); err != nil || len(cases) != count {
		t.Fatalf("position cases %d: %v", len(cases), err)
	}
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		estimate := strings.HasSuffix(strings.TrimSuffix(r.FormValue("query"), ", max(_time) as newest"), " | stats count() as rows")
		if r.URL.Path != "/select/logsql/query" || !estimate && r.FormValue("limit") != fmt.Sprint(limit) {
			t.Errorf("unexpected %s limit %s", r.URL.Path, r.FormValue("limit"))
		}
		start, e1 := time.Parse(time.RFC3339Nano, r.FormValue("start"))
		end, e2 := time.Parse(time.RFC3339Nano, r.FormValue("end"))
		if e1 != nil || e2 != nil {
			t.Errorf("bounds %v %v", e1, e2)
		}
		rows := 0
		for _, batch := range batches {
			if !batch.at.Before(start) && batch.at.Before(end) {
				rows += len(batch.lines)
				if !estimate {
					_, _ = fmt.Fprintln(w, strings.Join(batch.lines, "\n"))
				}
			}
		}
		if estimate {
			_, _ = fmt.Fprintf(w, `{"rows":"%d"}`, rows)
		}
	}))
	defer server.Close()
	for _, aligned := range []bool{false, true} {
		for _, off := range []bool{false, true} {
			p := newGuardTestProxy(t, Config{BackendURL: server.URL, StreamFields: []string{"app"}, EmitStructuredMetadata: true, DisableQueryPlanLowering: off, AlignQueriesWithStep: aligned, LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: limit, CompatCache: cache.New(time.Minute, 128)})
			p.backendHeavyQueryMinRange = 24 * time.Hour
			mux := http.NewServeMux()
			p.RegisterProxyRoutes(mux)
			for _, tc := range cases {
				if tc.Aligned != aligned {
					continue
				}
				for _, warm := range []bool{false, true} {
					r := httptest.NewRequest(http.MethodGet, tc.Path, nil)
					r.Header.Set("X-Scope-OrgID", "1")
					r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
					w := httptest.NewRecorder()
					before := reads.Load()
					mux.ServeHTTP(w, r)
					var got struct{ Data struct{ Result []any } }
					wantReads := int32(1)
					if q := r.FormValue("query"); strings.Contains(q, "[24h]") || strings.Contains(q, "[2d]") || strings.Contains(q, "[7d]") {
						wantReads++
					}
					if warm {
						wantReads = 0
					}
					if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != tc.Status || !reflect.DeepEqual(got.Data.Result, tc.Result) || reads.Load() != before+wantReads {
						t.Fatalf("warm=%t aligned=%t off=%t %s: %d %v want %v reads %d", warm, aligned, off, tc.Path, w.Code, got.Data.Result, tc.Result, reads.Load()-before)
					}
				}
			}
		}
	}
}

// Loki 3.7.10 and VL 1.56, two timestamps with repeated sequence
// numbers across days. Replay the same raw page for both endpoints.
//
// conformance: log-order-observation, semantics/verified-first-last
func TestLogOrderMetricWideHTTP(t *testing.T) {
	raw, err := os.ReadFile("testdata/log_order_metric_wide_vl.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 16 {
		t.Fatalf("expected 16 rows, got %d", len(lines))
	}
	batches := make([]positionBatch, 0, len(lines))
	for _, line := range lines {
		var v struct {
			At time.Time `json:"_time"`
		}
		if err := json.Unmarshal([]byte(line), &v); err != nil {
			t.Fatal(err)
		}
		batches = append(batches, positionBatch{at: v.At, lines: []string{line}})
	}
	replayPositionHTTP(t, "log_order_metric_wide_http.json", 4, 65, batches)
}

// Loki 3.7.10 after flush, two independently published orders of the
// same four rows. Each result was identical across both alignment profiles.
// One VL page is deliberately neither publication. The two proxies share a
// cache, so a response or first/last pair keyed only by query would be stale.
//
// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricPublicationIsolation(t *testing.T) {
	raw, err := os.ReadFile("testdata/log_order_publications.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Path    string
		Results [2][]any
	}
	if err = json.Unmarshal(raw, &cases); err != nil || len(cases) != 10 {
		t.Fatalf("cases=%d: %v", len(cases), err)
	}
	var rows []string
	var entries []map[string]any
	at := time.Unix(1796601600, 1).UTC()
	for i, n := range []int{62, 85, 11, 34} {
		line := fmt.Sprintf(`{"ms":%d,"bucket":"%s","zone":"%s"}`, n, []string{"a", "b", "c"}[i%3], []string{"東京", "Łódź"}[i%2])
		entries = append(entries, map[string]any{"line": line, "metadata": map[string]string{"key": "fixed", "detected_level": "unknown"}})
		rows = append(rows, fmt.Sprintf(`{"_time":"%s","_stream":"{app=\"calendar\"}","_stream_id":"stream-1","_msg":%q,"key":"fixed"}`, at.Format(time.RFC3339Nano), line))
	}
	rows[0], rows[2] = rows[2], rows[0]
	var paths, pins [2]string
	for i := range paths {
		archive, err := json.Marshal(map[string]any{"tenant": "1", "timestamp": fmt.Sprint(at.UnixNano()), "stream": map[string]string{"app": "calendar", "service_name": "calendar"}, "entries": entries})
		if err != nil {
			t.Fatal(err)
		}
		paths[i] = filepath.Join(t.TempDir(), "archive.jsonl")
		if err = os.WriteFile(paths[i], archive, 0600); err != nil {
			t.Fatal(err)
		}
		pins[i] = fmt.Sprintf("%x", sha256.Sum256(archive))
		slices.Reverse(entries)
	}
	var reads atomic.Int32
	var unavailable atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		if unavailable.Load() {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		if strings.HasSuffix(r.FormValue("query"), " | stats count() as rows") {
			_, _ = fmt.Fprintln(w, `{"rows":"4"}`)
			return
		}
		if r.URL.Path != "/select/logsql/query" || r.FormValue("limit") == "" {
			t.Errorf("unexpected read %s %s", r.URL.Path, r.FormValue("query"))
		}
		_, _ = fmt.Fprintln(w, strings.Join(rows, "\n"))
	}))
	defer server.Close()
	request := func(path string) *http.Request {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Scope-OrgID", "1")
		req.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
		return req
	}
	for _, off := range []bool{false, true} {
		unavailable.Store(false)
		shared := cache.New(time.Minute, 128)
		cfg := Config{BackendURL: server.URL, StreamFields: []string{"app"}, EmitStructuredMetadata: true, DisableQueryPlanLowering: off, CompatCache: shared, LogOrderHistory: true, LogOrderHistoryMaxPages: 5}
		for pass, which := range []int{0, 1, 0, 1} {
			cfg.LogOrderArchive, cfg.LogOrderArchiveSHA256 = paths[which], pins[which]
			p := newGuardTestProxy(t, cfg)
			mux := http.NewServeMux()
			p.RegisterProxyRoutes(mux)
			before := reads.Load()
			for _, tc := range cases {
				req := request(tc.Path)
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				var got struct{ Data struct{ Result []any } }
				if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != 200 || !reflect.DeepEqual(got.Data.Result, tc.Results[which]) {
					t.Fatalf("lowering off %t pass %d %s: got %d %.500s want %v", off, pass, tc.Path, rec.Code, rec.Body.String(), tc.Results[which])
				}
			}
			// Ten cold requests each need count and data, except last by
			// app which shares the already verified first/last pair.
			want := int32(0)
			if pass < 2 {
				want = 18
			}
			if delta := reads.Load() - before; delta != want {
				t.Fatalf("pass %d: %d backend calls, want %d", pass, delta, want)
			}
		}
		cfg.LogOrderArchive, cfg.LogOrderArchiveSHA256, cfg.LogOrderJSONField = "", "", "seq"
		p := newGuardTestProxy(t, cfg)
		before := reads.Load()
		for _, tc := range cases {
			req := request(tc.Path)
			rec := httptest.NewRecorder()
			req = req.WithContext(context.WithValue(req.Context(), orgIDKey, "1"))
			if p.serveOrderMetric(rec, req, req.FormValue("query"), true) || rec.Body.Len() != 0 {
				t.Fatalf("missing positions accepted after archive removal: %s %s", tc.Path, rec.Body.String())
			}
		}

		if reads.Load() == before {
			t.Fatal("did not inspect the unranked rows")
		}
		// No sealed response may survive a change to an unverified profile.
		// Force a backend failure so a cache hit cannot pass as a fresh fallback.
		unavailable.Store(true)
		mux := http.NewServeMux()
		p.RegisterProxyRoutes(mux)
		for _, tc := range cases {
			before := reads.Load()
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, request(tc.Path))
			if rec.Code != http.StatusInternalServerError || rec.Body.String() != "Internal Server Error" || reads.Load() == before {
				t.Fatalf("stale answer after removal: %s %d %.150s", tc.Path, rec.Code, rec.Body.String())
			}
		}
	}
}

// Four Loki 3.7.10 pushes of the same registry rows in different orders
// agreed on these projections. Remove the writer position, put all rows
// at one timestamp and give each lane its own constant sample.
//
// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricLaneHTTP(t *testing.T) {
	raw, err := os.ReadFile("testdata/log_order_metric_wide_vl.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	batch := positionBatch{at: time.Unix(1798524000, 1).UTC()}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var row map[string]string
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatal(err)
		}
		var fields map[string]any
		if err := json.Unmarshal([]byte(row["_msg"]), &fields); err != nil {
			t.Fatal(err)
		}
		delete(fields, "seq")
		lane, ok := fields["lane"].(string)
		if !ok || len(lane) != 1 || lane[0] < '0' || lane[0] > '3' {
			t.Fatalf("invalid lane %q", lane)
		}
		fields["ms"] = 10 + int(lane[0]-'0')
		msg, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		batch.lines = append(batch.lines, fmt.Sprintf(`{"_time":"%s","_stream":"{app=\"wideLane\"}","_stream_id":"stream-1","_msg":%q,"key":"fixed"}`, batch.at.Format(time.RFC3339Nano), string(msg)))
	}
	if len(batch.lines) != 16 {
		t.Fatal(len(batch.lines))
	}
	slices.Reverse(batch.lines)
	replayPositionHTTP(t, "log_order_metric_lane_http.json", 8, 65, []positionBatch{batch})
}
