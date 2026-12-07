package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// A partial query_range answer (X-Loki-VL-Partial-Response, a window
// VictoriaLogs failed to answer under -query-range-partial-responses) is kept
// for the near-now TTL only, with or without a settled TTL: a repeat inside
// the near-now TTL is a hit (as on a proxy without the setting), and a repeat
// 20 minutes later, after VictoriaLogs answers again, asks VictoriaLogs and
// gets the whole answer, never the partial one.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLKeepsPartialAnswersNearNow(t *testing.T) {
	for _, tc := range []struct {
		name    string
		settled map[string]time.Duration
	}{{"no setting", nil}, {"settled 1h", map[string]time.Duration{"query_range": time.Hour}}} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now().Add(-28 * time.Hour).UTC().Truncate(time.Hour).UnixNano()
			end := start + int64(3*time.Hour) - 1
			var failing atomic.Bool
			failing.Store(true)
			vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				windowStart, _ := strconv.ParseInt(r.Form.Get("start"), 10, 64)
				if windowStart == start && failing.Load() {
					http.Error(w, "all backends unavailable", http.StatusBadGateway)
					return
				}
				_, _ = fmt.Fprintf(w, "{\"_time\":%q,\"_msg\":\"ok\",\"_stream\":\"{app=\\\"nginx\\\"}\"}\n",
					time.Unix(0, windowStart).UTC().Format(time.RFC3339Nano))
			}))
			defer vl.Close()
			c, compat := cache.New(5*time.Minute, 10000), cache.New(5*time.Minute, 10000)
			defer c.Close()
			defer compat.Close()
			p, err := New(Config{
				BackendURL: vl.URL, Cache: c, CompatCache: compat, LogLevel: "error", DebugVLCallsHeader: true,
				QueryRangeWindowingEnabled: true, QueryRangeSplitInterval: time.Hour, QueryRangeMaxParallel: 1,
				QueryRangeFreshness: 10 * time.Minute, QueryRangeHistoryCacheTTL: 24 * time.Hour,
				QueryRangePartialResponses: true, AnswerCacheSettledTTLs: tc.settled,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = p.Shutdown(context.Background()) }()
			target := fmt.Sprintf("/loki/api/v1/query_range?query=%s&start=%d&end=%d&limit=5000", url.QueryEscape(`{app="nginx"}`), start, end)
			get := func() settledStep {
				rec := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "0"})
				calls, result := vlCallsOf(t, rec)
				return settledStep{rec.Code, calls, result, rec.Body.String()}
			}
			first := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "0"})
			if first.Code != http.StatusOK || first.Header().Get(partialResponseHeader) != "true" {
				t.Fatalf("first: %d partial=%q, want a partial 200", first.Code, first.Header().Get(partialResponseHeader))
			}
			failing.Store(false)
			restore := cache.AdvanceClockForTesting(2 * time.Minute)
			if s := get(); s.result != "hit" || s.calls != 0 || s.body != first.Body.String() {
				restore()
				t.Fatalf("2m later: %+v, want the near-now hit a proxy without the setting gives", s)
			}
			restore()
			restore = cache.AdvanceClockForTesting(20 * time.Minute)
			defer restore()
			s := get()
			if s.result != "miss" || s.calls == 0 || s.body == first.Body.String() {
				t.Fatalf("20m later, VictoriaLogs healthy: %+v, want a miss that reads the whole answer", s)
			}
		})
	}
}

// A Drilldown answer built after a failed or cut read is kept for the
// near-now TTL only: detected field values after the scan ran out of
// -drilldown-scan-timeout (VictoriaLogs slower than the budget), and detected
// labels after the level and service_name scan failed. With or without a
// settled TTL, a repeat inside the near-now TTL is a hit, and a repeat 20
// minutes later, once VictoriaLogs answers in time, asks it again: never the
// degraded answer for the settled TTL. A detected fields answer the scan
// budget cut carries Loki's warnings field and is kept by no cache: the
// repeat asks VictoriaLogs again at once.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLKeepsDegradedDrilldownAnswersNearNow(t *testing.T) {
	q := url.QueryEscape(`{app=~".+"}`)
	win := "&start=1762000000&end=1762007200"
	for _, tc := range []struct {
		class, target string
		// degrade makes VictoriaLogs answer r the degraded way; false lets
		// the request through.
		degrade func(w http.ResponseWriter, r *http.Request) bool
		// neverKept: the degraded answer is kept by no cache.
		neverKept bool
	}{
		{"detected_fields", "/loki/api/v1/detected_fields?query=" + q + win, slowerThanTheScanBudget, true},
		{"detected_field_values", "/loki/api/v1/detected_field/user/values?query=" + q + win, slowerThanTheScanBudget, false},
		{"detected_labels", "/loki/api/v1/detected_labels?query=" + q + win, func(w http.ResponseWriter, r *http.Request) bool {
			// The scan that supplies level and service_name fails; the
			// stream label reads answer.
			if r.URL.Path != "/select/logsql/query" {
				return false
			}
			http.Error(w, "all backends unavailable", http.StatusBadGateway)
			return true
		}, false},
	} {
		for _, settled := range []map[string]time.Duration{nil, {tc.class: time.Hour}} {
			t.Run(fmt.Sprintf("%s settled=%v", tc.class, settled != nil), func(t *testing.T) {
				emu := &vlemu.Tenants{Rows: tenantLeakRows()}
				var degraded atomic.Bool
				degraded.Store(true)
				h := emu.Handler()
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if degraded.Load() && tc.degrade(w, r) {
						return
					}
					h.ServeHTTP(w, r)
				}))
				defer srv.Close()
				p := settledTTLProxy(t, srv.URL, settled, nil, func(c *Config) { c.DrilldownScanTimeout = 200 * time.Millisecond })
				first := settledGet(t, p, tc.target, "team-a")
				if first.code != http.StatusOK || first.result != "miss" {
					t.Fatalf("first: %+v", first)
				}
				degraded.Store(false)
				restore := cache.AdvanceClockForTesting(60 * time.Second)
				if tc.neverKept {
					s := settledGet(t, p, tc.target, "team-a")
					restore()
					if !strings.Contains(first.body, drilldownPartialWarning) || s.result != "miss" || s.calls == 0 || strings.Contains(s.body, drilldownPartialWarning) {
						t.Fatalf("60s later: %+v, want a miss that reads the whole answer (degraded first answer %.160s)", s, first.body)
					}
					return
				}
				if s := settledGet(t, p, tc.target, "team-a"); s.result != "hit" || s.calls != 0 || s.body != first.body {
					restore()
					t.Fatalf("60s later: %+v, want the near-now hit a proxy without the setting gives", s)
				}
				restore()
				restore = cache.AdvanceClockForTesting(20 * time.Minute)
				defer restore()
				if s := settledGet(t, p, tc.target, "team-a"); s.result != "miss" || s.calls == 0 {
					t.Fatalf("20m later, VictoriaLogs in time: %+v, want a miss that asks VictoriaLogs (degraded first answer %.120s)", s, first.body)
				}
			})
		}
	}
}

// slowerThanTheScanBudget holds a VictoriaLogs answer past the 200ms scan
// budget of TestAnswerCacheSettledTTLKeepsDegradedDrilldownAnswersNearNow,
// then lets it through.
func slowerThanTheScanBudget(_ http.ResponseWriter, r *http.Request) bool {
	select {
	case <-time.After(700 * time.Millisecond):
	case <-r.Context().Done():
	}
	return false
}

// A lost epoch entry (expired from the shared tiers) on a replica that
// restarts (no memo) is a new key generation: the request is a cold miss
// that asks VictoriaLogs, never the settled answer from before a delete.
// The same holds with the entry kept.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLLostEpochNeverServesPreDeleteAnswers(t *testing.T) {
	for _, lose := range []bool{false, true} {
		t.Run(fmt.Sprintf("epoch lost=%v", lose), func(t *testing.T) {
			_, backend := settledTTLBackend(t)
			disk, err := cache.NewDiskCache(cache.DiskCacheConfig{Path: filepath.Join(t.TempDir(), "l2.db"), MinTTL: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = disk.Close() }()
			const token = "settled-delete-token"
			opts := func(c *Config) {
				c.DeleteAPIEnabled, c.DeleteAPIAuthToken = true, token
				c.AnswerCacheSettledDeleteQuiet = 10 * time.Minute
			}
			settled := map[string]time.Duration{"series": 24 * time.Hour}
			a := settledTTLProxy(t, backend, settled, disk, opts)
			target := "/loki/api/v1/series?match%5B%5D=" + url.QueryEscape(`{app=~".+"}`) + "&start=1762000000&end=1762007200"
			settledGet(t, a, target, "team-a")
			if s := settledGet(t, a, target, "team-a"); s.result != "hit" {
				t.Fatalf("settled repeat before the delete: %+v", s)
			}
			mux := http.NewServeMux()
			a.RegisterRoutes(mux)
			del := httptest.NewRequest(http.MethodPost, "/loki/api/v1/delete?"+url.Values{"query": {`{app="team-a-secret-app"}`}, "start": {"1762000000"}, "end": {"1762007200"}}.Encode(), nil)
			del.Header.Set("X-Scope-OrgID", "team-a")
			del.Header.Set("X-Delete-Token", token)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, del)
			if rec.Code != http.StatusNoContent {
				t.Fatalf("delete: %d %s", rec.Code, rec.Body)
			}
			disk.Flush()
			if lose {
				// The entry expires from the disk tier, as an evicted one is gone.
				raw, ok := disk.Get(answerEpochKey("team-a"))
				if !ok {
					t.Fatal("the delete stored no epoch")
				}
				disk.Set(answerEpochKey("team-a"), raw, time.Second)
				disk.Flush()
			}
			restore := cache.AdvanceClockForTesting(30 * time.Minute) // past the quiet period
			defer restore()
			if _, ok := disk.Get(answerEpochKey("team-a")); ok == lose {
				t.Fatalf("epoch entry on disk: %v, want lost=%v", ok, lose)
			}
			b := settledTTLProxy(t, backend, settled, disk, opts) // a restart: no memory tier, no memo, same disk
			if s := settledGet(t, b, target, "team-a"); s.result != "miss" || s.calls == 0 {
				t.Fatalf("restarted replica after the delete: %+v, want a cold miss (a hit is the answer from before the delete)", s)
			}
		})
	}
}

// A lost epoch entry of a tenant with no delete starts no quiet period: the
// restarted replica's first request is a cold miss under a new generation,
// and its answer is kept for the settled TTL (a repeat 20 minutes later is a
// hit), not as a near-now one.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLLostEpochStartsNoQuietPeriod(t *testing.T) {
	_, backend := settledTTLBackend(t)
	disk, err := cache.NewDiskCache(cache.DiskCacheConfig{Path: filepath.Join(t.TempDir(), "l2.db"), MinTTL: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = disk.Close() }()
	settled := map[string]time.Duration{"series": 24 * time.Hour}
	a := settledTTLProxy(t, backend, settled, disk)
	target := "/loki/api/v1/series?match%5B%5D=" + url.QueryEscape(`{app=~".+"}`) + "&start=1762000000&end=1762007200"
	settledGet(t, a, target, "team-a")
	disk.Flush()
	raw, ok := disk.Get(answerEpochKey("team-a"))
	if !ok {
		t.Fatal("the first settled request stored no epoch")
	}
	disk.Set(answerEpochKey("team-a"), raw, time.Second)
	disk.Flush()
	restore := cache.AdvanceClockForTesting(2 * time.Second)
	defer restore()
	b := settledTTLProxy(t, backend, settled, disk)
	if s := settledGet(t, b, target, "team-a"); s.result != "miss" || s.calls == 0 {
		t.Fatalf("after the lost entry: %+v, want a cold miss under a new generation", s)
	}
	restore2 := cache.AdvanceClockForTesting(20 * time.Minute)
	defer restore2()
	if s := settledGet(t, b, target, "team-a"); s.result != "hit" || s.calls != 0 {
		t.Fatalf("20m later: %+v, want the settled hit (a quiet period keeps the answer for 30s only)", s)
	}
}

// A tenant header with more members than -multi-tenant-max-fanout reads no
// epoch: the request is not settled and its handler refuses it with Loki's
// limit answer. Within the bound each member's epoch is read.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLTenantsBeyondTheFanoutReadNoEpoch(t *testing.T) {
	_, backend := settledTTLBackend(t)
	c, compat := cache.New(5*time.Minute, 100000), cache.New(5*time.Minute, 10000)
	defer c.Close()
	defer compat.Close()
	p, err := New(Config{BackendURL: backend, Cache: c, CompatCache: compat, LogLevel: "error", DebugVLCallsHeader: true, AuthEnabled: true,
		AnswerCacheSettledTTLs: map[string]time.Duration{"series": time.Hour}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	target := "/loki/api/v1/series?match%5B%5D=" + url.QueryEscape(`{app=~".+"}`) + "&start=1762000000&end=1762007200"
	memo := func() int {
		p.answerEpochs.mu.Lock()
		defer p.answerEpochs.mu.Unlock()
		return len(p.answerEpochs.m)
	}
	header := func(base, n int) string {
		ids := make([]string, n)
		for i := range ids {
			ids[i] = strconv.Itoa(base + i)
		}
		return strings.Join(ids, "|")
	}
	fanout := p.limits().MultiTenantFanout
	if rec := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": header(100000, fanout)}); rec.Code != http.StatusOK || memo() != fanout {
		t.Fatalf("%d tenants (the bound): status %d, %d epochs read, want 200 and %d", fanout, rec.Code, memo(), fanout)
	}
	for _, n := range []int{fanout + 1, 5000} {
		before, misses := memo(), c.Misses.Load()
		rec := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": header(n*100000, n)})
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "limit reached") {
			t.Fatalf("%d tenants: %d %s, want Loki's limit answer", n, rec.Code, rec.Body)
		}
		if memo() != before || c.Misses.Load()-misses > 2 {
			t.Fatalf("%d tenants: %d epochs read, %d primary cache misses, want none per member", n, memo()-before, c.Misses.Load()-misses)
		}
	}
}
