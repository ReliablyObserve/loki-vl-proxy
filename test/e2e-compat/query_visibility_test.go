//go:build e2e

package e2e_compat

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
)

type visibilityProof struct {
	Lowering   string                   `json:"lowering"`
	Shape      string                   `json:"shape"`
	Phase      string                   `json:"phase"`
	Status     int                      `json:"status"`
	LokiStatus int                      `json:"loki_status"`
	Match      bool                     `json:"loki_match"`
	Visibility *metrics.QueryVisibility `json:"visibility"`
}

func checkOperationCosts(t *testing.T, pool string, backend metrics.BackendAttempts) {
	t.Helper()
	var calls, errors int
	var bytes, duration int64
	seen := map[string]bool{}
	for _, op := range backend.Operations {
		if seen[op.Operation] || op.Operation == "" || op.Calls <= 0 || op.Errors < 0 || op.Errors > op.Calls || op.Bytes < 0 || op.DurationUS < 0 {
			t.Fatalf("%s invalid operation %+v", pool, op)
		}
		seen[op.Operation] = true
		calls += op.Calls
		errors += op.Errors
		bytes += op.Bytes
		duration += op.DurationUS
	}
	// Each operation rounds down to microseconds separately.
	if calls != backend.Calls || errors != backend.Errors || bytes != backend.Bytes || duration > backend.DurationUS || backend.DurationUS-duration > int64(max(0, len(seen)-1)) {
		t.Fatalf("%s operations do not reconcile with transport totals: %+v", pool, backend)
	}
}

// Only the test stack receives the test credential. Never print the admin
// response or copy caller identities or queries into the proof.
func visibilityRecord(t *testing.T, base, tag string) metrics.CallerRequest {
	t.Helper()
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "http" || u.User != nil || (u.Hostname() != "localhost" && u.Hostname() != "127.0.0.1") {
		t.Fatal("visibility requires a local Docker proxy")
	}
	client := http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/debug/queries", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Admin-Token", "e2e-test-token")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var data struct {
			Callers metrics.CallerView `json:"callers"`
		}
		err = json.NewDecoder(resp.Body).Decode(&data)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || err != nil {
			t.Fatalf("admin query diagnostics: status %d, decode success %t", resp.StatusCode, err == nil)
		}
		for _, row := range data.Callers.RecentRequests {
			if row.GrafanaSource == tag {
				return row
			}
		}
	}
	t.Fatalf("no matching query diagnostics for %s", tag)
	return metrics.CallerRequest{}
}

func checkVisibilityRepeat(v metrics.QueryVisibility) error {
	if v.Primary.Calls != 0 || v.Cold.Calls != 0 || v.ReadPath != "cache_only" || v.CacheHits == 0 && v.Served != "cache" {
		return fmt.Errorf("exact repeat must use cache only: path=%s hits=%d primary=%d cold=%d", v.ReadPath, v.CacheHits, v.Primary.Calls, v.Cold.Calls)
	}
	return nil
}

// conformance: observability-slow-query-log, observability-query-flow
func TestCompat_QueryVisibility(t *testing.T) {
	targets := map[string]string{"on": patternsAutodetectProxyURL}
	if off := os.Getenv("PROXY_QUERY_VISIBILITY_OFF_URL"); off != "" {
		targets["off"] = off
	}
	var proof *json.Encoder
	if path := os.Getenv("LVP_QUERY_VISIBILITY_PROOF"); path != "" {
		if len(targets) != 2 {
			t.Fatal("visibility proof requires both lowering modes")
		}
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		proof = json.NewEncoder(f)
	}
	end := time.Now().UTC().Truncate(time.Minute).Add(-15 * time.Minute)
	shapes := []string{"labels", "label_values", "count_over_time"}
	fixtures := make([]slidingLiveFixture, len(shapes))
	for i := range shapes {
		fixtures[i] = slidingLiveFixture{
			app:     fmt.Sprintf("qv-%d-%d", time.Now().UnixNano(), i),
			service: true, derivedLevel: true,
			lines: []slidingLiveLine{
				{end.Add(-3 * time.Minute), "level=info early"},
				{end.Add(-2 * time.Minute), "level=info late"},
			},
		}
	}
	ingestSlidingFixtures(t, fixtures...)
	// Loki can answer instant queries before its range queries see a fresh
	// stream. Probe only Loki, outside the measured proxy sequence.
	waitForParserErrorCanaryMetrics(t, fixtures[2].selector(), end)
	for _, lowering := range []bool{false, true} {
		t.Run(fmt.Sprintf("basic/lowering=%t", lowering), func(t *testing.T) { checkBasicVisibility(t, fixtures[2], end, lowering) })
	}
	for i, shape := range shapes {
		for mode, base := range targets {
			t.Run(mode+"/"+shape, func(t *testing.T) {
				runVisibilitySequence(t, fixtures[i], end, shape, mode, base, proof)
			})
		}
	}
}

func runVisibilitySequence(t *testing.T, fx slidingLiveFixture, end time.Time, shape, mode, base string, proof *json.Encoder) {
	t.Helper()
	for _, phase := range []string{"cold", "repeat", "shift", "limit"} {
		stop := end
		if phase == "shift" {
			stop = stop.Add(time.Minute)
		}
		params := url.Values{"query": {fx.selector()}, "start": {fmt.Sprint(stop.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(stop.UnixNano())}}
		endpoint := "labels"
		switch shape {
		case "label_values":
			endpoint = "label/service_name/values"
		case "count_over_time":
			endpoint = "query_range"
			params.Set("query", "sum(count_over_time("+fx.selector()+"[5m]))")
			params.Set("step", "60")
		}
		// A 32-day range exceeds the metadata query length limit and the
		// 11,000-point query_range ceiling at this step. Both are local.
		if phase == "limit" {
			params.Set("start", fmt.Sprint(stop.Add(-32*24*time.Hour).UnixNano()))
		}
		path := "/loki/api/v1/" + endpoint + "?" + params.Encode()
		tag := fx.app + "-" + mode + "-" + phase
		headers := map[string]string{"X-Scope-OrgID": "0", "X-Query-Tags": "Source=" + tag}
		wantCode, wantBody, want, wantHeader := doJSONGETWithHeaders(t, lokiURL+path, headers)
		gotCode, gotBody, got, gotHeader := doJSONGETWithHeaders(t, base+path, headers)
		rec := visibilityRecord(t, base, tag)
		v := rec.Visibility
		if v == nil || rec.Status != gotCode {
			t.Fatalf("%s missing visibility or incorrect status %d/%d", phase, rec.Status, gotCode)
		}
		checkOperationCosts(t, "primary", v.Primary)
		checkOperationCosts(t, "cold", v.Cold)
		if phase == "cold" && (shape == "labels" || shape == "label_values") && v.Inventory == nil {
			t.Fatal("missing cold metadata inventory estimate")
		}
		if (phase == "repeat" || phase == "limit") && v.Inventory != nil {
			t.Fatal("unexpected listing plan without a read")
		}
		// Execution stats are backend-specific. Compare all returned series,
		// labels, sample timestamps and values in order.
		for _, resp := range []map[string]any{want, got} {
			delete(extractMap(resp, "data"), "stats")
		}
		rows := extractArray(want, "data")
		if shape == "count_over_time" {
			rows = extractArray(extractMap(want, "data"), "result")
		}
		match := wantCode == 200 && gotCode == wantCode && len(rows) > 0 && want["status"] == "success" && want["warnings"] == nil && reflect.DeepEqual(want, got)
		if phase == "limit" {
			match = wantCode == http.StatusBadRequest && gotCode == wantCode && wantBody != "" && gotBody == wantBody && gotHeader.Get("Content-Type") == wantHeader.Get("Content-Type")
			if !match {
				t.Errorf("limit: Loki HTTP %d %q %q proxy HTTP %d %q %q", wantCode, wantHeader.Get("Content-Type"), wantBody, gotCode, gotHeader.Get("Content-Type"), gotBody)
			}
		}
		if proof != nil {
			if err := proof.Encode(visibilityProof{mode, shape, phase, gotCode, wantCode, match, v}); err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("%s HTTP=%d Loki=%d match=%t path=%s elapsed_us=%d primary=%d cold=%d backend_bytes=%d hits=%d cache_bytes=%d", phase, gotCode, wantCode, match, v.ReadPath, v.DurationUS, v.Primary.Calls, v.Cold.Calls, v.Primary.Bytes+v.Cold.Bytes, v.CacheHits, v.CacheBytes)
		if !match && phase != "limit" {
			t.Errorf("%s Loki=%v proxy=%v", phase, want, got)
		}
		switch phase {
		case "limit":
			if v.ReadPath != "no_observed_read" || v.Primary.Calls != 0 || v.Cold.Calls != 0 || v.Primary.Bytes != 0 || v.Cold.Bytes != 0 || v.CacheHits != 0 {
				t.Error("limit rejection must not read from cache or either backend")
			}
		case "cold":
			if v.Primary.Calls+v.Cold.Calls == 0 || v.Primary.Bytes+v.Cold.Bytes == 0 || v.ReadPath != "backend_only" && v.ReadPath != "cache_and_backend" {
				t.Error("new selector missing backend attempts, body bytes or backend read path")
			}
		case "repeat":
			if err := checkVisibilityRepeat(*v); err != nil {
				t.Error(err)
			}
			// Keep the cache-only label and hits to ensure the actual call count wins.
			injected := *v
			injected.Primary.Calls++
			if checkVisibilityRepeat(injected) == nil {
				t.Error("extra primary call escaped detection")
			}
			injected = *v
			injected.Cold.Calls++
			if checkVisibilityRepeat(injected) == nil {
				t.Error("extra cold call escaped detection")
			}
		}
	}
}

// Exercise aggregate-only collection against the same live fixture. The
// protected history used by the detailed proof must not exist in this mode.
func checkBasicVisibility(t *testing.T, fx slidingLiveFixture, end time.Time, lowering bool) {
	t.Helper()
	c := cache.New(time.Minute, 100)
	defer c.Close()
	p, err := proxy.New(proxy.Config{BackendURL: vlURL, Cache: c, LogLevel: "error", BasicQueryAnalytics: true, DebugVLCallsHeader: true, DisableQueryPlanLowering: !lowering})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Shutdown(t.Context()) }()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	headers := map[string]string{"X-Scope-OrgID": "0"}
	params := url.Values{"query": {"sum(count_over_time(" + fx.selector() + "[5m]))"}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
	var coldCalls string
	for _, phase := range []string{"cold", "repeat", "reversed"} {
		if phase == "reversed" {
			params.Set("start", fmt.Sprint(end.Add(time.Minute).UnixNano()))
		}
		path := "/loki/api/v1/query_range?" + params.Encode()
		wc, wb, w, wh := doJSONGETWithHeaders(t, lokiURL+path, headers)
		gc, gb, g, gh := doJSONGETWithHeaders(t, srv.URL+path, headers)
		if phase == "cold" {
			coldCalls = gh.Get("X-Loki-VL-Backend-Calls")
			if coldCalls == "" || coldCalls == "0" {
				t.Fatal("missing cold backend calls")
			}
		}
		if phase == "reversed" {
			if wc != 400 || gc != wc || wb == "" || gb != wb || gh.Get("Content-Type") != wh.Get("Content-Type") {
				t.Fatalf("basic reversed Loki %d %q proxy %d %q", wc, wb, gc, gb)
			}
			continue
		}
		delete(extractMap(w, "data"), "stats")
		delete(extractMap(g, "data"), "stats")
		if wc != 200 || gc != wc || len(extractArray(extractMap(w, "data"), "result")) == 0 || !reflect.DeepEqual(g, w) {
			t.Fatalf("basic %s differs from Loki: %d vs %d", phase, gc, wc)
		}
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("GET", "/debug/queries", nil))
	if rec.Code != 404 || p.GetQueryTracker().TotalQueries.Load() != 0 {
		t.Fatal("basic mode retained query history")
	}
	rec = httptest.NewRecorder()
	p.GetMetrics().Handler(rec, httptest.NewRequest("GET", "/metrics", nil))
	// The healthy fixture needs no retries, so physical attempts match started calls.
	for path, calls := range map[string]string{"backend_only": coldCalls, "cache_only": "0"} {
		key := `loki_vl_proxy_query_backend_attempts_total{read_path="` + path + `",family="count_over_time"} ` + calls
		if !strings.Contains(rec.Body.String(), key+"\n") {
			t.Errorf("missing %s", key)
		}
	}
	for _, path := range []string{"backend_only", "cache_only"} {
		key := `loki_vl_proxy_query_read_path_total{read_path="` + path + `",family="count_over_time"} 1`
		if !strings.Contains(rec.Body.String(), key+"\n") {
			t.Errorf("missing %s", key)
		}
	}
}
