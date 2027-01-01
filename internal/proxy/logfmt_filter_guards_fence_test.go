package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// An answer of the logfmt filter class's shape cached by an older binary is not served after the upgrade, to Explore
// (the guards fence) or to Logs Drilldown (the Drilldown fence): the older binary's guards marked no backquoted value,
// so where its full parse-risk probe ran out of time it cached a count Loki does not give. The old copy is looked for
// under the key the older binary built, on the compat edge and on the range handler's cache; the request reads
// VictoriaLogs instead. Control: the same copy under the key built now is served.
//
// conformance: semantics/logfmt-filter-native-guards, cache-response-key-versions
func TestLogfmtFilterClassFencesDoNotServeAnOldCachedAnswer(t *testing.T) {
	const query = `sum by (detected_level) (count_over_time({app="x"} | logfmt | caller="a.go:1" [1m]))`
	const stale = `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"detected_level":"info"},"values":[[1700000060,"999999"]]}]}}`
	for _, c := range []struct {
		name    string
		headers map[string]string
		fence   string
	}{
		{"explore", map[string]string{"X-Scope-OrgID": "team-a"}, logfmtFilterGuardsResponseVersion},
		{"drilldown", map[string]string{"X-Scope-OrgID": "team-a", "X-Query-Tags": logfmtFilterDrilldownTags}, logfmtFilterDrilldownResponseVersion},
	} {
		t.Run(c.name, func(t *testing.T) {
			var calls atomic.Int64
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				switch {
				case strings.Contains(r.URL.Path, "stats_query"):
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
				case strings.Contains(r.URL.Path, "field_") || strings.Contains(r.URL.Path, "stream"):
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"values":[]}`))
				default:
					w.Header().Set("Content-Type", "application/x-ndjson")
				}
			}))
			defer backend.Close()
			p := newCompatTestProxy(t, backend.URL)
			params := url.Values{"query": {query}, "start": {"1700000000"}, "end": {"1700003600"}, "step": {"60"}, "limit": {"100"}}
			target := "/loki/api/v1/query_range?" + params.Encode()
			r := httptest.NewRequest(http.MethodGet, target, nil)
			for k, v := range c.headers {
				r.Header.Set(k, v)
			}
			compatKey, ok := p.compatCacheKey("query_range", r)
			if !ok {
				t.Fatal("compat cache key refused")
			}
			innerKey := p.queryRangeCacheKey(r, query)
			oldCompat, oldInner := strings.Replace(compatKey, c.fence, "", 1), strings.Replace(innerKey, c.fence, "", 1)
			p.compatCache.SetLocalOnlyWithTTL(oldCompat, []byte(stale), 5*time.Minute)
			p.cache.SetLocalOnlyWithTTL(oldInner, []byte(stale), 5*time.Minute)
			rec := doCompatProxyRequest(p, target, c.headers)
			if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "999999") || calls.Load() == 0 {
				t.Fatalf("the old cached answer was served: status %d, %d backend calls, body %s", rec.Code, calls.Load(), rec.Body.String())
			}
			for _, key := range []string{compatKey, innerKey} {
				if !strings.Contains(key, c.fence) {
					t.Errorf("key %q lacks %s", key, c.fence)
				}
			}
			for _, other := range []string{logfmtFilterGuardsResponseVersion, logfmtFilterDrilldownResponseVersion} {
				if other != c.fence && (strings.Contains(compatKey, other) || strings.Contains(innerKey, other)) {
					t.Errorf("the %s request's keys carry %s", c.name, other)
				}
			}
			// Control: the copy under the key built now is served without a backend call.
			p.compatCache.SetLocalOnlyWithTTL(compatKey, []byte(stale), 5*time.Minute)
			before := calls.Load()
			if rec := doCompatProxyRequest(p, target, c.headers); !strings.Contains(rec.Body.String(), "999999") || calls.Load() != before {
				t.Fatalf("the control missed the cache: status %d, body %s", rec.Code, rec.Body.String())
			}
		})
	}
}
