package proxy

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"
)

// conformance: drilldown/patterns-counts-tier-step-buckets, loki_api_v1_patterns
func TestPatternsMultiTenantVersionAndContentType(t *testing.T) {
	vl := &fakeStateVL{}
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-40*time.Minute), 200)...)
	p := newPatternCountsProxy(t, vl.server(t).URL, 0)
	const org = "1|2"
	const selector = `{app="api"}`
	request := func(query string) *http.Request {
		q := url.Values{
			"query": {query},
			"start": {strconv.FormatInt(stateNow.Add(-time.Hour).UnixNano(), 10)},
			"end":   {strconv.FormatInt(stateNow.UnixNano(), 10)},
		}
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns?"+q.Encode(), nil)
		r.Header.Set("X-Scope-OrgID", org)
		return r
	}
	answer := func(query string) string {
		t.Helper()
		w := httptest.NewRecorder()
		p.handlePatterns(w, request(query))
		if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/json; charset=UTF-8" {
			t.Fatalf("status %d headers %v body %s", w.Code, w.Header(), w.Body)
		}
		return w.Body.String()
	}

	r := request(selector)
	legacy := "mt:" + p.canonicalReadCacheKey("patterns", org, r, p.detectedLevelCacheKey())
	p.cache.SetWithTTL(legacy, []byte(`{"status":"success","data":[]}`), patternsCacheRetention)
	cold := answer(selector)
	var got patternsResponse
	if err := json.Unmarshal([]byte(cold), &got); err != nil || len(got.Data) != 1 || got.Data[0].Pattern != "order <_> shipped to berlin" {
		t.Fatalf("cold merge %s, error %v", cold, err)
	}
	key, ok := p.multiTenantCacheKey(r, "patterns")
	if !ok || key == legacy {
		t.Fatalf("unversioned merge key %q", key)
	}
	if cached, hit := p.cache.Get(key); !hit || string(cached) != cold {
		t.Fatalf("missing cold merge in cache: %s", cached)
	}
	// A distinct payload proves that the warm response came from the
	// merge cache, even when both tenant answers are also cached.
	const warm = `{"status":"success","data":[{"pattern":"warm","level":"info","samples":[[100,40]]}]}`
	p.cache.SetWithTTL(key, []byte(warm), patternsCacheRetention)
	if body := answer(selector); body != warm {
		t.Fatalf("warm merge %s", body)
	}
	if body := answer(`{app="api",__tenant_id__="3"}`); json.Unmarshal([]byte(body), &got) != nil || len(got.Data) != 0 {
		t.Fatalf("filtered merge %s", body)
	}
	p.patternsSelectorScope = true
	if other, ok := p.multiTenantCacheKey(r, "patterns"); !ok || other == key {
		t.Fatalf("selector merge key %q, stream key %q", other, key)
	}
}
