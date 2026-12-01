package proxy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// The response cache is keyed by the translated query, so a query with an alias reads the answer cached for the
// query with the canonical value, and the other way round. The test asks through the real routes and reads the
// response cache result and the VictoriaLogs calls of each request.
// conformance: field-value-translation
func TestFieldValueTranslation_ResponseCacheIsSharedBetweenSpellings(t *testing.T) {
	var calls atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"values":[]}`)
	}))
	defer backend.Close()
	p, err := New(Config{
		BackendURL:         backend.URL,
		Cache:              cache.New(time.Minute, 100),
		CompatCache:        cache.New(time.Minute, 100),
		LogLevel:           "error",
		DebugVLCallsHeader: true,
		FieldMappings: []FieldMapping{
			{VLField: "deployment.environment", LokiLabel: "env"},
		},
		FieldValueTranslation: envTranslation,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)

	end := time.Now().Truncate(time.Minute)
	start := end.Add(-time.Hour)
	window := func(v url.Values) url.Values {
		v.Set("start", strconv.FormatInt(start.UnixNano(), 10))
		v.Set("end", strconv.FormatInt(end.UnixNano(), 10))
		return v
	}
	for _, route := range []struct {
		name, path, param string
		extra             url.Values
	}{
		{"query_range", "/loki/api/v1/query_range", "query", url.Values{"limit": {"5"}}},
		{"series", "/loki/api/v1/series", "match[]", url.Values{}},
		{"labels", "/loki/api/v1/labels", "query", url.Values{}},
		{"label values", "/loki/api/v1/label/app/values", "query", url.Values{}},
		{"index stats", "/loki/api/v1/index/stats", "query", url.Values{}},
		{"detected fields", "/loki/api/v1/detected_fields", "query", url.Values{}},
	} {
		ask := func(selector string) (cache, vlCalls string) {
			v := window(url.Values{route.param: {selector}})
			for k, vals := range route.extra {
				v[k] = vals
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, route.path+"?"+v.Encode(), nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("%s %s: status %d: %s", route.name, selector, rec.Code, rec.Body.String())
			}
			return rec.Header().Get("X-Loki-VL-Cache-Result"), rec.Header().Get("X-Loki-VL-Backend-Calls")
		}
		_, first := ask(`{env="prod", app="a"}`)
		cacheResult, second := ask(`{env="production", app="a"}`)
		t.Logf("%s: canonical made %s calls; the alias after it: cache %q, %s calls", route.name, first, cacheResult, second)
		if cacheResult != "hit" || second != "0" {
			t.Errorf("%s: the alias after the canonical spelling is cache %q with %s VictoriaLogs calls; want a hit with 0", route.name, cacheResult, second)
		}
	}
}
