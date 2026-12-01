package proxy

import (
	"context"
	"fmt"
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

	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	start := end.Add(-time.Hour)
	// A client does not sort its parameters: Grafana and curl send start, end and the query in the order they were
	// built. The cache key reads the raw query, so the test sends it as a client does.
	rawQuery := func(param, text string, extra url.Values) string {
		raw := "start=" + strconv.FormatInt(start.UnixNano(), 10) + "&" + param + "=" + url.QueryEscape(text) +
			"&end=" + strconv.FormatInt(end.UnixNano(), 10)
		for k, vals := range extra {
			raw += "&" + k + "=" + url.QueryEscape(vals[0])
		}
		return raw
	}
	for _, route := range []struct {
		name, path, param string
		extra             url.Values
		wrap              string // the selector inside the query, as a format
	}{
		{"query_range", "/loki/api/v1/query_range", "query", url.Values{"limit": {"5"}}, "%s"},
		{"query_range metric", "/loki/api/v1/query_range", "query", url.Values{"step": {"60"}}, "sum by (level) (count_over_time(%s[5m]))"},
		{"query instant metric", "/loki/api/v1/query", "query", url.Values{"time": {strconv.FormatInt(end.UnixNano(), 10)}}, "sum by (level) (count_over_time(%s[5m]))"},
		{"series", "/loki/api/v1/series", "match[]", url.Values{}, "%s"},
		{"labels", "/loki/api/v1/labels", "query", url.Values{}, "%s"},
		{"label values", "/loki/api/v1/label/app/values", "query", url.Values{}, "%s"},
		{"index stats", "/loki/api/v1/index/stats", "query", url.Values{}, "%s"},
		{"detected fields", "/loki/api/v1/detected_fields", "query", url.Values{}, "%s"},
	} {
		ask := func(selector string) (cache, vlCalls string) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, route.path+"?"+rawQuery(route.param, fmt.Sprintf(route.wrap, selector), route.extra), nil))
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
