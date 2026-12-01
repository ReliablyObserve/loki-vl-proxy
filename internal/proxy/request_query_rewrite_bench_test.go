package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

// BenchmarkRequestQueryRewrite_NoTable is the request middleware with no table: the path every request takes where the
// flag is not set. It compiles against a base without the flag, to be compared with it.
func BenchmarkRequestQueryRewrite_NoTable(b *testing.B) {
	p := newGuardTestProxy(b, Config{BackendURL: "http://127.0.0.1:1"})
	handler := p.lowercaseQueryKeywords(func(http.ResponseWriter, *http.Request) {})
	form := url.Values{"query": {`sum by (level) (count_over_time({app="api-gateway", env="production"} |= "error" [5m]))`}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+form.Encode(), nil)
	rec := httptest.NewRecorder()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		handler(rec, req)
	}
}
