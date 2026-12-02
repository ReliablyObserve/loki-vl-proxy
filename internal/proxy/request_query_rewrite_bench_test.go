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

// BenchmarkRequestQueryRewrite_WithTable is the request middleware with a table, for a request a client sent with its
// parameters unsorted: a canonical query (the usual one, nothing to translate) and one with an alias.
func BenchmarkRequestQueryRewrite_WithTable(b *testing.B) {
	for _, tc := range []struct{ name, env string }{{"canonical", "prod"}, {"alias", "production"}} {
		b.Run(tc.name, func(b *testing.B) {
			p := newGuardTestProxy(b, Config{
				BackendURL:            "http://127.0.0.1:1",
				FieldMappings:         []FieldMapping{{VLField: "deployment.environment", LokiLabel: "env"}},
				FieldValueTranslation: envTranslation,
			})
			handler := p.lowercaseQueryKeywords(func(http.ResponseWriter, *http.Request) {})
			query := `sum by (level) (count_over_time({app="api-gateway", env="` + tc.env + `"} |= "error" [5m]))`
			raw := "start=1796130000000000000&query=" + url.QueryEscape(query) + "&end=1796131800000000000&step=60"
			rec := httptest.NewRecorder()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+raw, nil)
				_ = req.ParseForm()
				handler(rec, req)
			}
		})
	}
}
