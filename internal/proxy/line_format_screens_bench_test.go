package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// BenchmarkTemplateScreensOnTheRequestPath is the request-path cost of the template screens on a warm request: the
// compat cache key (the response key fences and the screen that keeps a template calling now out of the caches) and the
// handlers' translation (translateLogResponseQuery: backendLogQuery, then the refusal of a template VictoriaLogs would
// print, then the translation cache). Three shapes: a query without a template, a log query whose trailing line_format calls a function, and a
// metric query over such a template, in the Loki-compatible profile (the binary's defaults). The same benchmark runs on
// the base for the comparison.
func BenchmarkTemplateScreensOnTheRequestPath(b *testing.B) {
	p, err := New(Config{BackendURL: "http://unused", Cache: cache.New(time.Minute, 1000), CompatCache: cache.New(time.Minute, 1000), LogLevel: "error", LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	for _, tc := range []struct{ name, query string }{
		{"no_template", `sum by (level) (count_over_time({app="api"} |= "error" [5m]))`},
		{"log_line_format", `{app="api"} | line_format "{{ .level | upper }} {{ printf \"%s\" .app }}"`},
		{"metric_line_format", `sum by (env) (count_over_time({app="api"} | line_format "{{ .env | upper }}" [5m]))`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			v := url.Values{"query": {tc.query}, "start": {"1700000000"}, "end": {"1700003600"}, "step": {"15"}}
			r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil)
			ctx := context.Background()
			if _, ok := p.compatCacheKey("query_range", r); !ok {
				b.Fatal("no compat key")
			}
			_, _ = p.translateLogResponseQuery(ctx, tc.query)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _ = p.compatCacheKey("query_range", r)
				_, _ = p.translateLogResponseQuery(ctx, tc.query)
			}
		})
	}
}
