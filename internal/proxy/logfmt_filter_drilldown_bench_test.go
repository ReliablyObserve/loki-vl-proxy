package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

// BenchmarkLogfmtFilterDrilldownKey builds the range response key fences of the logfmt filter class's query and of a
// logfmt volume outside the class, asked by Logs Drilldown and by Explore: the cost the Drilldown class fence adds to
// every key (semantics/logfmt-filter-native-guards).
func BenchmarkLogfmtFilterDrilldownKey(b *testing.B) {
	for _, tc := range []struct{ name, query string }{
		{"class", `sum by (detected_level) (count_over_time({app="a"} | logfmt | caller!="" [$__auto]))`},
		{"bare_logfmt", `sum by (detected_level) (count_over_time({app="a"} | logfmt [$__auto]))`},
		{"json", `sum by (detected_level) (count_over_time({app="a"} | json | caller!="" [$__auto]))`},
	} {
		v := url.Values{"query": {tc.query}, "start": {"1700000000"}, "end": {"1700003600"}, "step": {"15"}}
		for _, client := range []struct{ name, tags string }{{"explore", ""}, {"drilldown", "Source=grafana-lokiexplore-app"}} {
			r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil)
			if client.tags != "" {
				r.Header.Set("X-Query-Tags", client.tags)
			}
			_ = r.ParseForm()
			b.Run(tc.name+"/"+client.name, func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					_ = responseKeyFences(r, tc.query, responseKeyCompatQueryRange)
				}
			})
		}
	}
}
