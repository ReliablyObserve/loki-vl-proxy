package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// BenchmarkUnpackBytesHandler measures the query_range handler of byte counts over an unpack, in front of a
// VictoriaLogs answering every stats read with 5 groups x 60 buckets and no line read as a raw row: the proxy's own
// work on the stats path (the unpack split on this build).
func BenchmarkUnpackBytesHandler(b *testing.B) {
	base := time.Unix(1700000000, 0).UTC()
	var body strings.Builder
	body.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
	for g := 0; g < 5; g++ {
		for _, name := range []string{"c", "__sample_count"} {
			if body.Len() > 60 {
				body.WriteByte(',')
			}
			fmt.Fprintf(&body, `{"metric":{"__name__":%q,"app":"app-%d","_stream":"{app=\"app-%d\",level=\"info\"}","level":"info"},"values":[`, name, g, g)
			for i := 0; i < 60; i++ {
				if i > 0 {
					body.WriteByte(',')
				}
				fmt.Fprintf(&body, `[%d,"%d"]`, base.Unix()-300+int64(i)*30, 100+i)
			}
			body.WriteString(`]}`)
		}
	}
	body.WriteString(`]}}`)
	answer := []byte(body.String())
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/select/logsql/stats_query_range" {
			_, _ = w.Write(answer)
		}
	}))
	defer srv.Close()
	for _, query := range []string{
		`sum by (app) (bytes_over_time({namespace="prod"} | unpack [5m]))`,
		`bytes_rate({namespace="prod"} | unpack [5m])`,
	} {
		b.Run(query, func(b *testing.B) {
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error"})
			if err != nil {
				b.Fatal(err)
			}
			p.storeBackendVersion("v1.54.0", "v1.54.0")
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				params := url.Values{}
				params.Set("query", query)
				params.Set("start", strconv.FormatInt(base.Unix(), 10))
				// A distinct end per iteration keeps the response cache out of the loop.
				params.Set("end", strconv.FormatInt(base.Add(30*time.Minute).Unix()+int64(i%1000), 10))
				params.Set("step", "30")
				rec := httptest.NewRecorder()
				p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
				if rec.Code != http.StatusOK {
					b.Fatalf("status %d: %s", rec.Code, rec.Body.String())
				}
			}
		})
	}
}
