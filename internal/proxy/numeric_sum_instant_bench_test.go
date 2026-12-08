package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// BenchmarkNumericSumInstant measures one instant request of an ungrouped sum of a rate over a number comparison after
// json (semantics/json-number-filter-instant-sum) on a fresh proxy, against a VictoriaLogs stub whose window holds
// rows lines over 8 streams: a read of the rows answers every line, a stats read one series. It reports the
// VictoriaLogs calls and the rows they returned per request.
func BenchmarkNumericSumInstant(b *testing.B) {
	const query = `sum(rate({app="w"} | json | status < 600 [5m]))`
	end := time.Unix(1700003600, 0).UTC()
	for _, rows := range []int{1000, 10000} {
		var body strings.Builder
		for i := 0; i < rows; i++ {
			ts := end.Add(-time.Duration(rows-i) * 290 * time.Millisecond).Format(time.RFC3339Nano)
			fmt.Fprintf(&body, `{"_time":%q,"_stream":"{app=\"w\",pod=\"p%d\"}","app":"w","pod":"p%d","_msg":"{\"status\":503,\"method\":\"GET\"}","status":"503","method":"GET"}`+"\n", ts, i%8, i%8)
		}
		raw := body.String()
		var calls, returned atomic.Int64
		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			calls.Add(1)
			switch {
			case strings.HasPrefix(r.URL.Path, "/select/logsql/stats_query"):
				returned.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[%d,"%d"]}]}}`, end.Unix(), rows)
			case r.URL.Path == "/select/logsql/query" && strings.HasSuffix(r.Form.Get("query"), "| limit 3"):
				w.Header().Set("Content-Type", "application/x-ndjson")
			case r.URL.Path == "/select/logsql/query":
				returned.Add(int64(rows))
				w.Header().Set("Content-Type", "application/x-ndjson")
				_, _ = w.Write([]byte(raw))
			default:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"values":[]}`))
			}
		}))
		b.Run(strconv.Itoa(rows), func(b *testing.B) {
			v := url.Values{"query": {query}, "time": {strconv.FormatInt(end.Unix(), 10)}}
			b.ReportAllocs()
			calls.Store(0)
			returned.Store(0)
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(time.Minute, 1000), LogLevel: "error"})
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				rec := httptest.NewRecorder()
				p.handleQuery(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?"+v.Encode(), nil))
				b.StopTimer()
				if rec.Code != http.StatusOK {
					b.Fatalf("%d %s", rec.Code, rec.Body.String())
				}
				_ = p.Shutdown(context.Background())
				b.StartTimer()
			}
			b.ReportMetric(float64(calls.Load())/float64(b.N), "vl-calls/op")
			b.ReportMetric(float64(returned.Load())/float64(b.N), "vl-rows/op")
		})
		backend.Close()
	}
}
