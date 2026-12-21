package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// BenchmarkLogfmtIdentityMovedWindow serves a range function over one bare logfmt stage on a 24 h window at a
// one-minute step, moved by a step after each answer: the held buckets come from the extent cache and the new edge
// from the line read, and the answer (Loki's series, every parsed key: about 2 MB) is assembled and written. The
// backend holds 388 distinct lines (4 key shapes, 97 values), each in about a third of the buckets.
func BenchmarkLogfmtIdentityMovedWindow(b *testing.B) {
	const distinct = 388
	var served, calls atomic.Int64
	line := func(i int64) string {
		shapes := []string{"zone.code=east duration_ms=%d", "zone_code=east duration_ms=%d", "zone.code=east zone_code=west duration_ms=%d", "zone_code=west zone.code=east duration_ms=%d"}
		return fmt.Sprintf(shapes[i%4], i/4)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		query := r.Form.Get("query")
		switch r.URL.Path {
		case "/select/logsql/field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"_msg","hits":100},{"value":"job","hits":100}]}`))
		case "/select/logsql/stream_field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"job","hits":1}]}`))
		case "/select/logsql/stats_query_range":
			start, _ := parseVLStatsTime(r.Form.Get("start"))
			end, _ := parseVLStatsTime(r.Form.Get("end"))
			step, _ := parseVLWholeDuration(r.Form.Get("step"))
			var sb strings.Builder
			sb.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
			first := true
			for i := int64(0); i < distinct; i++ {
				var pts []string
				for k := statsExtentFloorDiv(start, step); k <= statsExtentFloorDiv(end-1, step); k++ {
					if (k+i)%3 == 0 {
						pts = append(pts, fmt.Sprintf(`[%d,"%d"]`, k*step/1e9, 1+(k+i)%5))
					}
				}
				if len(pts) == 0 {
					continue
				}
				if !first {
					sb.WriteByte(',')
				}
				first = false
				fmt.Fprintf(&sb, `{"metric":{"__name__":"c","_stream":"{job=\"kf\"}","_msg":%q},"values":[%s]}`, line(i), strings.Join(pts, ","))
			}
			sb.WriteString(`]}}`)
			served.Add(int64(sb.Len()))
			calls.Add(1)
			_, _ = w.Write([]byte(sb.String()))
		case "/select/logsql/query":
			if strings.Contains(query, "count_uniq(") {
				fmt.Fprintf(w, `{"n":"%d"}`+"\n", distinct)
				return
			}
			_, _ = w.Write(nil)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(10*time.Minute, 100000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 500,
		QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: 10 * time.Minute})
	if err != nil {
		b.Fatal(err)
	}
	defer closeTestProxy(p)
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	ask := func(e time.Time) int {
		params := url.Values{"query": {`count_over_time({job="kf"} | logfmt [5m])`}, "start": {fmt.Sprint(e.Add(-24 * time.Hour).Unix())}, "end": {fmt.Sprint(e.Unix())}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		if rec.Code != http.StatusOK {
			b.Fatalf("%d %.300s", rec.Code, rec.Body.String())
		}
		return rec.Body.Len()
	}
	b.Logf("answer %d bytes", ask(end))
	b.ReportAllocs()
	b.ResetTimer()
	served.Store(0)
	calls.Store(0)
	for i := range b.N {
		ask(end.Add(time.Duration(i+1) * time.Minute))
	}
	b.ReportMetric(float64(served.Load())/float64(b.N), "stats-bytes/op")
	b.ReportMetric(float64(calls.Load())/float64(b.N), "stats-calls/op")
}
