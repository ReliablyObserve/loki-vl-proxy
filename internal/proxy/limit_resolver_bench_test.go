package proxy

import (
	"context"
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

// limitBenchOperand is a matrix answer of series × points samples.
func limitBenchOperand(series, points int) []byte {
	var b strings.Builder
	b.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
	for s := 0; s < series; s++ {
		if s > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"metric":{"pod":"p%d"},"values":[`, s)
		for p := 0; p < points; p++ {
			if p > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `[%d,"%d"]`, 1700000000+60*p, p+1)
		}
		b.WriteString(`]}`)
	}
	b.WriteString(`]}}`)
	return []byte(b.String())
}

// BenchmarkLimitBinaryJoin joins two operands of 50 series × 200 points: every operand sample, output sample and
// encoded sample passes a bound of the limit resolver.
func BenchmarkLimitBinaryJoin(b *testing.B) {
	body := limitBenchOperand(50, 200)
	b.ReportAllocs()
	for b.Loop() {
		ctx := binaryEvaluationContext(withExecutionLimits(context.Background(), defaultExecutionLimits()))
		if _, err := matchBinaryMetricResultsContext(ctx, body, body, "/", "matrix", nil, false); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkLimitBinaryRouteWide serves `sum by (pod) (...) / sum by (pod) (...)` through the handler chain over a
// VictoriaLogs answering 300 series × 3,000 points per operand (900,000 samples, about 20 MB, under every bound):
// the capture, the join and the encoding of a wide binary answer. Each iteration moves the window one step, so the
// response cache never answers.
func BenchmarkLimitBinaryRouteWide(b *testing.B) {
	const series, points = 300, 3000
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		w.Header().Set("Content-Type", "application/json")
		if !strings.HasSuffix(r.URL.Path, "/stats_query_range") {
			_, _ = w.Write([]byte(`{"values":[]}`))
			return
		}
		from, _ := time.Parse(time.RFC3339Nano, r.Form.Get("start"))
		start := from.Unix()
		var out strings.Builder
		out.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
		for s := 0; s < series; s++ {
			if s > 0 {
				out.WriteByte(',')
			}
			fmt.Fprintf(&out, `{"metric":{"pod":"p%d"},"values":[`, s)
			for p := 0; p < points; p++ {
				if p > 0 {
					out.WriteByte(',')
				}
				fmt.Fprintf(&out, `[%d,"%d"]`, start+int64(60*p), p%7+1)
			}
			out.WriteString(`]}`)
		}
		out.WriteString(`]}}`)
		_, _ = w.Write([]byte(out.String()))
	}))
	defer srv.Close()
	c := cache.New(time.Minute, 10)
	defer c.Close()
	p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error"})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	const agg = `sum by (pod) (count_over_time({app="api"}[1m]))`
	end := time.Now().Truncate(time.Hour).Add(-time.Hour).Unix()
	b.ReportAllocs()
	i := int64(0)
	for b.Loop() {
		i++
		e := end + 60*i
		v := url.Values{"query": {agg + ` / ` + agg}, "start": {strconv.FormatInt(e-60*(points-1), 10)}, "end": {strconv.FormatInt(e, 10)}, "step": {"60"}}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil))
		if rec.Code != http.StatusOK || rec.Body.Len() < series*points {
			b.Fatalf("%d %.200s", rec.Code, rec.Body.String())
		}
	}
}
