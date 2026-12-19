package proxy

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// benchNamesBackend answers the VictoriaLogs reads of the stream label name set for one stream with n labels, whose
// names are written as the benchmark asks (kept: names Loki keeps as written, a__b style; plain: names no rule
// touches). It is self-contained so the same file runs on the base commit and on the branch.
func benchNamesBackend(b *testing.B, n int, kept bool) *httptest.Server {
	b.Helper()
	var stream, names []string
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("kc%03d", i)
		if kept {
			name = fmt.Sprintf("k%03d__%s_", i, []string{"x", "y", "z"}[i%3])
		}
		stream = append(stream, fmt.Sprintf("%s=%q", name, "v"+strconv.Itoa(i)))
		names = append(names, fmt.Sprintf(`{"value":%q,"hits":3}`, name))
	}
	stream = append(stream, `app="shop"`)
	names = append(names, `{"value":"app","hits":3}`)
	streamText := "{" + strings.Join(stream, ",") + "}"
	namesBody := `{"values":[` + strings.Join(names, ",") + `]}`
	row := func(i int) string {
		v, _ := json.Marshal(map[string]string{"_time": fmt.Sprintf("2026-12-17T10:00:0%d.000000000Z", i), "_msg": "line",
			"_stream": streamText, "_stream_id": "0000000000000000aaaaaaaaaaaaaaaa"})
		return string(v) + "\n"
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.URL.Path {
		case "/select/logsql/stream_field_names", "/select/logsql/field_names":
			_, _ = w.Write([]byte(namesBody))
		case "/select/logsql/streams":
			v, _ := json.Marshal(streamText)
			_, _ = fmt.Fprintf(w, `{"values":[{"value":%s,"hits":3}]}`, v)
		case "/select/logsql/query":
			_, _ = w.Write([]byte(row(0) + row(1) + row(2) + row(3)))
		default:
			_, _ = w.Write([]byte(`{"values":[{"value":"v1","hits":3}]}`))
		}
	}))
	b.Cleanup(srv.Close)
	return srv
}

// BenchmarkStreamLabelNamePath measures the proxy's per-request work on the stream label name path (response
// translation of the stream labels of rows, series and label listings) for a stream with 5 and with 300 labels,
// with the response cache off so every iteration translates. ns/op, B/op and allocs/op are compared main against
// the branch with benchstat (the loopback backend call is the same on both sides).
func BenchmarkStreamLabelNamePath(b *testing.B) {
	for _, size := range []int{5, 300} {
		for _, kept := range []bool{true, false} {
			spec := fmt.Sprintf("labels=%d/kept=%v", size, kept)
			backend := benchNamesBackend(b, size, kept)
			p, err := New(Config{BackendURL: backend.URL, Cache: cache.NewDisabled(), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
			if err != nil {
				b.Fatalf("new proxy: %v", err)
			}
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			end := time.Now().Truncate(time.Minute)
			win := url.Values{"start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
			for _, c := range []struct {
				name, path string
				extra      url.Values
			}{
				{"logs", "/loki/api/v1/query_range", url.Values{"query": {`{app="shop"}`}, "limit": {"100"}}},
				{"series", "/loki/api/v1/series", url.Values{"match[]": {`{app="shop"}`}}},
				{"labels", "/loki/api/v1/labels", url.Values{"query": {`{app="shop"}`}}},
			} {
				q := url.Values{}
				for k, v := range win {
					q[k] = v
				}
				for k, v := range c.extra {
					q[k] = v
				}
				target := c.path + "?" + q.Encode()
				b.Run(c.name+"/"+spec, func(b *testing.B) {
					b.ReportAllocs()
					for i := 0; i < b.N; i++ {
						rec := httptest.NewRecorder()
						mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
						if rec.Code != http.StatusOK {
							b.Fatalf("status %d", rec.Code)
						}
						_, _ = io.Copy(io.Discard, rec.Result().Body)
					}
				})
			}
		}
	}
}
