package proxy

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// BenchmarkRequestLogger is the cost of the request wrapper: caller resolution, telemetry, metrics and the log
// lines (JSON at INFO, to io.Discard). "plain" is the default configuration around a handler that does nothing;
// "user" sends X-Grafana-User and X-Query-Tags with -metrics.trust-proxy-headers and
// -server.enable-query-analytics on; "grafana" adds the User-Agent and headers Grafana 13 sends (the client
// profile reads them); the "vl4" variants make 4 VictoriaLogs calls, each logging its upstream_request line.
func BenchmarkRequestLogger(b *testing.B) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"_time":"2026-11-07T10:00:00Z","_msg":"x"}`+"\n")
	}))
	b.Cleanup(backend.Close)
	for _, tc := range []struct {
		name    string
		user    bool
		vlCalls int
		grafana bool
	}{{"plain", false, 0, false}, {"user", true, 0, false}, {"plain_vl4", false, 4, false}, {"user_vl4", true, 4, false}, {"grafana", true, 0, true}} {
		b.Run(tc.name, func(b *testing.B) {
			p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error"})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			p.log = slog.New(slog.NewJSONHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelInfo}))
			p.requestSampler = nil
			req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=%7Bapp%3D%22api%22%7D", nil)
			req.Header.Set("X-Scope-OrgID", "team-a")
			if tc.user {
				p.metricsTrustProxyHeaders = true
				enableDetailedHistoryForTest(p)
				req.Header.Set("X-Grafana-User", "alice@example.com")
				req.Header.Set("X-Query-Tags", "Source=grafana-lokiexplore-app")
			}
			if tc.grafana {
				req.Header.Set("User-Agent", "Grafana/13.3.1 (linux; arm64) loki/13.2.5")
				req.Header.Set("X-Grafana-Org-Id", "1")
				req.Header.Set("X-Datasource-Uid", "P8E8184100EF78CAD")
			}
			params := url.Values{"query": {`app:="api"`}, "start": {"1"}, "end": {"2"}}
			h := p.requestLogger("query_range", "/loki/api/v1/query_range", func(w http.ResponseWriter, r *http.Request) {
				for range tc.vlCalls {
					resp, err := p.vlGet(r.Context(), "/select/logsql/query", params)
					if err == nil {
						_, _ = io.Copy(io.Discard, resp.Body)
						_ = resp.Body.Close()
					}
				}
				w.WriteHeader(http.StatusOK)
			})
			w := httptest.NewRecorder()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				h.ServeHTTP(w, req)
			}
		})
	}
}

// lineCounter counts the bytes and the lines that the logger writes.
type lineCounter struct{ bytes, lines int }

func (c *lineCounter) Write(p []byte) (int, error) {
	c.bytes += len(p)
	c.lines++
	return len(p), nil
}

// BenchmarkRequestLoggerModes is the cost of each logging mode: the default output (the control of the same run),
// -log-field-schema=both and otel, -log-body-format=logfmt, -log-compact and all of them together. The logger chain
// is the one New builds (redaction, body, schema, JSON). "plain" writes the request line, "plain_vl4" also the
// upstream_request line of 4 VictoriaLogs calls. The result reports "line-bytes", the bytes of one written line, so
// the size of a mode is read from the benchmark and not estimated. Compare the modes with
// benchstat -col /mode.
func BenchmarkRequestLoggerModes(b *testing.B) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"_time":"2026-11-07T10:00:00Z","_msg":"x"}`+"\n")
	}))
	b.Cleanup(backend.Close)
	modes := []struct {
		name    string
		schema  string
		body    string
		compact bool
	}{
		{"default", "legacy", "event", false},
		{"schema_both", "both", "event", false},
		{"schema_otel", "otel", "event", false},
		{"body_logfmt", "legacy", "logfmt", false},
		{"compact", "legacy", "event", true},
		{"all", "both", "logfmt", true},
	}
	for _, tc := range []struct {
		name    string
		vlCalls int
	}{{"plain", 0}, {"plain_vl4", 4}} {
		for _, m := range modes {
			b.Run(tc.name+"/mode="+m.name, func(b *testing.B) {
				p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
					LogFieldSchema: m.schema, LogBodyFormat: m.body, LogCompact: m.compact})
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = p.Shutdown(context.Background()) })
				out := &lineCounter{}
				p.log = slog.New(NewRedactingHandler(newBodyHandler(newSchemaHandler(
					slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelInfo}), p.logSchema), p.logBody))).With("component", "proxy")
				p.requestSampler = nil
				req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=%7Bapp%3D%22api%22%7D", nil)
				req.Header.Set("X-Scope-OrgID", "team-a")
				params := url.Values{"query": {`app:="api"`}, "start": {"1"}, "end": {"2"}}
				h := p.requestLogger("query_range", "/loki/api/v1/query_range", func(w http.ResponseWriter, r *http.Request) {
					for range tc.vlCalls {
						resp, err := p.vlGet(r.Context(), "/select/logsql/query", params)
						if err == nil {
							_, _ = io.Copy(io.Discard, resp.Body)
							_ = resp.Body.Close()
						}
					}
					w.WriteHeader(http.StatusOK)
				})
				w := httptest.NewRecorder()
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					h.ServeHTTP(w, req)
				}
				b.StopTimer()
				if out.lines > 0 {
					b.ReportMetric(float64(out.bytes)/float64(out.lines), "line-bytes")
					b.ReportMetric(float64(out.lines)/float64(b.N), "lines/op")
				}
			})
		}
	}
}
