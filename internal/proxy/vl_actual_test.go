package proxy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"
)

// conformance: observability-slow-query-log, observability-query-flow
func TestVLActualReads(t *testing.T) {
	t.Run("basic", func(t *testing.T) { testVLActualReads(t, true) })
	t.Run("detailed", func(t *testing.T) { testVLActualReads(t, false) })
}

func testVLActualReads(t *testing.T, basic bool) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Vl-Request-Duration-Seconds", "0.002")
		if r.URL.Path == "/hot/select/logsql/query" && attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "busy")
			return
		}
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)
	cfg := Config{BackendURL: srv.URL + "/hot/", ColdBackend: ColdBackendConfig{Enabled: true, URL: srv.URL + "/cold"}, LogLevel: "error", BackendRetryAttempts: 1, BackendRetryMaxWait: time.Second, BackendRetryBudgetRatio: 1}
	off, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = off.Shutdown(context.Background()) })
	for _, client := range []*http.Client{off.client, off.coldRouter.client} {
		if _, ok := client.Transport.(*http.Transport); !ok {
			t.Fatalf("analytics off wrapped transport: %T", client.Transport)
		}
	}
	cfg.EnableQueryAnalytics = !basic
	cfg.BasicQueryAnalytics = basic
	cfg.DebugVLCallsHeader = true
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	rt := newRequestTelemetry()
	ctx := context.WithValue(t.Context(), requestTelemetryKey, rt)
	read := func(resp *http.Response, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil || string(data) != "ok" || resp.StatusCode != 200 {
			t.Fatalf("response %d %q %v", resp.StatusCode, data, err)
		}
	}
	bounds := url.Values{"query": {"*"}, "start": {"2025-01-01T00:00:00Z"}, "end": {"1735693200000000000"}}
	read(p.vlPostHTTP(ctx, "/select/logsql/query", bounds))
	read(p.vlGetInner(ctx, "/select/logsql/field_names", url.Values{}))
	read(p.coldRouter.ColdGet(ctx, "/select/logsql/hits", url.Values{"start": {"invalid"}}))
	read(p.coldRouter.ColdPost(ctx, "/select/logsql/query", url.Values{"start": {"4102444800000000000"}}))
	if basic {
		if got := rt.basicAttempts.Load(); got != 5 || attempts.Load() != 2 || rt.vlReads != nil {
			t.Fatalf("basic attempts %d, query attempts %d, details %+v", got, attempts.Load(), rt.vlReads)
		}
	} else {
		hot, cold, _ := rt.actualReads()
		if v := backendVisibility(hot, time.Now()); v.ReportedDurations != 3 || v.ReportedUS != 6000 {
			t.Fatal(v)
		}
		for _, bad := range []string{"", "NaN", "-1", "1m2", "1.2.3", "9999999999999999"} {
			if _, ok := vlReportedDuration(bad); ok {
				t.Fatal(bad)
			}
		}
		// At log level error the retry closes the 503 without consuming its body.
		if attempts.Load() != 2 || hot.calls != 3 || hot.raw != 2 || hot.metadata != 1 || hot.errors != 1 || hot.bytes != 4 || hot.dur <= 0 || hot.knownStarts != 2 || hot.oldest.Unix() != 1735689600 || hot.newest.Unix() != 1735693200 {
			t.Fatalf("hot attempts %+v, query attempts %d", hot, attempts.Load())
		}
		if cold.calls != 2 || cold.stats != 1 || cold.raw != 1 || cold.errors != 0 || cold.bytes != 4 || cold.dur <= 0 || cold.knownStarts != 1 || cold.oldest.Unix() != 4102444800 || !cold.newest.IsZero() {
			t.Fatalf("cold attempts %+v", cold)
		}
	}
	w := httptest.NewRecorder()
	p.metrics.Handler(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, line := range []string{
		`reads_total{backend="primary",start_age="unknown"} 1`,
		`reads_total{backend="cold",start_age="unknown"} 1`,
		`reads_total{backend="cold",start_age="future"} 1`,
		`response_bytes_total{backend="cold",start_age="future"} 2`,
	} {
		if !strings.Contains(w.Body.String(), "loki_vl_proxy_backend_age_"+line+"\n") {
			t.Fatal(line)
		}
	}
}

// conformance: observability-slow-query-log, observability-query-flow
func TestVLActualTransport(t *testing.T) {
	t.Run("basic", func(t *testing.T) { testVLActualTransport(t, true) })
	t.Run("detailed", func(t *testing.T) { testVLActualTransport(t, false) })
}

func testVLActualTransport(t *testing.T, basic bool) {
	rt := newRequestTelemetry()
	ctx := context.WithValue(t.Context(), requestTelemetryKey, rt)
	base := &url.URL{Scheme: "http", Host: "backend"}
	var count int
	var consumed int64
	tr := vlActualTransport{basic: basic, backend: base, record: func(age time.Duration, known bool, n int64, dur time.Duration) {
		if age != 0 || known || dur < 0 {
			t.Errorf("unknown age %v known %t duration %v", age, known, dur)
		}
		count++
		consumed += n
	}}
	send := func(ctx context.Context, target string, body io.ReadCloser, status int, failure error) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "GET", target, nil)
		if err != nil {
			t.Fatal(err)
		}
		tr.inner = benchRoundTrip(func(*http.Request) (*http.Response, error) {
			if failure != nil {
				return nil, failure
			}
			return &http.Response{StatusCode: status, Body: body}, nil
		})
		resp, err := tr.RoundTrip(req)
		if !errors.Is(err, failure) {
			t.Fatalf("transport error %v, want %v", err, failure)
		}
		if resp == nil {
			return
		}
		defer resp.Body.Close()
		n, err := resp.Body.Read(make([]byte, 2))
		if status == 400 && !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("body error %v", err)
		}
		if status == 200 && n != 2 {
			t.Fatalf("partial read %d", n)
		}
	}
	const target = "http://backend/select/logsql/other"
	for _, path := range []string{"http://peer/select/logsql/query", "http://backend/manifest/range", "http://backend/select/logsql/tail", "http://backend/select/logsql/delete"} {
		send(ctx, path, http.NoBody, 204, nil)
	}
	send(t.Context(), target, http.NoBody, 204, nil)
	send(ctx, target, io.NopCloser(strings.NewReader("abcdef")), 200, nil)
	send(ctx, target, io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF)), 400, nil)
	send(ctx, target, io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF)), 206, nil)
	send(ctx, target, nil, 0, context.DeadlineExceeded)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	send(canceled, target, nil, 0, context.Canceled)
	if basic {
		if got := rt.basicAttempts.Load(); got != 5 || rt.vlReads != nil || count != 5 || consumed != 2 {
			t.Fatalf("attempts %d, details %+v, completions %d bytes %d", got, rt.vlReads, count, consumed)
		}
		return
	}
	got, _, _ := rt.actualReads()
	if got.calls != 5 || got.other != 5 || got.errors != 3 || got.bytes != 2 || got.knownStarts != 0 || count != 5 || consumed != 2 {
		t.Fatalf("attempts %+v, completions %d bytes %d", got, count, consumed)
	}
}

// conformance: observability-slow-query-log, observability-query-flow
func TestBasicVLAttemptsConcurrent(t *testing.T) {
	rt := newRequestTelemetry()
	ctx := context.WithValue(t.Context(), requestTelemetryKey, rt)
	var completed atomic.Int64
	var wg sync.WaitGroup
	const reads = 32
	for i := range reads {
		wg.Go(func() {
			tr := vlActualTransport{
				basic: true, cold: i%2 == 0, backend: &url.URL{Scheme: "http", Host: "backend"},
				inner: benchRoundTrip(func(*http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok"))}, nil
				}),
				record: func(_ time.Duration, _ bool, bytes int64, _ time.Duration) {
					if bytes != 2 {
						t.Errorf("consumed %d bytes", bytes)
					}
					completed.Add(1)
				},
			}
			req := httptest.NewRequestWithContext(ctx, "GET", "http://backend/select/logsql/query", nil)
			resp, err := tr.RoundTrip(req)
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			if rt.basicAttempts.Load() == 0 {
				t.Error("missing attempt before body consumption")
			}
			if _, err := io.ReadAll(resp.Body); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if rt.basicAttempts.Load() != reads || completed.Load() != reads || rt.vlReads != nil {
		t.Fatalf("attempts %d, completions %d, details %+v", rt.basicAttempts.Load(), completed.Load(), rt.vlReads)
	}
}

// BenchmarkVLActualReads keeps the backend in process and the outgoing
// window fixed. Each iteration starts a separate request.
func BenchmarkVLActualReads(b *testing.B) {
	for _, mode := range []string{"off", "on"} {
		b.Run(mode, func(b *testing.B) {
			p := benchBackendProxy(b, Config{EnableQueryAnalytics: mode == "on"})
			if p.enableQueryAnalytics {
				// benchBackendProxy replaces the transport installed by New.
				p.observeVLReads()
			}
			params := url.Values{"query": {"*"}, "start": {"1735689600000000000"}, "end": {"1735693200000000000"}}
			b.ReportAllocs()
			for b.Loop() {
				rt := newRequestTelemetry()
				ctx := context.WithValue(b.Context(), requestTelemetryKey, rt)
				resp, err := p.vlPostHTTP(ctx, "/select/logsql/query", params)
				if err != nil {
					b.Fatal(err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if p.enableQueryAnalytics {
					if hot, _, _ := rt.actualReads(); hot.calls != 1 {
						b.Fatal("attempt not counted")
					}
				}
			}
		})
	}
}

// conformance: observability-slow-query-log, observability-query-flow
func TestVLActualOperationAttribution(t *testing.T) {
	rt := newRequestTelemetry()
	ctx := context.WithValue(t.Context(), requestTelemetryKey, rt)
	for _, p := range []*Proxy{{}, {basicQueryAnalytics: true}} {
		if p.withReadOperation(ctx, opInventory) != ctx {
			t.Fatal("unexpected context in off/basic mode")
		}
	}
	p := &Proxy{enableQueryAnalytics: true}
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() {
			op := opDirect
			if i%2 == 1 {
				op = opInventory
			}
			child := p.withReadOperation(ctx, op)
			tr := vlActualTransport{backend: &url.URL{Scheme: "http", Host: "backend"}, cold: i%4 >= 2,
				inner: benchRoundTrip(func(*http.Request) (*http.Response, error) {
					if op == opInventory {
						return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader("busy"))}, nil
					}
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok"))}, nil
				}), record: func(time.Duration, bool, int64, time.Duration) {}}
			req := httptest.NewRequestWithContext(child, http.MethodGet, "http://backend/select/logsql/query", nil)
			resp, err := tr.RoundTrip(req)
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			if _, err := io.ReadAll(resp.Body); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	hot, cold, _ := rt.actualReads()
	for _, total := range []vlActual{hot, cold} {
		rows := total.operationCosts()
		if len(rows) != 2 || total.raw != 32 || rows[0].Operation != "listing_direct" || rows[0].Calls != 16 || rows[0].Errors != 0 || rows[0].Bytes != 32 ||
			rows[1].Operation != "listing_inventory" || rows[1].Calls != 16 || rows[1].Errors != 16 || rows[1].Bytes != 64 {
			t.Fatalf("misattributed concurrent requests: %+v", rows)
		}
	}
}
