package proxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// TestStructuredMetadataSeriesCost times the flag's shapes on a real VictoriaLogs (the serve oracle) over a generated
// day of OpenTelemetry-like rows: per call path, VictoriaLogs time and bytes, cold and shifted, with the flag off and
// on. LVP_SM_COST=1 runs it; LVP_SM_COST_PROFILE=<dir> writes a CPU profile of the proxy per shape.
func TestStructuredMetadataSeriesCost(t *testing.T) {
	if os.Getenv("LVP_SM_COST") != "1" {
		t.Skip("LVP_SM_COST=1 runs the cost table on VictoriaLogs")
	}
	hours := 6
	if v := os.Getenv("LVP_SM_COST_HOURS"); v != "" {
		_, _ = fmt.Sscan(v, &hours)
	}
	perHour := 10_000
	churn := time.Duration(0) // pods rotate this often (new streams), 0: three pods for good
	if v := os.Getenv("LVP_SM_COST_CHURN"); v != "" {
		churn, _ = time.ParseDuration(v)
	}
	if v := os.Getenv("LVP_SM_COST_LINES"); v != "" {
		_, _ = fmt.Sscan(v, &perHour)
	}
	end := time.Unix(1_790_000_000, 0).Truncate(time.Hour)
	start := end.Add(-time.Duration(hours)*time.Hour - 10*time.Minute)
	var rows []oraclerun.ServeRow
	services := 15
	if v := os.Getenv("LVP_SM_COST_SERVICES"); v != "" {
		_, _ = fmt.Sscan(v, &services)
	}
	for svc := 0; svc < services; svc++ {
		name := fmt.Sprintf("svc-%02d", svc)
		lines := perHour / 10
		otel := svc < 5
		if otel {
			lines = perHour
		}
		n := int(float64(lines) * end.Sub(start).Hours())
		gap := end.Sub(start) / time.Duration(n)
		for i := 0; i < n; i++ {
			at := start.Add(time.Duration(i) * gap)
			pod := fmt.Sprintf("%s-%d", name, i%3)
			if churn > 0 {
				pod = fmt.Sprintf("%s-%d-%d", name, at.Sub(start)/churn, i%3)
			}
			stream := [][2]string{{"app", name}, {"env", "production"}, {"pod", pod}, {"service_name", name}}
			fields := [][2]string{{"_msg", fmt.Sprintf(`level=info msg="handled" duration_ms=%d`, i%97)}}
			if otel {
				fields = append(fields, [2]string{"trace_id", fmt.Sprintf("%s%08x", name, i)}, [2]string{"span_id", fmt.Sprintf("%06x", i)},
					[2]string{"service.name", name}, [2]string{"k8s.pod.name", pod})
			}
			rows = append(rows, oraclerun.ServeRow{TS: at.UnixNano(), Stream: stream, Fields: fields})
		}
	}
	t.Logf("%d rows over %d h", len(rows), hours)
	// The serve oracle reads a data set as one line of at most 256 MiB: about a million of these rows.
	srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), "", []oraclerun.ServeDataSet{{Tenant: 0, Rows: rows}})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	front := &costFront{upstream: srv.URL}
	fs := httptest.NewServer(front)
	defer fs.Close()
	step := map[int]int{1: 12, 6: 25, 24: 20}[hours]
	if step == 0 {
		step = 60
	}
	shapes := []struct{ name, query string }{
		{"B2", `sum by (service_name) (rate({env="production"}[5m]) / count_over_time({env="production"}[5m]))`},
		{"F2", `count by (service_name) (count_over_time({env="production"}[5m]))`},
		{"bare", `count_over_time({service_name="svc-00"}[5m])`},
		{"without", `sum without (pod) (count_over_time({service_name="svc-00"}[5m]))`},
		{"rate", `rate({service_name="svc-00"}[5m])`},
		{"stddev", `stddev by (app) (count_over_time({env="production"}[5m]))`},
		{"control", `sum by (service_name) (count_over_time({env="production"}[5m]))`},
	}
	if only := os.Getenv("LVP_SM_COST_SHAPES"); only != "" {
		var kept = shapes[:0]
		for _, s := range shapes {
			if strings.Contains(","+only+",", ","+s.name+",") {
				kept = append(kept, s)
			}
		}
		shapes = kept
	}
	// LVP_SM_COST_FOLD_SHARE=n: a `without` the builder folds reads chunks of max-read-rows/n rows (1: the bound).
	if v := os.Getenv("LVP_SM_COST_FOLD_SHARE"); v != "" {
		share := metadataFoldChunkShare
		_, _ = fmt.Sscan(v, &metadataFoldChunkShare)
		defer func() { metadataFoldChunkShare = share }()
	}
	profiles := os.Getenv("LVP_SM_COST_PROFILE")
	for _, s := range shapes {
		for _, on := range []bool{false, true} {
			p, err := New(Config{BackendURL: fs.URL, Cache: cache.New(time.Hour, 100_000), LogLevel: "error",
				BackendMinVersion: "v1.40.0", BackendVersionCheckTimeout: time.Second, StructuredMetadataSeriesIdentity: on,
				MaxStatsQuerySeries: 500_000, BackendMaxConcurrentHeavyQueries: DefaultBackendMaxConcurrentHeavyQueries,
				BackendHeavyQueryQueueWait: DefaultBackendHeavyQueryQueueWait, StreamedAnswerWriteTimeout: 2 * time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
				t.Fatal(err)
			}
			from, to := end.Add(-time.Duration(hours)*time.Hour).Unix(), end.Unix()
			for _, run := range []struct {
				label string
				shift int64
			}{{"cold", 0}, {"shift", 60}} {
				target := "/loki/api/v1/query_range?" + url.Values{"query": {s.query}, "start": {fmt.Sprint(from + run.shift)}, "end": {fmt.Sprint(to + run.shift)}, "step": {fmt.Sprint(step)}}.Encode()
				front.reset()
				var prof *os.File
				if profiles != "" && run.label == "cold" && on {
					prof, _ = os.Create(filepath.Join(profiles, fmt.Sprintf("%s-%dh.cpu", s.name, hours)))
					_ = pprof.StartCPUProfile(prof)
				}
				began := time.Now()
				got := smCostRequest(p, target)
				took := time.Since(began)
				if dir := os.Getenv("LVP_SM_COST_BODIES"); dir != "" {
					// LVP_SM_COST_BODIES=<dir>: each answer, to compare builds.
					_ = os.WriteFile(filepath.Join(dir, fmt.Sprintf("%s-%dh-%v-%s.json", s.name, hours, on, run.label)), got.Body.Bytes(), 0o600)
				}
				// The VictoriaLogs calls of this request alone, before the heap passes below send their own.
				vl := front.summary()
				if on && run.label == "cold" {
					// The peak heap of one request whose answer the client discards as it reads (the recorder above holds
					// the whole answer, twice).
					peak := startHeapPeak()
					code := smCostDiscard(p, "/loki/api/v1/query_range?"+url.Values{"query": {s.query}, "start": {fmt.Sprint(from + 30)}, "end": {fmt.Sprint(to + 30)}, "step": {fmt.Sprint(step)}}.Encode())
					t.Logf("%-8s %dh one request, answer discarded: %d, peak heap %d MiB", s.name, hours, code, peak()>>20)
					// LVP_SM_COST_CONCURRENT=n: n requests of other windows at once (no shared flight), the peak heap
					// they hold together (streamed answers hold their read's series, never the encoded answer).
					if n := smCostConcurrent(); n > 0 {
						codes := make([]int, n)
						peak := startHeapPeak()
						var wg sync.WaitGroup
						for i := range codes {
							wg.Add(1)
							go func() {
								defer wg.Done()
								shifted := "/loki/api/v1/query_range?" + url.Values{"query": {s.query}, "start": {fmt.Sprint(from + int64(120+60*i))}, "end": {fmt.Sprint(to + int64(120+60*i))}, "step": {fmt.Sprint(step)}}.Encode()
								codes[i] = smCostDiscard(p, shifted)
							}()
						}
						wg.Wait()
						t.Logf("%-8s %dh %d at once: codes %v, peak heap %d MiB", s.name, hours, n, codes, peak()>>20)
					}
				}
				if prof != nil {
					pprof.StopCPUProfile()
					_ = prof.Close()
				}
				t.Logf("%-8s %dh on=%-5v %-5s %3d %7.3fs %9d B  VL: %s", s.name, hours, on, run.label, got.Code, took.Seconds(), got.Body.Len(), vl)
			}
			_ = p.Shutdown(context.Background())
		}
	}
}

// smCostRequest is doCompatProxyRequest on a writer whose write deadline can be set (an answer streams only there).
func smCostRequest(p *Proxy, target string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.Header.Set("X-Scope-OrgID", "0")
	req.Header.Set("Cache-Control", "no-cache")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(&deadlineWriter{ResponseRecorder: rec}, req)
	return rec
}

// smCostDiscard serves target through the proxy's routes to a client that discards the answer as it reads.
func smCostDiscard(p *Proxy, target string) int {
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.Header.Set("X-Scope-OrgID", "0")
	req.Header.Set("Cache-Control", "no-cache")
	w := &smCostSink{header: http.Header{}}
	mux.ServeHTTP(w, req)
	if w.code == 0 {
		return http.StatusOK
	}
	return w.code
}

type smCostSink struct {
	header http.Header
	code   int
}

func (d *smCostSink) Header() http.Header         { return d.header }
func (d *smCostSink) WriteHeader(code int)        { d.code = code }
func (d *smCostSink) Write(b []byte) (int, error) { return len(b), nil }
func (d *smCostSink) Flush()                      {}

func (d *smCostSink) SetWriteDeadline(time.Time) error { return nil }

func smCostConcurrent() int {
	n := 0
	_, _ = fmt.Sscan(os.Getenv("LVP_SM_COST_CONCURRENT"), &n)
	return n
}

// startHeapPeak samples the heap in use until the returned function is called, which reports the peak above the
// heap at the start.
func startHeapPeak() func() uint64 {
	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	base, peak := ms.HeapInuse, ms.HeapInuse
	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				peak = max(peak, m.HeapInuse)
			}
		}
	}()
	return func() uint64 {
		close(done)
		<-stopped
		return peak - base
	}
}

// costFront passes the proxy's reads to VictoriaLogs and times them by path.
type costFront struct {
	upstream string
	mu       sync.Mutex
	calls    map[string][3]float64 // count, seconds, bytes
}

func (f *costFront) reset() {
	f.mu.Lock()
	f.calls = map[string][3]float64{}
	f.mu.Unlock()
}

func (f *costFront) summary() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	keys := make([]string, 0, len(f.calls))
	for k := range f.calls {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		c := f.calls[k]
		fmt.Fprintf(&b, "%s %d %.3fs %.0fkB; ", strings.TrimPrefix(k, "/select/logsql/"), int(c[0]), c[1], c[2]/1024)
	}
	return b.String()
}

func (f *costFront) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/health":
		_, _ = w.Write([]byte("OK"))
		return
	case "/metrics":
		_, _ = w.Write([]byte(`vm_app_version{version="victoria-logs-20260101-000000-tags-v1.54.0-0-g0000000", short_version="v1.54.0"} 1` + "\n"))
		return
	}
	body, _ := io.ReadAll(r.Body)
	r.Body = io.NopCloser(strings.NewReader(string(body)))
	req, err := http.NewRequestWithContext(r.Context(), r.Method, f.upstream+r.URL.RequestURI(), strings.NewReader(string(body)))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	req.Header = r.Header.Clone()
	began := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	took := time.Since(began).Seconds()
	if os.Getenv("LVP_SM_COST_DUMP") != "" {
		q, _ := url.ParseQuery(string(body))
		if q.Get("query") == "" {
			q = r.URL.Query()
		}
		fmt.Fprintf(os.Stderr, "COSTCALL %s %.3fs %dB start=%s end=%s step=%s q=%s\n", r.URL.Path, took, len(out), q.Get("start"), q.Get("end"), q.Get("step"), q.Get("query"))
	}
	key := r.URL.Path
	if key == "/select/logsql/query" && !strings.Contains(r.URL.RawQuery+string(body), "stats") {
		key += "(rows)"
	}
	f.mu.Lock()
	if f.calls != nil {
		c := f.calls[key]
		f.calls[key] = [3]float64{c[0] + 1, c[1] + took, c[2] + float64(len(out))}
	}
	f.mu.Unlock()
	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(out)
}
