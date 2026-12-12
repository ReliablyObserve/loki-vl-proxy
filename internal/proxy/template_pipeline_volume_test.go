package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// templateVolumeLine is the line of generated entry i: "line <i>", every 250,000th from the 7th also "needle".
func templateVolumeLine(i int64) string {
	if i%250_000 == 7 {
		return fmt.Sprintf("line %d needle", i)
	}
	return "line " + strconv.FormatInt(i, 10)
}

// templateVolumeQuery is the query of the volume tests: a filter after a template that keeps five entries of 1,100,000.
const templateVolumeQuery = `{app="web"} | line_format "{{ __line__ | upper }}" |= "NEEDLE"`

// templateVolumeBackend answers VictoriaLogs log reads over n generated entries of one stream, one every 10 ms from
// base, without holding them: entry i is "line <i>", and every 250,000th also holds "needle". It ignores the query's
// filters (the worst case: VictoriaLogs runs none of the stages after the template), so the proxy reads every entry.
// A non-nil heap is sampled before a page is answered once every 100,000 entries read: the request then waits for the
// page and allocates nothing, so the sample is what it holds between pages.
func templateVolumeBackend(t *testing.T, base int64, n int, heap *templateLiveHeap) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var read, sampled atomic.Int64
	const every = int64(10 * time.Millisecond)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.URL.Path != "/select/logsql/query" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
			return
		}
		if heap != nil && read.Load() >= sampled.Load() {
			heap.sample()
			sampled.Store(read.Load() + 100_000)
		}
		from, to := templateBackendTime(r.Form.Get("start"), math.MinInt64), templateBackendTime(r.Form.Get("end"), math.MaxInt64)
		lo, hi := (from-base+every-1)/every, (to-base)/every
		if lo < 0 {
			lo = 0
		}
		if hi > int64(n-1) {
			hi = int64(n - 1)
		}
		var limit int64
		_, _ = fmt.Sscan(r.Form.Get("limit"), &limit)
		desc := strings.Contains(r.Form.Get("query"), "_time desc")
		w.Header().Set("Content-Type", "application/x-ndjson")
		var body bytes.Buffer
		for k := int64(0); lo+k <= hi && (limit <= 0 || k < limit); k++ {
			i := lo + k
			if desc {
				i = hi - k
			}
			msg := templateVolumeLine(i)
			ts := time.Unix(0, base+i*every).UTC().Format(time.RFC3339Nano)
			fmt.Fprintf(&body, `{"_time":%q,"_msg":%q,"_stream":"{app=\"web\"}","app":"web"}`+"\n", ts, msg)
		}
		read.Add(int64(bytes.Count(body.Bytes(), []byte("\n"))))
		_, _ = w.Write(body.Bytes())
	}))
	t.Cleanup(srv.Close)
	return srv, &read
}

// templateVolumeMetricQuery is the paged metric of the volume tests: drop before the template makes the prefix a log
// query the routes page through, replace is no function whose filter the counts decide, and the filters after it keep
// the same five entries.
const templateVolumeMetricQuery = `sum(count_over_time({app="web"} | drop pod | line_format "{{ __line__ | replace \"line\" \"row\" }}" |= "row" |= "needle" [4h]))`

// templateVolumeMetricForm is the instant request of the paged metric at end (unix ns).
func templateVolumeMetricForm(end int64) url.Values {
	return url.Values{"query": {templateVolumeMetricQuery}, "time": {strconv.FormatInt(end, 10)}}
}

// templateLiveHeap is the live heap of a volume run: before the request and its peak over the backend's samples. A
// collection before each sample leaves only what is reachable; taken while the request waits for a page, the sample
// holds nothing the request allocates in flight, whatever the tests before it left (a sampler running beside the
// request counts what the request allocates during a collection, and a large heap makes a collection long).
type templateLiveHeap struct{ before, top atomic.Uint64 }

// sample collects and records the live heap.
func (h *templateLiveHeap) sample() {
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	if ms.HeapAlloc > h.top.Load() {
		h.top.Store(ms.HeapAlloc)
	}
}

// templateVolumeRun answers path through the proxy, with heap sampled by its backend: what the live heap grew by at
// most over its size before the request, and its peak.
func templateVolumeRun(p *Proxy, path string, heap *templateLiveHeap) (res *httptest.ResponseRecorder, grown int64, peak uint64, took time.Duration) {
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	heap.before.Store(ms.HeapAlloc)
	heap.top.Store(ms.HeapAlloc)
	started := time.Now()
	res = doCompatProxyRequest(p, path, nil)
	took = time.Since(started)
	return res, int64(heap.top.Load()) - int64(heap.before.Load()), heap.top.Load(), took
}

// A log query and a paged metric whose filter after a template that calls a function keeps a handful of entries read
// on past -manual-range-metric-row-limit page by page, as Loki reads on (owner decision 2026-12-09): 1,100,000 entries
// over about 3 h, more than the 1,000,000 of the default bound, answer what Loki's pipeline keeps (upper, then
// |= "NEEDLE": the entries 7, 250,007, 500,007, 750,007 and 1,000,007, newest first; a count of 5), with the heap
// bounded by one page (-max-entries-limit-per-query entries), not by the entries read.
//
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplatePipelineReadsPastTheRowBound(t *testing.T) {
	if testing.Short() || raceDetectorEnabled {
		// About 40 s a read under the race detector: TestTemplatePipelineVolumeMatchesLoki reads the same entries
		// through the same readers there (CI's unit run), and TestTemplatePipelineBounds runs them past a bound of 10.
		t.Skip("reads 1,100,000 entries twice")
	}
	const n = 1_100_000
	base := time.Unix(1767225600, 0).UnixNano()
	end := base + int64(n)*int64(10*time.Millisecond)
	for _, c := range []struct {
		name, path string
		check      func(*httptest.ResponseRecorder) bool
	}{
		{"log query", "/loki/api/v1/query_range?" + templateVolumeForm(base, end).Encode(), func(res *httptest.ResponseRecorder) bool {
			want := "LINE 1000007 NEEDLE|LINE 750007 NEEDLE|LINE 500007 NEEDLE|LINE 250007 NEEDLE|LINE 7 NEEDLE"
			return strings.Join(templateLogLines(t, res.Body.Bytes(), false), "|") == want
		}},
		{"paged metric", "/loki/api/v1/query?" + templateVolumeMetricForm(end).Encode(), func(res *httptest.ResponseRecorder) bool {
			return strings.Contains(res.Body.String(), `"5"]`)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			heap := &templateLiveHeap{}
			backend, read := templateVolumeBackend(t, base, n, heap)
			p := templateTestProxy(t, backend.URL, nil)
			res, grown, peak, took := templateVolumeRun(p, c.path, heap)
			if res.Code != http.StatusOK || !c.check(res) {
				t.Fatalf("%d %.400s", res.Code, res.Body)
			}
			if read.Load() < n || read.Load() <= int64(DefaultManualRangeMetricRowLimit) {
				t.Fatalf("read %d entries, want every one of %d", read.Load(), n)
			}
			var ru syscall.Rusage
			_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
			maxRSS := int64(ru.Maxrss) // bytes on darwin, KiB on linux
			if runtime.GOOS != "darwin" {
				maxRSS <<= 10
			}
			t.Logf("read %d entries in %v; live heap grew by at most %.1f MiB (peak %.1f MiB); process max RSS %.1f MiB",
				read.Load(), took.Round(time.Millisecond), float64(grown)/(1<<20), float64(peak)/(1<<20), float64(maxRSS)/(1<<20))
			// Sampled between pages, nothing of a page read before is reachable; the bound leaves room for caches and pools,
			// far under the hundreds of MiB 1,100,000 entries held at once would take.
			if grown > 32<<20 {
				t.Errorf("heap grew by %d bytes reading %d entries: not one page at a time", grown, read.Load())
			}
		})
	}
}

// templateVolumeForm is the request of the volume tests over [base, end] (unix ns): limit 100, backward.
func templateVolumeForm(base, end int64) url.Values {
	return url.Values{"query": {templateVolumeQuery}, "start": {strconv.FormatInt(base, 10)}, "end": {strconv.FormatInt(end, 10)},
		"limit": {"100"}, "direction": {"backward"}}
}

// Loki 3.7.10's engine over the same 1,100,000 lines (recorded with the engine oracle) keeps the same five entries,
// newest first, and counts the same 5 that TestTemplatePipelineReadsPastTheRowBound answers: past the old bound, the
// log query and the paged metric answer Loki's.
//
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplatePipelineVolumeMatchesLoki(t *testing.T) {
	if testing.Short() {
		t.Skip("reads 1,100,000 entries twice")
	}
	const n = 1_100_000
	base := time.Unix(1767225600, 0).UnixNano()
	end := base + int64(n)*int64(10*time.Millisecond)
	entries := make([]oraclerun.EngineEntry, n)
	for i := range entries {
		entries[i] = oraclerun.EngineEntry{TS: base + int64(i)*int64(10*time.Millisecond), Line: templateVolumeLine(int64(i))}
	}
	set := oraclerun.EngineDataSet{
		Streams: []oraclerun.EngineStream{{Labels: map[string]string{"app": "web", "service_name": "web"}, Entries: entries}},
		Requests: []oraclerun.EngineRequest{{ID: "volume", Form: templateVolumeForm(base, end).Encode(), Unaligned: true},
			{ID: "volume-metric", Form: templateVolumeMetricForm(end).Encode(), Instant: true}},
	}
	answers := lokiEngineAnswers(t, "template_pipeline_volume", []oraclerun.EngineDataSet{set})
	loki := answers["volume"]
	if loki.Status != http.StatusOK {
		t.Fatalf("Loki answered %d: %s", loki.Status, loki.Error)
	}
	var answer struct {
		Data struct {
			Result []struct {
				Values [][2]string `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(loki.Body, &answer); err != nil {
		t.Fatal(err)
	}
	var lokiLines []string
	for _, s := range answer.Data.Result {
		for _, v := range s.Values {
			lokiLines = append(lokiLines, v[0]+" "+v[1])
		}
	}
	backend, _ := templateVolumeBackend(t, base, n, nil)
	p := templateTestProxy(t, backend.URL, nil)
	res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+templateVolumeForm(base, end).Encode(), nil)
	var got struct {
		Data struct {
			Result []struct {
				Values [][2]string `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &got); err != nil || res.Code != http.StatusOK {
		t.Fatalf("%d %v %.300s", res.Code, err, res.Body)
	}
	var proxyLines []string
	for _, s := range got.Data.Result {
		for _, v := range s.Values {
			proxyLines = append(proxyLines, v[0]+" "+v[1])
		}
	}
	if len(lokiLines) != 5 || strings.Join(proxyLines, "|") != strings.Join(lokiLines, "|") {
		t.Errorf("proxy %q\nLoki  %q", proxyLines, lokiLines)
	}
	// The paged metric: Loki's vector, sample for sample.
	metric := answers["volume-metric"]
	res = doCompatProxyRequest(p, "/loki/api/v1/query?"+templateVolumeMetricForm(end).Encode(), nil)
	var lokiVec, proxyVec struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if metric.Status != http.StatusOK || json.Unmarshal(metric.Body, &lokiVec) != nil {
		t.Fatalf("Loki answered the metric %d: %s", metric.Status, metric.Error)
	}
	if res.Code != http.StatusOK || json.Unmarshal(res.Body.Bytes(), &proxyVec) != nil {
		t.Fatalf("proxy answered the metric %d: %.300s", res.Code, res.Body)
	}
	lv, _ := json.Marshal(lokiVec.Data.Result)
	pv, _ := json.Marshal(proxyVec.Data.Result)
	if len(lokiVec.Data.Result) != 1 || string(lv) != string(pv) {
		t.Errorf("metric: proxy %s\nLoki   %s", pv, lv)
	}
}
