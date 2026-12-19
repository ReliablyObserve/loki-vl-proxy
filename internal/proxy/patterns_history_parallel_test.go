package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
)

// patternHistoryRecorder is a front of a fake VictoriaLogs that records every request's form, so two proxies can be held
// to the same VictoriaLogs reads.
type patternHistoryRecorder struct {
	mu    sync.Mutex
	forms []string
}

func (h *patternHistoryRecorder) front(t *testing.T, backend string) string {
	t.Helper()
	target, err := url.Parse(backend)
	if err != nil {
		t.Fatal(err)
	}
	rp := httputil.NewSingleHostReverseProxy(target)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		h.mu.Lock()
		h.forms = append(h.forms, r.URL.Path+"?"+r.Form.Encode())
		h.mu.Unlock()
		r.Body = http.NoBody
		r.ContentLength = 0
		r.URL.RawQuery = r.Form.Encode()
		rp.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// take is the requests recorded since the last take, sorted: a read's groups and timeline queries run at once.
func (h *patternHistoryRecorder) take() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.forms
	h.forms = nil
	sort.Strings(out)
	return out
}

// historyProxy is a proxy with a 24h history scope over vl's lines (the part of a 24h range before the state's
// retention), its VictoriaLogs reads recorded.
func patternHistoryProxy(t *testing.T, vl *fakeStateVL) (*Proxy, *patternHistoryRecorder, patternQueryScope) {
	t.Helper()
	rec := &patternHistoryRecorder{}
	p := newPatternCountsProxy(t, rec.front(t, vl.server(t).URL), 0)
	p.queryRangeHistoryCacheTTL = time.Hour // settled windows are cached, as with the deployed default
	now := stateNow
	start := now.Add(-24 * time.Hour)
	filter, ok := p.patternSelectorFilter(p.labelTranslator, `{app="api"}`)
	if !ok {
		t.Fatal("selector not answered by the counts flow")
	}
	step, ok := patternCountsStep(start.UnixNano(), now.UnixNano(), "")
	if !ok {
		t.Fatal("no step")
	}
	return p, rec, patternQueryScope{filter: filter, startNs: start.UnixNano(), endNs: now.Add(-lokiPatternRetention).UnixNano(), step: step}
}

func patternHistoryLines() *fakeStateVL {
	vl := &fakeStateVL{}
	for h := 1; h <= 22; h++ {
		vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-time.Duration(h)*time.Hour-7*time.Minute), 40)...)
		vl.add(stateLines("api/b", "warn", fmt.Sprintf("disk %%d nearly full on node %d", h%3), stateNow.Add(-time.Duration(h)*time.Hour-31*time.Minute), 20)...)
	}
	return vl
}

func patternHistoryRequest(ctx context.Context) *http.Request {
	return httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns", nil).WithContext(ctx)
}

// A request reads its cached history windows in parallel and answers exactly what reading them one after another
// answers, with the same VictoriaLogs reads in the same order, whichever windows are cached: none, all, or some
// with gaps between them (each run of missing windows is still read once over its span).
//
// conformance: semantics/patterns-history-window-reads, drilldown/patterns-full-range-counts, loki_api_v1_patterns, patterns-loki-mining
func TestPatternHistoryParallelReadsAnswerAsSerial(t *testing.T) {
	layouts := map[string]func(i int) bool{ // which windows lose their cached record before the compared read
		"all cached":  func(int) bool { return false },
		"none cached": func(int) bool { return true },
		"gaps":        func(i int) bool { return i == 2 || i == 3 || i == 6 || i == 9 },
		"edges":       func(i int) bool { return i == 0 || i == 10 },
	}
	for name, drop := range layouts {
		t.Run(name, func(t *testing.T) {
			vl := patternHistoryLines()
			serial, serialRec, scope := patternHistoryProxy(t, vl)
			parallel, parallelRec, _ := patternHistoryProxy(t, vl)
			r := patternHistoryRequest(context.Background())
			// The first read counts every window and caches the settled ones, on both proxies alike.
			first, err := serial.patternHistoryInputsWith(r, scope, 1)
			if err != nil {
				t.Fatal("serial first read failed")
			}
			if again, err := parallel.patternHistoryInputs(r, scope); err != nil || !reflect.DeepEqual(again, first) {
				t.Fatalf("parallel first read differs: err=%v", err)
			}
			if a, b := serialRec.take(), parallelRec.take(); !reflect.DeepEqual(a, b) || len(a) == 0 {
				t.Fatalf("first reads sent different VictoriaLogs requests:\n%v\n%v", a, b)
			}
			windows := patternHistoryWindows(scope)
			if len(windows) < 10 {
				t.Fatalf("%d windows, want a 24h range's", len(windows))
			}
			for i, w := range windows {
				if drop(i) {
					serial.cache.Invalidate(serial.patternHistoryWindowKey(r, scope.filter, scope.step, w))
					parallel.cache.Invalidate(parallel.patternHistoryWindowKey(r, scope.filter, scope.step, w))
				}
			}
			want, wantErr := serial.patternHistoryInputsWith(r, scope, 1)
			got, gotErr := parallel.patternHistoryInputs(r, scope)
			if wantErr != nil || gotErr != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("parallel read err=%v %d windows, serial err=%v %d windows: different inputs", gotErr, len(got), wantErr, len(want))
			}
			if name == "all cached" && !reflect.DeepEqual(got, first) {
				t.Fatal("the cached read differs from the first read")
			}
			a, b := serialRec.take(), parallelRec.take()
			if !reflect.DeepEqual(a, b) {
				t.Fatalf("serial sent %d VictoriaLogs requests, parallel %d:\n%v\n%v", len(a), len(b), a, b)
			}
			if name == "all cached" && len(a) != 0 {
				t.Fatalf("all windows cached, yet %d VictoriaLogs requests", len(a))
			}
			if name == "gaps" && len(a) != 2*3 { // windows 2-3, 6 and 9: three runs, a groups and a timeline query each
				t.Fatalf("%d VictoriaLogs requests, want 6 (three runs of missing windows): %v", len(a), a)
			}
		})
	}
}

// A cancelled request stops reading its cached windows and reads no missing window from VictoriaLogs.
//
// conformance: semantics/patterns-history-window-reads, drilldown/patterns-full-range-counts, loki_api_v1_patterns
func TestPatternHistoryCancelledReadsNothingMore(t *testing.T) {
	vl := patternHistoryLines()
	p, rec, scope := patternHistoryProxy(t, vl)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	if _, err := p.patternHistoryInputs(patternHistoryRequest(ctx), scope); err == nil {
		t.Fatal("a cancelled read answered")
	}
	if forms := rec.take(); len(forms) != 0 {
		t.Fatalf("a cancelled read sent %d VictoriaLogs requests: %v", len(forms), forms)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("a cancelled read took %s", d)
	}
}

// readPatternHistoryCached reads every keyed window and only those, at any parallelism; a request reads at least
// one and at most half the processors' worth at once.
//
// conformance: semantics/patterns-history-window-reads, drilldown/patterns-full-range-counts
func TestPatternHistoryCachedReadsAreBounded(t *testing.T) {
	if n := patternHistoryParallel(); n < 1 || n > max(1, runtime.GOMAXPROCS(0)/2) || n > patternCountsParallel {
		t.Fatalf("a request reads %d windows at once at GOMAXPROCS %d", n, runtime.GOMAXPROCS(0))
	}
	vl := patternHistoryLines()
	p, _, scope := patternHistoryProxy(t, vl)
	r := patternHistoryRequest(context.Background())
	if _, err := p.patternHistoryInputs(r, scope); err != nil {
		t.Fatal("first read failed")
	}
	windows := patternHistoryWindows(scope)
	keys := make([]string, len(windows))
	for i, w := range windows {
		if i%4 != 1 { // a few windows without a key are never looked up
			keys[i] = p.patternHistoryWindowKey(r, scope.filter, scope.step, w)
		}
	}
	var reference []patternWindowInputs
	for _, parallel := range []int{0, 1, 3, patternHistoryParallel(), patternCountsParallel} {
		inputs := make([]patternWindowInputs, len(keys))
		cached := p.readPatternHistoryCached(r.Context(), keys, inputs, parallel)
		for i := range keys {
			if cached[i] != (keys[i] != "") {
				t.Fatalf("parallel %d: window %d cached=%v with key %q", parallel, i, cached[i], keys[i])
			}
		}
		if reference == nil {
			reference = inputs
		} else if !reflect.DeepEqual(inputs, reference) {
			t.Fatalf("parallel %d read other inputs than parallel 0", parallel)
		}
	}
}
