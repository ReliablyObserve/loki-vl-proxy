package proxy

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// A read started beside the request's own count takes the slot the count leaves free, and only that: a slot another
// request holds or waits for turns it away, and the slots are never exceeded.
//
// conformance: quality/logfmt-line-read-early-start
func TestHeavyQueryLimiterAcquireBesideOwnCount(t *testing.T) {
	slots := func(n int32) *atomic.Int32 {
		v := new(atomic.Int32)
		v.Store(n)
		return v
	}
	l := newHeavyQueryLimiter(2, time.Second)
	count, err := l.acquire(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := l.acquireBeside("a", slots(0)); ok {
		t.Fatal("a slot another request holds was not yielded to")
	}
	read, ok := l.acquireBeside("a", slots(1))
	if !ok {
		t.Fatal("the read beside the request's own count was turned away")
	}
	if inUse, _ := l.stats(); inUse != 2 {
		t.Fatalf("%d slots in use, want 2", inUse)
	}
	if _, ok := l.acquireBeside("a", slots(1)); ok {
		t.Fatal("a third slot of two")
	}
	read()
	other, err := l.acquire(context.Background(), "b")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := l.acquireBeside("a", slots(1)); ok {
		t.Fatal("the read took a slot while another request holds one")
	}
	granted := make(chan func())
	go func() {
		waiting, _ := l.acquire(context.Background(), "c")
		granted <- waiting
	}()
	for _, queued := l.stats(); queued == 0; _, queued = l.stats() {
		time.Sleep(time.Millisecond)
	}
	if _, ok := l.acquireBeside("a", slots(2)); ok {
		t.Fatal("the read went ahead of a waiting call")
	}
	count()
	(<-granted)()
	other()
	one := newHeavyQueryLimiter(1, time.Second)
	held, _ := one.acquire(context.Background(), "a")
	defer held()
	if _, ok := one.acquireBeside("a", slots(1)); ok {
		t.Fatal("one slot, taken by the count: a second was granted")
	}
}

// The two orderings of a without aggregation over a bare logfmt range function, with two heavy-query slots:
// a quiet (not empty) newest slice starts the line read while the request's own window count is in flight (nothing
// else running), not while another request holds a slot; a count past the ceiling cancels that read; an empty newest
// slice asks the handlers beside the count and starts neither the listings nor the line read.
//
// conformance: semantics/logfmt-identity-without-busy-service, quality/logfmt-line-read-early-start
func TestLogfmtIdentityWithoutReadsBesideItsOwnCount(t *testing.T) {
	const q = `sum without (app) (count_over_time({app="a"} | logfmt [5m]))`
	type seen struct {
		readBeforeCount, readCancelled, listed, handlersBesideCount, listingWaited bool
		maxInUse                                                                   int
		body                                                                       string
	}
	run := func(t *testing.T, sliceLines, distinct int64, otherHoldsSlot bool) seen {
		srv, _ := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%12) }, distinct, time.Minute, 0)
		defer srv.Close()
		target, _ := url.Parse(srv.URL)
		fwd := httputil.NewSingleHostReverseProxy(target)
		readSeen, handlersSeen := make(chan struct{}), make(chan struct{})
		var onceRead, onceHandlers sync.Once
		var out seen
		var mu sync.Mutex
		var counted atomic.Bool
		var p *Proxy
		front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/metrics" {
				_, _ = io.WriteString(w, idleSelectGauges)
				return
			}
			raw, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(raw))
			form, _ := url.ParseQuery(string(raw))
			query := form.Get("query")
			inUse, _ := p.heavyQueryLimiter.stats()
			mu.Lock()
			out.maxInUse = max(out.maxInUse, inUse)
			mu.Unlock()
			switch {
			case strings.HasSuffix(r.URL.Path, "field_names"):
				mu.Lock()
				out.listed = out.listed || !strings.Contains(r.URL.RawQuery, "query=%2A")
				mu.Unlock()
				if sliceLines > 0 && !otherHoldsSlot && !strings.Contains(r.URL.RawQuery, "query=%2A") && query != "*" {
					select {
					case <-readSeen:
					case <-time.After(2 * time.Second):
						mu.Lock()
						out.listingWaited = true
						mu.Unlock()
					}
				}
			case r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(query, "_msg) count() as c"):
				mu.Lock()
				out.readBeforeCount = !counted.Load()
				mu.Unlock()
				onceRead.Do(func() { close(readSeen) })
				if distinct > identityWithoutLineCeiling {
					select {
					case <-r.Context().Done():
						mu.Lock()
						out.readCancelled = true
						mu.Unlock()
						return
					case <-time.After(10 * time.Second):
					}
				}
			case r.URL.Path == "/select/logsql/stats_query_range":
				mu.Lock()
				out.handlersBesideCount = out.handlersBesideCount || !counted.Load()
				mu.Unlock()
				onceHandlers.Do(func() { close(handlersSeen) })
			case strings.Contains(query, "count_uniq("):
				from, _ := parseVLStatsTime(form.Get("start"))
				to, _ := parseVLStatsTime(form.Get("end"))
				if time.Duration(to-from) <= identityWithoutSlice+time.Second {
					_, _ = fmt.Fprintf(w, `{"n":"%d"}`+"\n", sliceLines)
					return
				}
				// The window's count stays in flight until what it is asked beside has arrived, or for a moment.
				wait := readSeen
				if sliceLines == 0 {
					wait = handlersSeen
				}
				select {
				case <-wait:
				case <-time.After(2 * time.Second):
				}
				defer counted.Store(true)
			}
			fwd.ServeHTTP(w, r)
		}))
		defer front.Close()
		c := cache.NewWithMaxBytes(time.Minute, 100000, 256<<20)
		defer c.Close()
		var err error
		p, err = New(Config{BackendURL: front.URL, Cache: c, LogLevel: "error", LabelStyle: LabelStyleUnderscores,
			MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 500,
			BackendMaxConcurrentMetadataScans: DefaultBackendMaxConcurrentMetadataScans,
			BackendMaxConcurrentHeavyQueries:  2, BackendHeavyQueryMinRange: 30 * time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestProxy(p)
		p.metadataScanLimiter.sampler = func(context.Context) backendSignals {
			s := parseBackendSignals(strings.NewReader(fmt.Sprintf("vl_concurrent_select_current %d\nvl_concurrent_select_capacity 16\n", p.selectCallsInFlight.Load())))
			s.at = time.Now()
			return s
		}
		if otherHoldsSlot {
			release, err := p.heavyQueryLimiter.acquire(context.Background(), "other")
			if err != nil {
				t.Fatal(err)
			}
			defer release()
		}
		end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
		params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-6 * time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%d %.300s", rec.Code, rec.Body.String())
		}
		waitEarlyFree(t, p)
		if inUse, queued := p.heavyQueryLimiter.stats(); queued != 0 || (inUse != 0 && !otherHoldsSlot) {
			t.Fatalf("slots left held: %d in use, %d queued", inUse, queued)
		}
		mu.Lock()
		defer mu.Unlock()
		out.body = rec.Body.String()
		return out
	}
	t.Run("within the ceiling the read runs beside the count", func(t *testing.T) {
		got := run(t, 7, 12, false)
		if !got.readBeforeCount || got.listingWaited || got.maxInUse != 2 || !strings.Contains(got.body, `"id":"`) {
			t.Fatalf("read before the count = %v, slots at most %d, body %.200s", got.readBeforeCount, got.maxInUse, got.body)
		}
	})
	t.Run("another request's slot is yielded to", func(t *testing.T) {
		got := run(t, 7, 12, true)
		if got.readBeforeCount || got.maxInUse > 2 || !strings.Contains(got.body, `"id":"`) {
			t.Fatalf("read before the count = %v, slots at most %d, body %.200s", got.readBeforeCount, got.maxInUse, got.body)
		}
	})
	t.Run("past the ceiling the read is cancelled", func(t *testing.T) {
		got := run(t, 7, identityWithoutLineCeiling+5, false)
		if !got.readBeforeCount || !got.readCancelled || got.maxInUse > 2 || strings.Contains(got.body, `"id"`) {
			t.Fatalf("read before the count = %v, cancelled = %v, slots at most %d, body %.200s", got.readBeforeCount, got.readCancelled, got.maxInUse, got.body)
		}
	})
	t.Run("an empty slice asks the handlers and reads no lines", func(t *testing.T) {
		got := run(t, 0, identityWithoutLineCeiling+5, false)
		if !got.handlersBesideCount || got.listed || got.readCancelled || strings.Contains(got.body, `"id"`) {
			t.Fatalf("handlers beside the count = %v, listings = %v, line read = %v, body %.200s", got.handlersBesideCount, got.listed, got.readCancelled, got.body)
		}
	})
}
