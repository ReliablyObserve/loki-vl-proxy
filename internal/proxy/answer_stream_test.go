package proxy

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
)

var (
	answerStreamStart = time.Unix(1_790_000_000, 0)
	answerStreamEnd   = answerStreamStart.Add(time.Hour)
)

const (
	answerStreamStep   = time.Minute
	answerStreamWindow = 5 * time.Minute
	answerStreamQuery  = `count_over_time({app="a"}[5m])`
)

// answerStreamSeries is n series of a bucket read (a sample a minute), some with label values the fast encoder does
// not write (HTML characters, quotes, non-ASCII): encoding/json writes those, escaped.
func answerStreamSeries(n int) map[string]manualSeriesSamples {
	series := make(map[string]manualSeriesSamples, n)
	for i := 0; i < n; i++ {
		trace := fmt.Sprintf("t%06d", i)
		if i%7 == 0 {
			trace = fmt.Sprintf("t<%d>&\"ü", i)
		}
		var samples []rangeMetricSample
		for at := answerStreamStart.Add(-answerStreamWindow); !at.After(answerStreamEnd); at = at.Add(time.Minute) {
			samples = append(samples, rangeMetricSample{ts: at.UnixNano(), value: float64(i%5 + 1)})
		}
		series[trace] = manualSeriesSamples{Metric: map[string]string{"app": "a", "trace_id": trace}, Samples: samples}
	}
	return series
}

// answerStreamProxy is a proxy whose buffered bound is bound bytes (and whose answers live 30 s, unless cfg says).
func answerStreamProxy(t *testing.T, on bool, bound int, cfg Config) *Proxy {
	t.Helper()
	cfg.BackendURL, cfg.Cache, cfg.LogLevel = "http://127.0.0.1:1", cache.New(time.Minute, 100), "error"
	if cfg.StreamedAnswerWriteTimeout == 0 {
		cfg.StreamedAnswerWriteTimeout = 30 * time.Second
	}
	cfg.StructuredMetadataSeriesIdentity, cfg.ExecutionLimits.BackendMaxBufferedResponseBytes = on, bound
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

// answerStreamRequest is a top-level query_range request of the identity whose root writer writes to parent: links
// builds the writers between the root and the handler. It returns the request context, the handler's writer and the
// function the handler defers.
func answerStreamRequest(p *Proxy, parent http.ResponseWriter, links func(root *statusCapture) http.ResponseWriter) (context.Context, http.ResponseWriter, func()) {
	rt := newRequestTelemetry()
	root := &statusCapture{ResponseWriter: parent, code: http.StatusOK}
	if p.structuredMetadataSeries {
		rt.answerRoot = root
	}
	ctx := context.WithValue(context.Background(), requestTelemetryKey, rt)
	ctx = p.withMetadataSeries(ctx, answerStreamQuery)
	w := http.ResponseWriter(root)
	if links != nil {
		w = links(root)
	}
	finish := p.armAnswerStream(ctx, w, "0", "")
	if finish == nil {
		finish = func() {}
	}
	return ctx, w, finish
}

func answerStreamBuffered(t *testing.T, series map[string]manualSeriesSamples) []byte {
	t.Helper()
	body, err := buildHitsRangeMetricMatrixFolded("count_over_time", series, answerStreamStart, answerStreamEnd, answerStreamStep, answerStreamWindow, math.MaxInt, nil)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// An answer past the bound streams the bytes the buffered encoder writes, in chunks; an answer that fits is written
// as before; the captures it passes keep nothing of a streamed answer.
//
// conformance: metric-identity/structured-metadata-splits-series
func TestAnswerStreamMatchesBufferedAnswer(t *testing.T) {
	series := answerStreamSeries(3000)
	want := answerStreamBuffered(t, series)
	if !json.Valid(want) || len(want) < 4*answerStreamChunk {
		t.Fatalf("reference answer of %d bytes", len(want))
	}
	p := answerStreamProxy(t, true, 64<<10, Config{})
	rec := httptest.NewRecorder()
	var capture *compatCacheCaptureWriter
	ctx, w, finish := answerStreamRequest(p, &deadlineWriter{ResponseRecorder: rec}, func(root *statusCapture) http.ResponseWriter {
		capture = newCompatCacheCaptureWriter(newStepHoldWriter(root), 1<<30)
		return &statusCapture{ResponseWriter: capture, code: http.StatusOK}
	})
	before := answerStreamsStarted.Load()
	status := p.writeHitsRangeMetricMatrixFolded(ctx, w, "count_over_time", series, answerStreamStart, answerStreamEnd, answerStreamStep, answerStreamWindow, nil)
	finish()
	if status != http.StatusOK || rec.Code != http.StatusOK || answerStreamsStarted.Load() != before+1 {
		t.Fatalf("status %d/%d, streamed %d", status, rec.Code, answerStreamsStarted.Load()-before)
	}
	if got := rec.Body.Bytes(); string(got) != string(want) {
		t.Fatalf("streamed answer of %d bytes differs from the buffered one of %d", len(got), len(want))
	}
	if !rec.Flushed || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("flushed %v, content type %q", rec.Flushed, rec.Header().Get("Content-Type"))
	}
	if capture.CapturedBody() != nil || !capture.flushed {
		t.Fatal("the response cache capture kept a streamed answer")
	}

	// An answer that fits is the buffered bytes, written once, and does not stream.
	small := answerStreamSeries(3)
	rec = httptest.NewRecorder()
	ctx, w, finish = answerStreamRequest(p, &deadlineWriter{ResponseRecorder: rec}, nil)
	before = answerStreamsStarted.Load()
	p.writeHitsRangeMetricMatrixFolded(ctx, w, "count_over_time", small, answerStreamStart, answerStreamEnd, answerStreamStep, answerStreamWindow, nil)
	finish()
	if got := rec.Body.String(); got != string(answerStreamBuffered(t, small)) || rec.Flushed || answerStreamsStarted.Load() != before {
		t.Fatalf("an answer that fits: flushed %v, streamed %d, %q", rec.Flushed, answerStreamsStarted.Load()-before, got)
	}
}

// Every answer some code reads back stays buffered and is refused past the bound with Loki's message-size error,
// as is every answer without the flag.
//
// conformance: metric-identity/structured-metadata-splits-series
func TestAnswerStreamStaysBufferedForReadersOfTheAnswer(t *testing.T) {
	series := answerStreamSeries(300)
	for _, tc := range []struct {
		name     string
		on       bool
		consumer func() http.ResponseWriter
	}{
		{"without fold", true, func() http.ResponseWriter { return &bufferedResponseWriter{header: make(http.Header)} }},
		{"binary operand", true, func() http.ResponseWriter {
			return &binaryOperandResponse{header: make(http.Header), limit: 1 << 30}
		}},
		{"multi-tenant merge", true, func() http.ResponseWriter { return httptest.NewRecorder() }},
		{"step layer retry", true, func() http.ResponseWriter { return &stepAnswerWriter{header: make(http.Header)} }},
		{"flag off", false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := answerStreamProxy(t, tc.on, 64<<10, Config{})
			rec := httptest.NewRecorder()
			ctx, w, finish := answerStreamRequest(p, rec, nil)
			defer finish()
			if tc.consumer != nil {
				w = tc.consumer()
			}
			before := answerStreamsStarted.Load()
			status := p.writeHitsRangeMetricMatrixFolded(ctx, w, "count_over_time", series, answerStreamStart, answerStreamEnd, answerStreamStep, answerStreamWindow, nil)
			if status != http.StatusInternalServerError || answerStreamsStarted.Load() != before {
				t.Fatalf("status %d, streamed %d", status, answerStreamsStarted.Load()-before)
			}
			if body := answerStreamWritten(w, rec); !strings.Contains(body, "ResourceExhausted") {
				t.Fatalf("answer %q", body)
			}
		})
	}
	// A multi-tenant request is never armed: it merges its tenants' answers. (A binary expression is not armed by the
	// handler; its operands' writers are no links either, as above.)
	p := answerStreamProxy(t, true, 64<<10, Config{})
	rt := newRequestTelemetry()
	rt.answerRoot = &statusCapture{ResponseWriter: httptest.NewRecorder()}
	ctx := p.withMetadataSeries(context.WithValue(context.Background(), requestTelemetryKey, rt), answerStreamQuery)
	if p.armAnswerStream(ctx, rt.answerRoot, "0|1", "") != nil {
		t.Fatal("a multi-tenant request was armed to stream")
	}
}

func answerStreamWritten(w http.ResponseWriter, rec *httptest.ResponseRecorder) string {
	switch v := w.(type) {
	case *bufferedResponseWriter:
		return string(v.body)
	case *binaryOperandResponse:
		return v.body.String()
	case *httptest.ResponseRecorder:
		return v.Body.String()
	case *stepAnswerWriter:
		return v.body.String()
	}
	return rec.Body.String()
}

// failingCtx is a context whose Err answers context.Canceled after its first ok calls: an error after the headers.
type failingCtx struct {
	context.Context
	ok atomic.Int64
}

func (c *failingCtx) Err() error {
	if c.ok.Add(-1) < 0 {
		return context.Canceled
	}
	return nil
}

// An error after the headers aborts the response: the client reads a cut-off body, plain or gzip, never a complete
// answer. A complete streamed answer reaches a gzip client whole, and its encoding is not captured for the cache.
//
// conformance: metric-identity/structured-metadata-splits-series
func TestAnswerStreamAbortsAfterTheHeaders(t *testing.T) {
	series := answerStreamSeries(3000)
	want := answerStreamBuffered(t, series)
	p := answerStreamProxy(t, true, 64<<10, Config{StreamedAnswerWriteTimeout: 10 * time.Second})
	var captured atomic.Int64
	serve := func(fail bool) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mw.RegisterEncodedResponseCapture(w, "gzip", func(string, []byte) { captured.Add(1) })
			ctx, hw, finish := answerStreamRequest(p, w, nil)
			defer finish()
			if fail {
				fc := &failingCtx{Context: ctx}
				fc.ok.Store(3)
				ctx = fc
			}
			p.writeHitsRangeMetricMatrixFolded(ctx, hw, "count_over_time", series, answerStreamStart, answerStreamEnd, answerStreamStep, answerStreamWindow, nil)
		})
	}
	for _, gz := range []bool{false, true} {
		for _, fail := range []bool{true, false} {
			t.Run(fmt.Sprintf("gzip=%v fail=%v", gz, fail), func(t *testing.T) {
				h := serve(fail)
				if gz {
					h = mw.CompressionHandlerWithOptions(h, mw.CompressionOptions{Mode: "gzip"})
				}
				srv := httptest.NewServer(h)
				defer srv.Close()
				req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
				if gz {
					req.Header.Set("Accept-Encoding", "gzip")
				}
				resp, err := (&http.Client{Transport: &http.Transport{DisableCompression: true}}).Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("status %d", resp.StatusCode)
				}
				body := io.Reader(resp.Body)
				if gz {
					if resp.Header.Get("Content-Encoding") != "gzip" {
						t.Fatalf("content encoding %q", resp.Header.Get("Content-Encoding"))
					}
					zr, err := gzip.NewReader(resp.Body)
					if err != nil {
						t.Fatal(err)
					}
					body = zr
				}
				got, err := io.ReadAll(body)
				if fail {
					if err == nil || json.Valid(got) {
						t.Fatalf("an aborted answer read as complete: %d bytes, error %v", len(got), err)
					}
					return
				}
				if err != nil || string(got) != string(want) {
					t.Fatalf("complete answer: %d of %d bytes, error %v", len(got), len(want), err)
				}
			})
		}
	}
	if captured.Load() != 0 {
		t.Fatalf("the gzip encoding of a streamed answer was captured %d times", captured.Load())
	}
}

// deadlineWriter counts the write deadlines a streamed answer sets and checks the request holds its heavy slot
// while it writes.
type deadlineWriter struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
	inUse     func() int
	held      []int
}

func (d *deadlineWriter) SetWriteDeadline(t time.Time) error {
	d.deadlines = append(d.deadlines, t)
	return nil
}

func (d *deadlineWriter) Write(b []byte) (int, error) {
	if d.inUse != nil {
		d.held = append(d.held, d.inUse())
	}
	return d.ResponseRecorder.Write(b)
}

// The request holds one heavy-query slot from its first heavy read to the end of its write (its later heavy calls
// are admitted under it, so a capacity of one never makes it wait on itself), and no write's deadline is past the
// answer's lifetime, the write timeout after the request started.
//
// conformance: metric-identity/structured-metadata-splits-series
func TestAnswerStreamHoldsTheHeavySlotThroughTheWrite(t *testing.T) {
	series := answerStreamSeries(3000)
	p := answerStreamProxy(t, true, 64<<10, Config{BackendMaxConcurrentHeavyQueries: 1, BackendHeavyQueryQueueWait: 50 * time.Millisecond, StreamedAnswerWriteTimeout: 7 * time.Second})
	inUse := func() int { n, _ := p.heavyQueryLimiter.stats(); return n }
	dw := &deadlineWriter{ResponseRecorder: httptest.NewRecorder(), inUse: inUse}
	armed := time.Now()
	ctx, w, finish := answerStreamRequest(p, dw, nil)
	heavy := url.Values{"query": {"*"}} // no window: a heavy stats call
	for i := 0; i < 2; i++ {
		admission, err := p.admitBackendRequest(ctx, "/select/logsql/stats_query_range", heavy)
		if err != nil {
			t.Fatalf("heavy call %d of the request: %v", i, err)
		}
		admission.Release()
		if inUse() != 1 {
			t.Fatalf("after heavy call %d the request holds %d slots", i, inUse())
		}
	}
	began := time.Now()
	p.writeHitsRangeMetricMatrixFolded(ctx, w, "count_over_time", series, answerStreamStart, answerStreamEnd, answerStreamStep, answerStreamWindow, nil)
	finish()
	if inUse() != 0 {
		t.Fatalf("the slot outlived the request: %d in use", inUse())
	}
	// One deadline before the headers, one per write.
	if len(dw.held) < 2 || len(dw.deadlines) != len(dw.held)+1 {
		t.Fatalf("%d writes, %d deadlines", len(dw.held), len(dw.deadlines))
	}
	for i, n := range dw.held {
		if n != 1 {
			t.Fatalf("write %d ran with %d slots held", i, n)
		}
	}
	for _, d := range dw.deadlines {
		if !d.After(began) || d.After(time.Now().Add(7*time.Second)) || d.After(armed.Add(7*time.Second+time.Millisecond)) {
			t.Fatalf("deadline %v is not inside the answer's lifetime from %v", d, armed)
		}
	}
	// A request that may stream and holds no slot yet takes one before its headers: a full queue is Loki's 429.
	release, err := p.heavyQueryLimiter.acquire(context.Background(), "other")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	rec := httptest.NewRecorder()
	ctx, w, finish = answerStreamRequest(p, &deadlineWriter{ResponseRecorder: rec}, nil)
	defer finish()
	if status := p.writeHitsRangeMetricMatrixFolded(ctx, w, "count_over_time", series, answerStreamStart, answerStreamEnd, answerStreamStep, answerStreamWindow, nil); status != http.StatusTooManyRequests {
		t.Fatalf("with no slot free the answer was %d %s", status, rec.Body.String())
	}
}

// Heavy calls of a request that overlap never share its held slot: with two slots both run, each on a slot; with
// one, the second waits until the first ends and then runs under the held slot, never on a slot it holds itself.
//
// conformance: metric-identity/structured-metadata-splits-series
func TestAnswerStreamOverlappingHeavyCallsTakeTheirOwnSlots(t *testing.T) {
	heavy := url.Values{"query": {"*"}}
	for _, capacity := range []int{2, 1} {
		p := answerStreamProxy(t, true, 64<<10, Config{BackendMaxConcurrentHeavyQueries: capacity, BackendHeavyQueryQueueWait: 2 * time.Second})
		inUse := func() int { n, _ := p.heavyQueryLimiter.stats(); return n }
		ctx, _, finish := answerStreamRequest(p, httptest.NewRecorder(), nil)
		first, err := p.admitBackendRequest(ctx, "/select/logsql/stats_query_range", heavy)
		if err != nil {
			t.Fatal(err)
		}
		second := make(chan *backendAdmission, 1)
		go func() {
			a, err := p.admitBackendRequest(ctx, "/select/logsql/stats_query_range", heavy)
			if err != nil {
				t.Error(err)
			}
			second <- a
		}()
		if capacity == 2 {
			a := <-second
			if inUse() != 2 {
				t.Fatalf("two overlapping calls ran on %d slots", inUse())
			}
			a.Release()
		} else {
			select {
			case <-second:
				t.Fatal("the overlapping call ran while the first held the only slot")
			case <-time.After(150 * time.Millisecond):
			}
		}
		first.Release()
		if capacity == 1 {
			a := <-second
			if inUse() != 1 {
				t.Fatalf("after the first call the request holds %d slots", inUse())
			}
			a.Release()
		}
		finish()
		if inUse() != 0 {
			t.Fatalf("capacity %d: %d slots outlived the request", capacity, inUse())
		}
	}
}

// An answer that cannot be given a bounded lifetime does not stream: with no write timeout and no request deadline,
// or on a writer whose deadline cannot be set, it is refused before the headers as a buffered answer is.
//
// conformance: metric-identity/structured-metadata-splits-series
func TestAnswerStreamNeedsABoundedLifetime(t *testing.T) {
	series := answerStreamSeries(300)
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		writer  func(*httptest.ResponseRecorder) http.ResponseWriter
	}{
		{"no write timeout", -1, func(rec *httptest.ResponseRecorder) http.ResponseWriter {
			return &deadlineWriter{ResponseRecorder: rec}
		}},
		{"no connection deadline", 30 * time.Second, func(rec *httptest.ResponseRecorder) http.ResponseWriter { return rec }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := answerStreamProxy(t, true, 64<<10, Config{StreamedAnswerWriteTimeout: tc.timeout})
			rec := httptest.NewRecorder()
			ctx, w, finish := answerStreamRequest(p, tc.writer(rec), nil)
			defer finish()
			before := answerStreamsStarted.Load()
			status := p.writeHitsRangeMetricMatrixFolded(ctx, w, "count_over_time", series, answerStreamStart, answerStreamEnd, answerStreamStep, answerStreamWindow, nil)
			if status != http.StatusInternalServerError || answerStreamsStarted.Load() != before || !strings.Contains(rec.Body.String(), "ResourceExhausted") {
				t.Fatalf("status %d, streamed %d, %q", status, answerStreamsStarted.Load()-before, rec.Body.String())
			}
		})
	}
}

// A `without` the bucket matrix builder folds (withWithoutBuilderFold) streams its folded answer through the
// handler's capture past the bound: the bytes the typed fold of the buffered matrix writes, plain and gzip, with the
// series limit decided before the headers. An unfolded answer never streams through the capture, and a folded one
// the limit keeps buffered is refused past the bound as before.
//
// conformance: metric-identity/structured-metadata-splits-series
func TestAnswerStreamFoldedWithoutStreamsThroughTheCapture(t *testing.T) {
	series := answerStreamSeries(3000)
	level := withoutFoldLevel([]string{"app"}, "count", true)
	want, ok := foldLevels(answerStreamBuffered(t, series), level)
	if !ok || len(want) < 4*answerStreamChunk {
		t.Fatalf("reference answer of %d bytes", len(want))
	}
	p := answerStreamProxy(t, true, 64<<10, Config{StreamedAnswerWriteTimeout: 10 * time.Second})
	limitErr := errors.New("series limit (test)")
	// serve answers through the capture, as the query_range handler's `without` does; check is the fold's series
	// limit decision, nil fold: an unfolded answer.
	serve := func(w http.ResponseWriter, folded bool, check func(int) error) (*foldStreamCapture, *matrixFold, int) {
		var capture *foldStreamCapture
		ctx, hw, finish := answerStreamRequest(p, w, func(root *statusCapture) http.ResponseWriter {
			capture = &foldStreamCapture{buffered: &bufferedResponseWriter{header: make(http.Header)}, parent: newStepHoldWriter(root)}
			return &statusCapture{ResponseWriter: capture, code: http.StatusOK}
		})
		defer finish()
		var fold *matrixFold
		if folded {
			fold = &matrixFold{levels: []foldLevel{level}, streamCheck: check}
		}
		status := p.writeHitsRangeMetricMatrixFolded(ctx, hw, "count_over_time", series, answerStreamStart, answerStreamEnd, answerStreamStep, answerStreamWindow, fold)
		return capture, fold, status
	}
	for _, gz := range []bool{false, true} {
		t.Run(fmt.Sprintf("gzip=%v", gz), func(t *testing.T) {
			var capture *foldStreamCapture
			var fold *matrixFold
			h := http.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				capture, fold, _ = serve(w, true, func(int) error { return nil })
			}))
			if gz {
				h = mw.CompressionHandlerWithOptions(h, mw.CompressionOptions{Mode: "gzip"})
			}
			srv := httptest.NewServer(h)
			defer srv.Close()
			req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
			if gz {
				req.Header.Set("Accept-Encoding", "gzip")
			}
			before := answerStreamsStarted.Load()
			resp, err := (&http.Client{Transport: &http.Transport{DisableCompression: true}}).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body := io.Reader(resp.Body)
			if gz {
				zr, err := gzip.NewReader(resp.Body)
				if err != nil {
					t.Fatal(err)
				}
				body = zr
			}
			got, err := io.ReadAll(body)
			if err != nil || string(got) != string(want) {
				t.Fatalf("folded answer: %d of %d bytes, error %v", len(got), len(want), err)
			}
			if answerStreamsStarted.Load() != before+1 || !capture.streamed || len(capture.buffered.body) != 0 || !fold.folded {
				t.Fatalf("streamed %d, capture streamed %v holding %d bytes, folded %v", answerStreamsStarted.Load()-before, capture.streamed, len(capture.buffered.body), fold.folded)
			}
			if resp.Header.Get("Content-Type") != "application/json" {
				t.Fatalf("content type %q", resp.Header.Get("Content-Type"))
			}
		})
	}
	for _, tc := range []struct {
		name   string
		folded bool
		check  func(int) error
		status int
		body   string
	}{
		{"unfolded answer", false, nil, http.StatusInternalServerError, "ResourceExhausted"},
		{"series limit", true, func(n int) error {
			if n != 3000 {
				t.Errorf("series limit asked with %d series", n)
			}
			return limitErr
		}, http.StatusInternalServerError, ""},
		{"kept buffered", true, func(int) error { return errFoldStaysBuffered }, http.StatusInternalServerError, "ResourceExhausted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			before := answerStreamsStarted.Load()
			capture, fold, status := serve(&deadlineWriter{ResponseRecorder: rec}, tc.folded, tc.check)
			if answerStreamsStarted.Load() != before || capture.streamed || rec.Body.Len() != 0 || status != tc.status {
				t.Fatalf("streamed %d, capture streamed %v, client read %d bytes, status %d", answerStreamsStarted.Load()-before, capture.streamed, rec.Body.Len(), status)
			}
			if fold != nil && fold.folded {
				t.Fatal("a refused fold was marked folded")
			}
			if !strings.Contains(string(capture.buffered.body), tc.body) {
				t.Fatalf("answer %q", capture.buffered.body)
			}
		})
	}
}
