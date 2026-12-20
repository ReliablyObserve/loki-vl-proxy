package proxy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// vlActual counts transport attempts, including retries, on the request
// that started them. Duration sums overlapping reads. Bytes are consumed
// response body bytes at RoundTrip, not wire bytes or backend scan volume.
type vlActual struct {
	first                       vlOperation
	operations                  *[vlOperationCount]operationWork
	calls, errors               int
	bytes                       int64
	dur                         time.Duration
	reported                    time.Duration
	reports                     int
	raw, stats, metadata, other int
	knownStarts                 int
	oldest, newest              time.Time
}

type vlReadTotals struct {
	primary, cold vlActual
	estimate      *metrics.InventoryEstimate
}

// Snapshot both pools and their plan under one lock so late work cannot
// appear on only one side of the comparison.
func (rt *requestTelemetry) actualReads() (vlActual, vlActual, *metrics.InventoryEstimate) {
	if rt == nil {
		return vlActual{}, vlActual{}, nil
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.vlReads == nil {
		return vlActual{}, vlActual{}, nil
	}
	var estimate *metrics.InventoryEstimate
	if rt.vlReads.estimate != nil {
		e := *rt.vlReads.estimate
		estimate = &e
	}
	return rt.vlReads.primary.snapshot(), rt.vlReads.cold.snapshot(), estimate
}

func (snapshot vlActual) snapshot() vlActual {
	if snapshot.operations != nil {
		ops := *snapshot.operations
		snapshot.operations = &ops
	}
	return snapshot
}

func (v *vlReadTotals) store(cold bool) *vlActual {
	if cold {
		return &v.cold
	}
	return &v.primary
}

type vlReadWindowKey struct{}
type vlReadWindow struct{ start, end time.Time }

// Capture only the outgoing bounds, before form encoding. Never read or
// retain the POST body, and leave omitted or invalid bounds unknown.
func withVLReadWindow(ctx context.Context, enabled bool, params url.Values) context.Context {
	if !enabled || getRequestTelemetry(ctx) == nil {
		return ctx
	}
	var w vlReadWindow
	if n, ok := parseLokiTimeToUnixNano(params.Get("start")); ok {
		w.start = time.Unix(0, n)
	}
	if n, ok := parseLokiTimeToUnixNano(params.Get("end")); ok {
		w.end = time.Unix(0, n)
	}
	if w.start.IsZero() && w.end.IsZero() {
		return ctx
	}
	return context.WithValue(ctx, vlReadWindowKey{}, w)
}

type vlActualTransport struct {
	basic   bool
	inner   http.RoundTripper
	backend *url.URL
	record  func(time.Duration, bool, int64, time.Duration)
	cold    bool
}

func (p *Proxy) observeVLReads() {
	p.metrics.EnableQueryBaseline()
	p.client.Transport = &vlActualTransport{basic: p.basicQueryAnalytics, inner: p.client.Transport, backend: p.backend, record: p.metrics.RecordVLReadAge}
	if cr := p.coldRouter; cr != nil {
		cr.observeReads = true
		cr.client.Transport = &vlActualTransport{basic: p.basicQueryAnalytics, inner: cr.client.Transport, backend: cr.coldBackend, record: p.metrics.RecordColdReadAge, cold: true}
	}
}

func (t *vlActualTransport) CloseIdleConnections() {
	if c, ok := t.inner.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

func (t *vlActualTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	rt := getRequestTelemetry(ctx)
	if rt == nil || req.URL == nil || req.URL.Host != t.backend.Host || (req.Method != http.MethodGet && req.Method != http.MethodPost) {
		return t.inner.RoundTrip(req)
	}
	path, ok := strings.CutPrefix(req.URL.Path, strings.TrimSuffix(t.backend.Path, "/"))
	if !ok || !strings.HasPrefix(path, "/select/") || path == "/select/logsql/tail" || strings.HasSuffix(path, "/delete") {
		return t.inner.RoundTrip(req)
	}
	window, _ := ctx.Value(vlReadWindowKey{}).(vlReadWindow)
	b := &vlAttemptBody{transport: t, start: window.start}
	if t.basic {
		rt.basicAttempts.Add(1)
	} else {
		b.ctx, b.rt = ctx, rt
		kind := backendReadKind(path)
		b.operation = readOperation(ctx, kind)
		b.totals = rt.beginVLRead(t.cold, kind, window, b.operation)
	}
	b.began = time.Now()
	resp, err := t.inner.RoundTrip(req)
	if !t.basic && resp != nil {
		b.reported, b.hasReport = vlReportedDuration(resp.Header.Get("Vl-Request-Duration-Seconds"))
		b.failed = resp.StatusCode >= http.StatusBadRequest
	}
	if err != nil || resp == nil || resp.Body == nil || resp.Body == http.NoBody {
		b.finish(err)
	} else {
		b.ReadCloser = resp.Body
		resp.Body = b
	}
	return resp, err
}

func (rt *requestTelemetry) beginVLRead(cold bool, kind string, w vlReadWindow, op vlOperation) *vlActual {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.vlReads == nil {
		rt.vlReads = &vlReadTotals{}
	}
	v := rt.vlReads.store(cold)
	v.beginOperation(op)
	v.calls++
	switch kind {
	case "raw":
		v.raw++
	case "metadata":
		v.metadata++
	case "stats":
		v.stats++
	default:
		v.other++
	}
	if !w.start.IsZero() {
		v.knownStarts++
		if v.oldest.IsZero() || w.start.Before(v.oldest) {
			v.oldest = w.start
		}
	}
	if w.end.After(v.newest) {
		v.newest = w.end
	}
	return v
}

// Keep the backend's own timing separate from transport elapsed time.
// Missing and malformed durations must not contribute a zero observation.
func vlReportedDuration(raw string) (time.Duration, bool) {
	if raw == "" || len(raw) > 32 {
		return 0, false
	}
	for _, c := range raw {
		if (c < '0' || c > '9') && c != '.' {
			return 0, false
		}
	}
	d, err := time.ParseDuration(raw + "s")
	return d, err == nil
}

type vlAttemptBody struct {
	reported  time.Duration
	hasReport bool
	io.ReadCloser
	ctx          context.Context
	rt           *requestTelemetry
	totals       *vlActual
	transport    *vlActualTransport
	began, start time.Time
	bytes        atomic.Int64
	done         atomic.Bool
	failed       bool
	operation    vlOperation
}

func (b *vlAttemptBody) Read(buf []byte) (int, error) {
	n, err := b.ReadCloser.Read(buf)
	b.bytes.Add(int64(n))
	if err != nil {
		b.finish(err)
	}
	return n, err
}

func (b *vlAttemptBody) Close() error {
	err := b.ReadCloser.Close()
	b.finish(err)
	return err
}

func (b *vlAttemptBody) finish(err error) {
	if b.done.Swap(true) {
		return
	}
	dur, n := time.Since(b.began), b.bytes.Load()
	if b.totals != nil {
		failed := b.failed || (err != nil && !errors.Is(err, io.EOF) && !errors.Is(b.ctx.Err(), context.Canceled))
		b.rt.mu.Lock()
		if ops := b.totals.operations; ops != nil {
			op := &ops[b.operation]
			op.bytes += n
			op.duration += dur
			if failed {
				op.errors++
			}
		}
		b.totals.bytes += n
		b.totals.dur += dur
		if b.hasReport {
			b.totals.reports++
			b.totals.reported += b.reported
		}
		if failed {
			b.totals.errors++
		}
		b.rt.mu.Unlock()
	}
	known := !b.start.IsZero()
	var age time.Duration
	if known {
		age = b.began.Sub(b.start)
	}
	b.transport.record(age, known, n, dur)
}
