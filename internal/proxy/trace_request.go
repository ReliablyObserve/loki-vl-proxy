package proxy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

type requestTrace struct {
	mu       sync.Mutex
	spans    []traceSpan
	finished bool
	omitted  int
}

func localID(n int) string {
	var b [16]byte
	for {
		_, _ = rand.Read(b[:n])
		id := hex.EncodeToString(b[:n])
		if !allZero(id) {
			return id
		}
	}
}

// Remote sampling is a hint, never permission to bypass the local limit.
// No trace state, baggage or other headers go to the collector.
func (e *traceExporter) start(ctx context.Context, h http.Header, route string, start time.Time) (context.Context, *requestTrace) {
	var parent, traceID string
	sampled := true
	if values := h.Values("Traceparent"); len(values) == 1 {
		v := values[0]
		if id, p, ok := parseTraceparent(v); ok {
			traceID, parent = strings.Clone(id), strings.Clone(p)
			sampled = strings.ContainsRune("13579bdf", rune(v[54]))
		}
	}
	if traceID == "" {
		traceID = localID(16)
	}
	c := &logCorrelation{requestID: newRequestID(), traceID: traceID, spanID: localID(8), active: true}
	if sampled && e.admit(start) {
		// route is the registered template, never the request path or selector.
		root := traceSpan{TraceID: traceID, SpanID: c.spanID, ParentID: parent, Kind: 2, Flags: 1, Name: route, Start: start.UnixNano()}
		if parent != "" {
			root.Flags |= 0x300 // known remote parent
		}
		c.trace = &requestTrace{spans: []traceSpan{root}}
	}
	return context.WithValue(ctx, logCorrelationKey{}, c), c.trace
}

// upstreamSpan records the duration already measured at the upstream log
// boundary. Late background work cannot mutate an enqueued trace.
func upstreamSpan(ctx context.Context, d time.Duration, status int, failed bool) context.Context {
	c, _ := ctx.Value(logCorrelationKey{}).(*logCorrelation)
	if c == nil || c.trace == nil {
		return ctx
	}
	t := c.trace
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.finished {
		return ctx
	}
	if len(t.spans) > traceClientLimit {
		t.omitted++
		return ctx
	}
	end := time.Now()
	child := *c
	child.spanID = localID(8)
	s := traceSpan{TraceID: c.traceID, SpanID: child.spanID, ParentID: c.spanID, Kind: 3, Flags: 0x101, Name: "VictoriaLogs", Start: end.Add(-d).UnixNano(), End: end.UnixNano(), Attributes: []traceAttribute{traceInt("http.response.status_code", int64(status))}}
	if failed || status >= 400 {
		s.Status = map[string]int{"code": 2}
	}
	t.spans = append(t.spans, s)
	return context.WithValue(ctx, logCorrelationKey{}, &child)
}

func (t *requestTrace) finish(e *traceExporter, status int, elapsed time.Duration, flow metrics.RequestFlow) {
	t.mu.Lock()
	t.finished = true
	spans := t.spans
	t.spans = nil
	omitted := t.omitted
	t.mu.Unlock()
	s := &spans[0]
	s.End = s.Start + elapsed.Nanoseconds()
	if status >= 500 {
		s.Status = map[string]int{"code": 2}
	}
	// These phases can overlap. Their accumulated times are not sequential spans.
	s.Attributes = []traceAttribute{traceString("http.route", s.Name), traceInt("http.response.status_code", int64(status)),
		traceInt("proxy.parse.duration_ns", flow.Parse.Nanoseconds()),
		traceInt("proxy.translate.duration_ns", flow.Translate.Nanoseconds()),
		traceInt("proxy.cache.duration_ns", flow.Cache.Nanoseconds()),
		traceInt("proxy.vl.duration_ns", flow.VL.Nanoseconds()),
		traceInt("proxy.shared_wait.duration_ns", flow.SharedWait.Nanoseconds()),
		traceInt("proxy.residual.duration_ns", flow.Proxy.Nanoseconds()),
		traceInt("proxy.vl.omitted_spans", int64(omitted)),
	}
	e.submit(spans)
}
