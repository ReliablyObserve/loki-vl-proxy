package proxy

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

func visibilityAge(now, bound time.Time) *int64 {
	if bound.IsZero() {
		return nil
	}
	ms := now.Sub(bound).Milliseconds()
	return &ms
}

// Read the original bounds before alignment and request rewriting. Missing
// bounds stay unknown except for the default instant evaluation time.
func clientVisibility(r *http.Request, endpoint string, start time.Time) *metrics.QueryVisibility {
	if _, ok := metrics.TimeShapeEndpointIndex(endpoint); !ok {
		return nil
	}
	v := &metrics.QueryVisibility{Endpoint: endpoint}
	lo := strings.TrimSpace(firstNonEmpty(r.FormValue("start"), r.FormValue("from")))
	hi := strings.TrimSpace(firstNonEmpty(r.FormValue("end"), r.FormValue("to")))
	if endpoint == "query" {
		lo = strings.TrimSpace(r.FormValue("time"))
		if lo == "" {
			zero := int64(0)
			v.StartAgeMS = &zero
			v.EndAgeMS = &zero
			v.WindowMS = &zero
			v.Steps = 1
			return v
		}
		hi = lo
	}
	a, hasA := lokiBoundUnixNano(lo)
	b, hasB := lokiBoundUnixNano(hi)
	if hasA {
		v.StartAgeMS = visibilityAge(start, time.Unix(0, a))
	}
	if hasB {
		v.EndAgeMS = visibilityAge(start, time.Unix(0, b))
	}
	if !hasA || !hasB || b < a {
		return v
	}
	span := time.Duration(shiftNs(b, a)).Milliseconds()
	v.WindowMS = &span
	if endpoint == "query" {
		v.Steps = 1
	}
	if step, ok := parseBackendStep(r.FormValue("step")); ok && step > 0 && endpoint == "query_range" {
		v.StepMS = step.Milliseconds()
		v.Steps = stepCount(a, b, int64(step))
	}
	return v
}

func backendVisibility(a vlActual, start time.Time) metrics.BackendAttempts {
	return metrics.BackendAttempts{Calls: a.calls, Errors: a.errors, Bytes: a.bytes, DurationUS: a.dur.Microseconds(),
		ReportedDurations: a.reports, ReportedUS: a.reported.Microseconds(),
		Raw: a.raw, Stats: a.stats, Metadata: a.metadata, Other: a.other, KnownStarts: a.knownStarts,
		OldestAgeMS: visibilityAge(start, a.oldest), NewestAgeMS: visibilityAge(start, a.newest)}
}

func finishVisibility(ctx context.Context, v *metrics.QueryVisibility, query string, start time.Time, elapsed time.Duration, bytes int, served metrics.ServedClass, f *flowCounters) {
	shape := visibilityShapeOf(strings.TrimSpace(query))
	v.Function, v.RangeFunction, v.Functions = shape.Function, shape.RangeFunction, shape.Functions
	v.Nodes, v.Depth = shape.Nodes, shape.Depth
	v.RangeMS, v.OffsetMS, v.MinOffsetMS, v.LookbackMS = shape.Window.Milliseconds(), shape.Offset.Milliseconds(), shape.OffsetMin.Milliseconds(), shape.Lookback.Milliseconds()
	v.CacheMisses, v.CacheStale = f.cacheMisses(), f.cacheStale()
	v.CacheBytes, v.CacheUS = f.cacheBytes, f.cacheDur.Microseconds()
	v.CacheHits, v.QueueUS, v.Served = f.cacheHits(), f.queueDur.Microseconds(), served.String()
	v.DurationUS, v.ResponseBytes = elapsed.Microseconds(), int64(bytes)
	rt := getRequestTelemetry(ctx)
	v.Primary = backendVisibility(rt.actualVL(), start)
	v.Cold = backendVisibility(rt.actualCold(), start)
}
