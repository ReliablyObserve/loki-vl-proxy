package proxy

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

func (p *Proxy) observeQueryCosts() bool {
	return p.enableQueryAnalytics || p.basicQueryAnalytics
}

// Basic mode feeds the same bounded counters without building a history row.
// Metadata routes use their endpoint as the family and need no expression.
func (p *Proxy) recordBasicQueryCost(endpoint, query string, elapsed time.Duration, served metrics.ServedClass, hits int, rt *requestTelemetry) {
	v := metrics.QueryVisibility{Endpoint: endpoint, CacheHits: hits, Served: served.String(), DurationUS: elapsed.Microseconds()}
	if endpoint == "query" || endpoint == "query_range" {
		shape := visibilityShapeOf(strings.TrimSpace(query))
		v.Function, v.RangeFunction = shape.Function, shape.RangeFunction
	}
	p.metrics.RecordQueryReadTotals(&v, rt.basicAttempts.Load())
}

func visibilityAge(now, bound time.Time) *int64 {
	if bound.IsZero() {
		return nil
	}
	ms := now.Sub(bound).Milliseconds()
	return &ms
}

// Read the original bounds before alignment and request rewriting. Missing
// bounds stay unknown except for the default instant evaluation time.
func clientVisibility(r *http.Request, endpoint string, start time.Time, w clientWindow) *metrics.QueryVisibility {
	// Keep the optional millisecond values with their owner, avoiding a separate
	// allocation for each populated bound in the recent request ring.
	storage := new(struct {
		metrics.QueryVisibility
		lo, hi, span int64
	})
	v := &storage.QueryVisibility
	v.Endpoint = endpoint
	if endpoint == "query" && w.valid && !w.hasStart {
		v.StartAgeMS, v.EndAgeMS, v.WindowMS = &storage.lo, &storage.hi, &storage.span
		v.Steps = 1
		return v
	}
	a, b, hasA, hasB := w.startNs, w.endNs, w.hasStart, w.hasEnd
	if hasA {
		storage.lo = start.Sub(time.Unix(0, a)).Milliseconds()
		v.StartAgeMS = &storage.lo
	}
	if hasB {
		storage.hi = start.Sub(time.Unix(0, b)).Milliseconds()
		v.EndAgeMS = &storage.hi
	}
	if !hasA || !hasB || b < a {
		return v
	}
	storage.span = time.Duration(shiftNs(b, a)).Milliseconds()
	v.WindowMS = &storage.span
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
	return metrics.BackendAttempts{Operations: a.operationCosts(), Calls: a.calls, Errors: a.errors, Bytes: a.bytes, DurationUS: a.dur.Microseconds(),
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
	primary, cold, estimate := rt.actualReads()
	v.Primary = backendVisibility(primary, start)
	v.Cold = backendVisibility(cold, start)
	finishInventoryEstimate(v, estimate)
}

// Keep request logs scalar. The protected history retains the full shape.
func appendVisibilityAttrs(attrs []any, v *metrics.QueryVisibility) []any {
	attrs = append(attrs,
		"loki_vl_proxy.read_path", v.ReadPath,
		"loki_vl_proxy.query_function", v.Function,
		"loki_vl_proxy.primary_attempts", v.Primary.Calls,
		"loki_vl_proxy.cold_attempts", v.Cold.Calls,
		"loki_vl_proxy.primary_response_bytes", v.Primary.Bytes,
		"loki_vl_proxy.cold_response_bytes", v.Cold.Bytes,
		"loki_vl_proxy.primary_elapsed_ms", float64(v.Primary.DurationUS)/1000,
		"loki_vl_proxy.cold_elapsed_ms", float64(v.Cold.DurationUS)/1000,
		"loki_vl_proxy.primary_errors", v.Primary.Errors,
		"loki_vl_proxy.cold_errors", v.Cold.Errors,
	)
	names := strings.Join(v.Functions, ",")
	if short := truncateText(names, 256); short != names {
		names = short[:max(0, strings.LastIndexByte(short, ','))]
	}
	if v.RangeFunction != "" {
		attrs = append(attrs, "loki_vl_proxy.range_function", v.RangeFunction)
	}
	if names != "" {
		attrs = append(attrs, "loki_vl_proxy.query_functions", names)
	}
	if v.Nodes > 0 {
		attrs = append(attrs, "loki_vl_proxy.ast_nodes", v.Nodes)
	}
	if v.Depth > 0 {
		attrs = append(attrs, "loki_vl_proxy.ast_depth", v.Depth)
	}
	if v.WindowMS != nil {
		attrs = append(attrs, "loki_vl_proxy.query_window_ms", float64(*v.WindowMS))
	}
	if v.StartAgeMS != nil {
		attrs = append(attrs, "loki_vl_proxy.query_start_age_ms", float64(*v.StartAgeMS))
	}
	if v.StepMS > 0 {
		attrs = append(attrs, "loki_vl_proxy.query_step_ms", float64(v.StepMS))
	}
	if v.RangeMS > 0 {
		attrs = append(attrs, "loki_vl_proxy.selector_range_ms", float64(v.RangeMS))
	}
	if v.Primary.ReportedDurations > 0 {
		attrs = append(attrs, "loki_vl_proxy.primary_reported_ms", float64(v.Primary.ReportedUS)/1000)
	}
	if v.Cold.ReportedDurations > 0 {
		attrs = append(attrs, "loki_vl_proxy.cold_reported_ms", float64(v.Cold.ReportedUS)/1000)
	}
	return attrs
}
