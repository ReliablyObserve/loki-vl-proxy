package metrics

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Where a client request spent its time and how much work it caused: per route, the time in each phase (parse,
// translate, cache, vl, proxy, shared_wait) and the number of parses, translations, cache lookups, cache hits and
// VictoriaLogs calls; per cache tier and result, the time of one lookup. Every label comes from a fixed set (or
// the route set of the other client metrics), so the series count stays bounded.

var (
	flowPhases        = [...]string{"parse", "translate", "cache", "vl", "proxy", "shared_wait"}
	flowFanoutKind    = [...]string{"parse", "translate", "cache_lookup", "cache_hit", "vl_call"}
	cacheLookupTier   = [...]string{"l1_memory", "l2_disk", "l3_peer", "none"}
	cacheLookupResult = [...]string{"hit", "miss", "stale"}

	// flowFanoutBuckets are small-integer buckets: most requests cause a handful of each, a wide Drilldown
	// page a few dozen.
	flowFanoutBuckets = []float64{0, 1, 2, 3, 5, 8, 13, 21, 34, 55}
	// cacheLookupBuckets reach below the duration buckets' 1 ms: a memory hit takes microseconds.
	cacheLookupBuckets = []float64{0.00001, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.05, 0.25, 1}
)

// cacheTiers is the number of storage tiers a lookup can read: the first entries of cacheLookupTier.
const cacheTiers = 3

const (
	cacheReadsName = "loki_vl_proxy_cache_reads_per_request"
	cacheReadsHelp = "Cache tier reads one client request caused, by route and tier (l1_memory, l2_disk, l3_peer): each of the request's cache lookups reads every attached tier it reached, hit or miss. Observed for every request, zero included; exported for the routes that have read a cache."
)

// RequestFlow is what one client request caused, as RecordRequestFlow takes it. Each duration is the sum of the
// calls' own times: calls that ran in parallel add up to more than the request lasted, and Proxy (the request's
// time minus VL, Cache and SharedWait, never below zero) is then an estimate. SharedWait is the time the request
// waited for identical work in flight (an identical request, or a VictoriaLogs call another request made).
type RequestFlow struct {
	ParseCount, TranslateCount, CacheLookups, CacheHits, VLCalls int
	// CacheReads is the tier reads of those lookups: memory, disk, peer.
	CacheReads                                     [cacheTiers]int
	Parse, Translate, Cache, VL, Proxy, SharedWait time.Duration
}

type flowRouteHistograms struct {
	phase  [len(flowPhases)]*histogram
	fanout [len(flowFanoutKind)]*histogram
	reads  [cacheTiers]*histogram
}

type flowMetrics struct {
	mu     sync.RWMutex
	routes map[string]*flowRouteHistograms
	// durationBuckets bound the per-phase time histograms.
	durationBuckets []float64
	cacheLookup     [len(cacheLookupTier)][len(cacheLookupResult)]*histogram
}

// total is the sum of every observed value, read under the histogram's lock.
func (h *histogram) total() float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.sum
}

// readsACache reports whether any request of the route has read a cache (every read reaches memory first):
// routes that never do get no reads series.
func (h *flowRouteHistograms) readsACache() bool { return h.reads[0].total() > 0 }

func newFlowMetrics(durationBuckets []float64) *flowMetrics {
	f := &flowMetrics{routes: make(map[string]*flowRouteHistograms), durationBuckets: durationBuckets}
	for i := range f.cacheLookup {
		for j := range f.cacheLookup[i] {
			f.cacheLookup[i][j] = newHistogramWithBuckets(cacheLookupBuckets)
		}
	}
	return f
}

func (f *flowMetrics) route(route string) *flowRouteHistograms {
	f.mu.RLock()
	h := f.routes[route]
	f.mu.RUnlock()
	if h != nil {
		return h
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if h = f.routes[route]; h == nil {
		h = &flowRouteHistograms{}
		for i := range h.phase {
			h.phase[i] = newHistogramWithBuckets(f.durationBuckets)
		}
		for i := range h.fanout {
			h.fanout[i] = newHistogramWithBuckets(flowFanoutBuckets)
		}
		for i := range h.reads {
			h.reads[i] = newHistogramWithBuckets(flowFanoutBuckets)
		}
		f.routes[route] = h
	}
	return h
}

// RecordRequestFlow records one client request: a phase's time when the phase ran (the proxy's own time always,
// shared_wait only for a request that waited), and each fan-out count, zero included: a cache-served refresh has no
// VictoriaLogs calls.
func (m *Metrics) RecordRequestFlow(endpoint, route string, flow RequestFlow) {
	if m == nil || m.flow == nil {
		return
	}
	h := m.flow.route(normalizeMetricRoute(route, endpoint))
	for i, phase := range [...]struct {
		n int
		d time.Duration
	}{{flow.ParseCount, flow.Parse}, {flow.TranslateCount, flow.Translate}, {flow.CacheLookups, flow.Cache}, {flow.VLCalls, flow.VL}, {1, flow.Proxy},
		{boolGauge(flow.SharedWait > 0), flow.SharedWait}} {
		if phase.n > 0 {
			h.phase[i].observe(max(phase.d, 0).Seconds())
		}
	}
	for i, n := range [...]int{flow.ParseCount, flow.TranslateCount, flow.CacheLookups, flow.CacheHits, flow.VLCalls} {
		h.fanout[i].observe(float64(max(n, 0)))
	}
	for i, n := range flow.CacheReads {
		h.reads[i].observe(float64(max(n, 0)))
	}
}

// RecordCacheLookup records the time of one cache lookup by the tier that answered it (none when no tier answered:
// a miss of every tier the lookup read) and its result: hit, miss, or stale (an expired entry served after a backend
// failure). Anything outside those sets folds into "none" and "miss".
func (m *Metrics) RecordCacheLookup(tier, result string, d time.Duration) {
	if m == nil || m.flow == nil {
		return
	}
	i, j := len(cacheLookupTier)-1, 1
	for k, t := range cacheLookupTier {
		if t == tier {
			i = k
		}
	}
	for k, r := range cacheLookupResult {
		if r == result {
			j = k
		}
	}
	m.flow.cacheLookup[i][j].observe(max(d, 0).Seconds())
}

// writeBucketLines writes one series' cumulative bucket lines, name_bucket{labels,le="bound"} count, and its
// +Inf line. Everything before the bound is built once: bucket lines are most of a /metrics answer.
func writeBucketLines(sb *strings.Builder, name, labels string, h histogramSnapshot) {
	prefix := name + "_bucket{" + labels
	if labels != "" {
		prefix += ","
	}
	prefix += `le="`
	var num [32]byte
	for i, b := range h.buckets {
		sb.WriteString(prefix)
		sb.Write(strconv.AppendFloat(num[:0], b, 'g', -1, 64))
		sb.WriteString(`"} `)
		sb.Write(strconv.AppendInt(num[:0], h.counts[i], 10))
		sb.WriteByte('\n')
	}
	sb.WriteString(prefix)
	sb.WriteString(`+Inf"} `)
	sb.Write(strconv.AppendInt(num[:0], h.loadCount(), 10))
	sb.WriteByte('\n')
}

func writeHistogramSeries(sb *strings.Builder, name, labels string, h histogramSnapshot) {
	writeBucketLines(sb, name, labels, h)
	if labels != "" {
		labels = "{" + labels + "}"
	}
	fmt.Fprintf(sb, "%s_sum%s %g\n", name, labels, h.loadSum())
	fmt.Fprintf(sb, "%s_count%s %d\n", name, labels, h.loadCount())
}

func (m *Metrics) writeRequestFlowMetrics(sb *strings.Builder) {
	if m.flow == nil {
		return
	}
	m.flow.mu.RLock()
	routes := make([]string, 0, len(m.flow.routes))
	snaps := make(map[string]*flowRouteHistograms, len(m.flow.routes))
	for route, h := range m.flow.routes {
		routes = append(routes, route)
		snaps[route] = h
	}
	m.flow.mu.RUnlock()
	sort.Strings(routes)

	sb.WriteString("# HELP loki_vl_proxy_request_phase_seconds Time one client request spent in each phase (parse, translate, cache, vl, proxy, shared_wait); a phase that did not run is not observed. shared_wait is the time the request waited for identical work in flight; proxy is the request's time minus vl, cache and shared_wait, so it includes parse and translate; parallel calls add up, so it is an estimate.\n")
	sb.WriteString("# TYPE loki_vl_proxy_request_phase_seconds histogram\n")
	for _, route := range routes {
		for i, phase := range flowPhases {
			if s := snaps[route].phase[i].snapshot(); s.count > 0 {
				writeHistogramSeries(sb, "loki_vl_proxy_request_phase_seconds", fmt.Sprintf("route=%q,phase=%q", route, phase), s)
			}
		}
	}

	sb.WriteString("# HELP loki_vl_proxy_request_fanout Work one client request caused: LogQL parses, translations, cache lookups, cache hits and VictoriaLogs calls.\n")
	sb.WriteString("# TYPE loki_vl_proxy_request_fanout histogram\n")
	for _, route := range routes {
		for i, kind := range flowFanoutKind {
			if s := snaps[route].fanout[i].snapshot(); s.count > 0 {
				writeHistogramSeries(sb, "loki_vl_proxy_request_fanout", fmt.Sprintf("route=%q,kind=%q", route, kind), s)
			}
		}
	}

	sb.WriteString("# HELP " + cacheReadsName + " " + cacheReadsHelp + "\n")
	sb.WriteString("# TYPE " + cacheReadsName + " histogram\n")
	for _, route := range routes {
		if !snaps[route].readsACache() {
			continue
		}
		for i, tier := range cacheLookupTier[:cacheTiers] {
			if s := snaps[route].reads[i].snapshot(); s.count > 0 {
				writeHistogramSeries(sb, cacheReadsName, fmt.Sprintf("route=%q,tier=%q", route, tier), s)
			}
		}
	}

	sb.WriteString("# HELP loki_vl_proxy_cache_lookup_seconds Time of one cache lookup by the tier that answered it and its result.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_lookup_seconds histogram\n")
	for i, tier := range cacheLookupTier {
		for j, result := range cacheLookupResult {
			if s := m.flow.cacheLookup[i][j].snapshot(); s.count > 0 {
				writeHistogramSeries(sb, "loki_vl_proxy_cache_lookup_seconds", fmt.Sprintf("tier=%q,result=%q", tier, result), s)
			}
		}
	}
}

// cacheReadsPerRequestMetrics mirrors the reads histogram of writeRequestFlowMetrics.
func (p *OTLPPusher) cacheReadsPerRequestMetrics(now int64) []map[string]interface{} {
	f := p.metrics.flow
	if f == nil {
		return nil
	}
	// The routes are copied first: a request of a route not seen yet waits for the write lock, and every other
	// request would wait behind it while the points are built.
	f.mu.RLock()
	routes := make([]string, 0, len(f.routes))
	snaps := make(map[string]*flowRouteHistograms, len(f.routes))
	for route, h := range f.routes {
		routes = append(routes, route)
		snaps[route] = h
	}
	f.mu.RUnlock()
	sort.Strings(routes)
	points := make([]map[string]interface{}, 0, len(routes)*cacheTiers)
	for _, route := range routes {
		if !snaps[route].readsACache() {
			continue
		}
		// A route that has read a cache has observed every tier, zero included.
		for i, tier := range cacheLookupTier[:cacheTiers] {
			points = append(points, p.histogramDP(snaps[route].reads[i], now, attr("http.route", route), attr("tier", tier)))
		}
	}
	if len(points) == 0 {
		return nil
	}
	return []map[string]interface{}{p.histogramMetric(cacheReadsName, cacheReadsHelp, "{read}", points...)}
}
