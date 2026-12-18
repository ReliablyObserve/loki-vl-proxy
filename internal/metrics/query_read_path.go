package metrics

import (
	"fmt"
	"strings"
	"sync/atomic"
)

// Query functions and the finite set of non-function shapes share a single
// vocabulary. Keep unknown at index zero so an unrecognized key never becomes
// a metric label. The index is built once, never updated by requests.
var queryFamilies = [...]struct {
	name     string
	function bool
}{
	{"unknown", false}, {"other", false}, {"binary", false}, {"logs", false}, {"scalar", false}, {"mixed", false},
	{"rate", true}, {"rate_counter", true}, {"count_over_time", true}, {"bytes_rate", true}, {"bytes_over_time", true},
	{"avg_over_time", true}, {"sum_over_time", true}, {"min_over_time", true}, {"max_over_time", true},
	{"stdvar_over_time", true}, {"stddev_over_time", true}, {"quantile_over_time", true},
	{"first_over_time", true}, {"last_over_time", true}, {"absent_over_time", true},
	{"sum", true}, {"avg", true}, {"min", true}, {"max", true}, {"count", true}, {"stddev", true}, {"stdvar", true},
	{"bottomk", true}, {"topk", true}, {"sort", true}, {"sort_desc", true}, {"label_replace", true}, {"vector", true}, {"approx_topk", true},
}

var queryFamilyIndex = func() map[string]int {
	index := make(map[string]int, len(queryFamilies))
	for i, f := range queryFamilies {
		index[f.name] = i
	}
	return index
}()

// IsQueryFunction reports whether a parsed call may be named in query visibility.
func IsQueryFunction(name string) bool { return queryFamilies[queryFamilyIndex[name]].function }

const (
	noObservedRead = iota
	cacheOnlyRead
	backendOnlyRead
	mixedRead
)

var queryReadPaths = [...]string{
	noObservedRead: "no_observed_read", cacheOnlyRead: "cache_only", backendOnlyRead: "backend_only", mixedRead: "cache_and_backend",
}

var queryReadMeasures = [...]struct{ name, help, unit string }{
	{"loki_vl_proxy_query_read_path_total", "Completed requests with query analytics by observed read path and query family.", "{request}"},
	{"loki_vl_proxy_query_backend_attempts_total", "Primary and cold backend HTTP attempts observed by request completion, including retries.", "{attempt}"},
	{"loki_vl_proxy_query_elapsed_milliseconds_total", "Summed elapsed time of completed requests with query analytics, in milliseconds.", "ms"},
}

type queryReadCounters [len(queryReadPaths)][len(queryFamilies) + len(TimeShapeEndpoints)][len(queryReadMeasures)]atomic.Int64

// A metadata request can carry a selector, but its endpoint is the work
// being measured. Only query and query_range use the parsed function.
func queryReadFamily(v *QueryVisibility) int {
	if v.Endpoint != "" && v.Endpoint != "query" && v.Endpoint != "query_range" {
		if i, ok := TimeShapeEndpointIndex(v.Endpoint); ok {
			return len(queryFamilies) + i
		}
		return 0
	}
	if v.RangeFunction != "" {
		return queryFamilyIndex[v.RangeFunction]
	}
	return queryFamilyIndex[v.Function]
}

func queryReadFamilyName(i int) string {
	if i < len(queryFamilies) {
		return queryFamilies[i].name
	}
	return TimeShapeEndpoints[i-len(queryFamilies)]
}

// RecordQueryReadPath classifies observed work independently of the response
// status. A failed request can still use cache entries and issue retries.
func (m *Metrics) RecordQueryReadPath(v *QueryVisibility) {
	if v == nil {
		return
	}
	path := noObservedRead
	if v.CacheHits > 0 || v.Served == ServedCache.String() {
		path = cacheOnlyRead
	}
	attempts := int64(max(0, v.Primary.Calls)) + int64(max(0, v.Cold.Calls))
	if attempts > 0 {
		path |= backendOnlyRead
	}
	v.ReadPath = queryReadPaths[path]
	if m == nil {
		return
	}
	c := &m.queryReads[path][queryReadFamily(v)]
	c[1].Add(attempts)
	c[2].Add(max(0, v.DurationUS))
	c[0].Add(1)
}

// EnableQueryBaseline publishes zeroes before the first read. A new counter
// with just one sample is absent from rate(), biasing cache shares towards
// whichever paths happened to have been used at the previous scrape.
func (m *Metrics) EnableQueryBaseline() {
	m.queryBaseline.Store(true)
}

// Store microseconds until export so repeated sub-millisecond cache hits count.
func (m *Metrics) visitQueryReads(measure int, visit func(string, string, int64)) {
	baseline := m.queryBaseline.Load()
	for i, path := range queryReadPaths {
		for j := range m.queryReads[i] {
			c := &m.queryReads[i][j]
			family := queryReadFamilyName(j)
			if family == "query" || family == "query_range" || (!baseline && c[0].Load() == 0) {
				continue
			}
			value := c[measure].Load()
			if measure == 2 {
				value /= 1000
			}
			visit(path, family, value)
		}
	}
}

func (m *Metrics) writeQueryReads(sb *strings.Builder) {
	for i, d := range queryReadMeasures {
		started := false
		m.visitQueryReads(i, func(path, family string, value int64) {
			if !started {
				fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s counter\n", d.name, d.help, d.name)
				started = true
			}
			fmt.Fprintf(sb, "%s{read_path=%q,family=%q} %d\n", d.name, path, family, value)
		})
	}
}

func (p *OTLPPusher) queryReadMetrics(now int64) []map[string]interface{} {
	var out []map[string]interface{}
	for i, d := range queryReadMeasures {
		var points []map[string]interface{}
		p.metrics.visitQueryReads(i, func(path, family string, value int64) {
			points = append(points, p.counterDP(d.name, value, now, attr("read_path", path), attr("family", family)))
		})
		if len(points) > 0 {
			out = append(out, p.sumMetric(d.name, d.help, d.unit, points...))
		}
	}
	return out
}
