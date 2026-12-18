package metrics

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

// Age is measured from the beginning of a read. These bands describe the
// reach of a request, never which device or which bytes actually satisfied it.
const day = 24 * time.Hour

var readAgeLimits = [...]time.Duration{time.Hour, 6 * time.Hour, day, 3 * day, 7 * day, 14 * day, 30 * day, 60 * day, 90 * day, 180 * day, 365 * day}
var readAgeNames = [...]string{"0_1h", "1h_6h", "6h_1d", "1d_3d", "3d_7d", "7d_14d", "14d_30d", "30d_60d", "60d_90d", "90d_180d", "180d_365d", "over_365d", "unknown", "future"}

func ageIndex(age time.Duration, known bool) int {
	if !known {
		return len(readAgeLimits) + 1
	}
	if age < 0 {
		return len(readAgeLimits) + 2
	}
	for i, limit := range readAgeLimits {
		if age <= limit {
			return i
		}
	}
	return len(readAgeLimits)
}

var ageSources = [...]string{"primary", "cold"}
var ageMeasures = [...]struct{ name, help, unit string }{
	{"loki_vl_proxy_backend_age_reads_total", "Backend HTTP attempts by age of the requested start at dispatch, including retries.", "{attempt}"},
	{"loki_vl_proxy_backend_age_response_bytes_total", "Response bytes consumed at the transport, attributed to the start age of the entire read. Not scanned bytes.", "By"},
	{"loki_vl_proxy_backend_age_duration_milliseconds_total", "Summed backend request time by requested start age, including overlapping calls.", "ms"},
}

type backendAge [len(ageSources)][len(readAgeNames)][len(ageMeasures)]atomic.Int64

// RecordVLReadAge observes one primary request.
func (m *Metrics) RecordVLReadAge(age time.Duration, known bool, bytes int64, duration time.Duration) {
	m.recordReadAge(0, age, known, bytes, duration)
}

// RecordColdReadAge observes one request to the separate cold router.
func (m *Metrics) RecordColdReadAge(age time.Duration, known bool, bytes int64, duration time.Duration) {
	m.recordReadAge(1, age, known, bytes, duration)
}
func (m *Metrics) recordReadAge(source int, age time.Duration, known bool, bytes int64, duration time.Duration) {
	if m == nil {
		return
	}
	a := &m.backendAge[source][ageIndex(age, known)]
	a[0].Add(1)
	a[1].Add(max(0, bytes))
	a[2].Add(max(0, duration.Nanoseconds()))
}
func (m *Metrics) visitReadAge(measure int, visit func(string, string, int64)) {
	baseline := m.queryBaseline.Load()
	for i, src := range ageSources {
		for j, name := range readAgeNames {
			a := &m.backendAge[i][j]
			if !baseline && a[0].Load() == 0 {
				continue
			}
			value := a[measure].Load()
			if measure == 2 {
				value /= int64(time.Millisecond)
			}
			visit(src, name, value)
		}
	}
}
func (m *Metrics) writeReadAge(sb *strings.Builder) {
	for i, d := range ageMeasures {
		started := false
		m.visitReadAge(i, func(source, age string, value int64) {
			if !started {
				fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s counter\n", d.name, d.help, d.name)
				started = true
			}
			fmt.Fprintf(sb, "%s{backend=%q,start_age=%q} %d\n", d.name, source, age, value)
		})
	}
}
func (p *OTLPPusher) readAgeMetrics(now int64) []map[string]interface{} {
	var out []map[string]interface{}
	for i, d := range ageMeasures {
		var points []map[string]interface{}
		p.metrics.visitReadAge(i, func(source, age string, value int64) {
			points = append(points, p.counterDP(d.name, value, now, attr("backend", source), attr("start_age", age)))
		})
		if len(points) > 0 {
			out = append(out, p.sumMetric(d.name, d.help, d.unit, points...))
		}
	}
	return out
}

// BackendAttempts counts transport work observed by the time the client
// handler returns. A late read can still contribute to the age counters.
type BackendAttempts struct {
	ReportedDurations int    `json:"reported_durations"`
	ReportedUS        int64  `json:"reported_us"`
	Calls             int    `json:"calls"`
	Errors            int    `json:"errors"`
	Bytes             int64  `json:"response_bytes"`
	DurationUS        int64  `json:"duration_us"`
	Raw               int    `json:"raw"`
	Stats             int    `json:"stats"`
	Metadata          int    `json:"metadata"`
	Other             int    `json:"other"`
	KnownStarts       int    `json:"known_starts"`
	OldestAgeMS       *int64 `json:"oldest_start_age_ms,omitempty"`
	NewestAgeMS       *int64 `json:"newest_end_age_ms,omitempty"`
}

// QueryVisibility joins client intent and backend work. Nil ages mean
// unknown. No selector, caller identity or backend URL is stored here.
type QueryVisibility struct {
	Endpoint      string          `json:"endpoint"`
	ReadPath      string          `json:"read_path"`
	CacheResult   string          `json:"cache_result"`
	CacheMisses   int             `json:"cache_misses"`
	CacheStale    int             `json:"cache_stale"`
	CacheBytes    int64           `json:"cache_bytes"`
	CacheUS       int64           `json:"cache_us"`
	SharedWaitUS  int64           `json:"shared_wait_us"`
	Function      string          `json:"function"`
	RangeFunction string          `json:"range_function,omitempty"`
	Functions     []string        `json:"functions,omitempty"`
	Nodes         int             `json:"ast_nodes,omitempty"`
	Depth         int             `json:"ast_depth,omitempty"`
	WindowMS      *int64          `json:"window_ms,omitempty"`
	StepMS        int64           `json:"step_ms,omitempty"`
	Steps         int64           `json:"evaluation_steps,omitempty"`
	RangeMS       int64           `json:"range_ms,omitempty"`
	OffsetMS      int64           `json:"max_offset_ms,omitempty"`
	MinOffsetMS   int64           `json:"min_offset_ms,omitempty"`
	LookbackMS    int64           `json:"lookback_ms,omitempty"`
	StartAgeMS    *int64          `json:"start_age_ms,omitempty"`
	EndAgeMS      *int64          `json:"end_age_ms,omitempty"`
	Served        string          `json:"served"`
	CacheHits     int             `json:"cache_hits"`
	QueueUS       int64           `json:"queue_us"`
	DurationUS    int64           `json:"duration_us"`
	ResponseBytes int64           `json:"response_bytes"`
	Primary       BackendAttempts `json:"primary"`
	Cold          BackendAttempts `json:"cold"`
}

type workloadKey struct {
	ReadPath      string `json:"read_path"`
	Served        string `json:"served"`
	Combination   string `json:"function_combination,omitempty"`
	StepMS        int64  `json:"step_ms,omitempty"`
	RangeMS       int64  `json:"range_ms,omitempty"`
	Endpoint      string `json:"endpoint"`
	Surface       string `json:"surface"`
	Function      string `json:"function"`
	RangeFunction string `json:"range_function,omitempty"`
	Window        string `json:"window_band"`
	StartAge      string `json:"start_age_band"`
}

// WorkloadGroup describes only the filtered recent ring. Grouping and sorting
// happen at admin read time, outside the tracker lock.
type WorkloadGroup struct {
	CacheHits   int64 `json:"cache_hits"`
	CacheMisses int64 `json:"cache_misses"`
	CacheStale  int64 `json:"cache_stale"`
	CacheBytes  int64 `json:"cache_bytes"`
	workloadKey
	CallerCost
	P50US           int64 `json:"p50_us"`
	P95US           int64 `json:"p95_us"`
	ClientBytes     int64 `json:"client_bytes"`
	PrimaryAttempts int64 `json:"primary_attempts"`
	ColdAttempts    int64 `json:"cold_attempts"`
	BackendErrors   int64 `json:"backend_errors"`
	BackendBytes    int64 `json:"backend_response_bytes"`
	CacheServed     int64 `json:"cache_served"`
	durations       []int64
}

func ageBand(ms *int64) string {
	if ms == nil {
		return "unknown"
	}
	return readAgeNames[ageIndex(time.Duration(*ms)*time.Millisecond, true)]
}
func recentWorkloads(recent []CallerRequest) []WorkloadGroup {
	index := make(map[workloadKey]int)
	groups := make([]WorkloadGroup, 0)
	for i := range recent {
		r := &recent[i]
		v := r.Visibility
		if v == nil {
			continue
		}
		key := workloadKey{v.ReadPath, v.Served, strings.Join(v.Functions, ","), v.StepMS, v.RangeMS, r.Endpoint, r.Surface, v.Function, v.RangeFunction, ageBand(v.WindowMS), ageBand(v.StartAgeMS)}
		j, ok := index[key]
		if !ok {
			j = len(groups)
			index[key] = j
			groups = append(groups, WorkloadGroup{workloadKey: key})
		}
		g := &groups[j]
		g.add(r.CallerCost)
		g.CacheHits += int64(v.CacheHits)
		g.CacheMisses += int64(v.CacheMisses)
		g.CacheStale += int64(v.CacheStale)
		g.CacheBytes += v.CacheBytes
		g.ClientBytes += v.ResponseBytes
		g.PrimaryAttempts += int64(v.Primary.Calls)
		g.ColdAttempts += int64(v.Cold.Calls)
		g.BackendErrors += int64(v.Primary.Errors + v.Cold.Errors)
		g.BackendBytes += v.Primary.Bytes + v.Cold.Bytes
		if v.Served == ServedCache.String() {
			g.CacheServed++
		}
		g.durations = append(g.durations, v.DurationUS)
	}
	for i := range groups {
		g := &groups[i]
		slices.Sort(g.durations)
		g.P50US = g.durations[(len(g.durations)*50-1)/100]
		g.P95US = g.durations[(len(g.durations)*95-1)/100]
		g.durations = nil
	}
	slices.SortStableFunc(groups, func(a, b WorkloadGroup) int { return cmp.Compare(b.P95US, a.P95US) })
	return groups
}
