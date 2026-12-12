package metrics

import (
	"sync/atomic"
	"time"
)

// Request-path signals that explain cache reuse and backend pressure: the time
// shape of requests, answers not served for freshness, the heavy-query queue,
// VictoriaLogs bodies being read, and failed /patterns forwards. Every label
// comes from a fixed set and every recorder is an atomic add (a CAS for the
// high-water mark); nothing here allocates on the request path.

// TimeShapeEndpoints are the endpoints whose requests carry a time window, in
// index order: the endpoint label of the time-shape and freshness-bypass
// counters.
var TimeShapeEndpoints = [...]string{
	"query_range", "query", "series", "labels", "label_values", "detected_fields",
	"detected_field_values", "detected_labels", "index_stats", "volume", "volume_range", "patterns",
}

// TimeShapeEndpointIndex returns the index of endpoint in TimeShapeEndpoints.
func TimeShapeEndpointIndex(endpoint string) (int, bool) {
	for i, e := range TimeShapeEndpoints {
		if e == endpoint {
			return i, true
		}
	}
	return 0, false
}

// TimeShapeEnd is how near now a request's window ends.
type TimeShapeEnd uint8

const (
	// TimeShapeEndNearNow: the end is within -recent-tail-refresh-window of
	// now (or missing): near-now refreshes, served from the cache only while
	// the answer is younger than -recent-tail-refresh-max-staleness.
	TimeShapeEndNearNow TimeShapeEnd = iota
	// TimeShapeEndFresh: within -query-range-freshness of now: the newest
	// windows, cached with the short recent TTL and not kept as settled.
	TimeShapeEndFresh
	// TimeShapeEndSettled: older than both.
	TimeShapeEndSettled
	timeShapeEndCount
)

// TimeShapeStart is the grid a request's start lies on.
type TimeShapeStart uint8

const (
	// TimeShapeStartStep: a multiple of the request's step.
	TimeShapeStartStep TimeShapeStart = iota
	// TimeShapeStartMinute: a whole minute (and not a multiple of the step).
	TimeShapeStartMinute
	// TimeShapeStartNone: neither, or no start.
	TimeShapeStartNone
	timeShapeStartCount
)

var (
	timeShapeEndNames   = [timeShapeEndCount]string{"near_now", "fresh", "settled"}
	timeShapeStartNames = [timeShapeStartCount]string{"step", "minute", "none"}
)

// HeavyQueueOutcome is how a wait for a heavy-query slot ended.
type HeavyQueueOutcome uint8

const (
	HeavyQueueAdmitted HeavyQueueOutcome = iota
	HeavyQueueRejected
	HeavyQueueCanceled
	HeavyQueueSkipped
	// HeavyQueueFailedFast: every slot was busy and the request's remaining time was shorter than its queue wait,
	// so it was answered at once instead of waiting.
	HeavyQueueFailedFast
	heavyQueueOutcomeCount
)

var heavyQueueOutcomeNames = [heavyQueueOutcomeCount]string{"admitted", "rejected", "canceled", "skipped", "failed_fast"}

// heavyQueueWaitBounds are the queue wait histogram's upper bounds in seconds:
// from an uncontended slot (well under a millisecond) to the longest
// -backend-heavy-query-queue-wait an operator is likely to set.
var heavyQueueWaitBounds = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

// PatternsForwardFailure is why a /patterns forward to the selector's owner failed.
type PatternsForwardFailure uint8

const (
	// PatternsForwardTimeout: the owner did not answer within the forward's timeout.
	PatternsForwardTimeout PatternsForwardFailure = iota
	// PatternsForwardCanceled: the client went away during the forward.
	PatternsForwardCanceled
	// PatternsForwardStatus: the owner answered a status other than 200.
	PatternsForwardStatus
	// PatternsForwardTooLarge: the owner's answer exceeded the forward's read bound.
	PatternsForwardTooLarge
	// PatternsForwardError: any other failure (connection, decoding, an error answer).
	PatternsForwardError
	patternsForwardFailureCount
)

var patternsForwardFailureNames = [patternsForwardFailureCount]string{"timeout", "canceled", "status", "too_large", "error"}

// SettledAnswerEndpoints are the Loki answer classes that can have a settled
// TTL (-cache-answer-settled-ttl-<class>): the endpoint label of
// loki_vl_proxy_cache_settled_answers_total.
var SettledAnswerEndpoints = [...]string{
	"query_range", "query", "labels", "label_values", "series", "detected_fields",
	"detected_field_values", "detected_labels", "index_stats", "volume", "volume_range",
}

// SettledAnswerResult is what the Loki answer cache did with a request of a
// class that has a settled TTL.
type SettledAnswerResult uint8

const (
	// SettledAnswerHit: the request was settled and its answer came from the cache.
	SettledAnswerHit SettledAnswerResult = iota
	// SettledAnswerMissSettled: the request was settled and the cache held no answer.
	SettledAnswerMissSettled
	// SettledAnswerNotSettled: the request was near-now (or its tenant was in
	// the delete quiet period), so the near-now TTL applied.
	SettledAnswerNotSettled
	settledAnswerResultCount
)

var settledAnswerResultNames = [settledAnswerResultCount]string{"hit", "miss_settled", "not_settled"}

type requestSignals struct {
	settledAnswers   [len(SettledAnswerEndpoints)][settledAnswerResultCount]atomic.Int64
	timeShape        [len(TimeShapeEndpoints)][timeShapeEndCount][timeShapeStartCount]atomic.Int64
	freshnessBypass  [len(TimeShapeEndpoints)]atomic.Int64
	heavyWaitCounts  [heavyQueueOutcomeCount][16]atomic.Int64 // len(heavyQueueWaitBounds)+1
	heavyWaitNanos   [heavyQueueOutcomeCount]atomic.Int64
	heavyWaitCount   [heavyQueueOutcomeCount]atomic.Int64
	inflightBody     atomic.Int64
	inflightBodyMax  atomic.Int64
	patternsForwards [patternsForwardFailureCount]atomic.Int64
	heavyStats       atomic.Pointer[func() (inUse, queued int)]
}

// RecordRequestTimeShape counts one request by endpoint (an index into
// TimeShapeEndpoints), how near now it ends and the grid its start lies on.
func (m *Metrics) RecordRequestTimeShape(endpoint int, end TimeShapeEnd, start TimeShapeStart) {
	if m == nil || endpoint < 0 || endpoint >= len(TimeShapeEndpoints) || end >= timeShapeEndCount || start >= timeShapeStartCount {
		return
	}
	m.requestSignals.timeShape[endpoint][end][start].Add(1)
}

// RecordFreshnessBypass counts a cached answer a request found but did not
// serve because it ended near now and the answer was older than
// -recent-tail-refresh-max-staleness. Endpoints outside TimeShapeEndpoints
// are not counted.
func (m *Metrics) RecordFreshnessBypass(endpoint string) {
	if m == nil {
		return
	}
	if i, ok := TimeShapeEndpointIndex(endpoint); ok {
		m.requestSignals.freshnessBypass[i].Add(1)
	}
}

// RecordSettledAnswer counts one request of a class with a settled TTL by
// what the Loki answer cache did with it. An endpoint outside
// SettledAnswerEndpoints or a result outside the fixed set is not counted.
func (m *Metrics) RecordSettledAnswer(endpoint string, result SettledAnswerResult) {
	if m == nil || result >= settledAnswerResultCount {
		return
	}
	for i, e := range SettledAnswerEndpoints {
		if e == endpoint {
			m.requestSignals.settledAnswers[i][result].Add(1)
			return
		}
	}
}

// RecordHeavyQueueWait records how long a heavy VictoriaLogs call waited for
// a -backend-max-concurrent-heavy-queries slot, by how the wait ended.
func (m *Metrics) RecordHeavyQueueWait(outcome HeavyQueueOutcome, d time.Duration) {
	if m == nil || outcome >= heavyQueueOutcomeCount {
		return
	}
	seconds := d.Seconds()
	i := len(heavyQueueWaitBounds)
	for b, bound := range heavyQueueWaitBounds {
		if seconds <= bound {
			i = b
			break
		}
	}
	s := &m.requestSignals
	s.heavyWaitCounts[outcome][i].Add(1)
	s.heavyWaitNanos[outcome].Add(int64(d))
	s.heavyWaitCount[outcome].Add(1)
}

// SetHeavyQueryStatsProvider attaches the heavy-query limiter's slots in use
// and queued calls, read on every scrape and OTLP push.
func (m *Metrics) SetHeavyQueryStatsProvider(fn func() (inUse, queued int)) {
	if m == nil || fn == nil {
		return
	}
	m.requestSignals.heavyStats.Store(&fn)
}

// AddBackendInflightBodyBytes adds n (negative to release) to the decoded
// bytes read so far from VictoriaLogs response bodies not yet closed, and
// raises the high-water mark when the sum passes it.
func (m *Metrics) AddBackendInflightBodyBytes(n int64) {
	if m == nil || n == 0 {
		return
	}
	s := &m.requestSignals
	v := s.inflightBody.Add(n)
	for {
		peak := s.inflightBodyMax.Load()
		if v <= peak || s.inflightBodyMax.CompareAndSwap(peak, v) {
			return
		}
	}
}

// RecordPatternsForwardFailure counts a /patterns forward to the selector's
// owner that failed, by reason.
func (m *Metrics) RecordPatternsForwardFailure(reason PatternsForwardFailure) {
	if m == nil || reason >= patternsForwardFailureCount {
		return
	}
	m.requestSignals.patternsForwards[reason].Add(1)
}

func (m *Metrics) requestSignalMetrics() []signalMetric {
	s := &m.requestSignals
	shape := signalMetric{name: "loki_vl_proxy_request_time_shape_total", kind: "counter",
		help: "Requests with a time window, by endpoint, how near now the window ends (near_now: within -recent-tail-refresh-window or no end; fresh: within -query-range-freshness; settled: older) and the grid the start lies on as the client sent it (step: a multiple of the step; minute: a whole minute; none). Requests whose start is off every grid cannot share a cached answer with a neighbour's unless the proxy aligns them."}
	bypass := signalMetric{name: "loki_vl_proxy_cache_freshness_bypass_total", kind: "counter",
		help: "Cached answers a request found but did not serve, because the request ended within the near-now window (-recent-tail-refresh-window, or -max-metadata-cache-freshness for labels, label values and series) and the answer was older than -recent-tail-refresh-max-staleness; the request was answered from VictoriaLogs. By endpoint."}
	for e, endpoint := range TimeShapeEndpoints {
		for end := range timeShapeEndCount {
			for start := range timeShapeStartCount {
				shape.points = append(shape.points, signalPoint{labels: []signalLabel{{"endpoint", endpoint}, {"end", timeShapeEndNames[end]}, {"start_aligned", timeShapeStartNames[start]}}, value: s.timeShape[e][end][start].Load()})
			}
		}
		bypass.points = append(bypass.points, signalPoint{labels: []signalLabel{{"endpoint", endpoint}}, value: s.freshnessBypass[e].Load()})
	}
	wait := signalMetric{name: "loki_vl_proxy_backend_heavy_queue_wait_seconds", kind: "histogram", unit: "s",
		help: "Time a heavy VictoriaLogs call waited for a -backend-max-concurrent-heavy-queries slot, by outcome: admitted, rejected (the queue wait ran out: Loki's 429), canceled (the request ended first) and skipped (a background refresh that does not wait)."}
	for o := range heavyQueueOutcomeCount {
		h := newSignalHistogram(heavyQueueWaitBounds)
		for i := range h.counts {
			h.counts[i] = s.heavyWaitCounts[o][i].Load()
		}
		h.sum = time.Duration(s.heavyWaitNanos[o].Load()).Seconds()
		h.count = s.heavyWaitCount[o].Load()
		wait.points = append(wait.points, signalPoint{labels: []signalLabel{{"outcome", heavyQueueOutcomeNames[o]}}, hist: h})
	}
	out := []signalMetric{shape, bypass, wait}
	// Only the series counted at least once: nothing before a settled TTL is
	// set and used, at most 33 series after.
	settled := signalMetric{name: "loki_vl_proxy_cache_settled_answers_total", kind: "counter",
		help: "Requests of a Loki answer class with a settled TTL (-cache-answer-settled-ttl-<class>), by what the Loki answer cache did: hit (a settled request answered from the cache), miss_settled (a settled request the cache could not answer), not_settled (a near-now request, or one of a tenant in the delete quiet period, which keeps the near-now TTL). By endpoint."}
	for e, endpoint := range SettledAnswerEndpoints {
		for r := range settledAnswerResultCount {
			if v := s.settledAnswers[e][r].Load(); v > 0 {
				settled.points = append(settled.points, signalPoint{labels: []signalLabel{{"endpoint", endpoint}, {"result", settledAnswerResultNames[r]}}, value: v})
			}
		}
	}
	if len(settled.points) > 0 {
		out = append(out, settled)
	}
	if fn := s.heavyStats.Load(); fn != nil {
		inUse, queued := (*fn)()
		out = append(out,
			signalMetric{name: "loki_vl_proxy_backend_heavy_slots_in_use", kind: "gauge",
				help: "Heavy VictoriaLogs calls holding a -backend-max-concurrent-heavy-queries slot now.", points: []signalPoint{{gauge: float64(inUse)}}},
			signalMetric{name: "loki_vl_proxy_backend_heavy_queued", kind: "gauge",
				help: "Heavy VictoriaLogs calls waiting for a slot now (at most -backend-heavy-query-queue-wait each).", points: []signalPoint{{gauge: float64(queued)}}})
	}
	out = append(out,
		signalMetric{name: "loki_vl_proxy_backend_inflight_body_bytes", kind: "gauge", unit: "By",
			help: "Decoded bytes read so far from VictoriaLogs response bodies that are not closed yet (bodies being read now); not the heap: a caller may keep what it decoded after the close.", points: []signalPoint{{gauge: float64(s.inflightBody.Load())}}},
		signalMetric{name: "loki_vl_proxy_backend_inflight_body_bytes_max", kind: "gauge", unit: "By",
			help: "Highest loki_vl_proxy_backend_inflight_body_bytes since the process started.", points: []signalPoint{{gauge: float64(s.inflightBodyMax.Load())}}})
	forwards := signalMetric{name: "loki_vl_proxy_patterns_forward_failures_total", kind: "counter",
		help: "/patterns forwards to the peer that holds the selector's pattern state that failed, by reason: timeout, canceled (the client went away), status (the peer answered another status than 200), too_large (the answer passed the forward's read bound) and error; the request then tries the next replica or answers locally."}
	for r := range patternsForwardFailureCount {
		forwards.points = append(forwards.points, signalPoint{labels: []signalLabel{{"reason", patternsForwardFailureNames[r]}}, value: s.patternsForwards[r].Load()})
	}
	return append(out, forwards)
}
