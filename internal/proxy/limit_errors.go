package proxy

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// The flags behind the proxy's limit answers, as an operator types them. A client reads Loki's text for
// the limit's class and never a flag: the flag and its value go to the request
// error log line (limit_flag, limit_value), through the typed error's Limit.
const (
	flagBackendMaxBufferedResponseBytes = "-backend-max-buffered-response-bytes"
	flagLabelValuesMaxResponseBytes     = "-label-values-max-response-bytes"
	flagSeriesMaxResponseBytes          = "-series-max-response-bytes"
	flagManualRangeMetricRowLimit       = "-manual-range-metric-row-limit"
	flagMaxStatsQuerySeries             = "-max-stats-query-series"
	flagOrderedJSONMetricMaxBytes       = "-ordered-json-metric-max-bytes"
	flagOrderedJSONMetricMaxSamples     = "-ordered-json-metric-max-samples"
	flagMaxQueryLengthBytes             = "-max-query-length-bytes"
	flagMaxQueryASTNodes                = "-max-query-ast-nodes"
	flagMaxQueryNestingDepth            = "-max-query-nesting-depth"
	flagMaxQueryPlanTime                = "-max-query-plan-time"
	flagMultiTenantMaxFanout            = "-multi-tenant-max-fanout"
	flagMultiTenantMaxMergedBytes       = "-multi-tenant-max-merged-response-bytes"
	flagBinaryMetricMaxArrays           = "-binary-metric-max-arrays"
	flagBinaryMetricMaxOperandBytes     = "-binary-metric-max-operand-bytes"
	flagMaxConcurrent                   = "-max-concurrent"
	flagRateLimitPerSecond              = "-rate-limit-per-second"
)

// errManualMetricResponseTooLarge marks the typed error of a proxy-evaluated
// metric whose response outgrew -backend-max-buffered-response-bytes, for the
// callers that retry such a request over smaller parts (errors.Is).
var errManualMetricResponseTooLarge = errors.New("manual metric response exceeds the buffered response limit")

// limitCause is what a limit error counted, for the request error log line
// only: operator wording that names the flag (the value is in limit_value). It
// reports Is for one sentinel so callers can still tell the limit apart without
// reading the text. The wording of the buffer limits is fixed, so each is one
// shared value and a rejection allocates none.
type limitCause struct {
	msg  string
	kind error
}

func (c *limitCause) Error() string { return c.msg }

func (c *limitCause) Is(target error) bool { return c.kind != nil && target == c.kind }

// bufferCause is the shared cause of a response over one buffer limit.
func bufferCause(what, flag string, kind error) *limitCause {
	return &limitCause{msg: what + " exceeds " + flag + "; narrow the query or increase it", kind: kind}
}

var (
	causeManualMetric        = bufferCause("manual metric response", flagBackendMaxBufferedResponseBytes, errManualMetricResponseTooLarge)
	causeBinaryOutputLabels  = bufferCause("binary expression output labels", flagBackendMaxBufferedResponseBytes, nil)
	causeBinaryEncoded       = bufferCause("binary encoded response", flagBackendMaxBufferedResponseBytes, nil)
	causeBinaryOperand       = bufferCause("binary operand", flagBackendMaxBufferedResponseBytes, nil)
	causeBinaryOperandWriter = bufferCause("binary operand response", flagBackendMaxBufferedResponseBytes, nil)
	causeOrderedResponse     = bufferCause("ordered JSON metric response", flagOrderedJSONMetricMaxBytes, nil)
	causeOrderedOutput       = bufferCause("ordered JSON metric output", flagOrderedJSONMetricMaxBytes, nil)
	causeOrderedSamples      = bufferCause("ordered JSON metric output samples", flagOrderedJSONMetricMaxSamples, nil)
	// causeStreamedAnswerUnbounded: an answer past the bound that would stream has no lifetime to stream in.
	causeStreamedAnswerUnbounded = &limitCause{msg: "manual metric response exceeds " + flagBackendMaxBufferedResponseBytes +
		" and is not streamed: no -http-write-timeout lifetime (0 with no request deadline), too little of it left, or no write deadline on the connection; raise -http-write-timeout or narrow the query",
		kind: errManualMetricResponseTooLarge}
)

// newBufferLimitError is a response the proxy would buffer above limit bytes:
// Loki's answer to a response over its message size limit (500 ResourceExhausted),
// the flag and the operator wording in the log line only. read is the size seen
// when the read stopped, at least limit+1.
func newBufferLimitError(flag string, read, limit int64, cause *limitCause) error {
	return lokierr.ResponseTooLarge(flag, read, limit, cause)
}

// newManualMetricResponseTooLarge is a proxy-evaluated metric response above
// the bytes the proxy buffers for it.
func newManualMetricResponseTooLarge(limit int64) error {
	return newBufferLimitError(flagBackendMaxBufferedResponseBytes, limit+1, limit, causeManualMetric)
}

// newStreamedAnswerUnbounded is newManualMetricResponseTooLarge for an answer that would stream but cannot be given
// its lifetime (answer_stream.go): Loki's message-size answer, the log line naming -http-write-timeout.
func newStreamedAnswerUnbounded(limit int64) error {
	return newBufferLimitError(flagBackendMaxBufferedResponseBytes, limit+1, limit, causeStreamedAnswerUnbounded)
}

// newBackendBodyTooLarge is a backend response above the bytes the proxy
// buffers for it. It matches errBodyTooLarge (errors.Is), so the paths that
// degrade on that sentinel keep doing so.
func newBackendBodyTooLarge(limit int64) error {
	return lokierr.ResponseTooLarge(flagBackendMaxBufferedResponseBytes, limit+1, limit, &backendBodyTooLargeError{limit: limit})
}

// newLabelValuesTooLarge is a label values response above the cap read from
// VictoriaLogs; read is the size seen when the read stopped.
func newLabelValuesTooLarge(read, limit int64) error {
	return lokierr.ResponseTooLarge(flagLabelValuesMaxResponseBytes, read, limit, &labelValuesResponseTooLargeError{read: read, limit: limit})
}

// newRowLimitError is a metric evaluation past -manual-range-metric-row-limit.
func newRowLimitError(limit int, unit string, matches int64) error {
	return lokierr.LimitReached(flagManualRangeMetricRowLimit, int64(limit), &rowLimitError{limit: limit, unit: unit, matches: matches})
}

// newBinaryBudgetError is a binary expression past one of its evaluation
// budgets; flag names the budget's flag.
func newBinaryBudgetError(flag string) error {
	return lokierr.LimitReached(flag, 0, &binaryBudgetError{flag: flag})
}

// newHeavyQueueFull is Loki's queue-full answer for a backend call that
// waited its whole queue time; the typed cause says which queue and why.
func newHeavyQueueFull(cause *heavyQueryQueueFullError) error {
	flag := cause.limitFlag
	if flag == "" {
		flag = heavyQueryLimitFlag
	}
	return lokierr.QueueFullAt(flag, int64(cause.maxConcurrent), cause)
}

// heavyQueueClientDeadline is the answer to a heavy call whose client's own deadline ends before its queue wait while
// every slot is busy: Loki's timeout answer (504), the answer the client got when the wait ran into its deadline,
// given at once. It reads as the deadline (errors.Is context.DeadlineExceeded) as that answer did; the log line's
// upstream_error names the heavy-query flags and the time the client had left.
func heavyQueueClientDeadline(cause *heavyQueryQueueFullError) error {
	return lokierr.Deadline(&heavyClientDeadlineError{queue: cause})
}

// heavyClientDeadlineError is the cause of heavyQueueClientDeadline: the queue's state for the log, the deadline for
// errors.Is.
type heavyClientDeadlineError struct{ queue *heavyQueryQueueFullError }

func (e *heavyClientDeadlineError) Error() string { return e.queue.Error() }
func (e *heavyClientDeadlineError) Unwrap() error { return context.DeadlineExceeded }

// logGate lets one log line through per second. The zero value is ready.
type logGate struct{ next atomic.Int64 }

// allow reports whether a line may be written at now, and reserves the next
// second when it may.
func (g *logGate) allow(now time.Time) bool {
	t := now.UnixNano()
	for {
		next := g.next.Load()
		if t < next {
			return false
		}
		if g.next.CompareAndSwap(next, t+int64(time.Second)) {
			return true
		}
	}
}
