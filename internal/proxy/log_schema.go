package proxy

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"
)

// The log field schema (-log-field-schema): the keys a log line carries beside its existing ones.
//
//   - legacy (the default): no handler is installed and nothing is generated, so the output is byte for byte the
//     output of earlier releases.
//   - both: every line keeps its keys and gains the standard keys (event.name,
//     error.type and exception.message on a failure, trace_id and span_id when the request carried a W3C
//     traceparent), a per-request id, and a companion with the loki_vl_proxy. prefix for the operational keys.
//   - otel (experimental): as both, and an old key that has a companion carrying the same information is dropped.
//
// The severity is not added: the base logger already writes a severity object (text and number). The keys are flat
// and scalar, and a duration is milliseconds. The table of keys is in docs/logging.md.

type logSchema uint8

const (
	logSchemaLegacy logSchema = iota
	logSchemaBoth
	logSchemaOTel
)

// ParseLogFieldSchema reads -log-field-schema.
func ParseLogFieldSchema(s string) (logSchema, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "legacy":
		return logSchemaLegacy, nil
	case "both":
		return logSchemaBoth, nil
	case "otel":
		return logSchemaOTel, nil
	}
	return logSchemaLegacy, fmt.Errorf("-log-field-schema %q: want legacy, both or otel", s)
}

// logCompanion is a key that gains a companion: the new key, whether a value is converted (nanoseconds or
// milliseconds to a float of milliseconds) and the old key is dropped in otel mode.
type logCompanion struct {
	old, key string
	conv     int // 0: the value as it is; logConvNanos; logConvMillis
}

const (
	logConvNone = iota
	logConvNanos
	logConvMillis
)

// logCompanions is the operational set, in the order of incident value: why a request failed, how long it took,
// proxy against backend, the flow of a request, the slow-line details.
var logCompanions = []logCompanion{
	{"event.duration", "loki_vl_proxy.duration_ms", logConvNanos},
	{"upstream.status_code", "loki_vl_proxy.upstream.status_code", logConvNone},
	{"upstream.duration_ms", "loki_vl_proxy.upstream.duration_ms", logConvMillis},
	{"upstream.calls", "loki_vl_proxy.upstream.calls", logConvNone},
	{"cache.result", "loki_vl_proxy.cache.result", logConvNone},
	{"loki.request.type", "loki_vl_proxy.request.type", logConvNone},
	{"proxy.overhead_ms", "loki_vl_proxy.overhead_ms", logConvMillis},
	{"flow.vl.calls", "loki_vl_proxy.flow.vl.calls", logConvNone},
	{"flow.vl.ms", "loki_vl_proxy.flow.vl.duration_ms", logConvMillis},
	{"flow.vl.bytes", "loki_vl_proxy.flow.vl.bytes", logConvNone},
	{"flow.proxy.ms", "loki_vl_proxy.flow.proxy.duration_ms", logConvMillis},
	{"flow.served", "loki_vl_proxy.flow.served", logConvNone},
	{"slow.threshold_ms", "loki_vl_proxy.slow.threshold_ms", logConvMillis},
	{"vl.window", "loki_vl_proxy.backend.window", logConvNone},
	{"vl.body_bytes", "loki_vl_proxy.backend.body_bytes", logConvNone},
	{"vl.body_outcome", "loki_vl_proxy.backend.body_outcome", logConvNone},
	{"proxy.background", "loki_vl_proxy.background", logConvNone},
	{"error.message", "exception.message", logConvNone},
}

// logCompanionByOld finds the companion of an old key.
var logCompanionByOld = func() map[string]*logCompanion {
	m := make(map[string]*logCompanion, len(logCompanions))
	for i := range logCompanions {
		m[logCompanions[i].old] = &logCompanions[i]
	}
	return m
}()

// Keys the schema adds that are not a companion of a key.
const (
	logKeyEventName      = "event.name"
	logKeyErrorType      = "error.type"
	logKeyTraceID        = "trace_id"
	logKeySpanID         = "span_id"
	logKeyRequestID      = "loki_vl_proxy.request_id"
	logKeyStepsCount     = "loki_vl_proxy.steps.count"
	logKeyStepsSlowestMS = "loki_vl_proxy.steps.slowest_ms"
	logKeyStepsSlowest   = "loki_vl_proxy.steps.slowest_kind"
)

// logSchemaKeys lists every key the schema can add. The docs table and the guard test read it.
func logSchemaKeys() []string {
	keys := []string{logKeyEventName, logKeyErrorType, logKeyTraceID, logKeySpanID,
		logKeyRequestID, logKeyStepsCount, logKeyStepsSlowestMS, logKeyStepsSlowest}
	for _, c := range logCompanions {
		keys = append(keys, c.key)
	}
	return keys
}

// logExceptionMessageMax bounds exception.message, the marker included. exception.message is a copy of error.message,
// written only in both and otel mode; error.message itself is as it was.
const logExceptionMessageMax = 1024

// logCorrelation is what ties the lines of one client request: its request ID and W3C IDs.
// Tracing uses the active local span in all schemas. With tracing off, preserve incoming IDs.
type logCorrelation struct {
	requestID, traceID, spanID string
	active                     bool
	trace                      *requestTrace
}

type logCorrelationKey struct{}

// withLogCorrelation puts a new request id, and a valid incoming traceparent's ids, in ctx. The id is for the logs
// only: it is not sent to VictoriaLogs, not part of a cache key and not a metric label.
func withLogCorrelation(ctx context.Context, h http.Header) context.Context {
	c := &logCorrelation{requestID: newRequestID()}
	c.traceID, c.spanID, _ = parseTraceparent(h.Get("Traceparent"))
	return context.WithValue(ctx, logCorrelationKey{}, c)
}

// correlationOnly is a context that carries nothing of ctx but its log correlation (the request id and trace context).
// A site that logs with context.Background so that the line keeps the keys it has always had uses it to add the id,
// and only when the schema is not legacy. Without a correlation it is context.Background.
func correlationOnly(ctx context.Context) context.Context {
	if ctx != nil {
		if c, _ := ctx.Value(logCorrelationKey{}).(*logCorrelation); c != nil {
			return context.WithValue(context.Background(), logCorrelationKey{}, c)
		}
	}
	return context.Background()
}

// newRequestID is 16 lower-case hex digits: short, unique enough to join the lines of a request (it is not a
// security token).
func newRequestID() string {
	var b [16]byte
	const hexDigits = "0123456789abcdef"
	v := rand.Uint64()
	for i := 15; i >= 0; i-- {
		b[i] = hexDigits[v&0xf]
		v >>= 4
	}
	return string(b[:])
}

// parseTraceparent reads a W3C traceparent: version-trace_id-parent_id-flags, lower-case hex, a trace id and a parent
// id that are not all zero. Version 00 has exactly 55 bytes; a later version may append fields after a dash. Version ff
// is invalid. The parent id is the span id of the caller's span.
func parseTraceparent(v string) (traceID, spanID string, ok bool) {
	if len(v) < 55 || v[2] != '-' || v[35] != '-' || v[52] != '-' {
		return "", "", false
	}
	version := v[0:2]
	if !isLowerHex(version) || version == "ff" {
		return "", "", false
	}
	if version == "00" && len(v) != 55 {
		return "", "", false
	}
	if len(v) > 55 && v[55] != '-' {
		return "", "", false
	}
	traceID, spanID, flags := v[3:35], v[36:52], v[53:55]
	if !isLowerHex(traceID) || !isLowerHex(spanID) || !isLowerHex(flags) || allZero(traceID) || allZero(spanID) {
		return "", "", false
	}
	return traceID, spanID, true
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func allZero(s string) bool { return strings.Trim(s, "0") == "" }

// schemaHandler adds the schema's keys to every record.
type schemaHandler struct {
	inner slog.Handler
	mode  logSchema
}

// newSchemaHandler wraps inner for mode; in legacy mode it is inner itself, so nothing changes.
func newSchemaHandler(inner slog.Handler, mode logSchema) slog.Handler {
	if mode == logSchemaLegacy {
		return inner
	}
	return &schemaHandler{inner: inner, mode: mode}
}

func (h *schemaHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *schemaHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &schemaHandler{inner: h.inner.WithAttrs(attrs), mode: h.mode}
}

func (h *schemaHandler) WithGroup(name string) slog.Handler {
	return &schemaHandler{inner: h.inner.WithGroup(name), mode: h.mode}
}

// attrInt64 reads an integer value.
func attrInt64(v slog.Value) (int64, bool) {
	switch v.Kind() {
	case slog.KindInt64:
		return v.Int64(), true
	case slog.KindUint64:
		return int64(v.Uint64()), true
	case slog.KindFloat64:
		return int64(v.Float64()), true
	}
	return 0, false
}

// companionValue converts a value for its companion: a duration becomes a float of milliseconds.
func companionValue(v slog.Value, conv int) slog.Value {
	if conv == logConvNone {
		return v
	}
	n, ok := attrInt64(v)
	if !ok {
		return v
	}
	if conv == logConvNanos {
		return slog.Float64Value(float64(n) / 1e6)
	}
	return slog.Float64Value(float64(n))
}

// failureType is error.type of a failed request line: low cardinality.
func failureType(status int, upstreamError bool) string {
	switch {
	case status == 499:
		return "canceled"
	case status == 504:
		return "timeout"
	case upstreamError:
		return "upstream_error"
	}
	return strconv.Itoa(status)
}

func isEventName(msg string) bool {
	if msg == "" || msg[0] < 'a' || msg[0] > 'z' {
		return false
	}
	for i := 0; i < len(msg); i++ {
		c := msg[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

// logCutMarker ends a value that capUTF8 cut.
const logCutMarker = "..."

// capUTF8 cuts s to at most n bytes in all, on a rune boundary. A cut value ends with logCutMarker, so a reader
// can tell it is not whole.
func capUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	s = s[:max(0, n-len(logCutMarker))]
	for len(s) > 0 && !utf8.ValidString(s[max(0, len(s)-utf8.UTFMax):]) {
		s = s[:len(s)-1]
	}
	return s + logCutMarker
}

// stepsSummary reads the trace of a slow request: its count, its slowest step's duration and kind.
func stepsSummary(v any) (count int, slowestMS int64, slowestKind string, ok bool) {
	steps, isSteps := v.([]map[string]any)
	if !isSteps {
		return 0, 0, "", false
	}
	slowestMS = -1
	for _, s := range steps {
		d, _ := s["duration_ms"].(int64)
		if d > slowestMS {
			slowestMS, slowestKind = d, fmt.Sprint(s["kind"])
		}
	}
	if slowestMS < 0 {
		slowestMS = 0
	}
	return len(steps), slowestMS, slowestKind, true
}

func (h *schemaHandler) Handle(ctx context.Context, r slog.Record) error {
	if c, _ := ctx.Value(logCorrelationKey{}).(*logCorrelation); c != nil && c.active {
		r = r.Clone()
		r.AddAttrs(slog.String("trace.id", c.traceID), slog.String("span.id", c.spanID), slog.Bool("trace.sampled", c.trace != nil))
	}
	if h.mode == logSchemaLegacy {
		return h.inner.Handle(ctx, r)
	}
	var (
		attrs          = make([]slog.Attr, 0, r.NumAttrs()+16)
		extra          = make([]slog.Attr, 0, 16)
		status         int64
		hasStatus      bool
		upstreamFailed bool
		hasErrorType   bool
		stepsAttr      any
	)
	r.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case "http.response.status_code":
			status, hasStatus = attrInt64(a.Value)
		case "upstream.error":
			upstreamFailed = a.Value.Kind() == slog.KindBool && a.Value.Bool()
		case "error.type":
			hasErrorType = true
		case "proxy.steps":
			stepsAttr = a.Value.Any()
		}
		c := logCompanionByOld[a.Key]
		if c == nil {
			attrs = append(attrs, a)
			return true
		}
		v := companionValue(a.Value, c.conv)
		if c.key == "exception.message" && v.Kind() == slog.KindString {
			v = slog.StringValue(capUTF8(v.String(), logExceptionMessageMax))
		}
		extra = append(extra, slog.Attr{Key: c.key, Value: v})
		if h.mode != logSchemaOTel {
			attrs = append(attrs, a)
		}
		return true
	})
	event := r.Message
	if e, ok := ctx.Value(logEventKey{}).(string); ok {
		event = e // the body handler rewrote the body
	}
	if isEventName(event) {
		extra = append(extra, slog.String(logKeyEventName, event))
	}
	if (event == "request" || event == "slow_request") && hasStatus && status >= 400 && !hasErrorType {
		extra = append(extra, slog.String(logKeyErrorType, failureType(int(status), upstreamFailed)))
	}
	if count, slowest, kind, ok := stepsSummary(stepsAttr); ok {
		extra = append(extra, slog.Int(logKeyStepsCount, count), slog.Int64(logKeyStepsSlowestMS, slowest))
		if kind != "" {
			extra = append(extra, slog.String(logKeyStepsSlowest, kind))
		}
	}
	if c, _ := ctx.Value(logCorrelationKey{}).(*logCorrelation); c != nil {
		extra = append(extra, slog.String(logKeyRequestID, c.requestID))
		if c.traceID != "" {
			extra = append(extra, slog.String(logKeyTraceID, c.traceID), slog.String(logKeySpanID, c.spanID))
		}
	}
	nr := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	nr.AddAttrs(attrs...)
	nr.AddAttrs(extra...)
	return h.inner.Handle(ctx, nr)
}
