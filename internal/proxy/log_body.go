package proxy

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The log body format (-log-body-format): what the body of a line says.
//
//   - event (the default): the body is the event name, as in earlier releases.
//   - logfmt: the body of a client request, upstream call and error line is the event name followed by the
//     operational facts as logfmt pairs: `request http.route=/loki/api/v1/query_range http.response.status_code=500`.
//     A consumer that parses logfmt at query time (`| unpack_logfmt` in LogsQL, `| logfmt` in LogQL) reads the
//     pairs from the body.
//
// The JSON keys of the line are the same in every mode: the body is the only change. The pairs are the operational
// keys only, with the same redaction as the JSON keys: no query text, no client address, no user agent, no
// end-user id, no tenant and no credential. A value is at most logBodyValueMax bytes and the whole body is at most
// logBodyMax bytes (a body that is too large ends with loki_vl_proxy.truncated=true).

type logBody uint8

const (
	logBodyEvent logBody = iota
	logBodyLogfmt
)

const (
	logBodyMax      = 1024
	logBodyValueMax = 160
	logBodyTruncKey = "loki_vl_proxy.truncated"
)

// ParseLogBodyFormat reads -log-body-format.
func ParseLogBodyFormat(s string) (logBody, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "event":
		return logBodyEvent, nil
	case "logfmt":
		return logBodyLogfmt, nil
	}
	return logBodyEvent, fmt.Errorf("-log-body-format %q: want event or logfmt", s)
}

// logBodyEvents are the lines whose body carries pairs in logfmt mode.
var logBodyEvents = map[string]bool{"request": true, "slow_request": true, "slow_upstream_request": true, "upstream_request": true, "backend_body_read": true, "request error": true}

const (
	bodyText = iota // the value as text
	bodyFree        // free text, cut at logBodyValueMax
	bodyFromNanos
	bodyFromSeconds
	bodyFromMillis
)

// logBodyField is one pair of a logfmt body: its key and the attributes it reads, the first present one wins. The
// body handler sees the record before the schema handler, so the body is the same in every -log-field-schema mode.
type logBodyField struct {
	key  string
	src  []string
	kind int
}

var logBodyFields = []logBodyField{
	{"http.request.method", []string{"http.request.method"}, bodyText},
	{"http.route", []string{"http.route"}, bodyText},
	{"url.path", []string{"backend.route"}, bodyText},
	{"http.response.status_code", []string{"http.response.status_code", "code"}, bodyText},
	{"error.type", []string{"error.type", "kind"}, bodyText},
	{"loki_vl_proxy.duration_ms", []string{"event.duration", "elapsed_seconds"}, bodyFromMillis},
	{"loki_vl_proxy.upstream.calls", []string{"upstream.calls"}, bodyText},
	{"loki_vl_proxy.cache.result", []string{"cache.result"}, bodyText},
	{"loki_vl_proxy.flow.served", []string{"flow.served"}, bodyText},
	{"loki_vl_proxy.flow.vl.calls", []string{"flow.vl.calls"}, bodyText},
	{"loki_vl_proxy.flow.vl.duration_ms", []string{"flow.vl.ms"}, bodyFromMillis},
	{"loki_vl_proxy.backend.body_outcome", []string{"outcome"}, bodyText},
	{"loki_vl_proxy.limit", []string{"limit_flag"}, bodyText},
	{"loki_vl_proxy.background", []string{"proxy.background"}, bodyText},
	{"exception.message", []string{"error.message"}, bodyFree},
}

// logBodyKeys lists every key a body can carry. The docs table and the guard test read it.
func logBodyKeys() []string {
	keys := []string{logKeyRequestID, logBodyTruncKey}
	for _, f := range logBodyFields {
		keys = append(keys, f.key)
	}
	return keys
}

// bodyHandler writes the logfmt body.
type bodyHandler struct {
	inner slog.Handler
	mode  logBody
}

// newBodyHandler wraps inner for mode; in event mode it is inner itself, so nothing changes.
func newBodyHandler(inner slog.Handler, mode logBody) slog.Handler {
	if mode == logBodyEvent {
		return inner
	}
	return &bodyHandler{inner: inner, mode: mode}
}

func (h *bodyHandler) Enabled(ctx context.Context, l slog.Level) bool { return h.inner.Enabled(ctx, l) }

func (h *bodyHandler) WithAttrs(a []slog.Attr) slog.Handler {
	return &bodyHandler{inner: h.inner.WithAttrs(a), mode: h.mode}
}

func (h *bodyHandler) WithGroup(n string) slog.Handler {
	return &bodyHandler{inner: h.inner.WithGroup(n), mode: h.mode}
}

// logfmtValue writes a value as logfmt: control characters removed, quoted and escaped when it is empty or holds a
// space, a quote, an equals sign, a backslash or a non-ASCII-printable rune, and cut to max bytes on a rune
// boundary with "..." when it is longer.
func logfmtValue(s string, max int) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, ""))
	if len(s) > max {
		s = capUTF8(s, max)
	}
	if s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return r <= ' ' || r == '=' || r == '"' || r == '\\' || r == utf8.RuneError || r > '~'
	}) {
		return s
	}
	return strconv.Quote(s)
}

func bodyValue(v slog.Value, kind int) string {
	switch kind {
	case bodyFromNanos, bodyFromSeconds, bodyFromMillis:
		var f float64
		switch v.Kind() {
		case slog.KindInt64:
			f = float64(v.Int64())
		case slog.KindFloat64:
			f = v.Float64()
		default:
			return v.String()
		}
		return strconv.FormatFloat(f, 'f', 3, 64)
	}
	return v.String()
}

func (h *bodyHandler) Handle(ctx context.Context, r slog.Record) error {
	if !logBodyEvents[r.Message] {
		return h.inner.Handle(ctx, r)
	}
	event := r.Message
	ctx = context.WithValue(ctx, logEventKey{}, event)
	attrs := make([]slog.Attr, 0, r.NumAttrs())
	have := make(map[string]slog.Value, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool {
		attrs = append(attrs, a)
		have[a.Key] = a.Value.Resolve()
		return true
	})
	var b strings.Builder
	b.WriteString(r.Message)
	truncated := false
	add := func(key, val string) {
		pair := " " + key + "=" + val
		if truncated || b.Len()+len(pair) > logBodyMax-len(logBodyTruncKey)-len(" =true") {
			truncated = true
			return
		}
		b.WriteString(pair)
	}
	status, _ := attrInt64(have["http.response.status_code"])
	if status == 0 {
		status, _ = attrInt64(have["code"])
	}
	for _, f := range logBodyFields {
		for _, src := range f.src {
			v, ok := have[src]
			if !ok {
				continue
			}
			switch src {
			case "event.duration":
				n, _ := attrInt64(v)
				v = slog.Float64Value(float64(n) / 1e6)
			case "elapsed_seconds":
				if v.Kind() != slog.KindFloat64 {
					continue
				}
				v = slog.Float64Value(v.Float64() * 1000)
			}
			add(f.key, logfmtValue(bodyValue(v, f.kind), logBodyValueMax))
			break
		}
		if f.key == "error.type" && (r.Message == "request" || r.Message == "slow_request") && status >= 400 {
			if _, ok := have["error.type"]; !ok {
				_, up := have["upstream.error"]
				upErr := up && have["upstream.error"].Kind() == slog.KindBool && have["upstream.error"].Bool()
				add(f.key, logfmtValue(failureType(int(status), upErr), logBodyValueMax))
			}
		}
	}
	if c, _ := ctx.Value(logCorrelationKey{}).(*logCorrelation); c != nil {
		add(logKeyRequestID, c.requestID)
	}
	if truncated {
		b.WriteString(" " + logBodyTruncKey + "=true")
	}
	nr := slog.NewRecord(r.Time, r.Level, b.String(), r.PC)
	nr.AddAttrs(attrs...)
	return h.inner.Handle(ctx, nr)
}

// logEventKey carries the event name of a line whose body the body handler rewrote, so the schema handler still
// reads event.name from it.
type logEventKey struct{}
