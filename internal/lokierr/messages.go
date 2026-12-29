package lokierr

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Msg is the stable id of one Loki message. Its name (ID) is the key of the
// message in recorded Loki answers and in logs.
type Msg uint8

const (
	msgNone Msg = iota
	// MsgParse: "parse error at line L, col C: <detail>" or, with no
	// position, "parse error : <detail>".
	MsgParse
	// MsgInputTooLong: "parse error : input size too long (N > MAX)".
	MsgInputTooLong
	// MsgParamNumber: "could not parse '<name>' parameter: <strconv error>".
	MsgParamNumber
	// MsgParamDuration: "could not parse '<name>' parameter: not a valid
	// duration string: "<raw>"".
	MsgParamDuration
	// MsgNumber: a strconv error alone ("strconv.Atoi: parsing ..."), as Loki
	// answers a bad limit, or a bad time on an instant query.
	MsgNumber
	// MsgStepDuration: "cannot parse "<raw>" to a valid duration".
	MsgStepDuration
	// MsgStepOverflow: the same with ". It overflows int64".
	MsgStepOverflow
	// MsgStepNotPositive: zero or negative step.
	MsgStepNotPositive
	// MsgTooManyPoints: more than 11,000 points per series.
	MsgTooManyPoints
	// MsgEndBeforeStart: end not after start.
	MsgEndBeforeStart
	// MsgLimitNotPositive: limit zero or negative.
	MsgLimitNotPositive
	// MsgDirection: "invalid direction '<raw>'".
	MsgDirection
	// MsgIntervalNegative: "interval must be >= 0".
	MsgIntervalNegative
	// MsgAggregateBy: volume's aggregateBy is neither series nor labels.
	MsgAggregateBy
	// MsgDelayFor: tail's delay_for above its maximum.
	MsgDelayFor
	// MsgInstantLogQuery: a log query sent to the instant query endpoint.
	MsgInstantLogQuery
	// MsgOnlyLabelMatchers: a metadata endpoint given more than a selector.
	MsgOnlyLabelMatchers
	// MsgOnlyLogSelector: detected_fields given a metric query.
	MsgOnlyLogSelector
	// MsgURLEscape: "invalid URL escape "%zz"".
	MsgURLEscape
	// MsgSemicolon: a semicolon in the query string.
	MsgSemicolon
	// MsgPostTooLarge: a form body over Loki's 10 MB.
	MsgPostTooLarge
	// MsgQueryLength: max_query_length exceeded.
	MsgQueryLength
	// MsgLookback: the whole range is before max_query_lookback.
	MsgLookback
	// MsgSeriesLimit: max_query_series exceeded by a metric query.
	MsgSeriesLimit
	// MsgIndexSeriesLimit: the volume endpoints' series limit (a 500).
	MsgIndexSeriesLimit
	// MsgLimitReached: a query over a limit of its own evaluation (a 400).
	MsgLimitReached
	// MsgQueryComplexity: a query over an operator limit on its size
	// ("query too complex: too many nodes" or "query too complex: nesting too deep"); Loki has no such limit.
	MsgQueryComplexity
	// MsgPlanTime: a query whose planning took longer than the operator's budget; Loki has no such limit.
	MsgPlanTime
	// MsgResponseTooLarge: a response above the message size a component
	// accepts (a 500).
	MsgResponseTooLarge
	// MsgNotFound: an unknown path.
	MsgNotFound
	// MsgMethodNotAllowed: a method the route does not serve (no body).
	MsgMethodNotAllowed
	// MsgTailNotWebSocket: a tail request without a websocket upgrade.
	MsgTailNotWebSocket
	// MsgQueueFull: the query queue is full.
	MsgQueueFull
	// MsgCanceled: the client cancelled the request.
	MsgCanceled
	// MsgDeadline: the request ran out of time.
	MsgDeadline
	// MsgBackendFailed: a failed storage call.
	MsgBackendFailed
	// MsgInternal: a failure of the proxy's own work.
	MsgInternal
	// MsgWriteNotSupported: a push to the read-only proxy.
	MsgWriteNotSupported
	// MsgNoOrgID: "no org id", a request without the credential its route needs (401).
	MsgNoOrgID
	// MsgDeleteQueryNotSet: "query not set", a delete request without a query.
	MsgDeleteQueryNotSet
	// MsgDeleteQueryInvalid: "invalid query expression", a delete query that is not a log query.
	MsgDeleteQueryInvalid
	// MsgDeleteStartNotSet: "start time not set".
	MsgDeleteStartNotSet
	// MsgDeleteTimeInvalid: "invalid <start|end> time: require unix seconds or RFC3339 format".
	MsgDeleteTimeInvalid
	// MsgDeleteStartNotBeforeEnd: "start time can't be greater than or equal to end time".
	MsgDeleteStartNotBeforeEnd
	// MsgDeleteEndInFuture: "deletes in the future are not allowed", an end after now.
	MsgDeleteEndInFuture
	// MsgDeleteMaxIntervalInvalid: max_interval of a query with a filter that is not hours, minutes or seconds.
	MsgDeleteMaxIntervalInvalid
	// MsgDeleteMaxIntervalTooLong: max_interval longer than the interval to delete.
	MsgDeleteMaxIntervalTooLong
	// MsgDeleteRequestNotFound: a cancel of a delete request the tenant does not have (404).
	MsgDeleteRequestNotFound
	// MsgUnauthorized: "unauthorized", a request refused by the proxy's caller
	// authentication (-server.auth-users-file, 401). Loki has no caller
	// authentication of its own, so the text is the proxy's.
	MsgUnauthorized
	// MsgBackendMemory: a fixed memory refusal relayed by a gateway.
	MsgBackendMemory
	// MsgLiteralEvaluation: a scalar passed to a step evaluator expecting a vector.
	MsgLiteralEvaluation
	msgCount
)

// StatusClientClosedRequest is the status Loki answers a request its client
// cancelled with (nginx's 499; net/http has no constant for it).
const StatusClientClosedRequest = 499

// message is one Loki message: its id, class, status and shape.
type message struct {
	id     string
	kind   Kind
	status int
	shape  Shape
}

var messages = [msgCount]message{
	MsgLiteralEvaluation: {"literal-evaluation", KindRoute, http.StatusInternalServerError, ShapeRoute},
	msgNone:              {"none", KindInternal, http.StatusInternalServerError, ShapeRoute},
	MsgParse:             {"parse", KindParse, http.StatusBadRequest, ShapeRoute},
	MsgInputTooLong:      {"parse-input-size", KindParse, http.StatusBadRequest, ShapeRoute},
	MsgParamNumber:       {"param-number", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgParamDuration:     {"param-duration", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgNumber:            {"number", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgStepDuration:      {"step-duration", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgStepOverflow:      {"step-overflow", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgStepNotPositive:   {"step-not-positive", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgTooManyPoints:     {"step-too-many-points", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgEndBeforeStart:    {"end-before-start", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgLimitNotPositive:  {"limit-not-positive", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgDirection:         {"direction", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgIntervalNegative:  {"interval-negative", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgAggregateBy:       {"aggregate-by", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgDelayFor:          {"delay-for", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgInstantLogQuery:   {"instant-log-query", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgOnlyLabelMatchers: {"only-label-matchers", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgOnlyLogSelector:   {"only-log-selector", KindParam, http.StatusBadRequest, ShapeRoute},
	MsgURLEscape:         {"url-escape", KindForm, http.StatusBadRequest, ShapeRoute},
	MsgSemicolon:         {"url-semicolon", KindForm, http.StatusBadRequest, ShapeRoute},
	MsgPostTooLarge:      {"post-too-large", KindForm, http.StatusBadRequest, ShapeRoute},
	MsgQueryLength:       {"limit-query-length", KindLimit, http.StatusBadRequest, ShapeRoute},
	MsgLookback:          {"limit-lookback", KindLimit, http.StatusBadRequest, ShapeRoute},
	MsgSeriesLimit:       {"limit-series", KindLimit, http.StatusBadRequest, ShapeRoute},
	MsgIndexSeriesLimit:  {"limit-index-series", KindLimit, http.StatusInternalServerError, ShapeRoute},
	MsgLimitReached:      {"limit-reached", KindLimit, http.StatusBadRequest, ShapeRoute},
	MsgQueryComplexity:   {"limit-query-complexity", KindLimit, http.StatusBadRequest, ShapeRoute},
	MsgPlanTime:          {"limit-plan-time", KindLimit, http.StatusBadRequest, ShapeRoute},
	MsgResponseTooLarge:  {"limit-response-size", KindLimit, http.StatusInternalServerError, ShapeRoute},
	MsgNotFound:          {"not-found", KindRoute, http.StatusNotFound, ShapeHTTPError},
	MsgMethodNotAllowed:  {"method-not-allowed", KindRoute, http.StatusMethodNotAllowed, ShapeBodyless},
	MsgTailNotWebSocket:  {"tail-not-websocket", KindRoute, http.StatusBadRequest, ShapeHTTPError},
	MsgQueueFull:         {"queue-full", KindQueueFull, http.StatusTooManyRequests, ShapeRoute},
	MsgCanceled:          {"canceled", KindCanceled, StatusClientClosedRequest, ShapeRoute},
	MsgDeadline:          {"deadline", KindDeadline, http.StatusGatewayTimeout, ShapeRoute},
	MsgBackendMemory:     {"backend-memory-limit", KindBackendFailed, http.StatusBadGateway, ShapeRoute},
	MsgBackendFailed:     {"backend-failed", KindBackendFailed, http.StatusInternalServerError, ShapeRoute},
	MsgInternal:          {"internal", KindInternal, http.StatusInternalServerError, ShapeRoute},
	MsgWriteNotSupported: {"write-not-supported", KindRoute, http.StatusMethodNotAllowed, ShapeHTTPError},
	MsgNoOrgID:           {"no-org-id", KindRoute, http.StatusUnauthorized, ShapeHTTPError},

	MsgDeleteQueryNotSet:        {"delete-query-not-set", KindParam, http.StatusBadRequest, ShapeHTTPError},
	MsgDeleteQueryInvalid:       {"delete-query-invalid", KindParam, http.StatusBadRequest, ShapeHTTPError},
	MsgDeleteStartNotSet:        {"delete-start-not-set", KindParam, http.StatusBadRequest, ShapeHTTPError},
	MsgDeleteTimeInvalid:        {"delete-time-invalid", KindParam, http.StatusBadRequest, ShapeHTTPError},
	MsgDeleteStartNotBeforeEnd:  {"delete-start-not-before-end", KindParam, http.StatusBadRequest, ShapeHTTPError},
	MsgDeleteEndInFuture:        {"delete-end-in-future", KindParam, http.StatusBadRequest, ShapeHTTPError},
	MsgDeleteMaxIntervalInvalid: {"delete-max-interval-invalid", KindParam, http.StatusBadRequest, ShapeHTTPError},
	MsgDeleteMaxIntervalTooLong: {"delete-max-interval-too-long", KindParam, http.StatusBadRequest, ShapeHTTPError},
	MsgDeleteRequestNotFound:    {"delete-request-not-found", KindRoute, http.StatusNotFound, ShapeHTTPError},
	MsgUnauthorized:             {"unauthorized", KindRoute, http.StatusUnauthorized, ShapeHTTPError},
}

// ID is the message's stable name.
func (m Msg) ID() string {
	if m < msgCount {
		return messages[m].id
	}
	return messages[msgNone].id
}

// Loki's fixed texts.
const (
	textCanceled      = "the request was cancelled by the client"
	textDeadline      = "request timed out, decrease the duration of the request or add more label matchers (prefer exact match over regex match) to reduce the amount of data processed"
	textQueueFull     = "too many outstanding requests"
	textBackendMemory = "Backend query exceeded its memory limit"
	textInternal      = "Internal Server Error"
	textWriteBlocked  = "write operations are not supported, this is a read-only proxy"
	textNotFound      = "404 page not found"
	textTailNotWS     = "Bad Request"
	textInstantLog    = "log queries are not supported as an instant query type, please change your query to a range query type"
	textOnlyMatchers  = "only label matchers are supported"
	textOnlySelector  = "only log selector is supported"
	textStepNotPos    = "zero or negative query resolution step widths are not accepted. Try a positive integer"
	textTooManyPoints = "exceeded maximum resolution of 11,000 points per time series. Try increasing the value of the step parameter"
	textEndNotAfter   = "end timestamp must not be before or equal to start time"
	textLimitNotPos   = "limit must be a positive value"
	textIntervalNeg   = "interval must be >= 0"
	textAggregateBy   = "invalid aggregation option"
	textSemicolon     = "invalid semicolon separator in query"
	textPostTooLarge  = "http: POST too large"
	textPlanTime      = "query planning took longer than the limit"
	textUnauthorized  = "unauthorized"
	textLimitReached  = "limit reached while evaluating the query"
	textSeriesLimit   = "reached for a single query; consider reducing query cardinality by adding more specific stream selectors, reducing the time range, or aggregating results with functions like sum(), count() or topk()"
)

// Parse is a LogQL parse error at a position, as the parser reports it at
// the failing token: "parse error at line L, col C: detail". Line and col 0
// is an error with no position: "parse error : detail". detail is the
// parser's own message for the token (for example "syntax error: unexpected
// $end"), built where the parser fails.
func Parse(line, col int, detail string) *Error {
	if line == 0 && col == 0 {
		return newError(MsgParse, "parse error : "+detail, nil)
	}
	var b strings.Builder
	b.Grow(len("parse error at line , col : ") + 8 + len(detail))
	b.WriteString("parse error at line ")
	b.WriteString(strconv.Itoa(line))
	b.WriteString(", col ")
	b.WriteString(strconv.Itoa(col))
	b.WriteString(": ")
	b.WriteString(detail)
	return newError(MsgParse, b.String(), nil)
}

// ParserMessage is a parse error the LogQL parser has already rendered in
// Loki's words at the failing token (internal/logql's ParseError). It keeps
// the parser's text as it is; it is the bridge until the parser hands over
// the position and the detail apart. Only the parser's own message may be
// passed: never another error's text.
func ParserMessage(rendered string) *Error {
	return newError(MsgParse, rendered, nil)
}

// InputTooLong is a query longer than the parser accepts.
func InputTooLong(size, limit int) *Error {
	return newError(MsgInputTooLong, "parse error : input size too long ("+strconv.Itoa(size)+" > "+strconv.Itoa(limit)+")", nil)
}

// ParamNumber is a request parameter Loki failed to read as a number: name
// is the parameter, err the standard library's error for the raw value
// (strconv.ParseInt for start, end and since's number forms).
func ParamNumber(name string, err *strconv.NumError) *Error {
	return newError(MsgParamNumber, "could not parse '"+name+"' parameter: "+err.Error(), nil)
}

// ParamDuration is a parameter Loki failed to read as a duration (since).
func ParamDuration(name, raw string) *Error {
	return newError(MsgParamDuration, "could not parse '"+name+"' parameter: not a valid duration string: "+strconv.Quote(raw), nil)
}

// Number is the standard library's error for a raw number alone, as Loki
// answers a bad limit (strconv.Atoi) or the time of an instant query
// (strconv.ParseInt).
func Number(err *strconv.NumError) *Error {
	return newError(MsgNumber, err.Error(), nil)
}

// StepDuration is a step that is neither a number nor a duration.
func StepDuration(raw string) *Error {
	return newError(MsgStepDuration, "cannot parse "+strconv.Quote(raw)+" to a valid duration", nil)
}

// StepOverflow is a step in seconds too large for int64 nanoseconds.
func StepOverflow(raw string) *Error {
	return newError(MsgStepOverflow, "cannot parse "+strconv.Quote(raw)+" to a valid duration. It overflows int64", nil)
}

// StepNotPositive is a zero or negative step.
func StepNotPositive() *Error { return newError(MsgStepNotPositive, textStepNotPos, nil) }

// TooManyPoints is a range and step that give more than 11,000 points.
func TooManyPoints() *Error { return newError(MsgTooManyPoints, textTooManyPoints, nil) }

// EndBeforeStart is an end before or equal to the start.
func EndBeforeStart() *Error { return newError(MsgEndBeforeStart, textEndNotAfter, nil) }

// LimitNotPositive is a zero or negative limit.
func LimitNotPositive() *Error { return newError(MsgLimitNotPositive, textLimitNotPos, nil) }

// Direction is a direction other than forward or backward; raw is as sent.
func Direction(raw string) *Error {
	return newError(MsgDirection, "invalid direction '"+raw+"'", nil)
}

// IntervalNegative is a negative interval.
func IntervalNegative() *Error { return newError(MsgIntervalNegative, textIntervalNeg, nil) }

// AggregateBy is an aggregateBy other than series or labels.
func AggregateBy() *Error { return newError(MsgAggregateBy, textAggregateBy, nil) }

// DelayFor is a tail delay_for above limit seconds.
func DelayFor(limit int) *Error {
	return newError(MsgDelayFor, "delay_for can't be greater than "+strconv.Itoa(limit), nil)
}

// InstantLogQuery is a log query sent to the instant query endpoint.
func InstantLogQuery() *Error { return newError(MsgInstantLogQuery, textInstantLog, nil) }

// OnlyLabelMatchers is a metadata endpoint given more than a stream selector.
func OnlyLabelMatchers() *Error { return newError(MsgOnlyLabelMatchers, textOnlyMatchers, nil) }

// OnlyLogSelector is detected_fields given something other than a log query.
func OnlyLogSelector() *Error { return newError(MsgOnlyLogSelector, textOnlySelector, nil) }

// URLEscape is a query string with an invalid percent escape: err is the
// standard library's error for it.
func URLEscape(err url.EscapeError) *Error {
	return newError(MsgURLEscape, err.Error(), nil)
}

// Semicolon is a query string holding a semicolon.
func Semicolon() *Error { return newError(MsgSemicolon, textSemicolon, nil) }

// PostTooLarge is a form body over 10 MB.
func PostTooLarge() *Error { return newError(MsgPostTooLarge, textPostTooLarge, nil) }

// QueryLength is a range longer than max_query_length: length as a Go
// duration, limit as a Prometheus duration.
func QueryLength(length, limit time.Duration) *Error {
	return newError(MsgQueryLength, "the query time range exceeds the limit (query length: "+length.String()+", limit: "+FormatDuration(limit)+")", nil)
}

// Lookback is a range wholly before now minus max_query_lookback.
func Lookback(limit time.Duration) *Error {
	return newError(MsgLookback, "this data is no longer available, it is past now - max_query_lookback ("+FormatDuration(limit)+")", nil)
}

// SeriesLimitOf is SeriesLimit for the proxy's own limit: flag is the proxy
// flag that sets it, set to limit, and cause says what was counted, both for the
// log line only. It builds the error in one allocation.
func SeriesLimitOf(flag string, limit int, cause error) *Error {
	e := SeriesLimit(limit)
	e.limitFlag, e.limitValue, e.cause = flag, int64(limit), cause
	return e
}

// SeriesLimit is a metric query over max_query_series.
func SeriesLimit(limit int) *Error {
	return newError(MsgSeriesLimit, "maximum number of series ("+strconv.Itoa(limit)+") "+textSeriesLimit, nil)
}

// IndexSeriesLimit is the volume endpoints' series limit, which Loki answers
// with 500.
func IndexSeriesLimit(limit int) *Error {
	return newError(MsgIndexSeriesLimit, "rpc error: code = Unknown desc = the query hit the max number of series limit (limit: "+strconv.Itoa(limit)+" series)", nil)
}

// LimitReached is a query that went over a limit of its own evaluation: the
// class of Loki's query limits, answered 400 with its fixed text. flag
// is the proxy flag that sets the limit and value its setting, for the log
// line only; cause says what was counted, for the log line only.
func LimitReached(flag string, value int64, cause error) *Error {
	e := newError(MsgLimitReached, textLimitReached, cause)
	e.limitFlag, e.limitValue = flag, value
	return e
}

// QueryTooComplex is a query whose size is over an operator limit: nesting says the measure is the nesting depth, not
// the node count. Loki has no such limit, so the text is the proxy's own and neutral: it carries no number. limit and
// flag (the proxy flag that sets the limit) and cause (which says how large the query is) are for the log line only.
func QueryTooComplex(nesting bool, limit int, flag string, cause error) *Error {
	text := "query too complex: too many nodes"
	if nesting {
		text = "query too complex: nesting too deep"
	}
	e := newError(MsgQueryComplexity, text, cause)
	e.limitFlag, e.limitValue = flag, int64(limit)
	return e
}

// PlanTimeExceeded is a query whose planning (parse, validation and lowering) took longer than the operator's
// budget. Loki has no such limit, so the text is the proxy's own; flag and limit (nanoseconds) are for the log line
// only, cause says which step noticed it.
func PlanTimeExceeded(flag string, limit int64, cause error) *Error {
	e := newError(MsgPlanTime, textPlanTime, cause)
	e.limitFlag, e.limitValue = flag, limit
	return e
}

// ResponseTooLarge is a response above the message size a component accepts,
// as Loki's querier answers one over its gRPC message limit: 500 with the
// ResourceExhausted text. read is the size seen when the read stopped (at
// least limit+1 bytes), limit the bound; flag is the proxy flag that sets it
// and cause says what was too large, both for the log line only.
func ResponseTooLarge(flag string, read, limit int64, cause error) *Error {
	size, bound := strconv.FormatInt(read, 10), strconv.FormatInt(limit, 10)
	e := newError(MsgResponseTooLarge, "rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max ("+size+" vs. "+bound+")", cause)
	e.limitFlag, e.limitValue = flag, limit
	return e
}

// SeriesResponseTooLarge is a /series answer above the message size the
// proxy is told to accept, in the words Loki 3.7.10's ingester path uses for
// it: the ResourceExhausted text without the "grpc: " prefix of the server's
// own send check. read is the size when the proxy stopped (above limit).
func SeriesResponseTooLarge(flag string, read, limit int64, cause error) *Error {
	size, bound := strconv.FormatInt(read, 10), strconv.FormatInt(limit, 10)
	e := newError(MsgResponseTooLarge, "rpc error: code = ResourceExhausted desc = trying to send message larger than max ("+size+" vs. "+bound+")", cause)
	e.limitFlag, e.limitValue = flag, limit
	return e
}

// NotFound is an unknown path, as Loki's router answers it.
func NotFound() *Error { return newError(MsgNotFound, textNotFound, nil) }

// MethodNotAllowed is a method the route does not serve: the status alone.
func MethodNotAllowed() *Error { return newError(MsgMethodNotAllowed, "", nil) }

// TailNotWebSocket is a tail request that is not a websocket upgrade.
func TailNotWebSocket() *Error { return newError(MsgTailNotWebSocket, textTailNotWS, nil) }

// WriteNotSupported is a push to the proxy, which only reads. Loki's own push
// answers (204, or 400 for a body it cannot read) have no read-only
// counterpart, so the proxy answers the status of a method the route does not
// serve, in the shape Loki writes its push errors in (http.Error's), and says
// why.
func WriteNotSupported() *Error { return newError(MsgWriteNotSupported, textWriteBlocked, nil) }

// QueueFull is a request the query queue has no room for; cause says which
// queue, for the log.
func QueueFull(cause error) *Error { return newError(MsgQueueFull, textQueueFull, cause) }

// QueueFullAt is QueueFull for one of the proxy's own queues and rate limits:
// flag is the proxy flag that sets the limit, set to value, for the log line
// only. It builds the error in one allocation.
func QueueFullAt(flag string, value int64, cause error) *Error {
	e := newError(MsgQueueFull, textQueueFull, cause)
	e.limitFlag, e.limitValue = flag, value
	return e
}

// Canceled is a request its client cancelled.
func Canceled(cause error) *Error { return newError(MsgCanceled, textCanceled, cause) }

// Deadline is a request that ran out of time.
func Deadline(cause error) *Error { return newError(MsgDeadline, textDeadline, cause) }

// BackendMemoryLimit preserves the gateway status without exposing the pipe or its budget.
func BackendMemoryLimit(cause error) *Error {
	return newError(MsgBackendMemory, textBackendMemory, cause)
}

// BackendFailed is a failed storage call: cause is the backend's failure,
// for the log only.
func BackendFailed(cause error) *Error { return newError(MsgBackendFailed, textInternal, cause) }

// LiteralEvaluation reproduces the fixed frontend response, including the
// final space. No query, backend diagnostic or runtime type is interpolated.
func LiteralEvaluation() *Error {
	return newError(MsgLiteralEvaluation, "unexpected expr type (*syntax.LiteralExpr) for Evaluator type (*logql.DefaultEvaluator) ", nil)
}

// Internal is a failure of the proxy's own work on a request.
func Internal(cause error) *Error { return newError(MsgInternal, textInternal, cause) }

// FormatDuration writes d as a Prometheus duration, the form Loki prints
// its configured limits in: units from years to milliseconds, years and
// weeks only when they divide d exactly (90d, not 12w6d), "0s" for zero.
func FormatDuration(d time.Duration) string {
	ms := int64(d / time.Millisecond)
	if ms == 0 {
		return "0s"
	}
	var b strings.Builder
	if ms < 0 {
		b.WriteByte('-')
		ms = -ms
	}
	for _, u := range durationUnits {
		if u.exact && ms%u.ms != 0 {
			continue
		}
		if v := ms / u.ms; v > 0 {
			b.WriteString(strconv.FormatInt(v, 10))
			b.WriteString(u.name)
			ms -= v * u.ms
		}
	}
	return b.String()
}

var durationUnits = [...]struct {
	name  string
	ms    int64
	exact bool
}{
	{"y", 1000 * 60 * 60 * 24 * 365, true},
	{"w", 1000 * 60 * 60 * 24 * 7, true},
	{"d", 1000 * 60 * 60 * 24, false},
	{"h", 1000 * 60 * 60, false},
	{"m", 1000 * 60, false},
	{"s", 1000, false},
	{"ms", 1, false},
}

// Loki's answers to its delete API (/loki/api/v1/delete), recorded from a Loki that serves it (rows r1700 and
// later of testdata/loki_error_answers.jsonl). A create request is checked in this order: the query (not set, then
// not a log query), the start (not set, then not unix seconds or RFC3339), the end, the start against the end, and
// for a query with a filter the max_interval.
const (
	textNoOrgID                 = "no org id"
	textDeleteQueryNotSet       = "query not set"
	textDeleteQueryInvalid      = "invalid query expression"
	textDeleteStartNotSet       = "start time not set"
	textDeleteTimeInvalidSuffix = " time: require unix seconds or RFC3339 format"
	textDeleteStartNotBeforeEnd = "start time can't be greater than or equal to end time"
	textDeleteEndInFuture       = "deletes in the future are not allowed"
	textDeleteMaxInterval       = "invalid max_interval: valid time units are 's', 'm', 'h'"
	textDeleteMaxIntervalLong   = "max_interval can't be greater than the interval to be deleted ("
	textDeleteNotFound          = "could not find delete request with given id"
)

// Unauthorized is a request the proxy's caller authentication refused: a
// missing, malformed or wrong credential, or a tenant the user is not pinned
// to. Every reason answers the same text, so the answer never tells a wrong
// password from an unknown user; cause (a reason, never a credential) is for
// the log line only.
func Unauthorized(cause error) *Error { return newError(MsgUnauthorized, textUnauthorized, cause) }

// NoOrgID is a request without the credential its route needs; cause says what was missing, for the log only.
func NoOrgID(cause error) *Error { return newError(MsgNoOrgID, textNoOrgID, cause) }

// DeleteQueryNotSet is a delete request without a query.
func DeleteQueryNotSet() *Error { return newError(MsgDeleteQueryNotSet, textDeleteQueryNotSet, nil) }

// DeleteQueryInvalid is a delete request whose query is not a log query.
func DeleteQueryInvalid(cause error) *Error {
	return newError(MsgDeleteQueryInvalid, textDeleteQueryInvalid, cause)
}

// DeleteStartNotSet is a delete request without a start.
func DeleteStartNotSet() *Error { return newError(MsgDeleteStartNotSet, textDeleteStartNotSet, nil) }

// DeleteTimeInvalid is a delete request whose start or end (param) is neither unix seconds nor RFC3339.
func DeleteTimeInvalid(param string) *Error {
	return newError(MsgDeleteTimeInvalid, "invalid "+param+textDeleteTimeInvalidSuffix, nil)
}

// DeleteStartNotBeforeEnd is a delete request whose start is not before its end.
func DeleteStartNotBeforeEnd() *Error {
	return newError(MsgDeleteStartNotBeforeEnd, textDeleteStartNotBeforeEnd, nil)
}

// DeleteEndInFuture is a delete request whose end is after now.
func DeleteEndInFuture() *Error { return newError(MsgDeleteEndInFuture, textDeleteEndInFuture, nil) }

// DeleteMaxIntervalInvalid is a delete request with a filter whose max_interval is not a positive duration of
// seconds, minutes and hours.
func DeleteMaxIntervalInvalid() *Error {
	return newError(MsgDeleteMaxIntervalInvalid, textDeleteMaxInterval, nil)
}

// DeleteMaxIntervalTooLong is a delete request whose max_interval is longer than the interval it deletes,
// interval as Go prints a duration (1h0m0s).
func DeleteMaxIntervalTooLong(interval time.Duration) *Error {
	return newError(MsgDeleteMaxIntervalTooLong, textDeleteMaxIntervalLong+interval.String()+")", nil)
}

// DeleteRequestNotFound is a cancel of a delete request the tenant does not have.
func DeleteRequestNotFound() *Error {
	return newError(MsgDeleteRequestNotFound, textDeleteNotFound, nil)
}
