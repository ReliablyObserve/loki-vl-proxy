package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	gzip "github.com/klauspost/compress/gzip"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/textproto"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/klauspost/compress/zstd"
)

// gzipReaderPool reuses gzip decompression readers across VL responses to avoid
// per-response allocation. New is nil — Get returns nil until readers are returned.
var gzipReaderPool sync.Pool

// seriesKeysPool recycles the sorted-keys slice used per stream entry in handleSeries.
var seriesKeysPool = sync.Pool{New: func() interface{} { s := make([]string, 0, 16); return &s }}

// Pre-canonicalized VL request header names eliminate net/textproto.CanonicalMIMEHeaderKey
// allocations in applyBackendHeaders. Custom headers with non-canonical capitalisation
// (e.g. "VL" → "Vl") would allocate a new string on every Header.Set call otherwise.
var (
	hdrVLClientID         = textproto.CanonicalMIMEHeaderKey("X-Loki-VL-Client-ID")
	hdrVLClientSource     = textproto.CanonicalMIMEHeaderKey("X-Loki-VL-Client-Source")
	hdrVLGrafanaSurface   = textproto.CanonicalMIMEHeaderKey("X-Loki-VL-Grafana-Surface")
	hdrVLGrafanaVersion   = textproto.CanonicalMIMEHeaderKey("X-Loki-VL-Grafana-Version")
	hdrVLGrafanaRTFamily  = textproto.CanonicalMIMEHeaderKey("X-Loki-VL-Grafana-Runtime-Family")
	hdrVLDrilldownProfile = textproto.CanonicalMIMEHeaderKey("X-Loki-VL-Drilldown-Profile")
	hdrVLAuthUser         = textproto.CanonicalMIMEHeaderKey("X-Loki-VL-Auth-User")
	hdrVLAuthSource       = textproto.CanonicalMIMEHeaderKey("X-Loki-VL-Auth-Source")
	hdrAcceptEncoding     = textproto.CanonicalMIMEHeaderKey("Accept-Encoding")
)

// Pre-allocated single-element header value slices for static Accept-Encoding values.
// Reusing these avoids one []string{value} heap allocation per VL sub-request.
var (
	hdrValIdentity = []string{"identity"}
	hdrValGzip     = []string{"gzip"}
	hdrValZstd     = []string{"zstd"}
	hdrValZstdGzip = []string{"zstd, gzip"}
)

// lowercaseQueryKeywords writes the keywords of the query parameter in lower
// case, and removes its `#` comments and logfmt flags, before any handler reads
// it (the handlers answer `| logfmt --strict` as `| logfmt`). Loki's lexer
// is case-insensitive for keywords (SUM BY, TOPK(...), RATE(...), OFFSET) and
// skips comments; the translator and the handlers match the lower-case spelling
// and read the query text without comments. A query Loki accepts then gets its
// metric calls and parentheses in one spelling (logql.CanonicalSpelling): the
// handlers, the translation and the response key read `rate ({a="x"}[5m])`,
// `(rate({a="x"}[5m]))` and `vector (1)` as `rate({a="x"}[5m])` and `vector(1)`,
// as Loki does. A query Loki rejects keeps its spelling, so the validation answers
// Loki's error for the text as sent.
func (p *Proxy) lowercaseQueryKeywords(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if query := r.FormValue("query"); query != "" {
			text, err := p.requestTextUnderBudget(r, query, p.limits())
			if err != nil {
				p.failQueryLimit(w, r, err)
				return
			}
			if text != query {
				setRequestQuery(r, text)
				r = withSentParserFlags(r, query)
			}
		}
		if p.fieldValues != nil {
			p.translateRequestFieldValues(r)
		}
		next(w, r)
	}
}

// sentParserFlagsKey keys the query as sent, in the request's context, when the handler text left out its logfmt
// flags (`--strict`, `--keep-empty`): the keywords lower-cased and the comments removed, the flags kept. A route that
// reads a logfmt stage as Loki does takes them from the plan of this text (sentParserFlagsPlan); the response keys
// carry it (sentParserFlagsFence), so an answer read with the flags is never one read without them.
type sentParserFlagsKey struct{}

// withSentParserFlags is r with the query as sent (query) in its context when its handler text left out logfmt flags,
// r itself otherwise.
func withSentParserFlags(r *http.Request, query string) *http.Request {
	if !strings.Contains(query, "--") {
		return r
	}
	uncommented := logql.StripComments(query)
	if logql.StripParserFlags(uncommented) == uncommented {
		return r
	}
	flagged := logql.LowercaseKeywords(uncommented)
	if flagged == r.FormValue("query") {
		return r // the handler text kept the flags (templateRunsParserFlags)
	}
	return r.WithContext(context.WithValue(r.Context(), sentParserFlagsKey{}, flagged))
}

// sentParserFlagsText is the query as sent that withSentParserFlags keeps, "" when there is none.
func sentParserFlagsText(ctx context.Context) string {
	text, _ := ctx.Value(sentParserFlagsKey{}).(string)
	return text
}

// failQueryLimit answers a query over one of the complexity limits: the typed 400 through the error layer, counted
// as the route's 400.
func (p *Proxy) failQueryLimit(w http.ResponseWriter, r *http.Request, err error) {
	p.fail(w, r, err)
	p.metrics.RecordRequest(requestRouteMetaFromContext(r.Context()).endpoint, http.StatusBadRequest, 0)
}

// RequestQueryText is the query text the handlers read for a query sent as it is, under the default query length
// limit (lowercaseQueryKeywords): the corpus shadows hold the lowering to what the proxy serves for it.
func RequestQueryText(query string) string {
	return requestQueryText(query, defaultExecutionLimits().QueryLengthBytes)
}

// requestQueryText is the query as lowercaseQueryKeywords leaves it for the handlers, under the query length limit
// maxQueryBytes: a query over it keeps its spelling for the limit's error. It is memoised by the query as sent
// (requestTextCache, longQueryMemo for a long query), so a query seen before costs one lookup.
func requestQueryText(query string, maxQueryBytes int) string {
	text, _ := requestQueryTextWithin(query, maxQueryBytes, nil, nil, false)
	return text
}

// requestQueryTextWithin is requestQueryText that validates the keyword-lower-cased query under the request's
// planning budget (seg, with p its proxy) when it computes the text, and reports a trip: the text is then not
// memoised and nothing of the validation is stored. With no budget (nil) it is requestQueryText. all validates
// whatever the query's spelling (see handlerTextWithin).
func requestQueryTextWithin(query string, maxQueryBytes int, p *Proxy, seg *planSegment, all bool) (string, bool) {
	if queryLengthLimit(query, maxQueryBytes) != nil {
		return handlerTextWithin(query, maxQueryBytes, p, seg, all)
	}
	if len(query) > validationCacheMaxQueryBytes {
		if !longQuery(query) {
			return handlerTextWithin(query, maxQueryBytes, p, seg, all)
		}
		if v, ok := longQueryMemo.load(longRequestTextKey(query)); ok {
			return v.(string), false
		}
		text, tripped := handlerTextWithin(query, maxQueryBytes, p, seg, all)
		if !tripped {
			longQueryMemo.store(longRequestTextKey(query), longMemoCost(query, longMemoTextWeight), text, false)
		}
		return text, tripped
	}
	if v, ok := requestTextCache.Load(query); ok {
		if text, ok := v.(string); ok {
			return text, false
		}
	}
	text, tripped := handlerTextWithin(query, maxQueryBytes, p, seg, all)
	if tripped {
		return text, true
	}
	if requestTextCacheSize.Load() < requestTextCacheMaxSize {
		if _, loaded := requestTextCache.LoadOrStore(query, text); !loaded {
			requestTextCacheSize.Add(1)
		}
	}
	return text, false
}

// requestTextCache memoises requestQueryText by the query as sent, bounded as validationCache is (a deterministic
// function of a query no longer than validationCacheMaxQueryBytes and within the length limit).
var (
	requestTextCache     sync.Map
	requestTextCacheSize atomic.Int32
)

const requestTextCacheMaxSize = 1024

// handlerText is requestQueryText without the memo: keywords in lower case, no comments or logfmt flags, and for a
// metric query the validation accepts its calls and parentheses in one spelling (logql.CanonicalSpelling).
func handlerText(query string, maxQueryBytes int) string {
	text, _ := handlerTextWithin(query, maxQueryBytes, nil, nil, false)
	return text
}

// handlerTextWithin is handlerText that first validates the keyword-lower-cased query under the request's planning
// budget (seg, with p its proxy), ahead of the readers that would have run that validation, so the budget covers it
// and the cache holds exactly what they would have stored; it reports a trip. With no budget (nil) it is handlerText.
// Only a query the rewrite would validate anyway (a call or parentheses it may respell) is validated here, unless
// all is set (a route that reads a whole expression and has readers after this one that validate it): a selector
// route's query is left to its validators, so the budget adds no parse and no cache entry to their routes.
func handlerTextWithin(query string, maxQueryBytes int, p *Proxy, seg *planSegment, all bool) (string, bool) {
	uncommented := logql.StripComments(query)
	stripped := logql.StripParserFlags(uncommented)
	lower := logql.LowercaseKeywords(stripped)
	if queryLengthLimit(query, maxQueryBytes) != nil {
		return lower, false // Loki's length error for the text as sent
	}
	// Preserve flags when removing them would admit the mixed metric. This
	// hypothetical spelling must publish nothing: validation of the actual
	// handler text below can still exhaust the same request budget.
	if stripped != uncommented && strings.Contains(lower, "json") && strings.Contains(lower, "logfmt") {
		budget := budgetOf(seg)
		expr, msg, _, exhausted := validateQueryPhasesWithin(fenceVariablesResolved(lower), budget)
		keepFlags := msg == "" && containsMixedParserMetric(expr)
		if exhausted || msg == "" && budget != nil && budget.Exhausted() {
			return lower, true
		}
		if keepFlags {
			lower = logql.LowercaseKeywords(uncommented)
		}
	}
	// A logfmt stage the template evaluator runs keeps its flags: the evaluator reads them as Loki does.
	if flagged := logql.LowercaseKeywords(uncommented); stripped != uncommented && flagged != lower && templateRunsParserFlags(flagged) {
		lower = flagged
	}
	var validated queryValidation
	budgeted := false
	// A query too long for the cache is validated here only where the rewrite validates it anyway (below), so the
	// budget never adds a second parse of it; the route's validator counts the rest (validateQueryCtx).
	candidate := strings.IndexByte(lower, '(') >= 0 && logql.CanonicalSpellingCandidate(lower)
	if seg != nil && (candidate || all && len(lower) <= validationCacheMaxQueryBytes) {
		var exhausted bool
		if validated, exhausted = p.validateUnderBudget(lower, seg); exhausted {
			return lower, true
		}
		budgeted = true
	}
	if strings.IndexByte(lower, '(') < 0 {
		return lower, false // no call to respell
	}
	// The pre-check reads the bytes once; only a query it names is validated (memoised: the validation after the
	// rewrite reads that entry) and parsed for its spelling. A validation made under the budget is read, not made
	// again: a query too long for the cache would be parsed twice.
	if logql.CanonicalSpellingCandidate(lower) {
		if !budgeted {
			validated = cachedQueryValidation(lower)
		}
		if validated.msg == "" {
			return logql.CanonicalSpellingOfValid(lower), false
		}
	}
	return lower, false
}

// setRequestQuery replaces the query parameter of a parsed request wherever a
// handler reads it.
func setRequestQuery(r *http.Request, query string) {
	traceRewrite(r.Context(), r.Form.Get("query"), query)
	r.Form.Set("query", query)
	if r.PostForm.Has("query") {
		r.PostForm.Set("query", query)
	}
	if values := r.URL.Query(); values.Has("query") { // read again by the multi-tenant fan-out
		values.Set("query", query)
		r.URL.RawQuery = values.Encode()
	}
}

// validateQuery checks query string length and returns a sanitized version.
// It also rewrites queries that Loki accepts but VL would reject (e.g. phi>1).
func (p *Proxy) validateQuery(w http.ResponseWriter, query string, endpoint string) (string, bool) {
	return p.validateQueryCtx(context.Background(), w, query, endpoint)
}

// validateQueryCtx is validateQuery for a request: ctx carries its telemetry, so a validation this request has to
// make (a query the validation cache does not hold) counts toward its planning budget.
func (p *Proxy) validateQueryCtx(ctx context.Context, w http.ResponseWriter, query string, endpoint string) (string, bool) {
	if err := queryLengthLimit(query, p.limits().QueryLengthBytes); err != nil {
		p.writeErr(w, correlationOnly(ctx), err)
		p.metrics.RecordRequest(endpoint, http.StatusBadRequest, 0)
		return "", false
	}
	if err := p.lokiNameError(query); err != "" {
		p.writeErrorCtx(ctx, w, http.StatusBadRequest, truncateQueryError(err))
		p.metrics.RecordRequest(endpoint, http.StatusBadRequest, 0)
		return "", false
	}
	v, err := p.validateTimed(ctx, query)
	if err != nil {
		p.writeErr(w, ctx, err)
		p.metrics.RecordRequest(endpoint, http.StatusBadRequest, 0)
		return "", false
	}
	if v.msg != "" {
		if endpoint == "query" && v.buildLogQuery {
			// Loki refuses a log query on the instant route before it builds the query's pipeline.
			p.writeErr(w, correlationOnly(ctx), lokierr.InstantLogQuery())
			p.metrics.RecordRequest(endpoint, http.StatusBadRequest, 0)
			return "", false
		}
		p.writeErrorCtx(ctx, w, http.StatusBadRequest, truncateQueryError(v.msg))
		p.metrics.RecordRequest(endpoint, http.StatusBadRequest, 0)
		return "", false
	}
	// Clamp quantile_over_time phi > 1 to 1.0.
	// Loki allows phi > 1 (extrapolation beyond p100); VL rejects it with 422.
	// Clamping preserves the p100 value and keeps queries working.
	query = rewriteQuantilePhiGT1(query)
	return query, true
}

// quantileOverTimePhiRE extracts the phi literal from quantile_over_time(phi, ...).
var quantileOverTimePhiRE = regexp.MustCompile(`\bquantile_over_time\(\s*(-?[\d]+(?:\.[\d]+)?(?:e[+\-]?\d+)?)\s*,`)

// validationCache stores the result of ValidateLogQL for recently-seen query
// strings. Validation is deterministic (same input → same output), so caching
// is safe. The cache is bounded at validationCacheMaxSize entries to prevent
// unbounded growth from uniquely-parameterized queries.
const validationCacheMaxSize = 1024

// validationCacheMaxQueryBytes is the longest query whose validation result is
// cached; longer queries are validated on every request so the cache memory
// stays bounded by validationCacheMaxSize small entries.
const validationCacheMaxQueryBytes = 4096

var (
	validationCache     sync.Map
	validationCacheSize atomic.Int32
)

// validateLogQLSyntax validates LogQL syntax and semantics using the typed AST
// parser, returning a Loki-compatible error string or "" if valid.
// Results are cached by query string to avoid repeated AST allocations for
// identical queries (the common case in real workloads and benchmarks).
func validateLogQLSyntax(query string) string {
	return cachedQueryValidation(query).msg
}

// queryValidation is the validationCache entry of a raw query: Loki's error
// for it, or "" and whether it is a metric (sample) expression, which
// alignToStepMiddleware reads before the handler validates the same string, and
// the offsets and ranges of its range selectors (requestTimeBounds).
type queryValidation struct {
	msg string
	// tree is set when msg is a rejection of the typed tree's checks (queryplan.Validate), made after the
	// parser and its semantic pass accepted the query.
	tree bool
	// buildLogQuery is set when msg is the error of a pipeline stage Loki refuses to build in a log query: Loki
	// answers an instant log query with its query type error ahead of it.
	buildLogQuery bool
	sample        bool
	// answer says whether Loki answers the metric query without reading data: with no series whatever the data
	// (emptyWhateverTheData), or with 1 at every step (an absent_over_time over a zero range, absentEveryStep).
	answer dataFreeAnswer
	// logQuery is set for a valid log query, selector is set when it has no pipeline stage.
	logQuery, selector bool
	shift              queryShift
}

// cachedQueryValidation validates query once per distinct string: it parses
// and checks the query on a miss and stores the result (in validationCache while
// the query is at most validationCacheMaxQueryBytes long, in longQueryMemo when
// it is longer).
func cachedQueryValidation(query string) queryValidation {
	v, _ := cachedQueryValidationWithin(query, nil)
	return v
}

// cachedQueryValidationWithin is cachedQueryValidation under a planning budget (nil: none). When the budget runs
// out in the semantic pass (past the first 1,024 steps of the validation; a syntax error is still answered), in the
// walk of the tree or by the time the validation of an accepted query is complete, it reports exhausted
// and stores nothing: the verdict of a budget belongs to one request and one proxy, and the next request validates again.
// Only config-independent facts about the query enter validationCache, longQueryMemo and the plan memo.
func cachedQueryValidationWithin(query string, budget queryplan.Budget) (queryValidation, bool) {
	cacheable, long := len(query) <= validationCacheMaxQueryBytes, longQuery(query)
	if cacheable {
		if v, ok := validationCache.Load(query); ok {
			if cached, ok := v.(queryValidation); ok {
				return cached, false
			}
		}
	} else if long {
		if v, ok := longQueryMemo.load(longValidationKey(query)); ok {
			return v.(queryValidation), false
		}
	}
	expr, msg, phase, exhausted := validateQueryPhasesWithin(query, budget)
	// A rejection Loki makes is final, whatever the clock says: the query is answered with Loki's error, from the cache
	// as ever. The budget refuses only a query the validation accepts (or whose walk it cut short).
	if exhausted || msg == "" && budget != nil && budget.Exhausted() {
		return queryValidation{}, true
	}
	result := queryValidation{msg: msg, tree: phase == phaseTree, sample: msg == "" && isSampleExpr(expr)}
	if phase == phaseBuild {
		_, result.buildLogQuery = expr.(*logql.LogQuery)
		expr = nil
	}
	if msg == "" && expr != nil {
		result.shift = queryShiftOf(expr)
		if result.sample {
			result.answer = dataFreeAnswerOf(expr)
		}
		if lq, ok := expr.(*logql.LogQuery); ok {
			result.logQuery, result.selector = true, len(lq.Pipeline) == 0
		}
		if cacheable && !turnedAwayByStages(expr) && lowersParse(query) || long {
			// The translation plans the query: it reads this parse from the plan memo, as the handlers that read the
			// query's tree do (sharedLogQLExpr), and does not parse the query again. A long query's parse is kept
			// whatever reads it next.
			planMemoStore(query, &planMemoEntry{expr: expr})
		}
	}
	if cacheable {
		storeValidationResult(query, result)
	} else if long {
		longQueryMemo.store(longValidationKey(query), longMemoCost(query, longMemoTextWeight), result, false)
	}
	return result, false
}

// parsedLogQueryKey keys a parsed log query in validationCache, apart from its validation result.
type parsedLogQueryKey string

type parsedLogQueryResult struct {
	lq  *logql.LogQuery
	err error
}

// parsedLogQuery is a log query's AST, parsed once per distinct query string (kept as cachedQueryValidation keeps
// its result). The AST is shared between callers: they read it and never change it.
func parsedLogQuery(query string) (*logql.LogQuery, error) {
	cacheable, long := len(query) <= validationCacheMaxQueryBytes, longQuery(query)
	if cacheable {
		if v, ok := validationCache.Load(parsedLogQueryKey(query)); ok {
			if cached, ok := v.(parsedLogQueryResult); ok {
				return cached.lq, cached.err
			}
		}
	} else if long {
		if v, ok := longQueryMemo.load(parsedLogQueryKey(query)); ok {
			cached := v.(parsedLogQueryResult)
			return cached.lq, cached.err
		}
		if e, ok := planMemoLoad(query); ok {
			// The query's parse is in the plan memo (the validation keeps a long query's): logql.ParseLogQuery's
			// answer is read from it.
			if lq, ok := e.expr.(*logql.LogQuery); ok {
				return lq, nil
			}
			return nil, fmt.Errorf("logql: expression is not a log query: %T", e.expr)
		}
	}
	lq, err := parseLogQLQuery(noFlowCtx, query)
	if cacheable {
		storeValidationResult(parsedLogQueryKey(query), parsedLogQueryResult{lq: lq, err: err})
	} else if long {
		longQueryMemo.store(parsedLogQueryKey(query), longMemoCost(query, longMemoParseWeight),
			parsedLogQueryResult{lq: lq, err: err}, false)
	}
	return lq, err
}

// storeValidationResult adds a validation result while the cache is below
// validationCacheMaxSize entries.
func storeValidationResult(key any, result any) {
	if validationCacheSize.Load() < validationCacheMaxSize {
		if _, loaded := validationCache.LoadOrStore(key, result); !loaded {
			validationCacheSize.Add(1)
		}
	}
}

// rewriteQuantilePhiGT1 replaces phi > 1 in quantile_over_time() with 1.0.
// Loki allows phi > 1 (extrapolates beyond p100 using linear interpolation);
// VictoriaLogs rejects it with 422. Clamping to 1.0 returns the p100 value,
// which is the closest semantically valid result VL can produce.
func rewriteQuantilePhiGT1(query string) string {
	return quantileOverTimePhiRE.ReplaceAllStringFunc(query, func(match string) string {
		m := quantileOverTimePhiRE.FindStringSubmatch(match)
		if len(m) < 2 {
			return match
		}
		phi, err := strconv.ParseFloat(m[1], 64)
		if err != nil || phi <= 1 {
			return match
		}
		return strings.Replace(match, m[1], "1", 1)
	})
}

// RewriteQuantilePhiGT1 is the request rewrite validateQuery applies to every query before it is translated: a
// quantile_over_time with phi above 1 is clamped to 1. The query corpus pairs the plan with the translator on the
// text the handlers translate.
func RewriteQuantilePhiGT1(query string) string { return rewriteQuantilePhiGT1(query) }

// sanitizeLimit caps the limit parameter of a log query to the request tenant's
// max_entries_limit_per_query; 0 is unlimited, as in Loki. The request route has
// already given the limit a positive integer value (requestParamValidation
// rejects any other and withDefaultEntryLimit fills an absent one), so limitStr
// is always one.
func sanitizeLimit(limitStr string, maxLimit int) string {
	if n, _ := strconv.Atoi(limitStr); maxLimit > 0 && n > maxLimit {
		return strconv.Itoa(maxLimit)
	}
	return limitStr
}

func (p *Proxy) writeError(w http.ResponseWriter, code int, msg string) {
	p.writeErrorCauseCtx(requestLogContext(w), w, code, msg, nil)
}

// writeErrorCtx is writeError for a handler that holds the request's context: the log line carries the request id
// and trace context of the other lines of the request, also when w is a recorder that holds no request.
func (p *Proxy) writeErrorCtx(ctx context.Context, w http.ResponseWriter, code int, msg string) {
	p.writeErrorCauseCtx(ctx, w, code, msg, nil)
}

// writeErrorCause writes the error as Loki's query frontend does (see
// writeLokiErrorBody); cause, when set, is the full error behind msg and goes to
// the log line only.
func (p *Proxy) writeErrorCause(w http.ResponseWriter, code int, msg string, cause error) {
	p.writeErrorCauseCtx(requestLogContext(w), w, code, msg, cause)
}

// writeErrorCauseCtx is writeErrorCause with the request's context for the log line.
func (p *Proxy) writeErrorCauseCtx(ctx context.Context, w http.ResponseWriter, code int, msg string, cause error) {
	p.writeErrorShapedCtx(ctx, w, code, msg, cause, writeLokiErrorBody)
}

// errorShape writes an error body in the shape one Loki component uses.
type errorShape func(w http.ResponseWriter, code int, msg string)

// writeErrorShaped is writeErrorCause for a route where Loki answers errors in
// another shape than its query frontend does: the ruler's Prometheus JSON, and
// the http.Error text of the compactor and ruler.
func (p *Proxy) writeErrorShaped(w http.ResponseWriter, code int, msg string, cause error, shape errorShape) {
	p.writeErrorShapedCtx(requestLogContext(w), w, code, msg, cause, shape)
}

// writeErrorShapedCtx is writeErrorShaped with the request's context for the log line. The context only carries the
// request id and trace context to the line: the line's keys are the same as without it.
func (p *Proxy) writeErrorShapedCtx(logCtx context.Context, w http.ResponseWriter, code int, msg string, cause error, shape errorShape) {
	if logCtx == nil {
		logCtx = context.Background()
	}
	level := slog.LevelInfo
	switch {
	case code >= http.StatusInternalServerError:
		level = slog.LevelError
	case code >= http.StatusBadRequest:
		level = slog.LevelWarn
	}
	if p.log != nil && p.log.Enabled(logCtx, level) {
		attrs := []any{"code", code, "error", msg}
		if cause != nil {
			// The full error (VictoriaLogs' message, the transport error, the
			// flag of a proxy queue) is for operators only.
			attrs = append(attrs, "upstream_error", cause.Error())
		}
		p.log.Log(logCtx, level, "request error", attrs...)
	}
	shape(w, code, msg)
}

// writeErrShaped is writeErr in the shape of one Loki component.
func (p *Proxy) writeErrShaped(w http.ResponseWriter, ctx context.Context, err error, shape errorShape) int {
	return p.writeFailure(w, ctx, err, shape)
}

// fail answers a failed request as Loki does, in the body shape Loki uses on
// the request's route (routeErrorShapes), and returns the status written. It
// is the error layer's one writer: a *lokierr.Error is written as it is (its
// status, its text, its own shape for the messages Loki's router writes); any
// other error goes through lokiClientError, which answers Loki's text for the
// failure kinds the proxy types and Loki's fixed 500 for an error it does not
// know. The error's internal cause goes to the log line only.
func (p *Proxy) fail(w http.ResponseWriter, r *http.Request, err error) int {
	return p.writeFailure(w, r.Context(), err, routeErrorShape(r))
}

// writeFailure writes err in shape (unless err's message has a shape of its
// own) and logs it; it returns the status written.
func (p *Proxy) writeFailure(w http.ResponseWriter, ctx context.Context, err error, shape errorShape) int {
	noteTemplatePrefixError(ctx, err)
	var (
		status int
		text   string
		typed  *lokierr.Error
	)
	e, ok := lokierr.As(err)
	if !ok {
		// A plan defect is typed where VictoriaLogs' answer is classified and
		// answered here, so the error keeps VictoriaLogs' reason for the log
		// lines before this one.
		if defect, isDefect := asType[*planDefectError](err); isDefect {
			e, ok = planDefectAnswer(defect), true
		}
		// A shared backend read past its body limit is the size failure the proxy's own reads answer (Loki's
		// message-size answer), never an untyped 500.
		if big, isBig := asType[*mw.BodyTooLargeError](err); isBig {
			e, ok = lokierr.As(statsBodyOverBound(big.Limit))
		}
	}
	if ok && (ctx == nil || ctx.Err() == nil) {
		typed, status, text = e, p.failureStatus(e), e.Text()
		if own := e.Shape(); own != lokierr.ShapeRoute {
			shape = errorShapeWriter(own)
		}
		markOwnLimit(w.Header(), e)
	} else {
		// A request its client cancelled or that ran out of time is 499 or
		// 504 whatever error it ended with, typed or not.
		status, _, text = lokiClientError(ctx, err)
	}
	// A failure the step layer may answer at a coarser step is logged and held by it when it answers it after all
	// (step_adapt.go).
	if !holdStepFixable(ctx, err, typed, status, text) {
		p.noteFailureAnswered(ctx, status, text, err, typed)
	}
	shape(w, status, text)
	if rec, ok := w.(failureRecorder); ok {
		rec.recordFailure(err)
	}
	return status
}

// OwnLimitHeader is the response header of an answer refused by a limit only
// the proxy has (lokierr.Error.OwnLimit), always with the value "true": the
// answer is one Loki would give in full, so a gateway that keeps Loki behind
// the proxy can retry it there (error_page 400 on the header) and leave the
// status as Loki's. Loki never sends it, and it is sent whatever
// -own-limit-status is, so it carries no flag name: which limit refused the
// request stays in the request error log line. The body carries no hint
// either: Loki's text has none.
const OwnLimitHeader = "X-Loki-VL-Own-Limit"

// markOwnLimit sets OwnLimitHeader to "true" on h when e is a limit only the
// proxy has.
func markOwnLimit(h http.Header, e *lokierr.Error) {
	if e.OwnLimit() {
		h.Set(OwnLimitHeader, "true")
	}
}

// copyOwnLimitHeader carries OwnLimitHeader from the answer of an operand
// evaluated through the handlers (src) to the answer of the expression that
// replays its failure (dst): the status and the text are the operand's already.
func copyOwnLimitHeader(dst, src http.Header) {
	if v := src.Get(OwnLimitHeader); v != "" {
		dst.Set(OwnLimitHeader, v)
	}
}

// failureStatus is the status e is answered with: Loki's, or the operator's
// -own-limit-status for a limit of the proxy's own evaluation, which Loki has
// no counterpart for (lokierr.Error.OwnLimit). The text is the class's text
// either way, and the log line carries the limit's flag as before.
func (p *Proxy) failureStatus(e *lokierr.Error) int {
	if s := p.limitsRef().OwnLimitStatus; s != 0 && e.OwnLimit() {
		return s
	}
	return e.Status()
}

// noteFailureAnswered records a failure a client got, once per request: the request error line, the hold for the error
// cache, and, when a bound of the limits registry answered the request, loki_vl_proxy_limit_hits_total under the
// bound's flag (answeredLimitFlag). The error layer calls it as it writes the answer; the step layer calls it when it
// answers a failure it held after all (answerHeldFailure), so every route that answers a limit failure counts it here.
func (p *Proxy) noteFailureAnswered(ctx context.Context, status int, text string, err error, typed *lokierr.Error) {
	if ctx != nil && errors.Is(context.Cause(ctx), errCheckDecided) {
		return // the check decided the request's answer, then stopped the read this failure comes from
	}
	p.logRequestError(ctx, status, text, err, typed)
	recordFlightFailure(ctx, err, status, typed)
	if status == lokierr.StatusClientClosedRequest || status == http.StatusGatewayTimeout {
		return // the client went away or the request ran out of time: no bound answered it
	}
	if flag := answeredLimitFlag(err, typed); flag != "" {
		p.metrics.RecordLimitHit(strings.TrimPrefix(flag, "-"), limitspec.Answered.String())
	}
}

// failureRecorder is a writer that keeps the error behind the answer written
// to it, for callers that decide on the failure's type (errors.Is) and never on
// the client text.
type failureRecorder interface{ recordFailure(err error) }

// logRequestError writes the error layer's log line: the status and client
// text, the internal error behind them, the message and kind of a typed
// error, the route, and the flag of a limit whose Loki text names none.
func (p *Proxy) logRequestError(ctx context.Context, status int, text string, err error, typed *lokierr.Error) {
	// A plan defect is counted whether or not the line is written.
	defectRoute, defectHash, defect := p.notePlanDefect(ctx, err)
	level := slog.LevelInfo
	switch {
	case status >= http.StatusInternalServerError:
		level = slog.LevelError
	case status >= http.StatusBadRequest:
		level = slog.LevelWarn
	}
	if p.log == nil || !p.log.Enabled(context.Background(), level) {
		return
	}
	// slog.Attr values carry no interface boxing, and the buffer holds every field
	// the line can carry: the line costs no allocation of its own.
	var buf [18]slog.Attr
	attrs := append(buf[:0], slog.Int("code", status), slog.String("error", text))
	cause := err
	if typed != nil {
		attrs = append(attrs, slog.String("kind", typed.Kind().String()), slog.String("msg_id", typed.Msg().ID()))
		cause = typed.Cause()
		if construct := constructOf(cause); construct != "" {
			// A query Loki accepts that the proxy cannot serve yet: which construct, for the operator.
			attrs = append(attrs, slog.String("construct", construct))
		}
	}
	if defect {
		// VictoriaLogs refused what the proxy wrote: which route and which LogsQL, for the operator.
		attrs = planDefectAttrs(attrs, defectRoute, defectHash)
	}
	if cause != nil {
		// The full error (VictoriaLogs' message, the transport error, the
		// flag of a proxy queue) is for operators only.
		attrs = append(attrs, slog.String("upstream_error", cause.Error()))
	}
	if typed != nil {
		if flag, value, ok := typed.Limit(); ok {
			// Loki's text carries no operator hint; the log says which flag
			// sets the limit that rejected this request.
			attrs = append(attrs, slog.String("limit_flag", flag))
			if value > 0 {
				attrs = append(attrs, slog.Int64("limit_value", value))
			}
		}
	}
	if ctx != nil {
		if meta := requestRouteMetaFromContext(ctx); meta.endpoint != "" {
			attrs = append(attrs, slog.String("endpoint", meta.endpoint), slog.String("route", meta.route))
		}
	}
	// The step and bucket grid of a range metric read: which step sized a read that passed its bound.
	attrs = readGridAttrs(ctx, attrs)
	logCtx := ctx
	if logCtx == nil {
		logCtx = context.Background()
	}
	// The request's context, so the line carries the request id with the other lines of the request.
	p.log.LogAttrs(logCtx, level, "request error", attrs...)
}

// routeErrorShapes is the body shape Loki answers errors in, per route (the
// endpoint name the route registers with). A route that is not listed answers
// as Loki's query frontend does (writeLokiErrorBody).
var routeErrorShapes = map[string]lokierr.Shape{
	// format_query answers a query it cannot parse as JSON.
	"format_query": lokierr.ShapeFormatQuery,
	// The ruler's legacy YAML views answer with http.Error, its Prometheus
	// views with the Prometheus JSON.
	"rules":             lokierr.ShapeHTTPError,
	"rules_nested":      lokierr.ShapeHTTPError,
	"rules_prom":        lokierr.ShapeHTTPError,
	"rules_prom_nested": lokierr.ShapeHTTPError,
	"rules_prometheus":  lokierr.ShapeRulerJSON,
	"alerts":            lokierr.ShapeAlertsJSON,
	"alerts_prom":       lokierr.ShapeAlertsJSON,
	"alerts_prometheus": lokierr.ShapeAlertsJSON,
	// The compactor's delete API and the tenant limits view answer with
	// http.Error.
	"delete":        lokierr.ShapeHTTPError,
	"tenant_limits": lokierr.ShapeHTTPError,
}

// routeErrorShape is the error body shape of r's route.
func routeErrorShape(r *http.Request) errorShape {
	return endpointErrorShape(requestRouteMetaFromContext(r.Context()).endpoint)
}

// endpointErrorShape is the error body shape of the route registered under
// endpoint.
func endpointErrorShape(endpoint string) errorShape {
	if shape, ok := routeErrorShapes[endpoint]; ok {
		return errorShapeWriter(shape)
	}
	return writeLokiErrorBody
}

// errorShapeWriter writes the body shape s.
func errorShapeWriter(s lokierr.Shape) errorShape {
	switch s {
	case lokierr.ShapeHTTPError:
		return writeLokiHTTPError
	case lokierr.ShapeBodyless:
		return writeBodylessShape
	case lokierr.ShapeFormatQuery:
		return writeLokiFormatQueryError
	case lokierr.ShapeRulerJSON:
		return writeLokiRulerError
	case lokierr.ShapeAlertsJSON:
		return writeLokiAlertsError
	}
	return writeLokiErrorBody
}

// writeBodylessShape is writeBodylessError as an errorShape: the message is
// not written.
func writeBodylessShape(w http.ResponseWriter, code int, _ string) {
	writeBodylessError(w, code)
}

// writeLokiFormatQueryError answers format_query's parse failure as Loki
// does (recorded from Loki 3.7.9): application/json; charset=utf-8, no
// nosniff, {"status":"invalid-query","error":<message>} and a newline.
func writeLokiFormatQueryError(w http.ResponseWriter, code int, msg string) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	_ = enc.Encode(struct {
		Status string `json:"status"`
		Error  string `json:"error"`
	}{"invalid-query", msg})
	w.Header().Del("X-Content-Type-Options")
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_, _ = w.Write(b.Bytes())
}

// writeLokiErrorBody answers an error as Loki's query frontend does
// (recorded answers: internal/lokierr/testdata/loki_error_answers.jsonl): the status, text/plain, nosniff
// and the message alone, with no JSON envelope, no errorType and no trailing
// newline. Grafana's Loki datasource reads that text as it is. The text is valid UTF-8 as Loki's is:
// every byte that is not part of a UTF-8 character (a regexp of a query that
// holds one quotes it) is written as U+FFFD.
func writeLokiErrorBody(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(code)
	_, _ = io.WriteString(w, validUTF8Text(msg))
}

// validUTF8Text is s with each byte that is not part of a UTF-8 character
// replaced by U+FFFD, one per byte (strings.ToValidUTF8 would write one per run).
func validUTF8Text(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 8)
	for _, r := range s {
		b.WriteRune(r)
	}
	return b.String()
}

// writeBodylessError answers as gorilla/mux does for an unregistered method:
// the status alone, with no body and no Content-Type or nosniff. The
// middleware presets both headers, so they are removed (and not re-added at
// write time).
func writeBodylessError(w http.ResponseWriter, code int) {
	w.Header().Del("Content-Type")
	w.Header().Del("X-Content-Type-Options")
	w.WriteHeader(code)
}

// setReplayContentType sets the Content-Type of a replayed buffered answer:
// JSON for a result, Loki's error shape for a failure (the buffered body is the
// error layer's text, which must not be relabelled as JSON).
func setReplayContentType(w http.ResponseWriter, code int) {
	if code >= http.StatusBadRequest {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		return
	}
	w.Header().Set("Content-Type", "application/json")
}

// writeReplayBody writes a replayed buffered answer: setReplayContentType's content types, set as constants right
// where the body is written (so one function holds the type and the write), the status when it has one, then the body.
func writeReplayBody(w http.ResponseWriter, code int, body []byte) {
	if code >= http.StatusBadRequest {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
	} else {
		w.Header().Set("Content-Type", "application/json")
	}
	if code != 0 {
		w.WriteHeader(code)
	}
	_, _ = w.Write(body)
}

// writeLokiHTTPError answers like Go's http.Error, which Loki's compactor
// (delete API) and ruler (rule group API) use: text/plain, nosniff and the
// message followed by a newline.
func writeLokiHTTPError(w http.ResponseWriter, code int, msg string) {
	w.Header().Del("Content-Length")
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(code)
	_, _ = io.WriteString(w, msg+"\n")
}

// writeLokiRulerError answers a Prometheus-compatible rules request as Loki's
// ruler does (registry semantics/ruler-store-failure-status): the JSON
// {"status","data","errorType","error"} in that order. PrometheusRules sets no
// Content-Type, so Go sniffs text/plain from the body. The ruler's
// only failure classes are an invalid request (400, bad_data) and
// a server error (500, server_error), so any other status is 500.
func writeLokiRulerError(w http.ResponseWriter, code int, msg string) {
	writeLokiRulerJSON(w, code, msg, "text/plain; charset=utf-8")
}

// writeLokiAlertsError is writeLokiRulerError for PrometheusAlerts, which sets
// Content-Type: application/json before it asks for the rules, so a failure
// after that keeps it.
func writeLokiAlertsError(w http.ResponseWriter, code int, msg string) {
	writeLokiRulerJSON(w, code, msg, "application/json")
}

func writeLokiRulerJSON(w http.ResponseWriter, code int, msg, contentType string) {
	errorType := "server_error"
	if code == http.StatusBadRequest {
		errorType = "bad_data"
	} else {
		code = http.StatusInternalServerError
	}
	body, err := json.Marshal(struct {
		Status    string      `json:"status"`
		Data      interface{} `json:"data"`
		ErrorType string      `json:"errorType"`
		Error     string      `json:"error"`
	}{"error", nil, errorType, msg})
	if err != nil {
		writeLokiHTTPError(w, http.StatusInternalServerError, lokiErrInternal)
		return
	}
	// Loki's ruler writes no X-Content-Type-Options here; the middleware
	// presets it, so it is removed (and not re-added at write time).
	w.Header().Del("X-Content-Type-Options")
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(code)
	_, _ = w.Write(body)
}

// statusFromUpstreamErr classifies a failed backend call (or the proxy work
// on its answer) into Loki's status set: a cancellation is 499,
// a deadline 504, a rejected query or a Loki limit 400, a full queue 429, a fixed
// pipe memory refusal through a gateway 502, and other failures 500. The status
// is also the one recorded in upstream metrics and logs (upstreamErrorStatus).
//
// A query VictoriaLogs rejects is not one of the 400s: the proxy validated it
// as Loki does before it wrote the LogsQL, so the rejection is the proxy's own
// defect (planDefect), answered as Loki answers a failed backend call.
func statusFromUpstreamErr(err error) int {
	// A VictoriaLogs body that failed after its headers: Loki's 504 when the
	// query ran out of time, a failed backend call otherwise.
	var aborted *vlResponseAbortedError
	if errors.As(err, &aborted) {
		if aborted.timedOut {
			return http.StatusGatewayTimeout
		}
		return http.StatusInternalServerError
	}
	// The error registry owns the status for limits, queue pressure and a fixed memory refusal.
	if typed, ok := lokierr.As(err); ok && (typed.Kind() == lokierr.KindLimit ||
		typed.Kind() == lokierr.KindQueueFull || typed.Msg() == lokierr.MsgBackendMemory) {
		return typed.Status()
	}
	if isTranslatorParseError(err) || isOrderedJSONPipelineError(err) {
		return http.StatusBadRequest
	}
	// A refusal of what the proxy wrote is a plan defect: Loki's failed-backend
	// 500, decided here without the checks below (it is none of them).
	if statusErr, ok := asType[*upstreamStatusError](err); ok && statusErr.class == vlErrorQueryRejected {
		return http.StatusInternalServerError
	}
	if isUpstreamQueueFull(err) {
		return http.StatusTooManyRequests
	}
	var matchingErr vectorMatchError
	if errors.As(err, &matchingErr) {
		return http.StatusInternalServerError
	}
	if err == nil {
		return http.StatusInternalServerError
	}
	if isCanceledErr(err) {
		return 499
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return http.StatusGatewayTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return http.StatusGatewayTimeout
	}
	// A 504 from the backend or the gateway in front of it says the call ran
	// out of time, and VictoriaLogs' own deadline is a kind it reports in its
	// message with a 503: both are Loki's deadline answer.
	var statusErr *upstreamStatusError
	if errors.As(err, &statusErr) && (statusErr.class == vlErrorDeadline || statusErr.status == http.StatusGatewayTimeout) {
		return http.StatusGatewayTimeout
	}
	// Everything else, an open circuit breaker and a guard rejection included,
	// is a failed backend call.
	return http.StatusInternalServerError
}

// Loki's fixed client texts.
const (
	lokiErrClientCanceled = "the request was cancelled by the client"
	// Loki returns a failed storage call's own error text and
	// has no fixed constant for it; the proxy never forwards the backend's
	// text, so it answers the status line's reason phrase.
	lokiErrInternal = "Internal Server Error"
)

// proxyLimitMarker ends the operator wording of a proxy limit that names its
// flag ("...; narrow the query or increase -<flag>"). The wording is the log
// line's, never a client's text, and no code reads it back.
const proxyLimitMarker = "; narrow the query or increase -"

// lokiClientError is the proxy's ClientHTTPStatusAndError: the status,
// errorType and text a client sees for a failed request, with nothing of the
// backend in it (no VictoriaLogs status, body, LogsQL, host:port or Go error).
// The request context is checked first, as upstreamErrorStatus does: a call
// aborted by the client or by the request deadline is 499 or 504 whatever the
// transport returned.
func lokiClientError(ctx context.Context, err error) (status int, errorType, text string) {
	status = upstreamErrorStatus(ctx, err)
	return status, lokiErrorType(status), lokiClientText(status, err)
}

// lokiClientText is the client text for err answered with status. Only texts
// the proxy itself wrote in Loki's words pass through; every other error gets
// Loki's fixed text for its status.
func lokiClientText(status int, err error) string {
	switch status {
	case 499:
		return lokiErrClientCanceled
	case http.StatusGatewayTimeout:
		return lokiErrDeadlineExceeded
	case http.StatusTooManyRequests:
		return lokiTooManyOutstandingRequests
	}
	if err == nil {
		return lokiErrInternal
	}
	// A typed error (a proxy limit, a full queue) answers its own text.
	if typed, ok := lokierr.As(err); ok && typed.Status() == status {
		return typed.Text()
	}
	var (
		parseErr    *translate.ParseError
		pipelineErr *orderedJSONPipelineError
		matchingErr vectorMatchError
	)
	switch {
	case errors.As(err, &parseErr):
		// The translator's wording is never sent: Loki's syntax error, without the position only the parser has.
		return unplacedSyntaxError(err).Text()
	case errors.As(err, &pipelineErr):
		return pipelineErr.Error()
	case errors.As(err, &matchingErr):
		return matchingErr.Error()
	}
	return lokiErrInternal
}

// vlQueueTimeoutPrefix starts the 503 VictoriaLogs answers when a query waited
// -search.maxQueueDuration for one of -search.maxConcurrentRequests slots
// (app/vlselect/main.go:268 in v1.49.0, :313-318 in v1.53.0).
const vlQueueTimeoutPrefix = "couldn't start executing the request in "

// vlQueryDeadlinePrefix starts the 503 VictoriaLogs answers when a query ran
// past -search.maxQueryDuration before its headers were sent
// (app/vlselect/main.go:236 in v1.49.0, :276-278 in v1.53.0). A failure after
// the headers is a vlResponseAbortedError instead.
const vlQueryDeadlinePrefix = "the request couldn't be executed in "

// isUpstreamQueueFull reports a full VictoriaLogs (or front proxy) queue: a
// 429, or VictoriaLogs' 503 for a request that never got a slot. Loki answers
// its own full queue with 429.
func isUpstreamQueueFull(err error) bool {
	var statusErr *upstreamStatusError
	return errors.As(err, &statusErr) && (statusErr.status == http.StatusTooManyRequests || statusErr.class == vlErrorQueueFull)
}

func isOrderedJSONPipelineError(err error) bool {
	var pipelineErr *orderedJSONPipelineError
	return errors.As(err, &pipelineErr)
}

// isTranslatorParseError reports a query the translator could not read: a
// query Loki rejects with a position (unplacedSyntaxError answers it).
func isTranslatorParseError(err error) bool {
	_, ok := asType[*translate.ParseError](err)
	return ok
}

// writeErr answers a failed request through the single error layer:
// lokiClientError picks Loki's status and text, the full error goes to the
// request error log line. It returns the status written.
func (p *Proxy) writeErr(w http.ResponseWriter, ctx context.Context, err error) int {
	return p.writeFailure(w, ctx, err, writeLokiErrorBody)
}

// upstreamErrorStatus maps a failed backend call to the status recorded in
// upstream metrics and logs. A call aborted by its own context is 499 (or 504
// when the context hit its deadline), whatever error the transport returned,
// so proxy-side cancellations are not reported as 502 backend failures.
func upstreamErrorStatus(ctx context.Context, err error) int {
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			if errors.Is(ctxErr, context.DeadlineExceeded) {
				return http.StatusGatewayTimeout
			}
			return 499
		}
	}
	return statusFromUpstreamErr(err)
}

// isCanceledErr reports a cancellation by type: context.Canceled anywhere in
// the chain. A request's own context is checked first by the callers that have
// one (upstreamErrorStatus), which also covers a cancellation with a cause that
// does not wrap context.Canceled.
func isCanceledErr(err error) bool {
	return err != nil && errors.Is(err, context.Canceled)
}

// httpStatusCoder is implemented by errors that carry an upstream HTTP status
// (e.g. upstreamStatusError). An HTTP-level error from VL proves the
// backend is reachable and therefore must not trip the circuit breaker.
type httpStatusCoder interface{ StatusCode() int }

// upstreamStatusError is a completed VictoriaLogs HTTP response with an error
// status. msg is already redacted (redactedBackendStatusError) so it is safe to
// log and to return to clients; class comes from the raw message.
type upstreamStatusError struct {
	status int
	msg    string
	class  vlErrorClass
	// refusal: VictoriaLogs refused the text before reading any data, as it
	// does every time on the same release (isVLRefusalMessage); windowFree:
	// the refusal does not depend on the request's window either.
	refusal, windowFree bool
	memory              vlMemoryLimitKind
}

// vlErrorClass tells apart the failures VictoriaLogs reports with the same
// status: 400 from httpserver.Errorf, 422 from httpserver.SendPrometheusError
// on stats_query and stats_query_range.
type vlErrorClass uint8

const (
	vlErrorUnclassified vlErrorClass = iota
	// vlErrorQueryRejected: VictoriaLogs refused the query or an argument the
	// proxy wrote. The proxy validated the request as Loki does first, so it
	// is the proxy's defect (planDefect), answered with Loki's 500; the call
	// is not retried, the request does not fall back to another backend path
	// and no stale answer masks it (isUpstreamQueryRejected).
	vlErrorQueryRejected
	// vlErrorResourceLimit: the query parsed but hit a limit or failed while
	// executing; Loki answers Drilldown limit hits with partial results.
	vlErrorResourceLimit
	// vlErrorUnsupportedPath: an older VictoriaLogs lacks the endpoint.
	vlErrorUnsupportedPath
	// vlErrorQueueFull: the query never got one of VictoriaLogs'
	// -search.maxConcurrentRequests slots (Loki: 429).
	vlErrorQueueFull
	// vlErrorDeadline: the query ran past -search.maxQueryDuration before
	// VictoriaLogs sent its headers (Loki: 504).
	vlErrorDeadline
)

// vlQueryRejectedPrefixes start VictoriaLogs messages for invalid queries and
// arguments (source references: VictoriaLogs v1.50.0). They are prefixes
// because VictoriaLogs writes the message verbatim, and parsing fails before
// execution, so a user literal echoed later in the text cannot fake one.
// Backticks are stripped before matching so redacted text classifies the same.
var vlQueryRejectedPrefixes = []string{
	// app/vlselect/logsql/logsql.go:117 wraps every LogsQL parser error, e.g.
	// "unexpected token" (lib/logstorage/pipe.go:130), "unexpected pipe"
	// (pipe.go:164), "missing ')'" (parser.go:1891), "invalid regexp"
	// (parser.go:2675), "cannot parse 'pattern'" (pipe_extract.go:244).
	// VictoriaLogs v1.52.0 moved the query echo in front of the reason (v1.47.0
	// words it "cannot parse query [<query>]: <reason>"); see stripVLParseEcho,
	// which normalizes both forms to this prefix.
	"cannot parse query arg:",
	"query arg cannot be empty",          // logsql.go:110
	"missing 'field' query arg",          // logsql.go:472, 554
	"'step' must be bigger than zero",    // logsql.go:230, 891
	"cannot parse duration from the arg", // logsql.go:1837 (step, offset)
	"cannot parse start=",                // logsql.go:1650
	"cannot parse end=",                  // logsql.go:1650
	"cannot parse time=",                 // logsql.go:1650
}

// vlProxyGapMarkers are parse errors only proxy-built LogsQL can cause: users
// send LogQL, and the translator alone picks pipes and stats functions. They
// mean a translation or fast-path gap (for example a stats function
// VictoriaLogs lacks), not an invalid user query (VictoriaLogs v1.50.0).
var vlProxyGapMarkers = []string{
	"unknown stats func", // lib/logstorage/pipe_stats.go:1549, pipe_running_stats.go:461
	"unexpected pipe ",   // lib/logstorage/pipe.go:164
}

// vlResourceLimitMarkers occur in VictoriaLogs messages for queries that parsed
// but exceeded a limit or failed during execution (VictoriaLogs v1.50.0).
var vlResourceLimitMarkers = []string{
	// lib/logstorage/pipe_stats.go:1123, pipe_sort.go:478, pipe_sort_topk.go:383,
	// pipe_top.go:300, pipe_uniq.go:268, pipe_facets.go:355,
	// pipe_running_stats.go:224, pipe_stream_context.go:638
	"since it requires more than",
	"of memory is needed",           // pipe_stream_context.go:181, 335
	"because they occupy more than", // storage_search.go:427
	"passed to 'stream_context'",    // pipe_stream_context.go:669, 683
	// From v1.55.0 every pipe above, stream_context and the row load share one query memory budget and say
	// "cannot calculate [<pipe>]: not enough memory: ..." (lib/logstorage/memory_limiter.go queryMemoryLimitError).
	vlQueryMemoryMarker,
	// -search.maxQueryDuration / maxQueueDuration / maxConcurrentRequests
	// (app/vlselect/main.go:237, 268-272), -search.maxQueryLen (logsql.go:113),
	// -search.maxQueryTimeRange (logsql.go:1577)
	"-search.max",
	"cannot execute query [", // logsql.go:194, 302, 1011, 1147: any failure after parsing
	"cannot obtain ",         // logsql.go:445, 493, 527, 575, 613, 651, 1466
}

// vlQueryMemoryMarker starts VictoriaLogs' memory refusal from v1.55.0, when all running queries share one memory
// budget: "not enough memory: the running queries may use up to 2048MB together; possible solutions: ..."
// (lib/logstorage/memory_limiter.go queryMemoryLimitError).
const vlQueryMemoryMarker = "not enough memory: the running queries may use up to "

type vlMemoryLimitKind uint8

const (
	vlMemoryNone vlMemoryLimitKind = iota
	vlMemoryFixedPipe
	vlMemoryShared
	vlMemoryUnspecified
)

var vlPipeMemoryRefusal = regexp.MustCompile(`(?s)cannot calculate \[.+\], since it requires more than [0-9]+MB of memory\b`)

// classifyVLMemoryLimit is shared by the retry decision and the typed upstream
// error. A gateway can wrap either refusal in a 502. Only a complete fixed
// pipe refusal justifies skipping a retry. The shared budget can recover.
func classifyVLMemoryLimit(raw string) vlMemoryLimitKind {
	if i := strings.Index(raw, vlQueryMemoryMarker); i >= 0 && strings.Contains(raw[i+len(vlQueryMemoryMarker):], "MB together") {
		return vlMemoryShared
	}
	if i := strings.Index(raw, "since it requires more than"); i >= 0 && strings.Contains(raw[i:], "of memory") {
		if vlPipeMemoryRefusal.MatchString(raw) {
			return vlMemoryFixedPipe
		}
		// The patterns fallback can reduce its row count even if the message
		// lacks enough detail to identify a fixed per-pipe budget.
		return vlMemoryUnspecified
	}
	return vlMemoryNone
}

func isVLMemoryLimit(err error) bool {
	var statusErr *upstreamStatusError
	return errors.As(err, &statusErr) && statusErr.memory != vlMemoryNone
}

// classifyVLError classifies a raw (unredacted) VictoriaLogs error message.
func classifyVLError(status int, rawMsg string) vlErrorClass {
	if strings.HasPrefix(strings.TrimSpace(rawMsg), vlQueueTimeoutPrefix) {
		return vlErrorQueueFull
	}
	if strings.HasPrefix(strings.TrimSpace(rawMsg), vlQueryDeadlinePrefix) {
		return vlErrorDeadline
	}
	if status != http.StatusBadRequest && status != http.StatusUnprocessableEntity {
		return vlErrorUnclassified
	}
	msg := strings.TrimSpace(rawMsg)
	if reason, ok := stripVLParseEcho(msg); ok {
		msg = "cannot parse query arg:" + reason
	}
	msg = strings.ReplaceAll(msg, "`", "")
	switch {
	case strings.HasPrefix(msg, "unsupported path requested"): // app/vlselect/main.go:373
		return vlErrorUnsupportedPath
	case containsAny(reErrQueryEcho.ReplaceAllString(msg, ""), vlProxyGapMarkers):
		// Checked on the message without its query echo, so a user literal
		// quoting a marker cannot change the class.
		return vlErrorUnclassified
	case hasAnyPrefix(msg, vlQueryRejectedPrefixes):
		return vlErrorQueryRejected
	case containsAny(msg, vlResourceLimitMarkers):
		return vlErrorResourceLimit
	}
	return vlErrorUnclassified
}

// vlParseEchoPrefixes start VictoriaLogs' parse-error wrapper from v1.52.0:
// "cannot parse `query` arg [<query>]: <reason>" (app/vlselect/logsql/logsql.go:117).
// Up to v1.51.1 the query followed the reason as "; query=<query>". VictoriaLogs
// v1.47.0 (captured from the image; v1.48.0 and newer word it as above) writes
// "cannot parse query [<query>]: <reason>" with the echo in front too.
var vlParseEchoPrefixes = []string{"cannot parse `query` arg [", "cannot parse query arg [", "cannot parse query ["}

// stripVLParseEcho removes the leading query echo of a VictoriaLogs v1.52+ (or
// v1.47) parse error and returns the text after it: ": <reason>", with the parser
// context still attached. ok is false for any other message.
// The echoed LogsQL can hold "]: " inside quoted literals and the reason can
// hold "[...]: " ("unexpected token after [fields a]: ..."), so the end of the
// echo is the first "]: " outside quotes with balanced brackets. When no such
// end exists the reason is dropped: the whole message may be user text. The
// scan assumes brackets outside quoted literals are balanced in proxy-built
// LogsQL; an unbalanced one also drops the reason, which still classifies as a
// rejected query and never exposes the echo.
func stripVLParseEcho(msg string) (string, bool) {
	for _, prefix := range vlParseEchoPrefixes {
		rest, found := strings.CutPrefix(msg, prefix)
		if !found {
			continue
		}
		depth := 0
		var quote byte
		for i := 0; i < len(rest); i++ {
			c := rest[i]
			switch {
			case quote != 0:
				if c == '\\' && quote != '`' {
					i++
				} else if c == quote {
					quote = 0
				}
			case c == '"' || c == '\'' || c == '`':
				quote = c
			case c == '[':
				depth++
			case c == ']' && depth > 0:
				depth--
			case c == ']' && strings.HasPrefix(rest[i+1:], ": "):
				return rest[i+1:], true
			}
		}
		return ":", true
	}
	return "", false
}

func hasAnyPrefix(s string, prefixes []string) bool {
	for _, prefix := range prefixes {
		if strings.HasPrefix(s, prefix) {
			return true
		}
	}
	return false
}

func containsAny(s string, markers []string) bool {
	for _, marker := range markers {
		if strings.Contains(s, marker) {
			return true
		}
	}
	return false
}

func (e *upstreamStatusError) Error() string { return e.msg }

func (e *upstreamStatusError) StatusCode() int { return e.status }

// isUpstreamQueryRejected reports whether err fails the same way on every
// tenant and every retry: a series limit, a translator parse error (a query
// Loki rejects, 400) or a VictoriaLogs parse or argument error
// (vlErrorQueryRejected, a plan defect answered with Loki's 500).
// translate.UnsupportedError is excluded: it marks valid LogQL (for example
// count_values) that Loki accepts. Callers must not retry such a failure, fall
// back to another backend path, or mask it with a stale answer. VictoriaLogs also answers resource limits and
// execution failures with 400/422; those, and unrecognised messages, are not
// rejections and keep the backend-failure handling (fallbacks, stale reads,
// partial results, per-tenant skipping, 5xx mapping).
func isUpstreamQueryRejected(err error) bool {
	if isSeriesLimitError(err) {
		return true
	}
	var statusErr *upstreamStatusError
	if errors.As(err, &statusErr) {
		return statusErr.class == vlErrorQueryRejected
	}
	var parseErr *translate.ParseError
	return errors.As(err, &parseErr)
}

// writeBackendError answers a completed VictoriaLogs error response through
// the error layer and returns the status written: 429 for a full VictoriaLogs
// queue, 504 for its deadline, Loki's 500 otherwise (a rejected query, VL's 422
// from stats endpoints included, is a plan defect). ctx is the request's: its
// values name the route and the refused call in the log line and the plan
// defect counter; its cancellation is not read, so the answer is the
// backend's whatever the client did.
func (p *Proxy) writeBackendError(w http.ResponseWriter, ctx context.Context, status int, body []byte) int {
	return p.writeErr(w, context.WithoutCancel(ctx), p.redactedBackendStatusError("", status, body))
}

// writeGrafanaStatsFailure answers failed Grafana stats calls through the same
// error contract as other Loki clients. Series-limit partial results are
// produced by the series-limit paths, which still have an actual result.
func (p *Proxy) writeGrafanaStatsFailure(w http.ResponseWriter, err error) {
	p.writeErr(w, correlationOnly(requestLogContext(w)), err)
}

// shouldRecordBreakerFailure reports whether a failed backend call is evidence
// that the backend is unavailable. ctx is the context the call ran with; nil
// means none is known.
//
// A call whose own context is already done was aborted on the proxy side: a
// client disconnect, a deadline, or an internal cancellation such as an
// errgroup sibling error or an evaluation budget. None of these say anything
// about backend health. Go's http.Client reports such a request with
// context.Cause(ctx), so the error need not wrap context.Canceled and may carry
// an arbitrary message; checking the context itself is the only reliable test.
func shouldRecordBreakerFailure(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	// A rejected heavy-query admission never reached the backend, so it says
	// nothing about backend health. Loki's own queue-full 429 likewise leaves
	// other queries untouched.
	if isHeavyQueryQueueFull(err) {
		return false
	}
	// A proxy-side bound on what one request reads (an answer above the bytes the proxy buffers, a series or row
	// budget, a group guard) is that request's outcome: VictoriaLogs answered. Counting it would open the breaker for
	// every other query on the proxy.
	if isProxySideLimit(err) {
		return false
	}
	// HTTP responses from VL (even 4xx/5xx) prove the backend is up.
	var hsc httpStatusCoder
	if errors.As(err, &hsc) {
		return false
	}
	if isCanceledErr(err) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return false
	}
	return true
}

// isProxySideLimit reports an error the proxy raised on its own bound for one request, bare or wrapped: a body above
// what it buffers, a series or row budget, a group guard, or any Loki-shaped error other than a failed backend or an
// internal error.
//
// It walks the error's chain by type, without errors.As, so a transport failure (the path it must not slow) is
// classified with no allocation.
func isProxySideLimit(err error) bool {
	for e := err; e != nil; e = errors.Unwrap(e) {
		switch x := e.(type) {
		case *lokierr.Error:
			return x.Kind() != lokierr.KindBackendFailed && x.Kind() != lokierr.KindInternal
		case *seriesLimitError, *backendBodyTooLargeError:
			return true
		}
		if e == errBodyTooLarge || e == errSeriesCountExceeded || e == errStatsGroupGuard {
			return true
		}
	}
	return false
}

// extractVLErrorMsg parses a VictoriaLogs JSON error body and returns the "error"
// field value. If parsing fails or the field is absent, the raw body is returned
// as a string so callers always get a usable message string.
func extractVLErrorMsg(body []byte) string {
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return ""
	}
	// Fast path: look for {"error":"..."} without a full JSON parse.
	// Uses json.Unmarshal on just the object so escaped quotes (e.g. \")
	// inside the error value are handled correctly.
	if body[0] == '{' {
		var obj struct {
			Error string `json:"error"`
		}
		if err := json.Unmarshal(body, &obj); err == nil && obj.Error != "" {
			return obj.Error
		}
	}
	return strings.TrimSpace(string(body))
}

// Compiled once; used by redactBackendError to strip query-like content from a
// VictoriaLogs error message before it is logged or returned.
var (
	// {namespace="prod", pod=~"api.*"} — any brace block in an extracted error
	// message is a LogQL/LogsQL stream selector echo.
	reErrSelector = regexp.MustCompile(`\{[^{}]*\}`)
	// Long quoted literals — line-filter values, field values, an echoed query.
	// Short quotes (e.g. unknown field "id") are left readable.
	reErrQuoted         = regexp.MustCompile(`"[^"]{12,}"`)
	reErrSingleQuoted   = regexp.MustCompile(`'[^']{12,}'`)
	reErrBacktickQuoted = regexp.MustCompile("`[^`]{12,}`")
	// Short backticked identifiers such as VL's "cannot parse `query` arg" are
	// unquoted first so they cannot shift backtick pairing and expose the long
	// literal that follows. At most 11 characters, so anything reErrBacktickQuoted
	// hides stays hidden.
	reErrBacktickIdent = regexp.MustCompile("`([A-Za-z_][A-Za-z0-9_.]{0,10})`")
	// Long hex/id runs (request ids, hashes).
	reErrLongHex = regexp.MustCompile(`\b[0-9a-fA-F]{16,}\b`)
	// VictoriaLogs parse errors end with the whole query echoed back
	// ("; context: [...]; query=...", app/vlselect/logsql/logsql.go:117). Quote
	// pairing cannot be trusted across that echo, so it is dropped entirely.
	reErrQueryEcho = regexp.MustCompile(`(?s);\s*(?:context: \[|query=).*$`)
	// Bracketed echoes of the query or a pipe in execution errors: "cannot execute
	// query [<LogsQL>]: …", "cannot execute tail query [...]: …" and "the query
	// [...] cannot be used in live tailing" (app/vlselect/logsql/logsql.go:194,
	// 302, 678, 733, 738, 1011, 1147), "cannot calculate [<pipe>], since …"
	// (lib/logstorage/pipe_stats.go:1123 and the other pipe memory limits) and
	// "cannot load rows for [<LogsQL>] because …" (storage_search.go:427).
	// The echoed LogsQL can itself contain "]:", "]," or "] because" (a line
	// filter such as "[ERROR]: "), so the span is greedy: from the first echo
	// keyword to the LAST "]" followed by a terminator. Over-redacting part of
	// the reason is safe; the reason after that terminator is kept.
	reErrBracketEcho = regexp.MustCompile(`(?s)\b(query|calculate|rows for) \[.*\](:|,| because| cannot)`)
	// Quoted filters in metadata errors: "with filter=%q:" and "with filter %q:"
	// (logsql.go:445, 493, 527, 575); %q escapes inner quotes, which defeats
	// the quote pairing of reErrQuoted.
	reErrFilterEcho = regexp.MustCompile(`filter[= ]"(?:[^"\\]|\\.)*"`)
)

// redactBackendError extracts a VictoriaLogs error message and strips query-like
// content so the LogQL/LogsQL query (which may carry sensitive log selectors or
// filter values) can't leak into error logs or handler error responses. This is
// the application-level analogue of sanitizeUpstreamError, which only covers
// transport *url.Error. No-op under -debug-log-raw-queries.
func (p *Proxy) redactBackendError(body []byte) string {
	msg := extractVLErrorMsg(body)
	if msg == "" || p.debugLogRawQueries {
		return msg
	}
	if reason, ok := stripVLParseEcho(msg); ok {
		msg = "cannot parse `query` arg […]" + reason
	}
	msg = RedactSecrets(msg)
	msg = reErrQueryEcho.ReplaceAllString(msg, "")
	msg = reErrBracketEcho.ReplaceAllString(msg, "$1 […]$2")
	msg = reErrFilterEcho.ReplaceAllString(msg, `filter="…"`)
	msg = reErrSelector.ReplaceAllString(msg, "{…}")
	msg = reErrQuoted.ReplaceAllString(msg, `"…"`)
	msg = reErrSingleQuoted.ReplaceAllString(msg, `'…'`)
	msg = reErrBacktickIdent.ReplaceAllString(msg, "$1")
	msg = reErrBacktickQuoted.ReplaceAllString(msg, "`…`")
	msg = reErrLongHex.ReplaceAllString(msg, "…")
	if len(msg) > 500 {
		msg = msg[:500] + "…"
	}
	return msg
}

func (p *Proxy) redactedBackendErrorMessage(status int, body []byte) string {
	msg := p.redactBackendError(body)
	if msg == "" {
		return fmt.Sprintf("VL backend returned %d", status)
	}
	return msg
}

// redactedBackendStatusError is the error of a completed VictoriaLogs error
// response. A refusal of the LogsQL or of an argument the proxy wrote is typed
// here, where it is classified, as a plan defect (planDefect), which the error
// layer answers with Loki's 500 and VictoriaLogs' message in the log line only.
func (p *Proxy) redactedBackendStatusError(prefix string, status int, body []byte) error {
	msg := p.redactedBackendErrorMessage(status, body)
	if prefix != "" {
		msg = fmt.Sprintf("%s %d: %s", prefix, status, msg)
	}
	raw := extractVLErrorMsg(body)
	statusErr := &upstreamStatusError{status: status, msg: msg, class: classifyVLError(status, raw),
		refusal: isVLRefusalMessage(status, raw), windowFree: isWindowFreeRefusalMessage(status, raw),
		memory: classifyVLMemoryLimit(raw)}
	if status == http.StatusBadGateway && statusErr.memory == vlMemoryFixedPipe && statusErr.class == vlErrorUnclassified {
		return lokierr.BackendMemoryLimit(statusErr)
	}
	if statusErr.refusal {
		p.noteVLRefusalMessage(raw)
	}
	if statusErr.class == vlErrorQueryRejected {
		return planDefect(statusErr)
	}
	return statusErr
}

// lokiErrorType returns the Loki/Prometheus-style errorType for an HTTP status code.
// Matches the exact errorType strings of Loki's Prometheus-style API answers
// (registry semantics/error-layer-body-shape).
func lokiErrorType(code int) string {
	switch code {
	case 400:
		return "bad_data"
	case 404:
		return "not_found"
	case 406:
		return "not_acceptable"
	case 422:
		return "execution"
	case 499:
		return "canceled"
	case 500:
		return "internal"
	case 502:
		return "unavailable"
	case 503:
		return "timeout" // Loki maps 503 to ErrQueryTimeout
	case 504:
		return "timeout"
	default:
		if code >= 400 && code < 500 {
			return "bad_data"
		}
		return "internal"
	}
}

func (p *Proxy) writeJSON(w http.ResponseWriter, data interface{}) {
	marshalJSON(w, data)
}

func base64Encode(s string) string {
	return base64.StdEncoding.EncodeToString([]byte(s))
}

func copyHeaders(dst, src http.Header) {
	for key, values := range src {
		dst.Del(key)
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

// proxyControlledResponseHeaders is the set of response headers that the proxy
// sets via withSecurityHeaders. copyBackendHeaders must not overwrite them with
// backend values, otherwise the security posture set by the proxy is silently
// erased by whatever the backend returns.
var proxyControlledResponseHeaders = map[string]bool{
	"X-Content-Type-Options":       true,
	"X-Frame-Options":              true,
	"Cross-Origin-Resource-Policy": true,
	"Cache-Control":                true,
	"Pragma":                       true,
	"Expires":                      true,
}

// copyBackendHeaders copies backend response headers to dst while skipping
// headers in proxyControlledResponseHeaders that the proxy itself manages.
// Use this (instead of copyHeaders) when copying a backend response to the
// client so proxy-set security headers are not overwritten.
func copyBackendHeaders(dst, src http.Header) {
	for key, values := range src {
		if proxyControlledResponseHeaders[http.CanonicalHeaderKey(key)] {
			continue
		}
		dst.Del(key)
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

var trustedIdentityHeaders = []string{
	"X-Grafana-User",
	"X-Forwarded-User",
	"X-Webauth-User",
	"X-Auth-Request-User",
}

var trustedProxyForwardHeaders = []string{
	"X-Forwarded-For",
	"X-Forwarded-Proto",
	"X-Forwarded-Host",
	"X-Real-Ip",
	"Forwarded",
}

// isVLInternalField returns true for VictoriaLogs core internal field names
// that should never be exposed in Loki-compatible responses.
func isVLInternalField(name string) bool {
	return name == "_time" || name == "_msg" || name == "_stream" || name == "_stream_id" || name == translate.StoredLineField ||
		translate.IsCaptureMarker(name)
}

// isVLNonLokiLabelField returns true for fields that VictoriaLogs exposes in
// its field_names endpoint but that should not appear in the Loki /labels API.
// This includes OTel semantic convention fields that VL stores as regular log
// fields — Loki never surfaces these as label names.
func isVLNonLokiLabelField(name string) bool {
	if isVLInternalField(name) {
		return true
	}
	// VL auto-derives this from log content; Loki never exposes it as a label.
	if name == "detected_level" {
		return true
	}
	return false
}

// ShouldFilterTranslatedLabel returns true if a label should be filtered from Loki-compatible
// responses. Only VL-internal fields and detected_level are filtered; user/system fields
// (including those with OTel-like naming patterns) are preserved. Declared fields are
// always kept even if they match filter criteria.
//
// This is exported for testing purposes to validate label filtering logic.
func (p *Proxy) ShouldFilterTranslatedLabel(name string) bool {
	// VL internal fields should be filtered
	if isVLNonLokiLabelField(name) {
		// But respect explicitly declared fields
		for _, declared := range p.declaredLabelFields {
			if declared == name {
				return false
			}
			if strings.Contains(declared, ".") && strings.ReplaceAll(declared, ".", "_") == name {
				return false
			}
		}
		return true
	}
	return false
}

// applyBackendHeaders adds static backend headers and forwarded client headers to a VL request.
// Uses pre-canonicalized header keys and pre-allocated static value slices to avoid
// net/textproto.CanonicalMIMEHeaderKey and []string{value} allocations per sub-request.
func (p *Proxy) applyBackendHeaders(vlReq *http.Request) {
	for k, v := range p.backendHeaders {
		vlReq.Header.Set(k, v)
	}
	if vlReq.Header.Get("Accept-Encoding") == "" {
		switch p.backendCompression {
		case "none":
			vlReq.Header[hdrAcceptEncoding] = hdrValIdentity
		case "gzip":
			vlReq.Header[hdrAcceptEncoding] = hdrValGzip
		case "zstd":
			vlReq.Header[hdrAcceptEncoding] = hdrValZstd
		default: // "auto"
			if p.isBackendLoopback() {
				// Co-located VL (loopback): skip compression entirely.
				// Saves 25–35% CPU on both proxy and VL with zero bandwidth cost.
				vlReq.Header[hdrAcceptEncoding] = hdrValIdentity
			} else {
				vlReq.Header[hdrAcceptEncoding] = hdrValZstdGzip
			}
		}
	}
	if origReq, ok := vlReq.Context().Value(origRequestKey).(*http.Request); ok && origReq != nil {
		clientID, clientSource := p.resolveClient(origReq)
		vlReq.Header[hdrVLClientID] = []string{clientID}
		vlReq.Header[hdrVLClientSource] = []string{clientSource}
		gp := grafanaClientProfileFromContext(origReq.Context())
		if gp.surface != "" {
			vlReq.Header[hdrVLGrafanaSurface] = []string{gp.surface}
		}
		if gp.version != "" {
			vlReq.Header[hdrVLGrafanaVersion] = []string{gp.version}
		}
		if gp.runtimeFamily != "" {
			vlReq.Header[hdrVLGrafanaRTFamily] = []string{gp.runtimeFamily}
		}
		if gp.drilldownProfile != "" {
			vlReq.Header[hdrVLDrilldownProfile] = []string{gp.drilldownProfile}
		}
		// The basic-auth user name is part of the client's credentials: it
		// reaches VictoriaLogs only when the operator trusts and forwards
		// client identity (-metrics.trust-proxy-headers), never by default.
		if p.metricsTrustProxyHeaders {
			if authUser, authSource := p.resolveAuth(origReq); authUser != "" {
				vlReq.Header[hdrVLAuthUser] = []string{authUser}
				vlReq.Header[hdrVLAuthSource] = []string{authSource}
			}
		}
		for name, values := range p.forwardedIdentityHeaders(origReq) {
			vlReq.Header[name] = values
		}
		for _, cookie := range origReq.Cookies() {
			if p.forwardCookies["*"] || p.forwardCookies[cookie.Name] {
				vlReq.AddCookie(cookie)
			}
		}
	}
}

// forwardedAuthFingerprint includes immutable routing and all forwarded identity.
func (p *Proxy) forwardedAuthFingerprint(r *http.Request) string {
	// Use the canonical spelling to avoid allocating a normalized header key.
	scope := p.scopeFingerprint(r.Context(), r.Header.Get("X-Scope-Orgid"))
	if len(r.Header) == 0 || (!p.metricsTrustProxyHeaders && len(p.forwardHeaders) == 0 && len(p.forwardCookies) == 0) {
		return scope
	}
	identity := p.forwardedIdentityHeaders(r)
	cookies := make([][2]string, 0)
	for _, cookie := range r.Cookies() {
		if p.forwardCookies["*"] || p.forwardCookies[cookie.Name] {
			cookies = append(cookies, [2]string{cookie.Name, cookie.Value})
		}
	}
	if len(identity) == 0 && len(cookies) == 0 {
		return scope
	}
	if len(cookies) > 0 || p.forwardsCredentialHeader(r) {
		// Credentials enter cache keys only through a keyed digest: a stored
		// key cannot test guesses of them (credential_digest.go).
		return p.credentialDigester().fingerprint(scope, identity, cookies)
	}
	// Trusted proxy identity alone (user names, client addresses) is no
	// credential: the same SHA-256 on every replica, so peers share it.
	// JSON encoding is unambiguous even when header values contain delimiters.
	data, _ := json.Marshal([]any{scope, identity, cookies})
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// forwardsCredentialHeader reports whether r carries a header the proxy
// forwards to VictoriaLogs (-forward-headers); trusted proxy identity headers
// (-metrics-trust-proxy-headers) only label metrics and logs.
func (p *Proxy) forwardsCredentialHeader(r *http.Request) bool {
	for _, name := range p.forwardHeaders {
		if r.Header.Get(name) != "" {
			return true
		}
	}
	return false
}

// identityFingerprintPrefix starts the auth fingerprint of a request that
// forwards a user's credentials or identity to VictoriaLogs (a
// -forward-headers header or a -forward-cookies cookie). Cache keys carry
// the fingerprint in their text (":auth:", ":scope:" and other spellings),
// or credentialScopeMark when they hash it, so entries computed with a user's
// credentials are recognisable and never pushed to peer replicas
// (peerPushAllowed) nor listed in the peers' hot index. A replica holding one
// still answers a peer's read of that exact key (same credentials, same
// digest key). After the prefix comes credentialDigestVersion and the keyed
// digest (credential_digest.go).
const identityFingerprintPrefix = "fwdid."

// peerPushAllowed reports whether a cache entry may be pushed to the key's
// peer replicas or offered to them: not when it was computed with a user's
// forwarded credentials or identity, whatever spelling its key carries the
// fingerprint in. '.' and 'w' are no hex digits, so no digest in a key can
// hold the prefix; a key whose own text holds it (a query mentioning it)
// only stays local.
func peerPushAllowed(key string) bool {
	return !strings.Contains(key, identityFingerprintPrefix)
}

// credentialScopeMark is what a key that hashes a fingerprint appends to stay
// recognisable as credential-scoped: the digest hides the prefix. Empty for
// any other fingerprint, so those keys are unchanged.
func credentialScopeMark(fingerprint string) string {
	if strings.HasPrefix(fingerprint, identityFingerprintPrefix) {
		return ":" + identityFingerprintPrefix + "local"
	}
	return ""
}

// injectAuthFingerprint precomputes the forwardedAuthFingerprint for r and
// stores it in the request context. Call this once at the handler entry point
// (after withOrgID) so every downstream cache-key helper pays only a
// context.Value lookup instead of a full header-parse + SHA-256.
func (p *Proxy) injectAuthFingerprint(r *http.Request) *http.Request {
	fp := p.forwardedAuthFingerprint(r)
	return r.WithContext(context.WithValue(r.Context(), authFingerprintKey, fp))
}

// fingerprintFromCtx returns the memoized auth fingerprint from r's context if
// injectAuthFingerprint was called earlier in the request chain, otherwise falls
// back to computing it live. Safe to call even when no fingerprint was injected.
func (p *Proxy) fingerprintFromCtx(ctx context.Context, r *http.Request) string {
	if v, ok := ctx.Value(authFingerprintKey).(string); ok {
		return v
	}
	return p.forwardedAuthFingerprint(r)
}

func normalizeBackendCompression(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "auto":
		return "auto"
	case "none", "gzip", "zstd":
		return strings.ToLower(strings.TrimSpace(mode))
	default:
		return "auto"
	}
}

// decodedBackendBodyFloorOverride replaces the configured floor when above zero. Atomic: tests set it while the
// goroutines of an earlier test (a request still reading its body) may read it.
var decodedBackendBodyFloorOverride atomic.Int64

// decodedBodyLimit is the decoded size a backend response may reach: the larger of -backend-max-decoded-response-bytes
// (256 MiB by default: the request coalescer's own ceiling for a shared body, so the transport never rejects a body
// the consumers behind it accept; the guard of a response raises that ceiling with this limit, see BodyLimit) and
// -backend-max-buffered-response-bytes. It runs for every VictoriaLogs call, so it reads the limits without a copy.
func (p *Proxy) decodedBodyLimit() int64 {
	l := p.limitsRef()
	floor := int64(l.DecodedBackendBodyBytes)
	if v := decodedBackendBodyFloorOverride.Load(); v > 0 {
		floor = v
	}
	return max(floor, int64(l.BufferedBackendBodyBytes))
}

// backendZstdMaxWindow bounds the history a zstd response may declare in its
// frame header; the decoder allocates it before decoding a byte. The encoders
// VictoriaLogs and its proxies run (klauspost, 4-8 MiB) stay inside.
const backendZstdMaxWindow = 16 << 20

// decodeCompressedHTTPResponse replaces a gzip or zstd body with its decoded
// stream. A decoded stream longer than maxDecoded fails the read with a
// backendBodyTooLargeError, so a small compressed body cannot expand without
// bound; maxDecoded <= 0 leaves the length unbounded, for a stream that has
// none (tail). zstd frames declaring a window above backendZstdMaxWindow are
// rejected before the decoder allocates it.
func decodeCompressedHTTPResponse(resp *http.Response, maxDecoded int64) error {
	encoding := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding")))
	switch encoding {
	case "", "identity":
		return nil
	case "gzip", "x-gzip":
		var zr *gzip.Reader
		if v := gzipReaderPool.Get(); v != nil {
			zr = v.(*gzip.Reader)
			if err := zr.Reset(resp.Body); err != nil {
				gzipReaderPool.Put(zr)
				return err
			}
		} else {
			var err error
			zr, err = gzip.NewReader(resp.Body)
			if err != nil {
				return err
			}
		}
		resp.Body = &pooledGzipReadCloser{r: zr, upstream: resp.Body, limit: newDecodedLimit(maxDecoded)}
	case "zstd":
		zr, err := zstd.NewReader(resp.Body,
			zstd.WithDecoderMaxWindow(backendZstdMaxWindow),
			zstd.WithDecoderMaxMemory(backendZstdMaxWindow))
		if err != nil {
			return err
		}
		resp.Body = &zstdReadCloser{zr: zr, upstream: resp.Body, limit: newDecodedLimit(maxDecoded)}
	default:
		return nil
	}
	resp.Header.Del("Content-Encoding")
	resp.Header.Del("Content-Length")
	// ContentLength and Uncompressed stay as the transport set them: its
	// read loop reads ContentLength after the body is closed, from another
	// goroutine, so writing either here is a data race. Nothing here reads
	// them, and the header deletions above are not read after delivery.
	return nil
}

// decodedLimit fails a read once the decoded stream passes its limit. It hands
// on at most one byte past the limit, so the consumer never holds more than the
// limit of a body it rejects. A limit of 0 passes reads through. It lives in the
// decoding wrappers, so a limited body costs no allocation of its own.
type decodedLimit struct {
	remaining int64
	limit     int64
	err       error
}

func newDecodedLimit(limit int64) decodedLimit {
	return decodedLimit{remaining: limit, limit: limit}
}

func (d *decodedLimit) read(r io.Reader, b []byte) (int, error) {
	if d.limit <= 0 {
		return r.Read(b)
	}
	if d.err != nil {
		return 0, d.err
	}
	if int64(len(b)) > d.remaining+1 {
		b = b[:d.remaining+1]
	}
	n, err := r.Read(b)
	if int64(n) > d.remaining {
		d.err = newBackendBodyTooLarge(d.limit)
		return int(d.remaining), d.err
	}
	d.remaining -= int64(n)
	return n, err
}

// zstdReadCloser reads a zstd body through its decoder and closes both on Close.
type zstdReadCloser struct {
	zr       *zstd.Decoder
	upstream io.Closer
	limit    decodedLimit
}

func (z *zstdReadCloser) Read(b []byte) (int, error) { return z.limit.read(z.zr, b) }
func (z *zstdReadCloser) Close() error {
	z.zr.Close()
	return z.upstream.Close()
}

// pooledGzipReadCloser wraps a pooled gzip.Reader and returns it to gzipReaderPool on Close.
type pooledGzipReadCloser struct {
	r        *gzip.Reader
	upstream io.Closer
	limit    decodedLimit
}

func (p *pooledGzipReadCloser) Read(b []byte) (int, error) { return p.limit.read(p.r, b) }
func (p *pooledGzipReadCloser) Close() error {
	err := p.upstream.Close()
	// Reset to empty reader to clear the upstream reference before pooling.
	_ = p.r.Reset(strings.NewReader(""))
	gzipReaderPool.Put(p.r)
	return err
}

// statusCapture wraps ResponseWriter to capture the status code and bytes written.
type statusCapture struct {
	http.ResponseWriter
	code         int
	bytesWritten int
	wroteHeader  bool
	// beforeHeader, when set, adds headers once, just before they are sent.
	beforeHeader func(http.Header)
	// logCtx, when set, is the context of the client request this writer answers. A log line written from a place that
	// has only the writer reads it with requestLogContext.
	logCtx context.Context
}

// requestLogContext is the context of the client request behind w, or context.Background when w does not belong to a
// request that the request handler instruments. It lets a line written from a writer-only place (writeError) carry the
// request id and trace context of the other lines of the request.
func requestLogContext(w http.ResponseWriter) context.Context {
	for depth := 0; w != nil && depth < 8; depth++ {
		if sc, ok := w.(*statusCapture); ok && sc.logCtx != nil {
			return sc.logCtx
		}
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			break
		}
		w = u.Unwrap()
	}
	return context.Background()
}

// sendingHeader runs beforeHeader the first time the headers go out.
func (sc *statusCapture) sendingHeader() {
	if sc.beforeHeader != nil {
		sc.beforeHeader(sc.Header())
		sc.beforeHeader = nil
	}
}

func (sc *statusCapture) WriteHeader(code int) {
	sc.code = code
	sc.wroteHeader = true
	sc.sendingHeader()
	sc.ResponseWriter.WriteHeader(code)
}

func (sc *statusCapture) Write(b []byte) (int, error) {
	// The defaults belong to the implicit 200 of a first Write. After an
	// explicit WriteHeader the headers are already sent, and a writer that
	// removed them on purpose (Loki's ruler JSON carries no nosniff) must
	// stay as it wrote them.
	if !sc.wroteHeader {
		if sc.ResponseWriter.Header().Get("Content-Type") == "" {
			sc.ResponseWriter.Header().Set("Content-Type", "text/plain; charset=utf-8")
		}
		sc.ResponseWriter.Header().Set("X-Content-Type-Options", "nosniff")
		sc.wroteHeader = true
		sc.sendingHeader()
	}
	n, err := sc.ResponseWriter.Write(b)
	sc.bytesWritten += n
	return n, err
}

// Flush implements http.Flusher for chunked streaming support.
func (sc *statusCapture) Flush() {
	sc.sendingHeader()
	if f, ok := sc.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (sc *statusCapture) Unwrap() http.ResponseWriter {
	return sc.ResponseWriter
}

// Hijack implements http.Hijacker for WebSocket upgrade support.
func (sc *statusCapture) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := sc.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, fmt.Errorf("hijack not supported")
}

func buildConcurrencyLimiter(limit int) chan struct{} {
	if limit <= 0 {
		return nil
	}
	return make(chan struct{}, limit)
}

const lokiJSONUTF8 = "application/json; charset=UTF-8"

// Cached responses retain the media type of the corresponding live handler.
func cachedJSONContentType(endpoint string) string {
	switch endpoint {
	case "patterns", "labels", "label_values":
		return lokiJSONUTF8
	default:
		return "application/json"
	}
}
