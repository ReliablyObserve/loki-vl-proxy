package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/maphash"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

type binaryEvaluationKey struct{}
type binaryEvaluationState struct {
	depth     int
	maxDepth  int // -binary-metric-max-depth
	remaining *int
	budget    *binaryExecutionBudget
	// reads is the last stats read of the evaluation, which a later identical read takes (binaryReadMemo).
	reads *binaryReadMemo
}

// nextBinaryEvaluation is r as one more operand evaluation of its binary expression, one level deeper, or the
// resolver's answer when the request is over -binary-metric-max-depth or -binary-metric-max-evaluations.
func nextBinaryEvaluation(r *http.Request) (*http.Request, error) {
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	r = r.WithContext(binaryEvaluationContext(r.Context()))
	state := r.Context().Value(binaryEvaluationKey{}).(binaryEvaluationState)
	if state.depth >= state.maxDepth {
		return nil, limitExceeded(limitspec.BinaryDepth, int64(state.maxDepth), int64(state.depth)+1)
	}
	if *state.remaining <= 0 {
		limit := int64(executionLimitsFrom(r.Context()).BinaryEvaluations)
		return nil, limitExceeded(limitspec.BinaryEvaluations, limit, limit+1)
	}
	*state.remaining--
	state.depth++
	return r.WithContext(context.WithValue(r.Context(), binaryEvaluationKey{}, state)), nil
}

// Resolve original operands through the normal handlers: VL stats buckets do
// not implement Loki's trailing range windows or parser-error semantics.
// binaryRequestQuery is the request's own LogQL with Grafana tokens resolved
// and a uniform offset stripped, as binaryExprForRequest reads it.
func binaryRequestQuery(r *http.Request) string {
	return binaryRouteQuery(r.FormValue("query"), r.FormValue("start"), r.FormValue("end"), r.FormValue("step"))
}

// binaryRouteQuery is binaryRequestQuery of a request whose query, start, end and step are these.
func binaryRouteQuery(query, start, end, step string) string {
	query = stripIncompleteUnwrapStubs(query)
	query = resolveGrafanaRangeTemplateTokens(query, start, end, step)
	// The outer handler has already shifted uniform offsets. Mixed offsets
	// remain on their individual operands and are applied by each child handler.
	if _, stripped, err := extractLogQLOffset(query); err == nil {
		query = stripped
	}
	return query
}

func binaryExprForRequest(r *http.Request) *logqlpkg.BinOpExpr {
	expr := binaryRequestExpr(r)
	for {
		switch x := expr.(type) {
		case *logqlpkg.BinOpExpr:
			return x
		case *logqlpkg.VectorAggregation:
			expr = x.Inner
		default:
			return nil
		}
	}
}

// binaryRequestExpr parses the request's query.
func binaryRequestExpr(r *http.Request) logqlpkg.Expr {
	return binaryRouteExpr(r.Context(), binaryRequestQuery(r))
}

// binaryRouteExpr parses the query the binary route reads (binaryRouteQuery), nil when it does not parse.
func binaryRouteExpr(ctx context.Context, query string) logqlpkg.Expr {
	expr, err := parseLogQLExpr(ctx, query)
	if err != nil {
		return nil
	}
	return expr
}

type binaryOperandResponse struct {
	header http.Header
	body   bytes.Buffer
	status int
	err    error
	// failure is the error the error layer answered the operand with.
	failure error
	limit   int
	ctx     context.Context
	budget  *binaryExecutionBudget
	// filter keeps only the series the join reads (binary_operand_filter.go); nil captures the whole answer.
	filter *operandKeyFilter
	// overflowed: the capture passed limit; charged: the operand bytes it took from the shared budget.
	overflowed bool
	charged    int
	// holdOverflow keeps an overflowing capture's error unanswered in pending (with its context), for the route
	// to answer (answerPendingOperand) or discard when it reads the operand again: a discarded attempt is never
	// logged, counted or held.
	holdOverflow bool
	pending      error
	pendingCtx   context.Context
}

func (w *binaryOperandResponse) Header() http.Header { return w.header }

func (w *binaryOperandResponse) recordFailure(err error) { w.failure = err }
func (w *binaryOperandResponse) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}
func (w *binaryOperandResponse) Write(data []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	if w.ctx != nil {
		if err := w.ctx.Err(); err != nil {
			w.err = err
			return 0, err
		}
	}
	if w.filter != nil && w.status < http.StatusBadRequest {
		w.WriteHeader(http.StatusOK)
		// A copy: the filter keeps parts of what it reads, and data must not escape the writers that never filter
		// (binaryJSONEncoder converts each string it writes without allocating).
		if err := w.filter.feed(bytes.Clone(data), w.capture); err != nil {
			if w.err == nil {
				// An answer the filter cannot read fails as an overflowing capture does.
				w.overflowed = true
				w.err = newBufferLimitError(flagBackendMaxBufferedResponseBytes, int64(w.limit)+1, int64(w.limit), causeBinaryOperandWriter)
			}
			return 0, w.err
		}
		return len(data), nil
	}
	if err := w.capture(data); err != nil {
		return 0, err
	}
	return len(data), nil
}

// capture keeps data in the operand's answer, within the shared budget and the buffer limit.
func (w *binaryOperandResponse) capture(data []byte) error {
	if w.budget != nil && len(data) > w.budget.bytes {
		w.err = newBinaryBudgetError(flagBinaryMetricMaxOperandBytes)
		return w.err
	}
	if len(data) > w.limit-w.body.Len() {
		w.overflowed = true
		w.err = newBufferLimitError(flagBackendMaxBufferedResponseBytes, int64(w.limit)+1, int64(w.limit), causeBinaryOperandWriter)
		return w.err
	}
	w.WriteHeader(http.StatusOK)
	if w.budget != nil {
		w.budget.bytes -= len(data)
	}
	w.charged += len(data)
	_, _ = w.body.Write(data)
	return nil
}

func (p *Proxy) evaluateBinaryLogQLOperand(r *http.Request, expr logqlpkg.Expr, resultType string) *binaryOperandResponse {
	return p.evaluateBinaryLogQLOperandFiltered(r, expr, resultType, nil, false)
}

// evaluateBinaryLogQLOperandFiltered is evaluateBinaryLogQLOperand capturing the answer through filter (nil: the
// whole answer); holdOverflow leaves an overflowing capture's error pending.
func (p *Proxy) evaluateBinaryLogQLOperandFiltered(r *http.Request, expr logqlpkg.Expr, resultType string, filter *operandKeyFilter, holdOverflow bool) *binaryOperandResponse {
	if p.queryPlanLowering {
		// A sum, avg, min or max `without ()` answers its operand's series: the operand is sent alone.
		expr = emptyWithoutOperand(expr)
	}
	w := &binaryOperandResponse{header: make(http.Header), limit: p.limits().BufferedBackendBodyBytes, filter: filter, holdOverflow: holdOverflow}
	child, err := nextBinaryEvaluation(r)
	if err != nil {
		p.writeErr(w, r.Context(), err)
		return w
	}
	// The operand's printed LogQL is the child's query and the text a vector(n) is read from: printed once.
	text := expr.String()
	child = cloneMetricQueryRequest(child, text)
	w.ctx = child.Context()
	w.budget = child.Context().Value(binaryEvaluationKey{}).(binaryEvaluationState).budget
	if value, ok := binaryVectorLiteral(text); ok {
		body, err := binaryConstantVectorResponse(child, value, resultType)
		if err != nil {
			p.writeErr(w, child.Context(), err)
		} else {
			_, _ = w.Write(body)
		}
		p.finishBinaryOperandResponse(w)
		return w
	}
	if resultType == "matrix" {
		p.handleQueryRange(w, child)
	} else {
		p.handleQuery(w, child)
	}
	if w.filter != nil {
		if w.err == nil && w.status < http.StatusBadRequest && !w.filter.complete() {
			w.overflowed = true
			w.err = newBufferLimitError(flagBackendMaxBufferedResponseBytes, int64(w.limit)+1, int64(w.limit), causeBinaryOperandWriter)
		}
		w.filter = nil
	}
	p.finishBinaryOperandResponse(w)
	if w.status < 400 {
		// A Drilldown operand cut by the series limit carries Loki's warning on
		// its own answer, cached or not; the combined answer must carry it too.
		if limit := seriesLimitWarningLimit(w.body.Bytes()); limit > 0 && requestKeepsPartialSeries(r.Context()) {
			_ = seriesLimitReached(r.Context(), limit)
			if scope := seriesLimitScopeFrom(r.Context()); scope != nil {
				scope.innerTripped.Store(true) // the operand was cut: the combined answer keeps Loki's warning
			}
		}
		p.restoreBinaryOperandResponse(w, expr, resultType)
	}
	return w
}

func (p *Proxy) restoreBinaryOperandResponse(w *binaryOperandResponse, expr logqlpkg.Expr, resultType string) {
	body, changed, err := restoreBinaryOperandGrouping(w.ctx, w.body.Bytes(), expr, resultType)
	if err != nil {
		w.err = err
	} else if changed {
		w.body.Reset()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}
	p.finishBinaryOperandResponse(w)
}

func (p *Proxy) finishBinaryOperandResponse(w *binaryOperandResponse) {
	if w.err != nil {
		w.body.Reset()
		w.status = 0
		err, ctx := w.err, w.ctx
		w.err = nil
		w.ctx, w.budget, w.filter = nil, nil, nil
		if w.holdOverflow && w.overflowed {
			w.pending, w.pendingCtx, w.status = err, ctx, http.StatusInternalServerError
			return
		}
		p.writeErr(w, ctx, err)
	}
}

// answerPendingOperand writes a held overflow's answer, as finishBinaryOperandResponse writes any other.
func (p *Proxy) answerPendingOperand(w *binaryOperandResponse) {
	if w.pending == nil {
		return
	}
	err, ctx := w.pending, w.pendingCtx
	w.pending, w.pendingCtx, w.status = nil, nil, 0
	w.body.Reset()
	p.writeErr(w, ctx, err)
}

// Stats compatibility exposes VL level as detected_level. An explicitly
// requested by(level) operand must retain its LogQL key for matching, on range
// and instant queries alike (a range operand without it joined on an empty
// level and lost the label from the result).
func restoreBinaryOperandGrouping(ctx context.Context, body []byte, expr logqlpkg.Expr, resultType string) ([]byte, bool, error) {
	aggregation, ok := expr.(*logqlpkg.VectorAggregation)
	if !ok || aggregation.Grouping == nil || aggregation.Grouping.Without {
		return body, false, nil
	}
	wantsLevel, wantsDetected := false, false
	for _, label := range aggregation.Grouping.Labels {
		wantsLevel = wantsLevel || label == "level"
		wantsDetected = wantsDetected || label == "detected_level"
	}
	if !wantsLevel {
		return body, false, nil
	}
	if !wantsDetected {
		return renameStatsBodyMetricKey(body, "detected_level", "level"), true, nil
	}
	if err := checkBinaryDecodeBudget(ctx, body); err != nil {
		return nil, false, err
	}
	var response struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  []any             `json:"value"`
				Values [][]any           `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, false, err
	}
	// Keep every input series distinct (keyed by position) so the cardinality
	// validator still sees duplicates; only fill in a missing level.
	series := make(map[string]*binaryMatchedSeries, len(response.Data.Result))
	for index, item := range response.Data.Result {
		labels := item.Metric
		if labels == nil {
			labels = map[string]string{}
		}
		if _, exists := labels["level"]; !exists {
			if value, ok := labels["detected_level"]; ok {
				labels["level"] = value
			}
		}
		if err := checkBinaryOutputLabels(ctx, labels); err != nil {
			return nil, false, err
		}
		points := item.Values
		if len(item.Value) == 2 {
			points = append(points, item.Value)
		}
		for range points {
			if err := checkBinaryOutputSample(ctx); err != nil {
				return nil, false, err
			}
		}
		series[fmt.Sprintf("%09d", index)] = &binaryMatchedSeries{labels: labels, texts: points}
	}
	encoded, err := encodeBinarySeriesContext(ctx, series, resultType, executionLimitsFrom(ctx).BufferedBackendBodyBytes)
	return encoded, true, err
}

// binaryAnswer runs match, a binary expression's match of its operands read and its answer's encoding. With streams,
// the answer of a top-level binary expression past the buffered bound streams to w (answer_stream.go), as any
// evaluated answer does (writeEvaluatedAnswer): the request is armed only now, its operands read, so their backend
// reads are not held by the answer's hold. streamed reports an answer that streamed (written, or cut off by err).
func (p *Proxy) binaryAnswer(ctx context.Context, w http.ResponseWriter, streams bool, match func(ctx context.Context) ([]byte, error)) (body []byte, err error, streamed bool) {
	var finish func()
	if streams {
		finish = p.armEvaluatedAnswer(ctx, w)
	}
	if finish == nil {
		body, err = match(ctx)
		return body, err, false
	}
	defer finish()
	stream := p.answerStreamFor(ctx, w)
	if stream == nil {
		body, err = match(ctx)
		return body, err, false
	}
	body, err = match(context.WithValue(ctx, binaryAnswerStreamKey{}, stream))
	if !stream.started {
		return body, err, false
	}
	if err == nil {
		err = stream.finish()
	}
	if err != nil {
		stream.abort(err)
	}
	return nil, nil, true
}

func (p *Proxy) proxyBinaryLogQL(w http.ResponseWriter, r *http.Request, expr *logqlpkg.BinOpExpr, resultType string) {
	if resultType != "matrix" && r.FormValue("time") == "" {
		r = cloneMetricQueryRequest(r, r.FormValue("query"))
		now := strconv.FormatInt(time.Now().UnixNano(), 10)
		r.Form.Set("time", now)
		params := r.URL.Query()
		params.Set("time", now)
		r.URL.RawQuery = params.Encode()
	}
	leftValue, leftScalar := binaryScalarValue(expr.Left, 0)
	rightValue, rightScalar := binaryScalarValue(expr.Right, 0)
	if resultType == "matrix" && !leftScalar && !rightScalar {
		// Only a join of two vector operands needs a shared axis.
		r = alignBinaryRangeRequest(r)
	}
	if s, ok := scalarRootOf(expr, resultType); ok {
		// A number applied to a range aggregation: the range aggregation's answer, its values through the number.
		p.serveScalarRoot(w, r, s)
		return
	}
	// Share the total work budget across siblings as well as nested children.
	r = r.WithContext(binaryEvaluationContext(r.Context()))
	if (leftScalar || rightScalar) && (expr.Op == "and" || expr.Op == "or" || expr.Op == "unless") {
		// Validation refuses a logical/set operation with a number operand before any work (queryplan.Validate,
		// Loki's text); an operand rewritten to a number on the way here gets the same answer.
		if rejection := queryplan.Validate(expr); rejection != nil {
			p.writeErr(w, r.Context(), treeRejection(rejection))
			return
		}
	}
	if leftScalar && rightScalar {
		value, _ := binarySampleValue(leftValue, rightValue, expr.Op, true)
		body, err := binaryConstantResponse(r, value, resultType)
		if err != nil {
			p.writeErr(w, r.Context(), err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
		return
	}
	bodies, failed := p.evaluateBinaryOperands(r, expr, resultType, leftScalar, rightScalar)
	if failed != nil {
		p.writeBinaryOperandFailure(w, failed)
		return
	}
	var result []byte
	var err error
	var streamed bool
	// A union is held whole: its series limit reads the answer (capSeriesToLimit).
	streams := expr.Op != "or"
	if leftScalar {
		result, err, streamed = p.binaryAnswer(r.Context(), w, streams, func(ctx context.Context) ([]byte, error) {
			return matchBinaryScalarContext(ctx, bodies[1], leftValue, true, expr.Op, resultType, expr.ReturnBool)
		})
	} else if rightScalar {
		result, err, streamed = p.binaryAnswer(r.Context(), w, streams, func(ctx context.Context) ([]byte, error) {
			return matchBinaryScalarContext(ctx, bodies[0], rightValue, false, expr.Op, resultType, expr.ReturnBool)
		})
	} else {
		budget := r.Context().Value(binaryEvaluationKey{}).(binaryEvaluationState).budget
		before := *budget
		match := func(ctx context.Context) ([]byte, error) {
			return matchBinaryMetricResultsContext(ctx, bodies[0], bodies[1], expr.Op, resultType, binOpExprToVMInfo(expr), expr.ReturnBool)
		}
		result, err, streamed = p.binaryAnswer(r.Context(), w, streams, match)
		if !streamed && p.readOperandsUnderSampleBound(r, expr, resultType, &bodies, budget, before, err) {
			result, err, streamed = p.binaryAnswer(r.Context(), w, streams, match)
			if err == nil {
				p.metrics.RecordLimitHit(strings.TrimPrefix(flagBinaryMetricMaxOperandSamples, "-"), limitspec.Fallback.String())
			}
		}
	}
	if streamed {
		return
	}
	if err != nil {
		p.writeErr(w, r.Context(), err)
		return
	}
	if expr.Op == "or" {
		// A union is the only operation that can hold more series than either
		// operand, each of which the series limit already bounded.
		if result, err = capSeriesToLimit(r.Context(), result, p.resolvedMaxStatsQuerySeries(r.Context())); err != nil {
			p.writeErr(w, r.Context(), err)
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(result)
}

// evaluateBinaryOperands captures the answers of expr's vector operands, or returns the failure that answers the
// expression. An operand whose capture overflows -backend-max-buffered-response-bytes is read again through an
// operandKeyFilter once the other operand's answer is in (binary_operand_filter.go); a left operand that overflows
// waits for the right one.
func (p *Proxy) evaluateBinaryOperands(r *http.Request, expr *logqlpkg.BinOpExpr, resultType string, leftScalar, rightScalar bool) (bodies [2][]byte, failed *binaryOperandResponse) {
	operands := [2]logqlpkg.Expr{expr.Left, expr.Right}
	vectors := !leftScalar && !rightScalar
	var deferred *binaryOperandResponse // the left operand's overflowing capture, joined after the right one
	for i, operand := range operands {
		if (i == 0 && leftScalar) || (i == 1 && rightScalar) {
			continue
		}
		filterable := vectors && binaryOperandFilterable(expr, i)
		response := p.evaluateBinaryLogQLOperandFiltered(r, operand, resultType, nil, filterable)
		if response.status >= 400 && response.overflowed {
			switch {
			case deferred != nil:
				// Both operands overflow: the answer is the left one's, as without the filter.
				response = deferred
			case filterable && i == 0:
				deferred = response
				continue
			case filterable:
				response = p.evaluateBinaryOperandForJoin(r, expr, 1, bodies[0], response, resultType)
			}
		}
		if response.status >= 400 {
			return bodies, response
		}
		bodies[i] = response.body.Bytes()
	}
	if deferred != nil {
		response := p.evaluateBinaryOperandForJoin(r, expr, 0, bodies[1], deferred, resultType)
		if response.status >= 400 {
			return bodies, response
		}
		bodies[0] = response.body.Bytes()
	}
	return bodies, nil
}

// readOperandsUnderSampleBound answers a join that failed on -binary-metric-max-operand-samples (err) the way an
// operand over the bytes it may buffer is answered: each filterable operand over the bound is read again keeping
// only the series the other operand's keys match (evaluateBinaryOperandForJoin), and the join's budget is given back
// as it was before the failed join (before), so the caller can join once more. It reports whether an operand was read
// again; false leaves err the answer. The join counts samples itself, so a join within the bound costs nothing here.
func (p *Proxy) readOperandsUnderSampleBound(r *http.Request, expr *logqlpkg.BinOpExpr, resultType string, bodies *[2][]byte, budget *binaryExecutionBudget, before binaryExecutionBudget, err error) bool {
	if id, ok := boundOf(err); !ok || id != limitspec.BinaryOperandSamples {
		return false
	}
	limit := requestBoundsFrom(r.Context()).Value(limitspec.BinaryOperandSamples)
	original := *bodies
	*budget = before
	read := false
	for side := range original {
		if !binaryOperandFilterable(expr, side) {
			continue
		}
		if _, over := operandSamplesOver(original[side], limit); !over {
			continue
		}
		// The captured answer's bytes are given back, as for an operand that overflowed its capture.
		held := &binaryOperandResponse{charged: len(original[side])}
		response := p.evaluateBinaryOperandForJoin(r, expr, side, original[1-side], held, resultType)
		if response == held || response.status >= http.StatusBadRequest {
			return false
		}
		bodies[side] = response.body.Bytes()
		read = true
	}
	return read
}

// writeBinaryOperandFailure answers an operand's failure as the expression's.
func (p *Proxy) writeBinaryOperandFailure(w http.ResponseWriter, response *binaryOperandResponse) {
	p.answerPendingOperand(response)
	setReplayContentType(w, response.status)
	w.WriteHeader(response.status)
	_, _ = w.Write(response.body.Bytes())
	if rec, ok := w.(failureRecorder); ok {
		rec.recordFailure(response.failure)
	}
}

// binaryOperandFilterable reports an operand of expr whose overflowing capture may be read again through an
// operandKeyFilter (binary_operand_filter.go).
func binaryOperandFilterable(expr *logqlpkg.BinOpExpr, side int) bool {
	operand := expr.Left
	if side == 1 {
		operand = expr.Right
	}
	ok, _ := operandKeyFilterSide(expr.Op, binOpExprToVMInfo(expr), side)
	return ok && !operandRestoresGrouping(operand)
}

// evaluateBinaryOperandForJoin evaluates the operand on side again, keeping only the series the join with the other
// operand's captured answer reads. overflowed is the operand's failed capture: its budget is given back, and it stays
// the answer when the other answer cannot be read or the filtered capture fails the same way.
func (p *Proxy) evaluateBinaryOperandForJoin(r *http.Request, expr *logqlpkg.BinOpExpr, side int, other []byte, overflowed *binaryOperandResponse, resultType string) *binaryOperandResponse {
	vm := binOpExprToVMInfo(expr)
	keys, err := binaryOperandKeys(other, vm)
	if err != nil {
		return overflowed
	}
	if state, ok := r.Context().Value(binaryEvaluationKey{}).(binaryEvaluationState); ok && state.budget != nil {
		// The failed capture is released.
		state.budget.bytes += overflowed.charged
	}
	operand := expr.Left
	if side == 1 {
		operand = expr.Right
	}
	_, oneSide := operandKeyFilterSide(expr.Op, vm, side)
	seed := maphash.MakeSeed()
	filter := newOperandKeyFilter(vm, keys, nil, oneSide, seed)
	response := p.evaluateBinaryLogQLOperandFiltered(r, operand, resultType, filter, true)
	if oneSide && response.status < 400 && len(filter.repeated) > 0 {
		// Keys repeated on the one side are kept for the matcher's duplicate checks: read once more with them.
		if state, ok := r.Context().Value(binaryEvaluationKey{}).(binaryEvaluationState); ok && state.budget != nil {
			state.budget.bytes += response.charged
		}
		again := newOperandKeyFilter(vm, keys, filter.repeated, true, seed)
		response = p.evaluateBinaryLogQLOperandFiltered(r, operand, resultType, again, true)
		if response.status < 400 && len(again.repeated) > 0 {
			// The answer changed between the reads: answer as without the filter.
			return overflowed
		}
	}
	if response.status >= 400 && response.overflowed {
		return overflowed
	}
	return response
}

// alignBinaryRangeRequest moves start and end down to multiples of step before
// the operands are evaluated. Operands with different range windows take
// different execution paths: sliding windows are evaluated at start+k*step,
// tumbling windows come from VictoriaLogs buckets on the epoch-aligned grid.
// Sharing one aligned axis lets the join match samples, and mirrors Loki's
// query frontend with align_queries_with_step. Requests without a parseable
// start, end or step are returned unchanged.
func alignBinaryRangeRequest(r *http.Request) *http.Request {
	start, startOK := parseLokiTimeToUnixNano(r.FormValue("start"))
	end, endOK := parseLokiTimeToUnixNano(r.FormValue("end"))
	step, stepOK := parsePositiveStepDuration(r.FormValue("step"))
	if !startOK || !endOK || !stepOK || end < start {
		return r
	}
	stepNs := int64(step)
	alignedStart, alignedEnd := start-start%stepNs, end-end%stepNs
	if alignedStart == start && alignedEnd == end {
		return r
	}
	aligned := cloneMetricQueryRequest(r, r.FormValue("query"))
	params := aligned.URL.Query()
	for key, value := range map[string]int64{"start": alignedStart, "end": alignedEnd} {
		encoded := strconv.FormatInt(value, 10)
		aligned.Form.Set(key, encoded)
		if aligned.Method == http.MethodPost {
			aligned.PostForm.Set(key, encoded)
		}
		params.Set(key, encoded)
	}
	aligned.URL.RawQuery = params.Encode()
	return aligned
}

func validateBinaryVectorCardinality(ctx context.Context, left, right []byte, op string, vm *physical.Matching, leftScalar, rightScalar bool) (float64, error) {
	if leftScalar || rightScalar || op == "and" || op == "or" || op == "unless" {
		return 0, nil
	}
	if vm == nil {
		return firstVectorMatchFailure(ctx, left, right, nil, nil, false, false)
	}
	on := vm.On
	if vm.MatchOn && on == nil {
		on = []string{}
	}
	return firstVectorMatchFailure(ctx, left, right, on, vm.Ignoring,
		vm.GroupSide == "group_left" || len(vm.GroupLeft) > 0,
		vm.GroupSide == "group_right" || len(vm.GroupRight) > 0)
}
