package proxy

import (
	"net/http"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// holdsBinaryOperand reports an operand of a ranking, stddev or stdvar whose answer is a binary operation's under
// aggregations and label_replace calls (`sum by (x) (a / b)`, `label_replace(a / b, ...)`): the translation of such an
// operand is the marker of the binary operation's queries, never a query VictoriaLogs reads, so the post-aggregation
// handlers evaluate it as a query of its own (serveOperandAsQuery). A binary operation itself is evaluated by the binary
// route (proxyBinaryLogQL).
func holdsBinaryOperand(e logqlpkg.Expr) bool {
	for {
		switch x := e.(type) {
		case *logqlpkg.BinOpExpr:
			return true
		case *logqlpkg.VectorAggregation:
			e = x.Inner
		case *logqlpkg.OpaqueMetricExpr:
			if x.Func != "label_replace" || x.Inner == nil {
				return false
			}
			e = x.Inner
		default:
			return false
		}
	}
}

// evaluatesSidesApart reports a query the proxy answers by evaluating the sides of a binary operation apart, each
// range vector with its own offset as Loki does, so offsets on some of its range vectors only need no one time shift
// of the whole query (extractLogQLOffset): a binary operation, the sum, avg, min, max and count aggregations over one
// (binaryAggregationChain), and a topk, bottomk, sort, sort_desc, stddev or stdvar whose operand holds one (the
// post-aggregation handlers: holdsBinaryOperand).
func evaluatesSidesApart(expr logqlpkg.Expr) bool {
	if _, ok := expr.(*logqlpkg.BinOpExpr); ok {
		return true
	}
	if _, _, aggregated := binaryAggregationChain(expr); aggregated {
		return true
	}
	agg, ok := expr.(*logqlpkg.VectorAggregation)
	if !ok {
		return false
	}
	switch agg.Op {
	case logqlpkg.VectorTopK, logqlpkg.VectorBottomK, logqlpkg.VectorSort, logqlpkg.VectorSortDesc,
		logqlpkg.VectorStddev, logqlpkg.VectorStdvar:
		return holdsBinaryOperand(agg.Inner)
	}
	return false
}

// serveRangeBinaryOperand answers the operand of a ranking, stddev or stdvar on query_range when its answer is a binary
// operation's and reports whether it did: a binary operation by the binary route (proxyBinaryLogQL), operand by operand,
// as the instant handler and a binary at the root are (the translation drops a bool modifier and the right side of and,
// or and unless); one under aggregations or label_replace calls as a query of its own (serveOperandAsQuery).
func (p *Proxy) serveRangeBinaryOperand(w http.ResponseWriter, r *http.Request, operand logqlpkg.Expr) bool {
	if binary, ok := operand.(*logqlpkg.BinOpExpr); ok {
		p.proxyBinaryLogQL(w, r, binary, "matrix")
		return true
	}
	return p.serveWrappedBinaryOperand(w, r, operand, "matrix")
}

// serveWrappedBinaryOperand answers an operand that is a binary operation under aggregations or label_replace calls as
// a query of its own (serveOperandAsQuery) and reports whether it did; a binary operation itself, or any other operand,
// is left to the caller.
func (p *Proxy) serveWrappedBinaryOperand(w http.ResponseWriter, r *http.Request, operand logqlpkg.Expr, resultType string) bool {
	if _, binary := operand.(*logqlpkg.BinOpExpr); binary {
		return false
	}
	if !holdsBinaryOperand(operand) {
		if r = p.rootSumOperandRequest(r, operand); r == nil {
			return false
		}
	}
	p.serveOperandAsQuery(w, r, operand, resultType)
	return true
}

// serveOperandAsQuery answers the operand of a ranking, stddev or stdvar as a query of its own through the query
// handlers (evaluateBinaryLogQLOperand: the request's bounds and tenant, the shared evaluation budget, the operand's
// own response cache) and writes its answer, or its error, to w.
func (p *Proxy) serveOperandAsQuery(w http.ResponseWriter, r *http.Request, operand logqlpkg.Expr, resultType string) {
	response := p.evaluateBinaryLogQLOperand(r, operand, resultType)
	if response.status >= http.StatusBadRequest {
		copyOwnLimitHeader(w.Header(), response.Header())
		setReplayContentType(w, response.status)
		w.WriteHeader(response.status)
		_, _ = w.Write(response.body.Bytes())
		if rec, ok := w.(failureRecorder); ok {
			rec.recordFailure(response.failure)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(response.body.Bytes()) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- the operand handler's own JSON
}

// rootSumOperand reports the operand of a ranking that is a sum over time with the root dynamic identity (lower.RootSumOperand),
// under label_replace calls: Loki ranks one series per stream and set of parsed labels, which only the operand's own
// query names (the stats read of a ranking's operand groups by the stream and the level, as the sum did at the root
// before issue 2072).
func rootSumOperand(e logqlpkg.Expr) bool {
	plan := resolvedPlan(dynamicQuery(e.String()))
	return plan != nil && lower.RootSumOperand(plan.Root)
}

// rootSumOperandRequest is the request a sum operand with the root dynamic identity is served with (rootSumOperand),
// nil for any other operand and for a sum over an extraction list or after logfmt whose series cannot be proved: that
// one keeps the route it had (rootListUnproven). The request remembers the field listing the gate read, so the
// operand's own query does not read it again.
func (p *Proxy) rootSumOperandRequest(r *http.Request, e logqlpkg.Expr) *http.Request {
	if !rootSumOperand(e) {
		return nil
	}
	for o, ok := e.(*logqlpkg.OpaqueMetricExpr); ok && o.Inner != nil; o, ok = e.(*logqlpkg.OpaqueMetricExpr) {
		e = o.Inner
	}
	r = r.WithContext(withRootFieldMemo(r.Context()))
	spec, ok := parseBareParserMetricCompatSpec(e.String())
	if !ok {
		return r
	}
	end, ok := parseFlexibleUnixNanos(r.FormValue("end"))
	start, startOK := parseFlexibleUnixNanos(r.FormValue("start"))
	if !ok || !startOK {
		if end, ok = parseFlexibleUnixNanos(r.FormValue("time")); !ok {
			end = time.Now().UnixNano()
		}
		start = end
	}
	if p.rootListUnproven(r.Context(), e.String(), spec, start, end) {
		return nil
	}
	return r
}

// rootLabelReplaceOperand is rootSumOperandRequest for a sum under label_replace calls (specs of them).
func (p *Proxy) rootLabelReplaceOperand(r *http.Request, specs int, e logqlpkg.Expr) *http.Request {
	if specs == 0 {
		return nil
	}
	return p.rootSumOperandRequest(r, e)
}
