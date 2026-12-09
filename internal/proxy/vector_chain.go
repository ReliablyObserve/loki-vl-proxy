package proxy

import (
	"context"
	"net/http"
	"strings"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// A vector chain (lower.VectorChainOf) is answered by the proxy: its operand (the range aggregation at the bottom of the
// root's vector aggregations, or the innermost level with it) is evaluated as a request of its own, through the
// handler that answers it at the root (whose series are Loki's), and every level above it is folded over that answer,
// innermost first, at each step. The string translator writes these chains as one LogsQL query whose series are not
// Loki's on most request kinds (internal/querycorpus TestVectorChainsMatchLoki).

// vectorChain is a chain as the handlers serve it: its levels as the query's tree holds them, innermost first, and
// the operand they read (a range aggregation, or a vector aggregation over one).
type vectorChain struct {
	levels  []*logqlpkg.VectorAggregation
	operand logqlpkg.Expr
}

// vectorChainOf is the vector chain of the query the handler reads, and false for any other query: with
// -query-plan-lowering off, with Loki's structured-metadata series (-structured-metadata-series-identity: the operand's
// series then also split by structured metadata, which the chains' recorded answers do not cover), and for a query
// without the words every chain holds (vectorChainScreen). The plan decides (lower.VectorChainOf); the levels and the
// operand are read from the query's shared parse, which the plan was built from.
func (p *Proxy) vectorChainOf(ctx context.Context, query string) (vectorChain, bool) {
	if !p.queryPlanLowering || metadataSeriesOf(ctx) != nil {
		return vectorChain{}, false
	}
	return vectorChainOfServed(query)
}

// vectorChainOfServed is the vector chain of a query the handlers read, after the text screen (vectorChainScreen),
// and false for any other query.
func vectorChainOfServed(query string) (vectorChain, bool) {
	if !vectorChainScreen(query, spelledOtherwise(query)) {
		return vectorChain{}, false
	}
	return vectorChainOfQuery(query)
}

// vectorChainOfQuery is the vector chain of query read from its shared plan and parse, and false for any other query.
func vectorChainOfQuery(query string) (vectorChain, bool) {
	chain, ok := lower.VectorChainOf(resolvedPlan(query))
	if !ok {
		return vectorChain{}, false
	}
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return vectorChain{}, false
	}
	levels := make([]*logqlpkg.VectorAggregation, len(chain.Levels))
	for i := len(levels) - 1; i >= 0; i-- {
		agg, ok := expr.(*logqlpkg.VectorAggregation)
		if !ok {
			return vectorChain{}, false
		}
		levels[i] = agg
		expr = agg.Inner
	}
	switch expr.(type) {
	case *logqlpkg.RangeAggregation, *logqlpkg.VectorAggregation:
		return vectorChain{levels: levels, operand: expr}, true
	}
	return vectorChain{}, false
}

// vectorChainScreen reports the words every vector chain holds, in every spelling the parser reads (containsWord): an
// unwrap and a range function taken per series (lower.VectorChainOf reads only those). It allocates nothing; the plan
// decides.
func vectorChainScreen(query string, other bool) bool {
	if !containsWord(query, "unwrap", other) {
		return false
	}
	for _, fn := range dynamicIdentityFuncs {
		if containsWord(query, fn, other) {
			return true
		}
	}
	return false
}

// serveVectorChain answers a vector chain on w and returns the status it wrote. The operand is evaluated as a binary
// operand is (evaluateBinaryLogQLOperand: through the query or query_range handler, with its own parser probes,
// conversion and parser error checks, and Loki's errors as that handler answers them), marked as the operand of a
// fold (withFoldedGroups), so its own answer is bounded by foldedGroupsSeriesCeiling and Loki's series limit applies to
// the chain's answer only. A range whose operand passes the manual metric response limit is evaluated on halves of its
// steps (foldedAggregationResponse). store keeps a successful answer (the handler's response cache).
func (p *Proxy) serveVectorChain(w http.ResponseWriter, r *http.Request, chain vectorChain, resultType string, store func([]byte)) int {
	start := time.Now()
	evaluate := func(r *http.Request) *bufferedResponseWriter {
		op := p.evaluateBinaryLogQLOperand(r, chain.operand, resultType)
		return &bufferedResponseWriter{header: op.header, body: op.body.Bytes(), code: op.status, failure: op.failure}
	}
	fold := func(body []byte) []byte { return foldVectorChain(body, chain.levels) }
	buf := p.foldedAggregationResponse(withLabellessAvg(withFoldedGroups(r)), evaluate, fold, resultType, 0)
	copyHeaders(w.Header(), buf.Header())
	if buf.code != 0 && buf.code != http.StatusOK {
		// The operand's handler answered through the error layer: sent as written.
		p.observeInternalOperation(r.Context(), vectorChainOperation, "operand_failed", time.Since(start))
		setReplayContentType(w, buf.code)
		w.WriteHeader(buf.code)
		_, _ = w.Write(buf.body)
		return buf.code
	}
	body, err := capSeriesToLimit(r.Context(), buf.body, p.resolvedMaxStatsQuerySeries(r.Context()))
	if err != nil {
		p.observeInternalOperation(r.Context(), vectorChainOperation, "series_limit", time.Since(start))
		return p.writeErr(w, r.Context(), err)
	}
	p.observeInternalOperation(r.Context(), vectorChainOperation, "folded", time.Since(start))
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- the fold's own JSON
	if store != nil {
		store(body)
	}
	return http.StatusOK
}

// labellessAvgKey marks the operand of a vector chain: an avg_over_time in it grouped by labels of its own counts the
// lines without the unwrapped label (lower Profile LabellessAvg), as the Loki server answers it.
type labellessAvgKey struct{}

// withLabellessAvg marks r as the operand of a vector chain (labellessAvgKey).
func withLabellessAvg(r *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), labellessAvgKey{}, true))
}

// labellessAvgFrom reports a context marked by withLabellessAvg.
func labellessAvgFrom(ctx context.Context) bool {
	marked, _ := ctx.Value(labellessAvgKey{}).(bool)
	return marked
}

// vectorChainOperation names a vector chain's request in loki_vl_proxy_internal_operation_total and
// loki_vl_proxy_internal_operation_duration_seconds: the operand's evaluation and the fold, by outcome (folded,
// operand_failed, series_limit).
const vectorChainOperation = "vector_chain"

// foldVectorChain applies the levels of a chain (sum, avg, min, max and count), innermost first, to a matrix or
// vector answer, as the levels of an aggregation over a binary operation are folded (foldBinaryAggregation).
func foldVectorChain(body []byte, levels []*logqlpkg.VectorAggregation) []byte {
	for _, agg := range levels {
		body = foldBinaryAggregation(body, agg)
	}
	return body
}

// vectorChainResponseVersion fences the answers cached before the handlers served vector chains by folding the answer
// of their operand (lower.VectorChainOf): the string translator's single query then, whose series were not
// Loki's on most request kinds (internal/querycorpus TestVectorChainsMatchLoki).
const vectorChainResponseVersion = "@vector-chain-v1:"

// vectorChainResponseKeyVersion is the fence of a query whose plan holds a vector chain (lower.HoldsVectorChain). It
// is read from the query's shared plan after the chain's text screen (vectorChainScreen, read as dynamicQuery lower
// cases the keywords; a word with U+0130, which lower cases to i, is compared case-folded), so no other query's key
// changes. It does not read the -query-plan-lowering flag or the structured-metadata series identity: where the
// handlers do not serve the chain, the fence costs one more cache miss.
func vectorChainResponseKeyVersion(query string) string {
	query = dynamicQuery(query)
	if !vectorChainScreen(query, strings.Contains(query, "İ")) {
		return ""
	}
	if plan := resolvedPlan(fenceVariablesResolved(query)); plan != nil && lower.HoldsVectorChain(plan) {
		return vectorChainResponseVersion
	}
	return ""
}
