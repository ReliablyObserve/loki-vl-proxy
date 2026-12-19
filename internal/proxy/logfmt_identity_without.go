package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// serveLogfmtIdentityWithout answers vector aggregations whose innermost one has a `without` clause over a bare
// `| logfmt` range function of the identity's shape (lower.WithoutOverLogfmtIdentity). Loki groups such a clause by every label of the
// operand's series but the excluded ones, the keys the parser extracts included; the handlers' stats read groups by
// the stream alone, so the extracted keys never reached a series. The range function is asked alone through the
// identity route (askIdentityLeaf: its stats reads, settled steps and caches, as the function asked by a client) under
// the folded operands' ceiling, the aggregations run on its answer here (aggregateIdentityLeaf), and the request's
// series limit is held on the aggregation's own series (holdWrappedSeriesLimit), as Loki counts it. A request that
// keeps partial series (Logs Drilldown), a range function with an offset, and a leaf the identity route turns away or
// refuses are left to the handlers.
//
// A window of more distinct lines than the folded operands' ceiling is one the identity route refuses after reading
// it: the window's distinct lines are counted first (lower.LogfmtIdentityLineBound, the count the identity route
// reads again from the request), the handlers' answer asked beside the count, and past the ceiling that answer is the
// query's, at the handlers' time (the open past-bound case keeps the handlers' series). The verdict is kept on this
// replica (memory only) per range function and window length, so a moved or refreshed window asks the handlers or
// the identity route alone.
func (p *Proxy) serveLogfmtIdentityWithout(w http.ResponseWriter, r *http.Request, query string, instant bool) (int, bool) {
	if !p.lokiCompatibleProfile() || requestKeepsPartialSeries(r.Context()) || sentParserFlagsText(r.Context()) != "" {
		return 0, false
	}
	if asked, _ := r.Context().Value(identityWithoutHandlersKey{}).(bool); asked {
		return 0, false // the handlers' answer asked beside the count
	}
	if !lower.WithoutOverLogfmtIdentity(resolvedPlan(query)) {
		return 0, false
	}
	expr, ok := sharedLogQLExpr(query) // read only
	if !ok {
		return 0, false
	}
	tp := logfmtFlaggedPlan(r.Context(), expr, instant, false)
	if tp == nil || len(tp.aggs) == 0 {
		return 0, false
	}
	leaf := expr
	for {
		agg, ok := leaf.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		leaf = agg.Inner
	}
	ra, ok := leaf.(*logqlpkg.RangeAggregation)
	if !ok || ra.Offset != "" {
		return 0, false
	}
	text := leaf.String()
	plan := p.logfmtIdentityPlan(text)
	if plan == nil {
		return 0, false
	}
	start, end, _, err := orderedJSONMetricTimes(r, !instant)
	if err != nil {
		return 0, false
	}
	from := start.Add(-ra.RangeDuration)
	started := time.Now()
	r = r.WithContext(withLineBoundCounts(r.Context()))
	ctx := r.Context()
	memo := p.identityWithoutMemoKey(ctx, text, end.Sub(from))
	switch verdict := p.identityWithoutVerdict(ctx, memo); verdict {
	case identityWithoutPast:
		p.recordLogfmtIdentityLine("wrapped_without_past_memo", started)
		return 0, false
	case identityWithoutUnknown:
		selector, serr := p.logfmtIdentitySelector(ctx, plan)
		if serr != nil {
			return 0, false
		}
		handlers := r.WithContext(context.WithValue(ctx, identityWithoutHandlersKey{}, true))
		wait, stop, release := p.askUnflaggedBeside(handlers, query, instant, !p.flagScreenAskAfter)
		within, known := p.logfmtIdentityLinesWithin(ctx, logfmtIdentityLineText(selector, lower.LogfmtIdentityLineBound(foldedGroupsSeriesCeiling)...), from, end, foldedGroupsSeriesCeiling)
		if known && !within {
			p.rememberIdentityWithout(ctx, memo, identityWithoutPast)
			res := wait()
			release()
			if res == nil {
				return 0, false
			}
			p.recordLogfmtIdentityLine("wrapped_without_past", started)
			return writeLabelReplaced(w, res, labelTransforms{}), true
		}
		stop()
		release()
		if known {
			p.rememberIdentityWithout(ctx, memo, identityWithoutWithin)
		}
	}
	folded := wrappedReducesSeries(tp)
	answer := func(endNs int64) *bufferedResponseWriter {
		child := p.askIdentityLeaf(r, text, instant, endNs, folded)
		if child.code == http.StatusOK {
			child.body = aggregateIdentityLeaf(child.body, tp, !instant)
		}
		return child
	}
	res := answer(0)
	switch {
	case res.code == http.StatusOK:
	case !folded && res.code == http.StatusBadRequest:
		// The range function's own error (its series limit) is the query's: nothing above it reduces its series.
	default:
		p.rememberIdentityWithout(ctx, memo, identityWithoutPast)
		p.recordLogfmtIdentityLine("wrapped_without_refused", started)
		return 0, false
	}
	p.recordLogfmtIdentityLine("wrapped_without", started)
	if folded {
		res = p.holdWrappedSeriesLimit(r, res, answer, instant)
	}
	return writeLabelReplaced(w, res, labelTransforms{}), true
}

// identityWithoutHandlersKey marks the handlers' answer of a without aggregation asked beside its line count
// (serveLogfmtIdentityWithout): the handlers answer it, not the identity's operand.
type identityWithoutHandlersKey struct{}

// identityWithoutMemo is how long a replica keeps a range function's verdict over a window length: past the folded
// operands' ceiling or within it.
const identityWithoutMemo = 10 * time.Minute

const (
	identityWithoutUnknown = iota
	identityWithoutWithin
	identityWithoutPast
)

// identityWithoutMemoKey names text's verdict over a window of span on this replica, in the request's scope.
func (p *Proxy) identityWithoutMemoKey(ctx context.Context, text string, span time.Duration) string {
	in := appendField(nil, p.caps.Backend().Digest())
	in = appendField(in, p.contextScopeFingerprint(ctx))
	in = appendField(in, text)
	in = appendField(in, strconv.FormatInt(int64(span/time.Minute), 10))
	sum := sha256.Sum256(in)
	return "logfmt_identity_without:v1:" + hex.EncodeToString(sum[:])
}

func (p *Proxy) identityWithoutVerdict(ctx context.Context, key string) int {
	if p.cache == nil {
		return identityWithoutUnknown
	}
	if v, hit := p.cachePeek(ctx, p.cache, key); hit && len(v) == 1 {
		return int(v[0])
	}
	return identityWithoutUnknown
}

// rememberIdentityWithout keeps a verdict on this replica alone (memory only, never the shared tiers).
func (p *Proxy) rememberIdentityWithout(_ context.Context, key string, verdict int) {
	if p.cache != nil {
		p.cache.SetLocalOnlyWithTTL(key, []byte{byte(verdict)}, identityWithoutMemo)
	}
}
