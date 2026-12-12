package lower

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// StatsRead is the typed stats read of a metric plan that VictoriaLogs answers in one stats query: base, the log
// query of the range aggregation as the lowering writes it before its stats, and stats, the stats pipes after it.
// base printed and followed by stats is the text Plan writes for the plan. The proxy builds the counting read of a
// numeric label filter from it (a projected unpack, logsql.ProjectUnpack) beside the text, which it keeps whole.
//
// ok is false for any plan but a sum, count, min, max or avg, by labels or none, over a count_over_time, rate,
// bytes_over_time or bytes_rate with no unwrap, and for one whose text holds a part the lowering writes as text: the
// derivation of detected_level or service_name, the restore of stream labels, the pipes that resolve parsed keys, and
// the fold of a without clause.
func StatsRead(p *queryplan.Plan, prof Profile) (base logsql.Query, stats []logsql.Pipe, ok bool) {
	va, ra, ok := statsReadRoot(p)
	if !ok {
		return logsql.Query{}, nil, false
	}
	prof = prof.withAliasReads(p.Root)
	b, err := buildVectorAgg(va, ra, ra.In, prof)
	if err != nil || b.without || b.keys != "" || b.log.restore != "" || b.log.levelChain {
		return logsql.Query{}, nil, false
	}
	if chain, service := b.derives(); chain || service {
		return logsql.Query{}, nil, false
	}
	return b.log.query, b.stats, true
}

// Read is a plan's typed stats read (StatsRead): Base and Stats, set when OK.
type Read struct {
	Base  logsql.Query
	Stats []logsql.Pipe
	OK    bool
}

// PlanQueryRead is PlanQuery, and for a plan StatsRead answers, its typed stats read from the same build: the
// operator's text is the read printed, and the plan is lowered once for both.
func PlanQueryRead(query string, p *queryplan.Plan, prof Profile) (physical.Op, Read, error) {
	va, ra, ok := statsReadRoot(p)
	if !ok || prof.spent() {
		op, err := PlanQuery(query, p, prof)
		return op, Read{}, err
	}
	if err := ScreenRoute(query, p); err != nil {
		return nil, Read{}, err
	}
	prof = prof.withAliasReads(p.Root)
	b, err := buildVectorAgg(va, ra, ra.In, prof)
	if err != nil {
		return nil, Read{}, err
	}
	op := b.op(string(va.Op), prof)
	if guarded, changed := exactRegexpsOpChanged(op, prof); changed {
		// The typed read is the unguarded text's: the operator alone is handed on.
		return guarded, Read{}, nil
	}
	if b.without || b.keys != "" || b.log.restore != "" || b.log.levelChain {
		return op, Read{}, nil
	}
	if chain, service := b.derives(); chain || service {
		return op, Read{}, nil
	}
	return op, Read{Base: b.log.query, Stats: b.stats, OK: true}, nil
}

// statsReadRoot is the vector aggregation and its range aggregation of a plan StatsRead may answer: a vector
// aggregation the proxy does not evaluate, over a range aggregation with no unwrap.
func statsReadRoot(p *queryplan.Plan) (*queryplan.VectorAgg, *queryplan.RangeAgg, bool) {
	va, ok := p.Root.(*queryplan.VectorAgg)
	if !ok || evaluates(va) {
		return nil, nil, false
	}
	ra, ok := va.In.(*queryplan.RangeAgg)
	if !ok || unwrapStage(ra.In) != nil {
		return nil, nil, false
	}
	return va, ra, true
}
