package lower

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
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
	va, isVector := p.Root.(*queryplan.VectorAgg)
	if !isVector || evaluates(va) {
		return logsql.Query{}, nil, false
	}
	ra, isRange := va.In.(*queryplan.RangeAgg)
	if !isRange || unwrapStage(ra.In) != nil {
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
