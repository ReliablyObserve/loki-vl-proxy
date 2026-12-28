package lower

import (
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus/plancorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// delegatedPlans are the plan corpus's plans whose lowering does not write the whole query (the route rule delegates
// them, or the plan declares their template stages): the queries on which the entry points decide whether the proxy
// evaluates the template stages.
func delegatedPlans(b *testing.B) []*queryplan.Plan {
	b.Helper()
	qs, err := plancorpus.Queries("../../..")
	if err != nil {
		b.Fatal(err)
	}
	var out []*queryplan.Plan
	for _, q := range qs {
		expr, err := logql.Parse(q)
		if err != nil {
			continue
		}
		p, err := queryplan.Build(expr, queryplan.Inputs{})
		if err != nil {
			continue
		}
		queryplan.Resolve(p)
		if _, err := RouteQuery(p, Profile{}, RouteRequest{}); err == nil || err == ErrBudgetExhausted {
			continue
		}
		out = append(out, p)
	}
	if len(out) == 0 {
		b.Fatal("no delegated plan in the corpus")
	}
	b.Logf("%d delegated plans", len(out))
	return out
}

// BenchmarkRouteQueryDelegated is the route rule over the corpus's delegated plans, one op per plan set: the cost a
// request whose lowering delegates pays for the decision (on the template branch, the declaration and its reach).
func BenchmarkRouteQueryDelegated(b *testing.B) {
	plans := delegatedPlans(b)
	b.ReportAllocs()
	for b.Loop() {
		for _, p := range plans {
			_, _ = RouteQuery(p, Profile{}, RouteRequest{})
		}
	}
}
