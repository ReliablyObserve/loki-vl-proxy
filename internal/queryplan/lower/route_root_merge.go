package lower

import (
	"slices"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// The route of a range function at the root over an unwrapped label after a json or logfmt parser of every key, on a
// profile whose handlers answer it from the buckets of its series (Profile RootMerge): the proxy's bucket merge
// (bare_root_bucket_merge.go) reads the canonical value of each series (the root identity) and merges Loki's windows
// from per-bucket partial aggregates. The rule decides the requests the merge sends whatever VictoriaLogs answers; what
// it reads from the answers (a window over the series limit, stored fields the canonical value does not hold, a stats
// answer too large or slower than the raw rows, rows enough to read a shorter grid in parts) sends a request to the
// raw evaluator or the time chunks, and route parity holds the rule to the handlers under the stub answers, which never
// reach those verdicts.

const (
	// rootMergePartsBuckets is the fewest buckets of a window the merge reads in time parts side by side when two stats
	// read slots or more are free (the proxy's rootPartsBuckets and rootReadPartsFor).
	rootMergePartsBuckets = 360
	// rootMergeCountBound is the series limit from which the merge counts no series first (the proxy's
	// rootFirstCountRows: its count reads twice as many rows as the limit).
	rootMergeCountBound = 10_000
	// rootMergeRawSpan is the shortest window of an instant request whose raw read the handlers start beside the merge's
	// probes (the proxy's rootSpeculateSpan): which of the two answers first decides the route.
	rootMergeRawSpan = 3 * time.Hour
)

// rootMergeRange reports a range aggregation the bucket merge answers as the query root: a function the route rule
// merges from buckets (stdvar, the deviation squared, is left to the translator), the root identity of a parser of
// every key (rootIdentityParser), label filters only on __error__ (any other label is one of the line the raw evaluator
// replays) and after the unwrap only `__error__=""` (errorLabelEmpty): any other filter there may keep or drop the rows
// the conversion rejects otherwise than the merge reads them.
func rootMergeRange(ra *queryplan.RangeAgg) bool {
	if !routeUnwrapOps[ra.Op] {
		return false
	}
	if _, ok := rootIdentityParser(ra); !ok {
		return false
	}
	unwrapped := false
	for _, st := range ra.In.Stages {
		switch s := st.(type) {
		case *queryplan.Unwrap:
			unwrapped = true
		case *queryplan.LabelFilter:
			if !onlyErrorLabel(s.Expr) || unwrapped && !errorLabelEmpty(s.Expr) {
				return false
			}
		default:
			if unwrapped {
				return false
			}
		}
	}
	return true
}

// RootIdentityOperand reports a plan whose root is a binary operation with a range function as an operand whose series
// are a parser's root dynamic identity (RootDynamicUnwrapIdentity). The handlers evaluate each operand as a query of its
// own, so the operand takes the bucket merge on a profile that has it (Profile RootMerge), as it does at the root.
func RootIdentityOperand(p *queryplan.Plan) bool {
	b, ok := p.Root.(*queryplan.BinOp)
	if !ok {
		return false
	}
	for _, n := range [2]queryplan.Node{b.L, b.R} {
		if RootDynamicUnwrapIdentity(&queryplan.Plan{Root: n}) {
			return true
		}
	}
	return false
}

// onlyErrorLabel reports whether every leaf of the label filter e is on __error__.
func onlyErrorLabel(e *logql.LabelFilterExpr) bool {
	if e == nil {
		return false
	}
	if !e.IsLeaf() {
		return onlyErrorLabel(e.Left) && onlyErrorLabel(e.Right)
	}
	return e.Name == "__error__"
}

// errorLabelEmpty reports whether the label filter e is `__error__=""` alone: after the unwrap it drops the samples the
// conversion rejects, so no row of the window fails the query.
func errorLabelEmpty(e *logql.LabelFilterExpr) bool {
	return e != nil && e.IsLeaf() && e.Name == "__error__" && e.Cmp == "=" && e.Kind == logql.LabelFilterValueString && e.Value == ""
}

// rootMergeRoute is the route of the range aggregation ra at the root that rootMergeRange names, for req, or the reason
// the rule does not route the request: a range shorter than the step (the windows are disjoint: the raw evaluator reads
// each one's lines), no bucket grid, an instant window whose raw read races the probes, and a window read in time parts:
// the parts run side by side and each probes the levels of its window, which a part's probe answered first covers for
// the next (the cached presence mask), so the requests the parts send depend on which part is answered first.
func rootMergeRoute(ra *queryplan.RangeAgg, prof Profile, req RouteRequest) (MetricRoute, error) {
	const kind = "RangeAgg"
	ident := prof
	ident.RootIdentity = true
	op, err := rangeAgg(ra, ident)
	if err != nil {
		return MetricRoute{}, err
	}
	q, ok := op.(physical.VLQuery)
	if !ok {
		return MetricRoute{}, routeError(kind, "operator")
	}
	r := MetricRoute{Op: ra.Op, Range: ra.Range, Offset: ra.Offset, Text: q.Text, RootMerge: true, LevelProbe: true, Counted: true}
	r.SeriesCount = prof.SeriesLimit > 0 && prof.SeriesLimit < rootMergeCountBound
	if u := unwrapStage(ra.In); u.Converter == "" && slices.Contains([]logql.RangeOp{logql.RangeMinOverTime, logql.RangeMaxOverTime, logql.RangeFirstOverTime, logql.RangeLastOverTime}, ra.Op) {
		r.ExtremeText = true
	}
	if r.Window, r.Bucket, err = routeWindow(kind, ra.Range, req); err != nil {
		return MetricRoute{}, err
	}
	if err := routeOffset(kind, ra.Offset, ra.Range, req); err != nil {
		return MetricRoute{}, err
	}
	switch {
	case r.Window == WindowPhase:
		return MetricRoute{}, routeError(kind, "root window")
	case r.Window == WindowInstant && ra.Range >= rootMergeRawSpan:
		return MetricRoute{}, routeError(kind, "root raw race")
	case r.Window != WindowInstant && (req.Span+ra.Range)/r.Bucket >= rootMergePartsBuckets && prof.StatsSlots >= 2:
		return MetricRoute{}, routeError(kind, "root parts")
	}
	return r, nil
}
