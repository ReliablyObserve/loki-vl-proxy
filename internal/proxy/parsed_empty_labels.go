package proxy

import (
	"context"
	"strings"

	fj "github.com/valyala/fastjson"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// Loki keeps a parsed label whose value is the empty string: a `| regexp` named group that matched nothing or took
// no part in the match is set to "" on every line the regexp matched, as is every placeholder of a `| pattern` on a
// line it matched, and a `label_format` template that renders nothing writes its label empty. A line a regexp does
// not match keeps its labels, and a `| json` or `| logfmt` key the line does not hold gives no label. VictoriaLogs
// leaves an empty field out of its rows and groups an absent field as "" in a stats answer, so the proxy reads its
// answers with the query's capture sets (translate.CaptureSet: which stages set their labels on which rows) and
// keeps the empty labels those stages set, while an empty value of a parsed key stays left out.

// queryCaptureSets are the decided capture sets (translate.CaptureSet.Decided) of a log query's regexp, pattern
// and label_format stages, in pipeline order; nil for a query the parser rejects or one with none. The query's
// parse is the one the request's validation kept (parsedLogQuery): the sets are read from it, never from a parse
// of their own.
func queryCaptureSets(query string) []translate.CaptureSet {
	lq, err := parsedLogQuery(query)
	if err != nil {
		return nil
	}
	return pipelineCaptureSets(lq.Pipeline)
}

// pipelineCaptureSets is queryCaptureSets of a parsed pipeline: each stage's set as the stages after it leave it
// (translate.CaptureSet.After: a later drop, keep or label_format takes a name out or renames it, as Loki's pipeline
// does).
func pipelineCaptureSets(pipeline []logqlpkg.Stage) []translate.CaptureSet {
	var sets []translate.CaptureSet
	for i, stage := range pipeline {
		var set translate.CaptureSet
		switch st := stage.(type) {
		case *logqlpkg.LabelFormatStage:
			// A template writes its label on every line, whatever it renders; a rename only where the source is.
			var names []string
			for _, f := range st.Formats {
				if !f.Rename && !containsString(names, f.Name) {
					names = append(names, f.Name)
				}
			}
			if len(names) == 0 {
				continue
			}
			set = translate.CaptureSet{Names: names, Always: true, Format: true}
		case *logqlpkg.ParserStage:
			switch st.Type {
			case logqlpkg.ParserRegexp:
				set = translate.RegexpCaptureSet(st.Param)
			case logqlpkg.ParserPattern:
				set = translate.PatternCaptureSet(st.Param)
			default:
				continue
			}
			if !set.Decided() {
				continue
			}
		default:
			continue
		}
		if after, ok := set.AfterStages(pipeline, i+1); ok {
			sets = append(sets, after)
		}
	}
	return sets
}

// metricCaptureSets are the capture sets (queryCaptureSets) of the log queries of a metric query, in order, read from
// the request's shared parse; nil for a query it does not hold or one with none.
func metricCaptureSets(query string) []translate.CaptureSet {
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return nil
	}
	var sets []translate.CaptureSet
	var visit func(logqlpkg.Expr)
	visit = func(node logqlpkg.Expr) {
		switch n := node.(type) {
		case *logqlpkg.LogQuery:
			sets = append(sets, pipelineCaptureSets(n.Pipeline)...)
		case *logqlpkg.RangeAggregation:
			visit(n.Inner)
		case *logqlpkg.VectorAggregation:
			visit(n.Inner)
		case *logqlpkg.BinOpExpr:
			visit(n.Left)
			visit(n.Right)
		case *logqlpkg.OpaqueMetricExpr:
			if n.Inner != nil {
				visit(n.Inner)
			}
		}
	}
	visit(expr)
	return sets
}

// captureSetsKey carries a metric request's capture sets (metricCaptureSets) to the stats readers that have the
// translated text alone: the handlers put them on the context where the request's query is known (withCaptureSets).
type captureSetsKey struct{}

// withCaptureSets is ctx with the request's capture sets, for captureSetsFrom; ctx itself when there are none.
func withCaptureSets(ctx context.Context, sets []translate.CaptureSet) context.Context {
	if len(sets) == 0 {
		return ctx
	}
	return context.WithValue(ctx, captureSetsKey{}, sets)
}

// captureSetsFrom is the request's capture sets (withCaptureSets), nil when none were put on the context.
func captureSetsFrom(ctx context.Context) []translate.CaptureSet {
	sets, _ := ctx.Value(captureSetsKey{}).([]translate.CaptureSet)
	return sets
}

// setEmptyCaptures adds to parsed the labels a capture set put on the row with no value: each name of a set that
// set its labels on the row (translate.CaptureSet.SetNames, from the row's markers through markerValue) that neither
// parsed nor sm holds, as "", named <name>_extracted when a stream label has the name, as Loki names a parsed label
// that collides with one. rowHas, when not nil, reports whether the row itself holds a value under a name: a
// label_format label the row holds but the caller left out of parsed is not its identity, and is not added empty.
// buf is the map to write into when parsed is nil. It returns parsed.
func setEmptyCaptures(sets []translate.CaptureSet, markerValue func(string) string, rowHas func(string) bool, sm, parsed, streamLabels, buf map[string]string) map[string]string {
	for _, set := range sets {
		for _, name := range set.SetNames(markerValue) {
			if _, ok := parsed[name]; ok {
				continue
			}
			if _, ok := sm[name]; ok {
				continue
			}
			if set.Format && rowHas != nil && rowHas(name) {
				continue
			}
			target := name
			if _, ok := streamLabels[name]; ok && !set.Format {
				target = name + extractedSuffix
			}
			if _, ok := parsed[target]; ok {
				continue
			}
			if parsed == nil {
				parsed = buf
			}
			parsed[target] = ""
		}
	}
	return parsed
}

// emptyLabelPlan is the labels a stats answer of query keeps with an empty value, where it leaves the others out
// (dropEmptyLabelValues): the names of the capture sets of its log queries that set their labels on every line
// (translate.CaptureSet.Always), nil when there are none; and the capture sets with a marker of the query's log
// queries, whose names a stats group keeps empty where the group holds the marker (markedEmptyLabels). A log query
// under a `without` aggregation keeps none: Loki's without builds its series without the labels whose value is
// empty.
func emptyLabelPlan(query string) (map[string]bool, []translate.CaptureSet) {
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return nil, nil
	}
	var kept map[string]bool
	var marked []translate.CaptureSet
	keep := func(name string) {
		if kept == nil {
			kept = make(map[string]bool, 2)
		}
		kept[name] = true
	}
	var visit func(logqlpkg.Expr, bool)
	visit = func(node logqlpkg.Expr, without bool) {
		switch n := node.(type) {
		case *logqlpkg.LogQuery:
			if without {
				return
			}
			for _, set := range pipelineCaptureSets(n.Pipeline) {
				if set.Marker != "" || len(set.Tails) > 0 {
					marked = append(marked, set)
					continue
				}
				for _, name := range set.Names {
					keep(name)
				}
			}
		case *logqlpkg.RangeAggregation:
			visit(n.Inner, without)
		case *logqlpkg.VectorAggregation:
			visit(n.Inner, without || n.Grouping != nil && n.Grouping.Without)
		case *logqlpkg.BinOpExpr:
			visit(n.Left, without)
			visit(n.Right, without)
		case *logqlpkg.OpaqueMetricExpr:
			if n.Inner != nil {
				visit(n.Inner, without)
			}
		}
	}
	visit(expr, false)
	return kept, marked
}

// markedEmptyLabels is kept with the names of the marked sets whose marker a stats group holds (matched, by marker
// field): a label such a set put on every line of the group, empty included. kept is not changed.
func markedEmptyLabels(kept map[string]bool, marked []translate.CaptureSet, matched map[string]bool) map[string]bool {
	if len(matched) == 0 {
		return kept
	}
	out := make(map[string]bool, len(kept)+2)
	for name := range kept {
		out[name] = true
	}
	held := func(marker string) string {
		if matched[marker] {
			return "1"
		}
		return ""
	}
	for _, set := range marked {
		for _, name := range set.SetNames(held) {
			out[name] = true
		}
	}
	return out
}

// fjMarkerValue reads a row's marker fields from its parsed JSON.
func fjMarkerValue(v *fj.Value) func(string) string {
	return func(field string) string { return string(v.GetStringBytes(field)) }
}

// rowCaptureMarkers is the part of a series key that tells which capture sets put their labels on the row: one
// character per set with a marker, 1 where the row matched.
func rowCaptureMarkers(sets []translate.CaptureSet, markerValue func(string) string) string {
	var b strings.Builder
	b.WriteString("|c")
	for _, set := range sets {
		for _, marker := range set.Markers() {
			if markerValue(marker) != "" {
				b.WriteByte('1')
			} else {
				b.WriteByte('0')
			}
		}
	}
	return b.String()
}

// setEmptyGroupCaptures adds to metricLabels, as "", each by() label (groupBy) a capture set put on the row with no
// value (translate.CaptureSet.SetsOn): Loki's series carries it empty where a key the line does not hold gives none.
func setEmptyGroupCaptures(sets []translate.CaptureSet, markerValue func(string) string, groupBy []string, metricLabels map[string]string) {
	for _, set := range sets {
		for _, name := range set.SetNames(markerValue) {
			if _, ok := metricLabels[name]; ok || !containsString(groupBy, name) {
				continue
			}
			metricLabels[name] = ""
		}
	}
}

// fjObjMarkerValue reads a stats group's marker fields from its metric object.
func fjObjMarkerValue(o *fj.Object) func(string) string {
	return func(field string) string { return string(o.Get(field).GetStringBytes()) }
}

// withEmptyGroupCaptures is setEmptyGroupCaptures over a shared label map: the map is copied before it grows, and ok
// reports that it grew.
func withEmptyGroupCaptures(metric map[string]string, sets []translate.CaptureSet, markerValue func(string) string, groupBy []string) (map[string]string, bool) {
	var grown map[string]string
	for _, set := range sets {
		for _, name := range set.SetNames(markerValue) {
			if _, ok := metric[name]; ok || !containsString(groupBy, name) {
				continue
			}
			if grown == nil {
				grown = make(map[string]string, len(metric)+len(set.Names))
				for k, v := range metric {
					grown[k] = v
				}
			}
			grown[name] = ""
		}
	}
	if grown == nil {
		return metric, false
	}
	return grown, true
}

// withoutFormatSets is sets without the label_format sets when drop is set, sets itself otherwise.
func withoutFormatSets(sets []translate.CaptureSet, drop bool) []translate.CaptureSet {
	if !drop {
		return sets
	}
	var out []translate.CaptureSet
	for _, set := range sets {
		if !set.Format {
			out = append(out, set)
		}
	}
	return out
}

// formatSetsIn reports whether sets holds a label_format set: a log answer then classifies its rows' fields and
// merges the parsed labels into the stream labels as it does after a parser, so the label it writes empty is read.
func formatSetsIn(sets []translate.CaptureSet) bool {
	for _, set := range sets {
		if set.Format {
			return true
		}
	}
	return false
}
