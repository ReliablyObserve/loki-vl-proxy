package lower

import (
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// The guarded filters are printed from trees built once per kind and operator (numericTemplates): the text is the
// text of the trees built for the field, the flag, the bound and the spellings themselves, for every kind, operator
// and field spelling (plain, keyword-quoted, non-ASCII, quoted with a dot).
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericGuardTemplatesPrintTheTreesText(t *testing.T) {
	for _, tc := range []struct {
		kind  logql.LabelFilterValueKind
		value string
	}{
		{logql.LabelFilterValueNumber, "500"}, {logql.LabelFilterValueNumber, "2e2"}, {logql.LabelFilterValueNumber, "-1.5"},
		{logql.LabelFilterValueDuration, "1s"}, {logql.LabelFilterValueDuration, "1m30s"},
		{logql.LabelFilterValueBytes, "1KB"}, {logql.LabelFilterValueBytes, "2MiB"},
	} {
		for _, cmp := range []string{"=", "==", "!=", ">", ">=", "<", "<="} {
			for _, field := range []string{"status", logsql.QuoteFieldName("IN"), logsql.QuoteFieldName("In"), logsql.QuoteFieldName("NOT"), logsql.QuoteFieldName("größe"), logsql.QuoteFieldName("a.b")} {
				for _, flag := range []string{numericFlagField(0), numericFlagField(3), numericFlagField(40)} {
					e := &logql.LabelFilterExpr{Name: "x", Cmp: cmp, Value: tc.value, Kind: tc.kind}
					bound, ok := numericEqualityBound(e)
					if !ok {
						t.Fatalf("%s %s: no bound", cmp, tc.value)
					}
					spellings := ""
					if isNumericEquality(e) {
						spellings = exactSpellingsPattern(e)
					}
					wantGuard, wantFilter, wantFailure := numericGuardedTrees(field, flag, bound, spellings, tc.kind, cmp)
					guard, filter, failure := numericGuardedFilters(field, flag, e)
					want := (logsql.PipeFormat{Template: "1", ResultField: flag, If: wantGuard}).String()
					if got := guard.String(); got != want {
						t.Errorf("%s %s %s guard:\n got %s\nwant %s", field, cmp, tc.value, got, want)
					}
					if got, want := filter.String(), wantFilter.String(); got != want {
						t.Errorf("%s %s %s filter:\n got %s\nwant %s", field, cmp, tc.value, got, want)
					}
					if got, want := failure.String(), wantFailure.String(); got != want {
						t.Errorf("%s %s %s failure:\n got %s\nwant %s", field, cmp, tc.value, got, want)
					}
					// Inside another filter the template binds as its tree does.
					for _, outer := range []logsql.FilterExpr{logsql.AllOf{logsql.Word{Value: "x"}, failure}, logsql.Exclude{Expr: failure}} {
						var ref logsql.FilterExpr
						switch outer.(type) {
						case logsql.AllOf:
							ref = logsql.AllOf{logsql.Word{Value: "x"}, wantFailure}
						default:
							ref = logsql.Exclude{Expr: wantFailure}
						}
						if got, want := outer.String(), ref.String(); got != want {
							t.Errorf("%s %s %s nested:\n got %s\nwant %s", field, cmp, tc.value, got, want)
						}
					}
				}
			}
		}
	}
	for k := range numericTemplates {
		tpl := &numericTemplates[k]
		for _, tree := range []logsql.FilterExpr{tpl.guard, tpl.failure} {
			if !logsql.ValidTemplate(tree) {
				t.Errorf("kind %d: a template tree holds a node Template does not substitute in", k)
			}
		}
		for c := range tpl.filter {
			for s := range tpl.filter[c] {
				if !logsql.ValidTemplate(tpl.filter[c][s]) {
					t.Errorf("kind %d cmp %d: a template tree holds a node Template does not substitute in", k, c)
				}
			}
		}
	}
}
