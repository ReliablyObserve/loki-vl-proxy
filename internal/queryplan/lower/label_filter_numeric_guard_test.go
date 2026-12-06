package lower

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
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
					guard, classify, filter, failure := numericGuardedFilters(field, flag, e)
					var wantGuard, wantClassify, wantFilter, wantFailure logsql.FilterExpr
					guardTemplate := "1"
					if tc.kind == logql.LabelFilterValueDuration {
						// The guard marks the failures itself; no classify pipe.
						wantGuard, wantFilter, wantFailure = durationGuardedTrees(field, flag, bound, spellings, cmp)
						guardTemplate = "2"
						if classify.Template != "" {
							t.Errorf("%s %s %s: a duration has no classify pipe: %s", field, cmp, tc.value, classify.String())
						}
					} else {
						wantGuard, wantClassify, wantFilter, wantFailure = numericGuardedTrees(field, flag, bound, spellings, tc.kind, cmp)
						want := (logsql.PipeFormat{Template: "2", ResultField: flag, If: wantClassify}).String()
						if got := classify.String(); got != want {
							t.Errorf("%s %s %s classify:\n got %s\nwant %s", field, cmp, tc.value, got, want)
						}
					}
					want := (logsql.PipeFormat{Template: guardTemplate, ResultField: flag, If: wantGuard}).String()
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
		for _, tree := range []logsql.FilterExpr{tpl.guard, tpl.classify, tpl.failure} {
			if tree == nil && k == numericKindIndex(logql.LabelFilterValueDuration) {
				continue // a duration has no classify tree
			}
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

// A pipeline of more comparisons than the guarded form fits in DefaultNumericGuardMaxQueryBytes is written without the guard, so
// VictoriaLogs reads it instead of refusing it as longer than its -search.maxQueryLen: across the number of
// comparisons, each kind and a long label name, a log query and a metric query, the text is guarded until the guarded
// text would pass the budget, and every guarded text sent stays within VictoriaLogs' default limit of 16384 bytes. (The
// unguarded form of many equalities with spellings can pass it on its own, as it did before the guarded form.)
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericGuardFallsBackPastTheTextBudget(t *testing.T) {
	const vlMaxQueryLen = 16384
	for _, leaf := range []string{"%s >= %d", "%s == %d", "%s != %d", "%s == %dKB", "%s > %ds", "%s == %dms"} {
		for _, name := range []string{"n", "averyveryverylonglabelnamethatgoesonandon", "status_code"} {
			guardedSeen, fellBack, first := false, false, 0
			for n := 1; n <= 40; n++ {
				var b strings.Builder
				b.WriteString(`{app="a"} | json`)
				for i := 0; i < n; i++ {
					fmt.Fprintf(&b, " | "+leaf, name+strconv.Itoa(i), i+1)
				}
				logQ := b.String()
				for _, q := range []string{logQ, `sum by (app) (count_over_time(` + logQ + ` [5m]))`} {
					op, err := PlanQuery(q, planOfTB(t, q), Profile{Caps: logsql.CapabilitiesFor("v1.54.0")})
					if err != nil {
						t.Fatalf("%s: %v", q, err)
					}
					text := physical.Encode(op)
					guarded := strings.Contains(text, "__lvp_nc")
					if guarded && len(text) > vlMaxQueryLen {
						t.Errorf("%d comparisons (%s): %d bytes, past VictoriaLogs' default limit", n, leaf, len(text))
					}
					if q != logQ {
						continue
					}
					if guarded {
						if fellBack {
							t.Errorf("%d comparisons (%s): guarded after a shorter pipeline fell back", n, leaf)
						}
						if len(text) > DefaultNumericGuardMaxQueryBytes {
							t.Errorf("%d comparisons (%s): guarded text of %d bytes past the budget", n, leaf, len(text))
						}
						guardedSeen = true
					} else if !fellBack {
						fellBack, first = true, n
					}
				}
			}
			if !guardedSeen || !fellBack {
				t.Errorf("%s, %s: guarded %v, fell back %v: the walk does not cross the budget", leaf, name, guardedSeen, fellBack)
			}
			t.Logf("%q, name of %d bytes: unguarded from %d comparisons", leaf, len(name)+1, first)
		}
	}
}

// Every numeric, duration or size comparison after one json or logfmt parser, alone or before a level filter, in a
// log query or under count_over_time, either is left to the string translator or lowers to a text VictoriaLogs'
// grammar reads back unchanged; a comparison the guarded form covers (a bound the plain filter reads, a plain name)
// writes the guard and the error mark, so Loki's conversion errors are marked in the query's own read. With a
// detected_level filter the derivation of the level makes the text pass DefaultNumericGuardMaxQueryBytes, so it is written
// without the mark (a recorded remaining difference of semantics/label-filter-numeric-error-label).
//
// conformance: semantics/label-filter-numeric-error-label
func FuzzNumericGuardedLowering(f *testing.F) {
	for _, s := range []string{"500", "200.5", "-3", "2e2", "0", ".5", "1e400", "0x10", "010", "1_000", "5s", "1m30s",
		"100us", "100µs", "1h5m", "1d", "1KB", "1.5MiB", "10B", "1kb", "1EB", "99999999999999999999"} {
		f.Add(s, uint8(4), uint8(0), uint8(0))
	}
	f.Add("5s", uint8(1), uint8(1), uint8(1))
	f.Add("1KB", uint8(6), uint8(0), uint8(2))
	f.Fuzz(func(t *testing.T, lit string, opSel, parserSel, shapeSel uint8) {
		if len(lit) > 64 {
			return
		}
		op := []string{"=", "==", "!=", ">", ">=", "<", "<="}[int(opSel)%7]
		parser := []string{"json", "logfmt"}[int(parserSel)%2]
		pipeline := `{app="a"} | ` + parser + ` | m ` + op + ` ` + lit
		q := pipeline
		switch shapeSel % 3 {
		case 1:
			q = pipeline + ` | detected_level="error"`
		case 2:
			q = `count_over_time(` + pipeline + ` [1m])`
		}
		if _, err := logql.Parse(q); err != nil {
			return
		}
		lexpr, err := logql.Parse(pipeline)
		if err != nil {
			return
		}
		lq, ok := lexpr.(*logql.LogQuery)
		if !ok || len(lq.Pipeline) != 2 {
			return
		}
		lf, ok := lq.Pipeline[1].(*logql.LabelFilterStage)
		if !ok || lf.Expr == nil || !lf.Expr.IsLeaf() || !isNumericComparison(lf.Expr) {
			return
		}
		_, bounded := numericEqualityBound(lf.Expr)
		guarded := bounded && NumericEqualityErrorPipeline(lq.Pipeline)
		for _, prof := range []Profile{{}, {KeepLine: true}, {StreamFields: map[string]bool{"app": true}}} {
			op2, err := PlanQuery(q, planOf(t, q), prof)
			var nl *NotLoweredError
			switch {
			case errors.As(err, &nl):
				continue
			case err != nil:
				t.Fatalf("%s: %v", q, err)
			}
			vq, ok := op2.(physical.VLQuery)
			if !ok {
				continue
			}
			parsed, err := logsql.Parse(vq.Text)
			if err != nil {
				t.Fatalf("%s: lowered %s does not parse: %v", q, vq.Text, err)
			}
			if again, err := logsql.Parse(parsed.String()); err != nil || again.String() != parsed.String() {
				t.Fatalf("%s: lowered %s reads back as %s, which does not read again (%v)", q, vq.Text, parsed.String(), err)
			}
			if guarded && shapeSel%3 != 1 && !strings.Contains(vq.Text, `"LabelFilterErr" as __error__`) {
				t.Fatalf("%s: a covered comparison lowered without the error mark: %s", q, vq.Text)
			}
		}
	})
}
