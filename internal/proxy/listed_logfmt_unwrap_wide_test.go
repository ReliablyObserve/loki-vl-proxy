package proxy

import (
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// TestListedLogfmtFields: an alias also reads the key of its own name, a plain key stays as listed, and a list whose
// unwrapped label is a plain key, or that maps one key to two labels (a repeated name, two aliases of a key, a name
// that is another field's key), is not read by the row evaluator; one key listed plain and under one alias is.
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide, semantics/logfmt-shared-key-name-nondeterministic
func TestListedLogfmtFields(t *testing.T) {
	f := func(name, expr string) logqlpkg.ExtractionField {
		return logqlpkg.ExtractionField{Name: name, Expression: expr}
	}
	for _, tc := range []struct {
		name   string
		fields []logqlpkg.ExtractionField
		label  string
		want   []logqlpkg.ExtractionField
	}{
		{"alias", []logqlpkg.ExtractionField{f("d", "duration_ms")}, "d", []logqlpkg.ExtractionField{f("d", "duration_ms"), f("d", "d")}},
		{"alias beside a plain key", []logqlpkg.ExtractionField{f("d", "duration_ms"), f("msg", "msg")}, "d",
			[]logqlpkg.ExtractionField{f("d", "duration_ms"), f("msg", "msg"), f("d", "d")}},
		{"omitted label", []logqlpkg.ExtractionField{f("msg", "msg"), f("route", "route")}, "duration_ms",
			[]logqlpkg.ExtractionField{f("msg", "msg"), f("route", "route")}},
		{"two aliases", []logqlpkg.ExtractionField{f("d", "duration_ms"), f("m", "msg")}, "d",
			[]logqlpkg.ExtractionField{f("d", "duration_ms"), f("m", "msg"), f("d", "d"), f("m", "m")}},
		{"plain unwrapped key", []logqlpkg.ExtractionField{f("d", "duration_ms"), f("msg", "msg")}, "msg", nil},
		{"repeated name", []logqlpkg.ExtractionField{f("d", "duration_ms"), f("d", "latency")}, "d", nil},
		{"repeated key", []logqlpkg.ExtractionField{f("d", "duration_ms"), f("e", "duration_ms")}, "d", nil},
		// One key listed plain and under an alias: the name listed first takes the value (listedLogfmtParse).
		{"alias and plain name of one key", []logqlpkg.ExtractionField{f("d", "duration_ms"), f("duration_ms", "duration_ms")}, "d",
			[]logqlpkg.ExtractionField{f("d", "duration_ms"), f("duration_ms", "duration_ms"), f("d", "d")}},
		{"plain name and alias of one key", []logqlpkg.ExtractionField{f("duration_ms", "duration_ms"), f("d", "duration_ms")}, "d",
			[]logqlpkg.ExtractionField{f("duration_ms", "duration_ms"), f("d", "duration_ms"), f("d", "d")}},
		{"plain unwrapped key beside its alias", []logqlpkg.ExtractionField{f("d", "duration_ms"), f("duration_ms", "duration_ms")}, "duration_ms",
			[]logqlpkg.ExtractionField{f("d", "duration_ms"), f("duration_ms", "duration_ms"), f("d", "d")}},
		{"two aliases and the plain name of one key", []logqlpkg.ExtractionField{f("d", "duration_ms"), f("e", "duration_ms"), f("duration_ms", "duration_ms")}, "d", nil},
		{"alias of an aliased name", []logqlpkg.ExtractionField{f("x", "d"), f("d", "duration_ms")}, "x", nil},
		{"swapped names", []logqlpkg.ExtractionField{f("a", "b"), f("b", "a")}, "a", nil},
		{"alias named after a key", []logqlpkg.ExtractionField{f("x", "d"), f("d", "duration_ms")}, "d", nil},
		{"empty", nil, "d", nil},
	} {
		got, ok := listedLogfmtFields(tc.fields, tc.label)
		if ok != (tc.want != nil) || !slices.Equal(got, tc.want) {
			t.Errorf("%s: %v %t, want %v", tc.name, got, ok, tc.want)
		}
	}
}

// TestListedLogfmtUnwrapPlanWide: the listed read under the vector aggregations the evaluator applies, with an offset
// and with several keys; a stage between the list and the unwrap, a negative offset, flags, a grouping of the range function
// by another label the list writes, and a plain unwrapped key beyond a single one at the root keep their routes.
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide
func TestListedLogfmtUnwrapPlanWide(t *testing.T) {
	for _, tc := range []struct {
		query          string
		aggs           int
		stored, output string
	}{
		{`sum by (app) (avg_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m]))`, 1, "", "d"},
		{`sum by (app) (max_over_time({app="a"} | logfmt msg | unwrap duration_ms [5m]))`, 1, "duration_ms", ""},
		{`max_over_time({app="a"} | logfmt d="duration_ms", msg | unwrap d [5m])`, 0, "", ""},
		{`sort(sum by (app) (avg_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m])))`, 2, "", "d"},
		{`topk(1, max_over_time({app="a"} | logfmt d="duration_ms", msg | unwrap d [5m]))`, 1, "", ""},
		{`max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m] offset 1m)`, 0, "", "d"},
		{`max_over_time({app="a"} | logfmt d="duration_ms", msg | unwrap d [5m]) by (app)`, 0, "", ""},
		{`max_over_time({app="a"} | logfmt d="duration_ms", msg | unwrap d [5m]) without (msg)`, 0, "", ""},
		// A range grouping by another listed label: Loki's parser hints (listedLogfmtParse).
		{`max_over_time({app="a"} | logfmt d="duration_ms", msg | unwrap d [5m]) by (msg)`, 0, "", ""},
		{`max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m]) by ()`, 0, "", "d"},
		// A plain key at the root (semantics/unwrap-listed-plain-key-long-window) keeps that route.
		{`avg_over_time({app="a"} | logfmt amount | unwrap amount [5m])`, 0, "", "amount"},
	} {
		plan := listedLogfmtUnwrapPlan(tc.query)
		if plan == nil {
			t.Errorf("%s: not read by the row evaluator", tc.query)
			continue
		}
		if len(plan.aggs) != tc.aggs || plan.storedLabel != tc.stored || plan.listedOutput != tc.output || plan.stepsRoute != listedLogfmtStepsRoute {
			t.Errorf("%s: %d aggregations, stored %q, output %q, steps %q", tc.query, len(plan.aggs), plan.storedLabel, plan.listedOutput, plan.stepsRoute)
		}
		if strings.Contains(tc.query, "offset") && plan.offset <= 0 {
			t.Errorf("%s: no offset", tc.query)
		}
	}
	for _, q := range []string{
		`max_over_time({app="a"} | logfmt d="duration_ms" | line_format "x" | unwrap d [5m])`,
		`max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m] offset -1m)`,
		`sum by (app) (max_over_time({app="a"} | logfmt --strict d="duration_ms" | unwrap d [5m]))`,
		`sum by (app) (max_over_time({app="a"} | logfmt duration_ms, msg | unwrap duration_ms [5m]))`,
		`sum by (app) (max_over_time({app="a"} | json d="duration_ms" | unwrap d [5m]))`,
		`max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m]) * 2`,
		`sum by (app) (count_over_time({app="a"} | logfmt d="duration_ms" [5m]))`,
		// A plain key is read here only at the root without an offset, and never for sum, max and min (stats path).
		`sum by (app) (avg_over_time({app="a"} | logfmt amount | unwrap amount [5m]))`,
		`avg_over_time({app="a"} | logfmt amount | unwrap amount [5m] offset 1m)`,
		`max_over_time({app="a"} | logfmt amount | unwrap amount [5m])`,
	} {
		if listedLogfmtUnwrapPlan(q) != nil {
			t.Errorf("%s: read by the row evaluator", q)
		}
	}
}

// TestListedLogfmtLabelReplace: label_replace calls over a query the listed read answers are asked alone; any other
// label_replace, and the listed read itself, are not.
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide
func TestListedLogfmtLabelReplace(t *testing.T) {
	for q, want := range map[string]bool{
		`label_replace(sum by (app) (max_over_time({app="a"} | logfmt msg | unwrap duration_ms [5m])), "x", "$1", "app", "(.*)")`:                     true,
		`label_replace(label_replace(max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m]), "x", "$1", "app", "(.*)"), "y", "", "x", "")`: true,
		`label_replace(sum by (app) (max_over_time({app="a"} | logfmt duration_ms | unwrap duration_ms [5m])), "x", "$1", "app", "(.*)")`:             false,
		`label_replace(rate({app="a"} [5m]), "x", "$1", "app", "(.*)")`:                                                                               false,
		`sum by (app) (max_over_time({app="a"} | logfmt msg | unwrap duration_ms [5m]))`:                                                              false,
	} {
		if got := listedLogfmtLabelReplace(q); got != want {
			t.Errorf("%s: %t, want %t", q, got, want)
		}
	}
}

// TestTemplateAggregationsOf: the vector aggregations the evaluator applies, innermost first, and the expression under
// them.
func TestTemplateAggregationsOf(t *testing.T) {
	expr, err := logqlpkg.Parse(`sort(max by (app) (sum by (app, x) (rate({a="b"} [1m]))))`)
	if err != nil {
		t.Fatal(err)
	}
	aggs, inner := templateAggregationsOf(expr)
	if len(aggs) != 3 || aggs[0].Op != logqlpkg.VectorSum || aggs[2].Op != logqlpkg.VectorSort {
		t.Fatalf("aggregations %v", aggs)
	}
	if _, ok := inner.(*logqlpkg.RangeAggregation); !ok {
		t.Fatalf("inner %T", inner)
	}
	expr, err = logqlpkg.Parse(`rate({a="b"} [1m])`)
	if err != nil {
		t.Fatal(err)
	}
	if aggs, inner := templateAggregationsOf(expr); aggs != nil || inner != expr {
		t.Fatalf("no aggregation: %v %v", aggs, inner)
	}
}

// FuzzListedLogfmtUnwrapPlan: any extraction list and line: the plan never panics, never reads a plain unwrapped key
// unless an alias shares it, and the listed read (listedLogfmtParse, what the route runs) gives every label the list
// writes the value of the line's last pair whose key is its source key or its own name (Loki's reading, recorded by
// TestUnwrapErrorAfterExtractionListMatchesLoki and TestUnwrapExtractionListWideMatchesLoki), the empty value when the
// line holds neither, and writes no other label. A key listed plain and under an alias writes the name listed first
// only: of the names Loki picks between on each line, that is one (TestSharedListedKeyIsAnAnswerLokiGives). With
// distinct keys the evaluator's stage reads the same.
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide, semantics/logfmt-shared-key-name-nondeterministic
func FuzzListedLogfmtUnwrapPlan(f *testing.F) {
	f.Add("d", "duration_ms", "msg", "msg", "d", "d=42 msg=harvested duration_ms=17")
	f.Add("d", "duration_ms", "msg", "msg", "d", "duration_ms=17 d=42")
	f.Add("msg", "msg", "route", "route", "duration_ms", "duration_ms=3 msg=x")
	f.Add("d", "duration_ms", "m", "msg", "d", `msg="a b" duration_ms=abc m=1`)
	f.Add("d", "duration_ms", "d", "latency", "d", "latency=1 duration_ms=2")
	f.Add("d", "x", "x", "d", "d", "x=1 d=2")
	f.Add("d", "duration_ms", "duration_ms", "duration_ms", "d", "duration_ms=abc d=3")
	f.Add("duration_ms", "duration_ms", "d", "duration_ms", "d", "d=3 duration_ms=abc")
	f.Add("d", "duration_ms", "duration_ms", "duration_ms", "duration_ms", "duration_ms=1 duration_ms=2")
	f.Add("d", "duration_ms", "e", "duration_ms", "d", "duration_ms=1")
	f.Fuzz(func(t *testing.T, n1, k1, n2, k2, label, line string) {
		if len(line) > 256 {
			return
		}
		for _, s := range []string{n1, k1, n2, k2, label} {
			if !listedStoredLabelName.MatchString(s) || len(s) > 16 || s == "app" {
				return
			}
		}
		query := `max_over_time({app="a"} | logfmt ` + n1 + `="` + k1 + `", ` + n2 + `="` + k2 + `" | unwrap ` + label + ` [5m])`
		plan := listedLogfmtUnwrapPlan(query)
		if plan == nil {
			return
		}
		listed := []logqlpkg.ExtractionField{{Name: n1, Expression: k1}, {Name: n2, Expression: k2}}
		shared := k1 == k2
		for _, fd := range listed {
			// max_over_time keeps the stats path for a plain key, which only a single key at the root leaves for others.
			if fd.Name == label && fd.Expression == label && !shared {
				t.Fatalf("%s: a plain unwrapped key is read by the row evaluator", query)
			}
		}
		if shared && (n1 != k1 && n2 != k2 || n1 == n2) {
			t.Fatalf("%s: two aliases of one key are read by the row evaluator", query)
		}
		// expect is the labels the list writes from line, value reading a pair's value.
		expect := func(value func(string) string) map[string]string {
			want := map[string]string{"app": "a"}
			for _, fd := range listed {
				want[fd.Name] = ""
			}
			lokiLogfmtPairs(line, func(key, v string) {
				// The first name whose source key is key, else the name key itself.
				for _, fd := range listed {
					if key == fd.Expression {
						want[fd.Name] = value(v)
						return
					}
				}
				for _, fd := range listed {
					if key == fd.Name {
						want[fd.Name] = value(v)
					}
				}
			})
			return want
		}
		check := func(read string, labels, want map[string]string) {
			for name, v := range want {
				if got, ok := labels[name]; !ok || got != v {
					t.Fatalf("%s over %q (%s): %s=%q, want %q (%v)", query, line, read, name, got, v, labels)
				}
			}
			if len(labels) != len(want) {
				t.Fatalf("%s over %q (%s): labels %v, want %v", query, line, read, labels, want)
			}
		}
		labels, parsed := map[string]string{"app": "a"}, map[string]bool{}
		plan.listedParse.parse(line, labels, parsed)
		// The listed read writes a value that is not valid UTF-8, or holds U+FFFD, empty (listedLogfmtParse).
		check("listed read", labels, expect(func(v string) string {
			if !utf8.ValidString(v) || strings.ContainsRune(v, utf8.RuneError) {
				return ""
			}
			return v
		}))
		if !shared {
			labels, parsed = map[string]string{"app": "a"}, map[string]bool{}
			templateExpressionParse(plan.stages[0].(*logqlpkg.ParserStage), line, labels, parsed, nil)
			check("stage", labels, expect(lokiLabelValue))
		}
	})
}

// TestListedLogfmtRowFenceCoversTheRoute: every query the listed read answers (Loki's parser over the list: keys
// sanitized as label names, a value that is not valid UTF-8 written empty, parser hints; at the root or under an
// aggregation, a ranking or label_replace, with an offset, with several keys, at any depth of a binary operation)
// carries the @unwrap-list-row-v1 fence, so an answer cached before is not served, and no other query does: the plain
// keys the stats path answers and the lists the route declines keep their keys.
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide, cache-response-key-versions
func TestListedLogfmtRowFenceCoversTheRoute(t *testing.T) {
	alias, omitted, two := `avg_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m])`,
		`max_over_time({app="a"} | logfmt msg | unwrap duration_ms [5m])`, `max_over_time({app="a"} | logfmt d="duration_ms", msg | unwrap d [5m])`
	queries := []string{
		alias, omitted, two, "sum by (app) (" + alias + ")", "sum by (app) (" + omitted + ")", "sum(" + two + ")",
		"sort(sum by (app) (" + alias + "))", "topk(1, " + two + ")", "sort_desc(" + omitted + ")",
		"sum by (app) (" + alias + ") * 2", alias + " * 2", "2 * topk(1, " + omitted + ")", "stddev(" + two + ")",
		"count by (app) (" + two + ")", "sum without (msg) (" + two + ")", "max by (msg) (" + two + ")",
		`label_replace(sum by (app) (` + omitted + `), "x", "$1", "app", "(.*)")`,
		`label_replace(` + alias + `, "x", "$1", "app", "(.*)")`,
		`max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m] offset 1m)`,
		`max_over_time({app="a"} | logfmt duration_ms="d", msg | unwrap duration_ms [5m])`,
		`max_over_time({app="a"} | logfmt d="duration_ms", msg | unwrap d [5m]) by (app)`,
		`max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m]) by (app)`,
		`avg_over_time({app="a"} | logfmt amount | unwrap amount [5m])`,
		`sum by (app) (avg_over_time({app="a"} | logfmt amount | unwrap amount [5m]))`,
		`max_over_time({app="a"} | logfmt --strict d="duration_ms" | unwrap d [5m])`,
		`max_over_time({app="a"} | logfmt duration_ms, m="msg" | unwrap duration_ms [5m])`,
		// Loki's parser hints: a range grouping, or a sum's around sum_over_time or rate; a plain key at the root moves
		// only when the hints require it alone (its first pair then wins).
		`max_over_time({app="a"} | logfmt d="duration_ms", msg | unwrap d [5m]) by (msg)`,
		`sum by (app) (max_over_time({app="a"} | logfmt d="duration_ms", msg | unwrap d [5m]) by (msg_extracted))`,
		`max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m]) by ()`,
		`sum by (app) (sum_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m]))`,
		`sum without (app) (rate({app="a"} | logfmt d="duration_ms" | unwrap d [5m]))`,
		`avg_over_time({app="a"} | logfmt amount | unwrap amount [5m]) by ()`,
		`avg_over_time({app="a"} | logfmt amount | unwrap amount [5m]) by (amount)`,
		`avg_over_time({app="a"} | logfmt amount | unwrap amount [5m]) by (app)`,
		`avg_over_time({app="a"} | logfmt amount | unwrap amount [5m]) without (app)`,
		`max_over_time({app="a"} | logfmt amount | unwrap amount [5m]) by ()`,
		// Lists the route declines keep their keys too.
		`sum by (app) (max_over_time({app="a"} | logfmt d="duration_ms", duration_ms | unwrap d [5m]))`,
		`sum by (app) (max_over_time({app="a"} | logfmt d="duration_ms", e="duration_ms" | unwrap d [5m]))`,
		`sum by (app) (max_over_time({app="a"} | logfmt a="b", b="a" | unwrap a [5m]))`,
		`sum by (app) (max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d | d > 1 [5m]))`,
	}
	var newly func(expr logqlpkg.Expr) bool
	newly = func(expr logqlpkg.Expr) bool {
		if b, ok := expr.(*logqlpkg.BinOpExpr); ok {
			return newly(b.Left) || newly(b.Right)
		}
		q := expr.String()
		if listedLogfmtLabelReplace(q) {
			return true
		}
		return listedLogfmtUnwrapPlan(q) != nil
	}
	fenced := 0
	for _, q := range queries {
		expr, err := logqlpkg.Parse(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		got := listedLogfmtRowResponseKeyVersion(q, spelledOtherwise(q), containsWord(q, "logfmt", spelledOtherwise(q))) != ""
		if want := newly(expr); got != want {
			t.Errorf("%s: fenced %t, read anew by the listed route %t", q, got, want)
		}
		if got {
			fenced++
		}
	}
	for _, q := range []string{
		`max_over_time({app="a"} | logfmt duration_ms | unwrap duration_ms [5m])`,
		`sum by (app) (avg_over_time({app="a"} | logfmt amount | unwrap amount [5m]))`,
		`avg_over_time({app="a"} | logfmt amount | unwrap amount [5m] offset 1m)`,
		`avg_over_time({app="a"} | json d="duration_ms" | unwrap d [5m])`,
		`avg_over_time({app="a"} | logfmt --strict d="duration_ms" | unwrap d [5m])`,
		`sum by (app) (count_over_time({app="a"} | logfmt d="duration_ms" [5m]))`,
	} {
		if listedLogfmtRowResponseKeyVersion(q, false, true) != "" {
			t.Errorf("%s: fenced", q)
		}
	}
	for _, q := range []string{alias, omitted, alias + " * 2", `avg_over_time({app="a"} | logfmt amount | unwrap amount [5m])`} {
		if listedLogfmtRowResponseKeyVersion(q, false, true) == "" {
			t.Errorf("%s: not fenced", q)
		}
	}
	if fenced < 15 {
		t.Fatalf("%d fenced queries: the run proves little", fenced)
	}
}
