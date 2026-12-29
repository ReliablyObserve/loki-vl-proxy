package lower

import (
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// The root dynamic identity: a range function at the root over an unwrapped label after a json or logfmt parser whose
// series are the stream, its level fields and every parsed label less the unwrapped one. It is named for the
// functions whose partial aggregate a bucket keeps (sum, avg, stddev, stdvar, first, last, max and min over time), never
// for a vector aggregation's operand (DynamicUnwrapIdentity keeps its own table) or an extraction list.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge, semantics/unwrap-bare-root-sum-series
func TestRootDynamicUnwrapIdentity(t *testing.T) {
	const j = `{app="a"} | json | unwrap n [5m]`
	for _, tc := range []struct {
		q    string
		root bool
	}{
		{`avg_over_time(` + j + `)`, true},
		{`stddev_over_time(` + j + `)`, true},
		{`stdvar_over_time(` + j + `)`, true},
		{`first_over_time(` + j + `)`, true},
		{`last_over_time({app="a"} | logfmt | unwrap n [5m])`, true},
		{`first_over_time({app="a"} |= "x" | json | n > 5 | unwrap n [5m])`, true},
		{`last_over_time({app="a"} | json | unwrap n | __error__="" [5m])`, true},
		{`first_over_time({app="a"} | json | unwrap duration(n) [5m])`, true},
		{`avg_over_time(` + j + ` offset 5m)`, true},
		// The extremes and the sum keep a partial per bucket too (Loki's series, as the other functions; before, the
		// sum named one series per stream and level).
		{`max_over_time(` + j + `)`, true},
		{`min_over_time(` + j + `)`, true},
		{`sum_over_time(` + j + `)`, true},
		{`sum_over_time({app="a"} | logfmt | unwrap n [5m])`, true},
		{`rate(` + j + `)`, false},
		{`quantile_over_time(0.9, ` + j + `)`, false},
		{`rate_counter(` + j + `)`, false},
		// A range grouping, a vector aggregation and an operation around it are not the root's identity.
		{`avg_over_time(` + j + `) by (app)`, false},
		{`sum(avg_over_time(` + j + `))`, false},
		{`sum(sum_over_time(` + j + `))`, false},
		{`sum_over_time(` + j + `) by (app)`, false},
		{`avg_over_time(` + j + `) * 2`, false},
		{`topk(1, avg_over_time(` + j + `))`, false},
		// The series are not every parsed label, or the unpack would read another line.
		{`avg_over_time({app="a"} | json | keep app, n | unwrap n [5m])`, false},
		{`avg_over_time({app="a"} | json | drop pod | unwrap n [5m])`, false},
		{`avg_over_time({app="a"} | json | line_format "{{.n}}" | unwrap n [5m])`, false},
		{`avg_over_time({app="a"} | json | label_format m=n | unwrap n [5m])`, false},
		{`avg_over_time({app="a"} | json | logfmt | unwrap n [5m])`, false},
		{`avg_over_time({app="a"} | logfmt --strict | unwrap n [5m])`, false},
		{`avg_over_time({app="a"} | regexp "(?P<n>[0-9]+)" | unwrap n [5m])`, false},
		{`avg_over_time({app="a"} | unwrap n [5m])`, false},
		// An extraction list of plain keys names its labels in the query: the series are the stream and those labels,
		// less the unwrapped one (the list reads the keys it names and no others).
		{`avg_over_time({app="a"} | json n, m | unwrap n [5m])`, true},
		// a list of the unwrapped label alone has the stream's series: the handlers' own routes read it
		{`avg_over_time({app="a"} | logfmt n | unwrap n [5m])`, false},
		{`max_over_time({app="a"} | logfmt n | unwrap n [5m])`, false},
		{`sum_over_time({app="a"} | logfmt n, m | unwrap n [5m])`, true},
		// A list that leaves the unwrapped label out, an alias, a json path and a list name that is a stream label or
		// a level are read otherwise.
		{`avg_over_time({app="a"} | json m | unwrap n [5m])`, false},
		{`avg_over_time({app="a"} | json x="n" | unwrap x [5m])`, false},
		{`avg_over_time({app="a"} | json n, m="a.b" | unwrap n [5m])`, false},
		{`avg_over_time({app="a"} | json n, app | unwrap n [5m])`, false},
		{`avg_over_time({app="a"} | json n, level | unwrap n [5m])`, false},
	} {
		p := rangeAggPlan(tc.q)
		if p == nil {
			t.Fatalf("%s: does not parse", tc.q)
		}
		if got := RootDynamicUnwrapIdentity(p); got != tc.root {
			t.Errorf("%s: RootDynamicUnwrapIdentity is %v, want %v", tc.q, got, tc.root)
		}
		if _, bare := p.Root.(*queryplan.RangeAgg); bare && DynamicUnwrapIdentity(p) {
			t.Errorf("%s: DynamicUnwrapIdentity names a root range function", tc.q)
		}
	}
}

// A sum over time joined the root identity (issue 2072): its cached answers are fenced where its series changed, at
// the root and in an operand of a binary operation the handlers evaluate as a root, not under a vector aggregation, a
// ranking or a label_replace, and not for another function.
//
// conformance: semantics/unwrap-bare-root-sum-series, cache-response-key-versions
func TestWritesRootSumIdentity(t *testing.T) {
	const s = `sum_over_time({app="a"} | json | unwrap n [5m])`
	for q, want := range map[string]bool{
		s: true,
		`sum_over_time({app="a"} | logfmt | unwrap n [5m])`: true,
		s + ` * 2`:         true,
		`vector(1) - ` + s: true,
		s + ` / ` + s:      true,
		`sum(` + s + `)`:   false,
		`sum_over_time({app="a"} | json | unwrap n [5m]) by (app)`: false,
		// A ranking or a label_replace over the sum: the handlers evaluate the operand as a query of its own.
		`topk(2, ` + s + `)`:                                          true,
		`sort_desc(` + s + `)`:                                        true,
		`label_replace(` + s + `, "x", "$1", "app", "(.*)")`:          true,
		`topk(2, label_replace(` + s + `, "x", "$1", "app", "(.*)"))`: true,
		`topk(2, avg_over_time({app="a"} | json | unwrap n [5m]))`:    false,
		`topk(2, sum(` + s + `))`:                                     false,
		`avg_over_time({app="a"} | json | unwrap n [5m])`:             false,
		`avg_over_time({app="a"} | json | unwrap n [5m]) * 2`:         false,
		`sum_over_time({app="a"} | json n | unwrap n [5m])`:           true,
		`sum_over_time({app="a"} | unwrap n [5m])`:                    false,
		// A function over an extraction list of plain keys names the listed labels too; a list that leaves the unwrapped
		// label out is not the merge's.
		`max_over_time({app="a"} | logfmt n, m | unwrap n [5m])`: true,
		`max_over_time({app="a"} | logfmt m | unwrap n [5m])`:    false,
	} {
		p := rangeAggPlan(q)
		if p == nil {
			t.Fatalf("%s: does not parse", q)
		}
		if got := WritesRootSumIdentity(p); got != want {
			t.Errorf("%s: WritesRootSumIdentity is %v, want %v", q, got, want)
		}
	}
}

// A ranking or a label_replace evaluates its operand as a query of its own only for a sum over time whose series are
// the root dynamic identity, under label_replace calls: not for another function, a vector aggregation, an extraction
// list or a sum with a range grouping.
//
// conformance: semantics/unwrap-bare-root-sum-series
func TestRootSumOperand(t *testing.T) {
	const s = `sum_over_time({app="a"} | json | unwrap n [5m])`
	for q, want := range map[string]bool{
		s: true,
		`sum_over_time({app="a"} | logfmt | unwrap n [5m])`:                                           true,
		`label_replace(` + s + `, "x", "$1", "app", "(.*)")`:                                          true,
		`label_replace(label_replace(` + s + `, "x", "$1", "app", "(.*)"), "y", "$1", "app", "(.*)")`: true,
		`avg_over_time({app="a"} | json | unwrap n [5m])`:                                             false,
		`sum(` + s + `)`: false,
		`sum_over_time({app="a"} | json n | unwrap n [5m])`:        false,
		`sum_over_time({app="a"} | json n, m | unwrap n [5m])`:     true,
		`sum_over_time({app="a"} | json m | unwrap n [5m])`:        false,
		`sum_over_time({app="a"} | json | unwrap n [5m]) by (app)`: false,
		`label_replace(sum(` + s + `), "x", "$1", "app", "(.*)")`:  false,
	} {
		p := rangeAggPlan(q)
		if p == nil {
			t.Fatalf("%s: does not parse", q)
		}
		if got := RootSumOperand(p.Root); got != want {
			t.Errorf("%s: RootSumOperand is %v, want %v", q, got, want)
		}
	}
}

// A list of plain keys that includes the unwrapped label is replayed on a rejected line; a list that leaves it out,
// a strict or keep-empty parser, a rename and a parser of every key are not.
//
// conformance: semantics/unwrap-bare-root-sum-series
func TestPlainSumExtraction(t *testing.T) {
	for q, want := range map[string]bool{
		`sum_over_time({app="a"} | json n, m | unwrap n [5m])`:             true,
		`sum_over_time({app="a"} | logfmt n, m | unwrap n [5m])`:           true,
		`sum_over_time({app="a"} | json m | unwrap n [5m])`:                false,
		`sum_over_time({app="a"} | json | unwrap n [5m])`:                  false,
		`sum_over_time({app="a"} | logfmt --strict n | unwrap n [5m])`:     false,
		`sum_over_time({app="a"} | logfmt --keep-empty n | unwrap n [5m])`: false,
		`sum_over_time({app="a"} | json x="n" | unwrap x [5m])`:            false,
	} {
		p := rangeAggPlan(q)
		if p == nil {
			t.Fatalf("%s: does not parse", q)
		}
		ra, ok := p.Root.(*queryplan.RangeAgg)
		if !ok || ra.In == nil {
			t.Fatalf("%s: not a range aggregation", q)
		}
		var parse *queryplan.Parse
		label := ""
		for _, st := range ra.In.Stages {
			switch st := st.(type) {
			case *queryplan.Parse:
				parse = st
			case *queryplan.Unwrap:
				label = st.Label
			}
		}
		if got := PlainSumExtraction(parse, label); got != want {
			t.Errorf("%s: PlainSumExtraction is %v, want %v", q, got, want)
		}
	}
	if PlainSumExtraction(nil, "n") {
		t.Error("a missing parser is not a plain extraction")
	}
}

// The root identity's text: the canonical value of the series (no hash) before the unwrap gate, the detected_level
// chain every row needs, and the stats grouped by the value; without the profile flag the text is the stream's and
// each line's, as before.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge, semantics/unwrap-bare-root-sum-series
func TestRootDynamicUnwrapIdentityLowering(t *testing.T) {
	const key = `| copy _stream_id as __lvp_stream_id | unpack_json from _msg result_prefix "__lvp_p_" | delete __lvp_p_n | set_stream_fields __lvp_p_*, level, detected_level, _stream | rename _stream as __lvp_sid | copy __lvp_stream_id as _stream_id | delete __lvp_stream_id <gate n >`
	for q, want := range map[string]string{
		`first_over_time({app="a"} | json | unwrap n [5m])`:  `| unpack_json ` + key + ` | stats by (__lvp_sid) row_min(_time, __lvp_v) as __lvp_inner | unpack_json from __lvp_inner fields (__lvp_v) | math __lvp_v as __lvp_inner | stats by (__lvp_sid) max(__lvp_inner)`,
		`last_over_time({app="a"} | json | unwrap n [5m])`:   `| unpack_json ` + key + ` | stats by (__lvp_sid) row_max(_time, __lvp_v) as __lvp_inner | unpack_json from __lvp_inner fields (__lvp_v) | math __lvp_v as __lvp_inner | stats by (__lvp_sid) max(__lvp_inner)`,
		`avg_over_time({app="a"} | json | unwrap n [5m])`:    `| unpack_json ` + key + ` | stats by (__lvp_sid) avg(__lvp_v)`,
		`stddev_over_time({app="a"} | json | unwrap n [5m])`: `| unpack_json ` + key + ` | stats by (__lvp_sid) stddev(__lvp_v)`,
		`max_over_time({app="a"} | json | unwrap n [5m])`:    `| unpack_json ` + key + ` | stats by (__lvp_sid) max(__lvp_v)`,
		`min_over_time({app="a"} | json | unwrap n [5m])`:    `| unpack_json ` + key + ` | stats by (__lvp_sid) min(__lvp_v)`,
	} {
		got := unwrapText(t, q, Profile{RootIdentity: true})
		if !strings.Contains(got, want) || !strings.Contains(got, "<chain>") || strings.Contains(got, "hash(") {
			t.Errorf("%s:\n got %s\nwant ...%s (with the chain, without a hash)", q, got, want)
		}
		off := unwrapText(t, q, Profile{})
		if strings.Contains(off, "__lvp_sid") || !strings.Contains(off, "stats by (_stream, _msg)") {
			t.Errorf("%s: without the profile flag the text is %s", q, off)
		}
	}
	// stdvar is the deviation, squared by the proxy; the logfmt parser unpacks the line as logfmt; every spelling of the
	// unwrapped label leaves the value.
	got := unwrapText(t, `stdvar_over_time({app="a"} | logfmt | unwrap a_b [5m])`, Profile{RootIdentity: true})
	for _, part := range []string{
		`| unpack_logfmt from _msg result_prefix "__lvp_p_" | delete __lvp_p_a_b, "__lvp_p_a.b", "__lvp_p_a-b" |`,
		`| stats by (__lvp_sid) stddev(__lvp_v)`,
	} {
		if !strings.Contains(got, part) {
			t.Errorf("logfmt stdvar: %s holds no %s", got, part)
		}
	}
	// An extraction list of plain keys reads the keys it names and no others into the identity: the series are the stream,
	// its level fields and the listed labels, less the unwrapped one.
	for q, part := range map[string]string{
		`sum_over_time({app="a"} | json n, m | unwrap n [5m])`:       `| unpack_json from _msg fields (n, m) result_prefix "__lvp_p_" | delete __lvp_p_n |`,
		`max_over_time({app="a"} | logfmt route, n | unwrap n [5m])`: `| unpack_logfmt from _msg fields (route, n) result_prefix "__lvp_p_" | delete __lvp_p_n |`,
	} {
		got := unwrapText(t, q, Profile{RootIdentity: true})
		// The query's own unpack of a json list reads the listed keys alone: a level key the line carries is not written
		// over the stored level the series group by.
		if strings.Contains(q, "json") && !strings.Contains(got, "| unpack_json fields (n, m) |") {
			t.Errorf("%s: %s: the query's own unpack is not narrowed to the list", q, got)
		}
		if !strings.Contains(got, part) || !strings.Contains(got, "| set_stream_fields __lvp_p_*, level, detected_level, _stream") {
			t.Errorf("%s: %s holds no %s", q, got, part)
		}
	}
	// The sum keeps a sum per series and bucket.
	if got := unwrapText(t, `sum_over_time({app="a"} | json | unwrap n [5m])`, Profile{RootIdentity: true}); !strings.Contains(got, `| stats by (__lvp_sid) sum(__lvp_v)`) {
		t.Errorf("json sum: %s holds no sum per series", got)
	}
	// A query the flag does not name keeps the translator's text.
	for _, q := range []string{
		`first_over_time({app="a"} | json | keep app, n | unwrap n [5m])`,
		`avg_over_time({app="a"} | json | unwrap n [5m]) by (app)`,
		`avg_over_time({app="a"} | json m | unwrap n [5m])`,
	} {
		if got := unwrapText(t, q, Profile{RootIdentity: true}); strings.Contains(got, "__lvp_sid") || strings.Contains(got, "__lvp_p_") {
			t.Errorf("%s: the root identity is written: %s", q, got)
		}
	}
	// Every text parses as LogsQL.
	for _, q := range []string{
		`first_over_time({app="a"} | json | unwrap n [5m])`,
		`avg_over_time({app="a"} | logfmt | unwrap n [5m])`,
		`stddev_over_time({app="a"} | json | n > 5 | unwrap n [5m])`,
		`sum_over_time({app="a"} | logfmt | unwrap n [5m])`,
	} {
		op, err := PlanQuery(q, rangeAggPlan(q), Profile{RootIdentity: true})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if _, err := logsql.Parse(physical.Encode(op)); err != nil {
			t.Errorf("%s: %s does not parse: %v", q, physical.Encode(op), err)
		}
	}
}
