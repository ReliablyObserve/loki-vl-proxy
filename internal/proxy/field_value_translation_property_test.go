package proxy

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus/plancorpus"
)

func identityField(name string) string { return name }

// maskLiterals replaces every string literal of a query by S, so two queries that differ only inside their literals
// have the same mask.
func maskLiterals(q string) string {
	var b strings.Builder
	for i := 0; i < len(q); {
		if q[i] == '"' || q[i] == '`' {
			end := literalEnd(q, i)
			b.WriteByte('S')
			if end > len(q) {
				return b.String() + "!"
			}
			i = end
			continue
		}
		b.WriteByte(q[i])
		i++
	}
	return b.String()
}

type seenMatcher struct {
	name, op, value string
	blocked         bool
}

// seenMatchers lists the string matchers of a parsed query in tree order, through the fingerprint walk.
func seenMatchers(tree logql.Expr, vlField func(string) string) []seenMatcher {
	var out []seenMatcher
	record := func(name, op, value string, blocked bool) (string, bool) {
		out = append(out, seenMatcher{name, op, value, blocked})
		return "", false
	}
	fingerprint(tree, record, vlField)
	return out
}

// checkTranslated holds the invariants of every translation outcome for a query the parser reads.
func checkTranslated(t testing.TB, tr *fieldValueTranslation, q string, vlField func(string) string) (string, string) {
	t.Helper()
	out, outcome := tr.translateChecked(q, vlField)
	switch outcome {
	case fieldValueUnchanged:
		if out != q {
			t.Fatalf("unchanged outcome with a different text: %q -> %q", q, out)
		}
	case fieldValueTranslated:
		if out == q {
			t.Fatalf("translated outcome with the same text: %q", q)
		}
		if maskLiterals(out) != maskLiterals(q) {
			t.Fatalf("the edit left the string literals:\n in  %s\n out %s", q, out)
		}
		if _, err := logql.Parse(out); err != nil {
			t.Fatalf("the translated text does not parse: %q: %v", out, err)
		}
		if again, outcome2 := tr.translateChecked(out, vlField); outcome2 != fieldValueUnchanged || again != out {
			t.Fatalf("not stable: %q -> %q -> %q (%s)", q, out, again, outcome2)
		}
	case fieldValueIncomplete:
		if out != q {
			t.Fatalf("incomplete outcome with a different text: %q -> %q", q, out)
		}
	default:
		t.Fatalf("unknown outcome %q", outcome)
	}
	return out, outcome
}

// Every query shape of the plan corpus (the curated rows and the captured sample, about 2,800 valid queries) is
// translated for each label it matches on: the values that the query holds for the label become aliases of other
// values, and the scan must reach every one of them. An incomplete outcome is a construct the scan does not reach.
// conformance: field-value-translation
func TestFieldValueTranslation_EveryCorpusQueryShape(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	queries, err := plancorpus.Queries(root)
	if err != nil {
		t.Fatal(err)
	}
	var valid, runs, translated, unchanged int
	var incomplete []string
	for _, raw := range queries {
		q := handlerText(raw, 1<<20)
		if cachedQueryValidation(q).msg != "" {
			continue
		}
		tree, err := logql.Parse(q)
		if err != nil {
			continue
		}
		valid++
		byName := map[string]map[string]bool{}
		for _, m := range seenMatchers(tree, identityField) {
			if byName[m.name] == nil {
				byName[m.name] = map[string]bool{}
			}
			switch m.op {
			case "=", "!=":
				byName[m.name][m.value] = true
			default:
				if parts := strings.Split(m.value, "|"); len(parts) > 0 {
					for _, part := range parts {
						if plainAlternative(part) {
							byName[m.name][part] = true
						}
					}
				}
			}
		}
		names := make([]string, 0, len(byName))
		for name := range byName {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			var classes []string
			for value := range byName[name] {
				if value == "" {
					continue
				}
				classes = append(classes, fmt.Sprintf(`{"canonical":%q,"aliases":[%q]}`, value+"_canonical", value))
			}
			if len(classes) == 0 {
				continue
			}
			sort.Strings(classes)
			tr, err := parseFieldValueTranslation(fmt.Sprintf(`[{"vl_field":%q,"classes":[%s]}]`, name, strings.Join(classes, ",")))
			if err != nil || tr == nil {
				continue
			}
			runs++
			out, outcome := checkTranslated(t, tr, q, identityField)
			switch outcome {
			case fieldValueTranslated:
				translated++
				if cachedQueryValidation(out).msg != "" {
					t.Errorf("the translated query is rejected by the validation:\n in  %s\n out %s", q, out)
				}
			case fieldValueIncomplete:
				incomplete = append(incomplete, fmt.Sprintf("%s  [label %s]", q, name))
			default:
				unchanged++
			}
		}
	}
	t.Logf("corpus: %d queries, %d valid, %d translations run: %d translated, %d unchanged, %d incomplete", len(queries), valid, runs, translated, unchanged, len(incomplete))
	if valid < 2000 || translated < 1500 {
		t.Fatalf("the corpus gave %d valid queries and %d translations: the walk did not run as expected", valid, translated)
	}
	if len(incomplete) > 0 {
		if len(incomplete) > 15 {
			incomplete = incomplete[:15]
		}
		t.Fatalf("%d translations were incomplete (a construct the scan does not reach). First ones:\n%s", len(incomplete), strings.Join(incomplete, "\n"))
	}
}

// queryGenerator builds LogQL from the grammar with a seeded source: stream selectors, every pipeline stage, label
// filters with every combinator, drop and keep lists, label_format, metric functions, groupings, offsets, vector
// aggregations, binary operations and label_replace.
type queryGenerator struct{ r *rand.Rand }

var (
	genNames = []string{"env", "deployment_environment", "deployment.environment", "app", "level", "team", "k8s.pod.name"}
	genValue = []string{"production", "staging", "live", "prd", "stg", "prod", "stage", "dev", "qa", "api", "x", "a|b", "", "é", "pro duction", `a"b`, "prod|production", "production|staging", "(production|staging)", "(?:live|dev)", "prod.*", ".+", `\d+`}
)

func (g queryGenerator) pick(items []string) string { return items[g.r.Intn(len(items))] }

func (g queryGenerator) literal() string {
	v := g.pick(genValue)
	switch g.r.Intn(4) {
	case 0:
		return "`" + strings.ReplaceAll(v, "`", "") + "`"
	default:
		return `"` + strings.ReplaceAll(strings.ReplaceAll(v, `\`, `\\`), `"`, `\"`) + `"`
	}
}

func (g queryGenerator) matcher() string {
	op := g.pick([]string{"=", "!=", "=~", "!~"})
	return g.pick(genNames) + op + g.literal()
}

func (g queryGenerator) selector() string {
	n := 1 + g.r.Intn(4)
	parts := make([]string, n)
	for i := range parts {
		parts[i] = g.matcher()
	}
	sep := g.pick([]string{",", ", ", " , "})
	return "{" + strings.Join(parts, sep) + "}"
}

func (g queryGenerator) filter(depth int) string {
	if depth > 2 || g.r.Intn(3) == 0 {
		switch g.r.Intn(6) {
		case 0:
			return g.pick(genNames) + g.pick([]string{">", ">=", "<", "<=", "==", "!="}) + g.pick([]string{"5", "1.5", "200", "1s", "10MB"})
		case 1:
			return "addr=ip(\"10.0.0.0/8\")"
		default:
			return g.matcher()
		}
	}
	join := g.pick([]string{" and ", " or ", ", ", " "})
	left, right := g.filter(depth+1), g.filter(depth+1)
	if g.r.Intn(3) == 0 {
		left = "(" + left + ")"
	}
	return left + join + right
}

func (g queryGenerator) stage() string {
	switch g.r.Intn(14) {
	case 0:
		return "| json"
	case 1:
		return "| logfmt"
	case 2:
		return "| json env=\"a.b\", app"
	case 3:
		return `| regexp "(?P<x>y)"`
	case 4:
		return `| pattern "<x> <y>"`
	case 5:
		return "| unpack"
	case 6:
		return `|= "` + g.pick([]string{"error", "production", "staging"}) + `"`
	case 7:
		return `!= "x"`
	case 8:
		return "| drop " + g.pick([]string{"a", "a, b", `env="staging"`, `a, env=~"production|live", b`, `env!="prod"`})
	case 9:
		return "| keep " + g.pick([]string{"env", `env="live"`, `a, env!="stage"`})
	case 10:
		return "| label_format " + g.pick([]string{"env=other", `env="{{.a}}"`, "a=b", "a=b, env=c", "deployment_environment=x"})
	case 11:
		return `| line_format "{{.a}}"`
	default:
		return "| " + g.filter(0)
	}
}

func (g queryGenerator) logQuery() string {
	q := g.selector()
	for i, n := 0, g.r.Intn(5); i < n; i++ {
		q += " " + g.stage()
	}
	return q
}

func (g queryGenerator) rangeAgg() string {
	fn := g.pick([]string{"count_over_time", "rate", "bytes_over_time", "bytes_rate", "absent_over_time"})
	inner := g.logQuery()
	rng := g.pick([]string{"[5m]", "[1m]", "[1h]"})
	offset := g.pick([]string{"", "", " offset 1h"})
	if g.r.Intn(4) == 0 {
		fn = g.pick([]string{"avg_over_time", "sum_over_time", "max_over_time", "quantile_over_time(0.9,"})
		inner += " | unwrap took"
		if strings.HasSuffix(fn, ",") {
			return fn + " " + inner + " " + rng + ")"
		}
	}
	grouping := g.pick([]string{"", "", " by (env)", " by (app, env)", " without (level)"})
	return fn + "(" + inner + " " + rng + offset + ")" + grouping
}

func (g queryGenerator) metric(depth int) string {
	if depth > 2 {
		return g.rangeAgg()
	}
	switch g.r.Intn(9) {
	case 0:
		return "sum by (env) (" + g.metric(depth+1) + ")"
	case 1:
		return "topk(3, " + g.metric(depth+1) + ")"
	case 2:
		return g.metric(depth+1) + " " + g.pick([]string{"/", "*", "+", "-", "or", "and", "unless"}) + " " + g.metric(depth+1)
	case 3:
		return g.metric(depth+1) + " > " + g.pick([]string{"0", "bool 1", "10"})
	case 4:
		return `label_replace(` + g.metric(depth+1) + `, "e", "$1", "env", "(.*)")`
	case 5:
		return "(" + g.metric(depth+1) + ")"
	case 6:
		return g.pick([]string{"avg", "max", "count", "stddev"}) + " without (app) (" + g.metric(depth+1) + ")"
	default:
		return g.rangeAgg()
	}
}

func (g queryGenerator) query() string {
	if g.r.Intn(2) == 0 {
		return g.logQuery()
	}
	return g.metric(0)
}

const generatorTable = `[{"vl_field":"deployment.environment","classes":[` +
	`{"canonical":"prod","aliases":["production","prd","live"]},` +
	`{"canonical":"stage","aliases":["staging","stg"]},` +
	`{"canonical":"dev","aliases":["development"]}]}]`

func generatorField(name string) string {
	switch name {
	case "env", "deployment_environment", "deployment.environment":
		return "deployment.environment"
	}
	return name
}

// Random queries from the grammar, 40,000 of them. For every one the parser reads: the outcome is never
// incomplete, a translated query changes only inside its string literals and is stable, and a query whose tree holds
// a matcher value that the table maps (on an unblocked name) is translated, and one that holds none is not.
// conformance: field-value-translation
func TestFieldValueTranslation_RandomGrammar(t *testing.T) {
	tr := mustParseTranslation(t, generatorTable)
	g := queryGenerator{r: rand.New(rand.NewSource(20261201))}
	var valid, translated, unchanged int
	var incomplete []string
	for i := 0; i < 40000; i++ {
		q := g.query()
		tree, err := logql.Parse(q)
		if err != nil || cachedQueryValidation(q).msg != "" {
			continue
		}
		valid++
		expect := false
		for _, m := range seenMatchers(tree, generatorField) {
			if !m.blocked {
				if _, ok := tr.newValue(generatorField(m.name), m.op, m.value); ok {
					expect = true
				}
			}
		}
		out, outcome := checkTranslated(t, tr, q, generatorField)
		switch outcome {
		case fieldValueTranslated:
			translated++
			if !expect {
				t.Fatalf("translated with no mapped matcher value: %s -> %s", q, out)
			}
			if cachedQueryValidation(out).msg != "" {
				t.Fatalf("the translated query is rejected by the validation: %s -> %s", q, out)
			}
		case fieldValueIncomplete:
			incomplete = append(incomplete, q)
		default:
			unchanged++
			if expect {
				t.Fatalf("a mapped matcher value was not translated: %s", q)
			}
		}
	}
	t.Logf("random grammar: %d valid, %d translated, %d unchanged, %d incomplete", valid, translated, unchanged, len(incomplete))
	if valid < 10000 || translated < 3000 {
		t.Fatalf("%d valid and %d translated queries: the generator did not give the coverage it needs", valid, translated)
	}
	if len(incomplete) > 0 {
		if len(incomplete) > 15 {
			incomplete = incomplete[:15]
		}
		t.Fatalf("%d incomplete translations. First ones:\n%s", len(incomplete), strings.Join(incomplete, "\n"))
	}
}

// The fuzz target: any text. Nothing panics; a query the parser rejects is left as sent; every other outcome holds
// the invariants of checkTranslated.
func FuzzFieldValueTranslation(f *testing.F) {
	tr := mustParseTranslation(f, generatorTable)
	g := queryGenerator{r: rand.New(rand.NewSource(7))}
	for i := 0; i < 200; i++ {
		f.Add(g.query())
	}
	for _, seed := range []string{
		`{env="production"}`, `{env=~"production|staging"}`, `{app="x"} | env="staging" or env="live"`,
		`{app="x"} | json | env="staging"`, "{env=`production`}", `{env="produc\x74ion"}`, `{app="a{b", env="live"}`,
		`sum(rate({env="stg"}[1m])) / sum(rate({env="prd"}[1m]))`, `{env="production"`, `| env="staging"`, `{`, `"`, "`",
		`{env="production"} | (env="live" or (env="stg"))`, `{a="b"} | label_format env=x | env="live"`, "\xff\xfe{env=\"live\"}",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, in string) {
		if _, err := logql.Parse(in); err != nil {
			out, outcome := tr.translateChecked(in, generatorField)
			if out != in || outcome != fieldValueUnchanged {
				t.Fatalf("a text the parser rejects changed: %q -> %q (%s)", in, out, outcome)
			}
			return
		}
		checkTranslated(t, tr, in, generatorField)
		// The scan alone never panics on any text either.
		tr.translate(in, generatorField)
	})
}

// Hostile shapes: a query at the length limit, a deep nesting and a wide expression translate in bounded time and
// give the right text. The tree walk holds no state that grows with the query beyond its depth.
// conformance: field-value-translation
func TestFieldValueTranslation_BoundedOnLargeQueries(t *testing.T) {
	tr := mustParseTranslation(t, generatorTable)
	t.Run("wide", func(t *testing.T) {
		var b strings.Builder
		const n = 1500
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteString(" + ")
			}
			b.WriteString(`sum(rate({env="production", app="a` + fmt.Sprint(i) + `"}[1m]))`)
		}
		q := b.String()
		if cachedQueryValidation(q).msg != "" {
			t.Fatalf("the wide query is not valid: %s", cachedQueryValidation(q).msg)
		}
		out, outcome := tr.translateChecked(q, generatorField)
		if outcome != fieldValueTranslated || strings.Contains(out, "production") || strings.Count(out, `env="prod"`) != n {
			t.Fatalf("outcome %q, %d translated of %d", outcome, strings.Count(out, `env="prod"`), n)
		}
	})
	t.Run("deep", func(t *testing.T) {
		const depth = 400
		q := strings.Repeat("sum(", depth) + `count_over_time({env="staging"}[5m])` + strings.Repeat(")", depth)
		if cachedQueryValidation(q).msg != "" {
			t.Skipf("the validation limits the nesting: %s", cachedQueryValidation(q).msg)
		}
		out, outcome := tr.translateChecked(q, generatorField)
		if outcome != fieldValueTranslated || !strings.Contains(out, `{env="stage"}`) {
			t.Fatalf("outcome %q: %s", outcome, out)
		}
	})
	t.Run("many parentheses in a filter", func(t *testing.T) {
		q := `{app="x"} | ` + strings.Repeat("(", 500) + `env="live"` + strings.Repeat(")", 500)
		if _, err := logql.Parse(q); err != nil {
			t.Skip("the parser limits the nesting")
		}
		out, outcome := tr.translateChecked(q, generatorField)
		if outcome != fieldValueTranslated || !strings.Contains(out, `env="prod"`) {
			t.Fatalf("outcome %q", outcome)
		}
	})
	t.Run("long literal", func(t *testing.T) {
		q := `{env="production", app="` + strings.Repeat("a", 100000) + `"}`
		out, outcome := tr.translateChecked(q, generatorField)
		if outcome != fieldValueTranslated || !strings.HasPrefix(out, `{env="prod", app="aaa`) {
			t.Fatalf("outcome %q", outcome)
		}
	})
}

// The table is read only after startup: many requests translate at once with one result.
func TestFieldValueTranslation_ConcurrentUse(t *testing.T) {
	tr := mustParseTranslation(t, generatorTable)
	queries := []string{`{env="production"} | json | env="staging"`, `sum by (env) (rate({env=~"live|stg"}[1m]))`, `{app="x"}`}
	want := make([]string, len(queries))
	for i, q := range queries {
		want[i], _ = tr.translateChecked(q, generatorField)
	}
	var wg sync.WaitGroup
	for w := 0; w < 32; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				k := i % len(queries)
				if got, _ := tr.translateChecked(queries[k], generatorField); got != want[k] {
					t.Errorf("%q = %q, want %q", queries[k], got, want[k])
					return
				}
			}
		}()
	}
	wg.Wait()
}

// Edge spellings: escapes, Unicode, raw bytes, case, empty values, very short values and the literals of other
// matchers around an alias. None of them may panic, and each is checked by the invariants.
// conformance: field-value-translation
func TestFieldValueTranslation_EdgeSpellings(t *testing.T) {
	tr := mustParseTranslation(t, `[{"vl_field":"deployment.environment","classes":[{"canonical":"prod","aliases":["production","é","a\"b","tab\there","日本"]}]}]`)
	for _, tc := range []struct{ in, want string }{
		{`{env="é"}`, `{env="prod"}`},
		{`{env="é"}`, `{env="prod"}`},
		{`{env="\xc3\xa9"}`, `{env="prod"}`},
		{"{env=`é`}", `{env="prod"}`},
		{`{env="a\"b"}`, `{env="prod"}`},
		{"{env=`a\"b`}", `{env="prod"}`},
		{`{env="tab\there"}`, `{env="prod"}`},
		{`{env="日本"}`, `{env="prod"}`},
		{`{env="PRODUCTION"}`, `{env="PRODUCTION"}`},
		{`{env="production "}`, `{env="production "}`},
		{`{env=" production"}`, `{env=" production"}`},
		{`{env=""}`, `{env=""}`},
		{`{env="é", app="é"}`, `{env="prod", app="é"}`},
		{`{env=~"é|日本"}`, `{env=~"prod|prod"}`},
		{`{env=~"é.*"}`, `{env=~"é.*"}`},
		{`{日本="production"}`, `{日本="production"}`},
	} {
		got, outcome := checkTranslated(t, tr, tc.in, generatorField)
		if got != tc.want {
			t.Errorf("%s\n got  %s (%s)\n want %s", tc.in, got, outcome, tc.want)
		}
	}
}
