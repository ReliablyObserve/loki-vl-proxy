package querycorpus_test

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/capturemarkers"
)

// hoistedSpelling is q with every filter on detected_level after a stage written ahead of the first stage, which
// Loki answers the same. There is none for a query with a stage that names the label, a filter that compares "", a
// shape other than a log query under range and vector aggregations, or no such filter.
func hoistedSpelling(q string) (string, bool) {
	expr, err := logql.Parse(logql.CanonicalizeLogRanges(q))
	if err != nil {
		return "", false
	}
	e := expr
	for {
		switch x := e.(type) {
		case *logql.VectorAggregation:
			e = x.Inner
			continue
		case *logql.RangeAggregation:
			e = x.Inner
			continue
		}
		break
	}
	log, ok := e.(*logql.LogQuery)
	if !ok {
		return "", false
	}
	var ahead, rest []logql.Stage
	first := -1
	for _, st := range log.Pipeline {
		switch s := st.(type) {
		case *logql.LineFilterStage:
		case *logql.LabelFilterStage:
			if s.Expr != nil && s.Expr.IsLeaf() && s.Expr.Name == "detected_level" {
				if s.Expr.Value == "" {
					return "", false
				}
				if first >= 0 {
					ahead = append(ahead, st)
					continue
				}
			}
		default:
			text := st.String()
			if strings.HasPrefix(text, "| keep") || strings.HasPrefix(text, "| drop") && strings.Contains(text, "detected_level") {
				return "", false
			}
			if first < 0 && text != "| drop __error__" && text != "| drop __error__, __error_details__" {
				first = len(rest)
			}
		}
		rest = append(rest, st)
	}
	if len(ahead) == 0 {
		return "", false
	}
	log.Pipeline = slices.Concat(rest[:first], ahead, rest[first:])
	return expr.String(), true
}

// hoistedSpellingHeld holds the lowering of a filter on detected_level after a stage to the string translator's text
// of the same query with every such filter written ahead of the first stage (hoistedSpelling). Compare the joined
// filter in one spelling and the rest byte for byte except for the parser's keep flag, and apart from the pipes of a
// regexp or pattern stage sent with its capture markers (capturemarkers.Stages.Same). Rows without a hoisted
// spelling are held to Loki alone.
func hoistedSpellingHeld(q string, plan *queryplan.Plan, prof planProfile, got physical.Op) string {
	spelled, ok := hoistedSpelling(q)
	if !ok {
		return ""
	}
	want, ok := prof.translate(spelled)
	if !ok || strings.HasPrefix(want, `"`) {
		// The translator writes a ranking spelled with a blank as a phrase; the proxy evaluates it.
		return ""
	}
	if strings.HasPrefix(want, "|") {
		want = "* " + want
	}
	text := physical.Encode(got)
	left := withoutKeptOriginals(leadingFilterMerged(text))
	right := withoutKeptOriginals(leadingFilterMerged(lower.QuoteKeywordFieldText(want)))
	if left != right && canonicalHoistedFilter(left) != canonicalHoistedFilter(right) {
		if stages := capturemarkers.Of(plan); stages.Any() && (stages.Same(right, left) || stages.Same(canonicalHoistedFilter(right), canonicalHoistedFilter(left))) {
			return ""
		}
		return fmt.Sprintf("%s: %q:\n lowered %s\n  string %s (of %q)", prof.name, q, text, want, spelled)
	}
	return ""
}

// The guard prints only changed stages. Joining the selector and a hoisted
// filter can therefore leave a mixture of raw and printed operands on one
// side (quoted regexps and grouping). Keep every later pipeline byte intact.
func canonicalHoistedFilter(text string) string {
	at, ok := topLevelPipe(text, 0)
	if !ok {
		at = len(text)
	}
	filter, err := logsql.ParseFilter(text[:at])
	if err != nil {
		return text
	}
	return filter.String() + text[at:]
}

// leadingFilterMerged is the text with a filter pipe right after the query's filter merged into it, as VictoriaLogs
// merges it when it parses the query (both v1.49.0 and v1.54.0: `q | filter f` runs as `q f`): the plan writes the
// prefilter of a filter on detected_level moved ahead of a stage into a filter pipe of its own, so the query_range
// window probes, which read the text in front of the first pipe, keep the selector (TestLevelFilterAfterStageMatchesLoki
// holds both texts to the same rows). A text with no such pipe is returned as it is.
func leadingFilterMerged(text string) string {
	head, ok := topLevelPipe(text, 0)
	if !ok || !strings.HasPrefix(text[head:], " | filter ") {
		return text
	}
	from := head + len(" | filter ")
	end, more := topLevelPipe(text, from)
	if !more {
		end = len(text)
	}
	// A filter stage scopes its entire disjunction. Joining it to the
	// selector as an AND must retain that scope, including on guarded text.
	filter := text[from:end]
	// Prefix a term because ParseFilter strips outer parentheses.
	if expr, err := logsql.ParseFilter("* " + filter); err == nil {
		switch expr.(type) {
		case logsql.AnyOf, logsql.OrExpr:
			filter = "(" + filter + ")"
		}
	}
	return text[:head] + " " + filter + text[end:]
}

// conformance: semantics/level-filter-after-stage
func TestLeadingFilterMergedPreservesDisjunction(t *testing.T) {
	for _, filter := range []string{`a:="x" OR b:="y"`, `(a:="x" OR b:="y")`} {
		got := leadingFilterMerged(`app:="api" | filter ` + filter + ` | unpack_json`)
		if got != `app:="api" (a:="x" OR b:="y") | unpack_json` {
			t.Fatal(got)
		}
	}
	const joined = `app:="api" (a:="x" OR b:="y") | unpack_json`
	for _, changed := range []string{
		`app:="api" a:="x" OR b:="y" | unpack_json`,
		`app:="api" (a:="x" OR b:="z") | unpack_json`,
		`app:="api" (a:="x" OR b:="y") | unpack_logfmt`,
	} {
		if canonicalHoistedFilter(changed) == canonicalHoistedFilter(joined) {
			t.Fatal("missed change", changed)
		}
	}
}

// topLevelPipe is the index of the first " | " at or after from outside quotes and parentheses.
func topLevelPipe(text string, from int) (int, bool) {
	depth := 0
	var quote byte
	for i := from; i < len(text); i++ {
		c := text[i]
		switch {
		case quote != 0:
			if c == '\\' && quote != '`' {
				i++
			} else if c == quote {
				quote = 0
			}
		case c == '"' || c == '`' || c == '\'':
			quote = c
		case c == '(':
			depth++
		case c == ')':
			depth--
		case depth == 0 && strings.HasPrefix(text[i:], " | "):
			return i, true
		}
	}
	return 0, false
}

// withoutKeptOriginals is the text without the keep_original_fields flag a metric row's parser behind the level
// derivation takes (the derivation's own format pipes write the flag too, in both texts alike).
func withoutKeptOriginals(text string) string {
	return keptOriginalParser.ReplaceAllString(text, "$1")
}

// The pipe's arguments may hold a quoted string with a pipe character in it (a pattern read as a regexp with an
// alternation): a quoted string is skipped whole.
var keptOriginalParser = regexp.MustCompile(`(\| (?:unpack_json|unpack_logfmt|extract|extract_regexp)(?: (?:"(?:[^"\\]|\\.)*"|[^|"])*?)?) keep_original_fields`)

// TestLevelAfterStageTypedPair holds the VictoriaLogs oracle's pair of a filter on detected_level after a stage to
// the translator's text of the hoisted spelling, which VictoriaLogs must read as the plan's: for a log query the two
// texts are equal once VictoriaLogs merged the plan's leading filter pipe (leadingFilterMerged), and a query with no
// such spelling has no pair.
func TestLevelAfterStageTypedPair(t *testing.T) {
	for _, q := range []string{
		`{app="a"} | json | detected_level="error"`,
		`{app="a"} | logfmt | detected_level!="info"`,
		`{app="a"} | decolorize | detected_level="warn"`,
		`count_over_time({app="a"} | logfmt | detected_level="error" [1m])`,
	} {
		typed, built, ok := typedQueryPair(q, "v1.54.0")
		if !ok || withoutKeptOriginals(leadingFilterMerged(typed)) != withoutKeptOriginals(leadingFilterMerged(built)) || !strings.Contains(typed, "__dl") {
			t.Errorf("%q: pair ok=%v\n plan %s\n held %s", q, ok, typed, built)
		}
	}
	if _, _, ok := typedQueryPair(`{app="a"} | drop detected_level | detected_level="error"`, "v1.54.0"); ok {
		t.Error("a filter on a dropped label has no hoisted spelling, so no pair")
	}
}
