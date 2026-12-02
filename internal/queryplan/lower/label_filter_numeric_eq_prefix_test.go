package lower

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// numericEqualityErrorPipelineFrozen is NumericEqualityErrorPipeline as it was
// before it was read from NumericEqualityErrorPrefix, kept as the reference
// the prefix walk must answer like on every prefix. It admits every numeric
// comparison (equalities and orderings), as the guarded exact form does.
func numericEqualityErrorPipelineFrozen(stages []logql.Stage) bool {
	parsers, numeric := 0, false
	for _, stage := range stages {
		switch s := stage.(type) {
		case *logql.ParserStage:
			parsers++
			if parsers != 1 || (s.Type != logql.ParserJSON && s.Type != logql.ParserLogfmt) || s.Param != "" || len(s.Fields) != 0 {
				return false
			}
		case *logql.LabelFilterStage:
			e := s.Expr
			if e == nil || !e.IsLeaf() {
				return false
			}
			if isNumericComparison(e) {
				if parsers == 0 || strings.ContainsAny(e.Name, ".-") || strings.HasPrefix(e.Name, "_") || strings.HasSuffix(e.Name, "_extracted") || !plainKey(e.Name) {
					return false
				}
				if _, ok := numericEqualityBound(e); !ok {
					return false
				}
				numeric = true
			} else if e.Kind != logql.LabelFilterValueString || e.Name == "__error_details__" || (e.Name == "__error__" && !numeric) {
				return false
			}
		case *logql.LineFilterStage:
		case *logql.DropStage:
			if !numeric || !dropsBothErrorLabels(s) {
				return false
			}
		default:
			return false
		}
	}
	return numeric
}

// One walk answers NumericEqualityErrorPipeline for every prefix of a
// pipeline exactly as the walk of that prefix alone does.
//
// conformance: semantics/label-filter-numeric-equality, semantics/label-filter-numeric-error-label
func TestNumericEqualityErrorPrefixMatchesEveryPrefix(t *testing.T) {
	stages := []string{
		`| json`, `| logfmt`, `| json a`, `| logfmt --strict`, `| regexp "(?P<a>x)"`, `| unpack`,
		`| status = 500`, `| status == 500`, `| status != 500`, `| d = 10s`, `| sz = 1KB`, `| status = 1e400`,
		`| status_code = 500`, `| status >= 500`, `| a="1"`, `| a=~"x"`, `| a="1" or b="2"`, `| a="1", b="2"`,
		`| __error__=""`, `| __error__!=""`, `| __error_details__=""`, `|= "x"`, `!= "y"`,
		`| label_format a=b`, `| keep a`, `| drop __error__`, `| drop __error__, __error_details__`, `| line_format "{{.a}}"`,
	}
	rng := rand.New(rand.NewSource(1938))
	checked := 0
	for iter := 0; iter < 10000; iter++ {
		var b strings.Builder
		b.WriteString(`{app="x"}`)
		if rng.Intn(3) > 0 {
			// Most pipelines start with the one parser the walk accepts.
			b.WriteString([]string{` | json`, ` | logfmt`}[rng.Intn(2)])
		}
		for n := rng.Intn(12); n > 0; n-- {
			b.WriteString(" ")
			b.WriteString(stages[rng.Intn(len(stages))])
		}
		expr, err := logql.Parse(b.String())
		if err != nil {
			continue
		}
		pipeline := expr.(*logql.LogQuery).Pipeline
		prefixes := NumericEqualityErrorPrefix(pipeline)
		for n := 0; n <= len(pipeline); n++ {
			if got, want := prefixes.Holds(n), numericEqualityErrorPipelineFrozen(pipeline[:n]); got != want {
				t.Fatalf("%s: prefix of %d stages = %v, want %v", b.String(), n, got, want)
			}
			if got, want := NumericEqualityErrorPipeline(pipeline[:n]), numericEqualityErrorPipelineFrozen(pipeline[:n]); got != want {
				t.Fatalf("%s: NumericEqualityErrorPipeline of %d stages = %v, want %v", b.String(), n, got, want)
			}
			if prefixes.Holds(n) {
				checked++
			}
		}
	}
	if checked < 1500 {
		t.Fatalf("only %d prefixes held a numeric equality pipeline", checked)
	}
}
