package proxy

import (
	"regexp"
	"strings"
	"testing"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// TestParsedKeyCutOf holds the cut of a parsed key sum: the `| logfmt` stage goes, every other stage, the range, the offset, the grouping and a ranking stay; any other pipeline has no cut.
//
// conformance: semantics/parsed-key-sum-skips-logfmt
func TestParsedKeyCutOf(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{`sum by (method) (count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ [5m]))`,
			`sum by (method) (count_over_time({app="a"} | json | drop __error__, __error_details__ [5m]))`},
		{`sum by (method) (rate({app="a"} |= "x" | logfmt | json | drop __error__, trace_id [5m] offset 1h))`,
			`sum by (method) (rate({app="a"} |= "x" | json | drop __error__, trace_id [5m] offset 1h))`},
		{`topk(2, sum by (method) (count_over_time({app="a"} | json | logfmt [1m])))`,
			`topk(2, sum by (method) (count_over_time({app="a"} | json [1m])))`},
	} {
		expr, err := logqlpkg.Parse(c.in)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := parsedKeyCutOf(expr)
		if want := logqlpkg.CanonicalSpelling(mustParse(t, c.want).String()); !ok || got != want {
			t.Errorf("%s: %q, %v, want %q", c.in, got, ok, want)
		}
		if again, _ := parsedKeyCutOf(expr); again != got || expr.String() != mustParse(t, c.in).String() {
			t.Errorf("%s: the cut changed the request's tree", c.in)
		}
	}
	for _, in := range []string{
		`sum by (method) (count_over_time({app="a"} | json [5m]))`,
		`sum by (method) (count_over_time({app="a"} | json | logfmt | logfmt [5m]))`,
		`sum by (method) (count_over_time({app="a"} | json | json | logfmt [5m]))`,
		`count_over_time({app="a"} | json | logfmt [5m])`,
	} {
		expr, err := logqlpkg.Parse(in)
		if err != nil {
			t.Fatal(err)
		}
		if got, ok := parsedKeyCutOf(expr); ok {
			t.Errorf("%s: cut %q", in, got)
		}
	}
}

func mustParse(t *testing.T, q string) logqlpkg.Expr {
	t.Helper()
	e, err := logqlpkg.Parse(q)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// TestParsedKeyHazardPattern holds the logfmt key superset: every line from which a logfmt key named method can be
// read matches, a JSON object naming method only as a key does not.
//
// conformance: semantics/parsed-key-sum-skips-logfmt
func TestParsedKeyHazardPattern(t *testing.T) {
	p := streamGroupedTestProxy(t, "http://127.0.0.1:1", true)
	hazard := p.parsedKeyHazard(streamGroupedCut{selector: mustParse(t, `count_over_time({app="a"}[1m])`).(*logqlpkg.RangeAggregation).Inner.(*logqlpkg.LogQuery).Selector, labels: []string{"method"}})
	if hazard == nil {
		t.Fatal("no hazard filter")
	}
	text := hazard.String()
	i := strings.Index(text, `_msg:~"`)
	if i < 0 {
		t.Fatalf("no message regexp in %s", text)
	}
	re := regexp.MustCompile(`(?:^|[^A-Za-z0-9_])method(?:[\x00-\x20=]|$)`)
	for _, line := range []string{"method=GET", "x method=GET", "a\tmethod=T", `{"msg":"x method=P"}`, `"method=Q`, "x method", "method"} {
		if !re.MatchString(line) {
			t.Errorf("%q: not matched", line)
		}
	}
	for _, line := range []string{`{"method":"GET"}`, `{"method": "GET"}`, `{"methods":"x"}`, `xmethod=1`, `method_x=1`} {
		if re.MatchString(line) {
			t.Errorf("%q: matched", line)
		}
	}
	if p.parsedKeyHazard(streamGroupedCut{selector: mustParse(t, `count_over_time({app="a"}[1m])`).(*logqlpkg.RangeAggregation).Inner.(*logqlpkg.LogQuery).Selector, labels: []string{"a-b"}}) != nil {
		t.Error("a key that is not a plain name has a hazard filter")
	}
}
