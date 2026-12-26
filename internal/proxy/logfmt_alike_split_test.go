package proxy

import (
	"regexp"
	"strings"
	"testing"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The two halves of the alike-key split put the line filter in front of the pipeline and keep the pattern intact
// through the query text: each half parses back to the same filter, and a rate is asked as its count.
//
// conformance: semantics/logfmt-duplicate-key-first-wins
func TestAlikeSplitFilterRoundTrip(t *testing.T) {
	pattern, ok := lower.LogfmtAlikeKeyPattern([]string{"zone_code"})
	if !ok {
		t.Fatal("pattern not named")
	}
	re := regexp.MustCompile(pattern)
	for _, c := range []struct {
		query, count string
		counting     bool
	}{
		{`sum by (zone_code) (count_over_time({job="kf"} | logfmt [5m]))`, `count_over_time`, false},
		{`sum by (zone_code) (rate({job="kf"} | logfmt [5m]))`, `rate`, false},
		{`sum by (zone_code) (rate({job="kf"} | logfmt [5m]))`, `count_over_time`, true},
		{`sum by (zone_code) (bytes_rate({job="kf"} | logfmt [5m]))`, `bytes_over_time`, true},
	} {
		expr, err := logqlpkg.Parse(c.query)
		if err != nil {
			t.Fatal(err)
		}
		for _, op := range []logqlpkg.LineFilterOp{logqlpkg.LineFilterMatchRe, logqlpkg.LineFilterExcludeRe} {
			got, ok := alikeSplitFilter(expr, op, pattern, c.counting)
			if !ok {
				t.Fatalf("%s: not split", c.query)
			}
			text := got.String()
			if !strings.Contains(text, c.count+"(") {
				t.Fatalf("%s: %s does not ask %s", c.query, text, c.count)
			}
			back, err := logqlpkg.Parse(text)
			if err != nil {
				t.Fatalf("%s: %q does not parse: %v", c.query, text, err)
			}
			_, ra := innermostRangeAggregation(back)
			lq, _ := ra.Inner.(*logqlpkg.LogQuery)
			if lq == nil || len(lq.Pipeline) < 2 {
				t.Fatalf("%s: pipeline %v", c.query, lq)
			}
			lf, _ := lq.Pipeline[0].(*logqlpkg.LineFilterStage)
			if lf == nil || lf.Op != op || !strings.Contains(lf.Value, "zone") {
				t.Fatalf("%s: first stage %#v", c.query, lq.Pipeline[0])
			}
			if _, err := regexp.Compile(lf.Value); err != nil {
				t.Fatalf("%s: filter value does not compile after the round trip: %v", c.query, err)
			}
			if lf.Value != pattern {
				t.Fatalf("%s: pattern changed through the text: %q", c.query, lf.Value)
			}
			if !re.MatchString("zone_code=a zone.code=b") {
				t.Fatalf("pattern does not match its own dup line")
			}
		}
	}
	if _, ok := alikeSplitFilter(&logqlpkg.LogQuery{}, logqlpkg.LineFilterMatchRe, pattern, false); ok {
		t.Fatal("a bare log query split")
	}
}
