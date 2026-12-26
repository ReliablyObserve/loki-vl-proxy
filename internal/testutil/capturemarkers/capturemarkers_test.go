package capturemarkers

import (
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

func stagesOf(t *testing.T, q string) Stages {
	t.Helper()
	expr, err := logql.Parse(q)
	if err != nil {
		t.Fatal(err)
	}
	p, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		t.Fatal(err)
	}
	queryplan.Resolve(p)
	return Of(p)
}

// A pattern stage: the translator's extract pipe is replaced by the lowering's pipes, the grouping's marker is taken
// out, and the rest of the text is held.
func TestPatternStageCompared(t *testing.T) {
	s := stagesOf(t, "sum by (g) (count_over_time({app=\"a\"} | pattern `<_>\"owner\":\"<g>\"<_>` | g=\"\" [5m]))")
	if len(s.Patterns) != 1 || len(s.Regexps) != 0 {
		t.Fatalf("stages: %+v", s)
	}
	own, set, _ := translate.ExtractPatternStage(`<_>"owner":"<g>"<_>`)
	marker := set.Tails[0].Marker
	want := `app:="a" | extract "<_>\"owner\":\"<g>\"<_>" | filter g:"" | stats by (g) count() as c`
	got := `app:="a" ` + pipesText(own) + ` | filter g:"" | stats by (g, ` + marker + `) count() as c`
	if !s.Same(want, got) {
		t.Errorf("not the same:\nwant %s\n got %s", want, got)
	}
	if s.Same(want, `app:="a" `+pipesText(own)+` | filter g:"x" | stats by (g, `+marker+`) count() as c`) {
		t.Error("a changed filter compares the same")
	}
	if s.Same(want, `app:="a" `+pipesText(own)+` | stats by (g) count() as c`) {
		t.Error("a dropped pipe compares the same")
	}
}

// A regexp stage with a marker: the wrapped form and the form with the marker's format pipe.
func TestRegexpStageCompared(t *testing.T) {
	for _, re := range []string{`(?P<x>a?)b`, `(?P<x>$)`} {
		s := stagesOf(t, "{app=\"a\"} | regexp `"+re+"` | x=\"\"")
		if len(s.Regexps) != 1 || len(s.Patterns) != 0 {
			t.Fatalf("%s: stages: %+v", re, s)
		}
		own, _ := translate.ExtractRegexpStage(re)
		want := `app:="a" | extract_regexp "` + re + `" | filter x:""`
		got := `app:="a" ` + pipesText(own) + ` | filter x:""`
		if !s.Same(want, got) {
			t.Errorf("%s: not the same:\nwant %s\n got %s", re, want, got)
		}
		if s.Same(want, `app:="a" `+pipesText(own)+` | filter x:"y"`) {
			t.Errorf("%s: a changed filter compares the same", re)
		}
	}
}

// A plan with no such stage compares the texts as they are.
func TestPlainStagesCompareAsWritten(t *testing.T) {
	s := stagesOf(t, `{app="a"} | regexp "(?P<x>\\d+)" | json`)
	if s.Any() {
		t.Fatalf("stages: %+v", s)
	}
	if !s.Same(`app:="a" | extract_regexp "(?P<x>\\d+)" | unpack_json`, `app:="a" | extract_regexp "(?P<x>\\d+)" | unpack_json`) {
		t.Error("the same text is not the same")
	}
	if s.Same(`app:="a" | extract_regexp "(?P<x>\\d+)"`, `app:="a" | extract_regexp "(?P<x>\\d+)" | unpack_json`) {
		t.Error("different texts are the same")
	}
}

// A text the parser rejects (the proxy's own stats function) is compared as text, the markers of the grouping taken
// out and the lowering's pipes written into the translator's text.
func TestRejectedTextComparedAsText(t *testing.T) {
	s := stagesOf(t, "sum by (a) (rate_counter({app=\"a\"} | pattern `<a> <n>` | unwrap n [5m]))")
	own, set, _ := translate.ExtractPatternStage(`<a> <n>`)
	marker := set.Tails[0].Marker
	want := `app:="a" | extract "<a> <n>" | stats by (_stream, a) __rate_counter__(n) as x | stats by (_stream, a) sum(x)`
	got := `app:="a" ` + pipesText(own) + ` | stats by (_stream, a, ` + marker + `) __rate_counter__(n) as x | stats by (_stream, a, ` + marker + `) sum(x)`
	if _, err := logsql.Parse(want); err == nil {
		t.Skip("the parser reads __rate_counter__: the parsed comparison runs")
	}
	if !s.Same(want, got) {
		t.Errorf("not the same:\nwant %s\n got %s", want, got)
	}
	if s.Same(want, `app:="a" `+pipesText(own)+` | stats by (_stream, a, `+marker+`) __rate_counter__(n) as x | stats by (_stream) sum(x)`) {
		t.Error("a changed grouping compares the same")
	}
}
