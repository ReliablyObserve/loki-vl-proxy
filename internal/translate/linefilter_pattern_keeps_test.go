package translate

import (
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// logql.PatternLineFilterKeeps is held to the same recorded Loki verdicts as the LogsQL text of the filter: every case of
// every grid (TestPatternLineFilterKeepsLokiLines).
func TestPatternLineFilterKeepsMatchesLoki(t *testing.T) {
	grids := patternGrids()
	verdicts := patternVerdicts(t, grids)
	for _, g := range grids {
		checked, wrong := 0, 0
		for i, c := range g.cases {
			v := verdicts[g.name][i]
			if v == 'E' {
				continue
			}
			checked++
			if got := logql.PatternLineFilterKeeps(c.patterns, c.op == "!>", c.line); got != (v == '1') {
				if wrong++; wrong <= 5 {
					t.Errorf("%s: %s on %q: kept %v, Loki %c", g.name, c.query(), c.line, got, v)
				}
			}
		}
		if checked == 0 {
			t.Errorf("%s: no case Loki accepts", g.name)
		}
		if wrong > 0 {
			t.Errorf("%s: %d of %d cases differ from Loki", g.name, wrong, checked)
		}
	}
}
