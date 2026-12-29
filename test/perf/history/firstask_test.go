package history

import (
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
)

// A listed cold row of a first ask (shapes.json first_ask_max_s) leaves the list on the next weekly run: it is held to
// its absolute bound, never to Loki's time, so neither its cold time nor Loki's lists it again.
func TestAListedFirstAskLeavesTheList(t *testing.T) {
	const dp2 = "DP2 patterns of an environment"
	line := func(day string) string {
		return `{"date":"` + day + `","commit":"c` + day + `","set":"drilldown-patterns","profile":"loki-defaults","runs":7,"valid":true,` +
			`"cols":["shape","range","status","p50","cold","loki_p50","loki_cold","loki_status","parity","base_p50","verdict","loki_cold_computed","like_for_like"],` +
			`"rows":[["` + dp2 + `","1h","200",0.09,1.9,0.2,0.26,"200","same",0.09,"same",true,true]]}` + "\n"
	}
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "drilldown-patterns.loki-defaults.jsonl"), []byte(line("2026-11-09")+line("2026-11-16")))
	mustWrite(t, filepath.Join(dir, judge.ListName), []byte(`{"rows": [{"profile": "loki-defaults", "set": "drilldown-patterns", "shape": "`+
		dp2+`", "range": "1h", "mode": "cold", "ratio": 7.2, "proxy_s": 1.9, "loki_s": 0.26}]}`))
	spec := &judge.Spec{Ranges: map[string][]float64{"1h": {3600, 15}, "24h": {86400, 300}}, Sets: map[string]judge.Set{
		"drilldown-patterns": {Ranges: []string{"1h"}, Shapes: []judge.Shape{{Name: dp2, FirstAsk: map[string]float64{"1h": 0.5}}}}}}
	h, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	a, err := h.Compare(Inputs{Spec: spec, Bounds: &judge.Bounds{}, Warn: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	if len(a.Over2xRemoved) != 1 || judge.Text(a.Over2xRemoved[0], "shape") != dp2 ||
		!strings.Contains(judge.Text(a.Over2xRemoved[0], "detail"), "absolute bound") {
		t.Errorf("removed: %v", a.Over2xRemoved)
	}
	if n := len(a.Over2xNew) + len(a.Over2xAdded) + len(a.Over2xPending); n != 0 {
		t.Errorf("the first ask is listed again: new %v, added %v, pending %v", a.Over2xNew, a.Over2xAdded, a.Over2xPending)
	}
}
