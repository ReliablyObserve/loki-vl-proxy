package history

import (
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
)

// A line is compared only with earlier lines measured against the same Loki: the first line after the reference changed
// reports no transition, the next one does, and acceptance.json names each run's reference.
// conformance: quality/ab-loki-reads-each-line-once
func TestHistoryComparesOneLokiReference(t *testing.T) {
	line := func(day, parity, mark string) string {
		ref := ""
		if mark != "" {
			ref = fmt.Sprintf(`,"loki_reference":%q`, mark)
		}
		return fmt.Sprintf(`{"date":%q,"commit":%q,"set":"proof","profile":"aligned","runs":7,"valid":true%s,`+
			`"cols":["shape","range","status","p50","cold","loki_p50","loki_cold","loki_status","parity","base_p50","verdict","loki_cold_computed","like_for_like"],`+
			`"rows":[["S","1h","200",0.01,0.01,0.01,0.01,"200",%q,0.01,"same",true,true]]}`+"\n", day, day, ref, parity)
	}
	spec := &judge.Spec{Ranges: map[string][]float64{"1h": {3600, 15}, "24h": {86400, 300}}, Sets: map[string]judge.Set{"proof": {Ranges: []string{"1h"}}}}
	for _, c := range []struct {
		name, first string
		kinds       []string
		marks       []string
	}{
		{"reference changed", "", nil, []string{"", LokiReference}},
		{"same reference", LokiReference, []string{"result"}, []string{LokiReference, LokiReference}},
	} {
		dir := t.TempDir()
		mustWrite(t, filepath.Join(dir, "proof.jsonl"), []byte(line("2026-12-21", "same", c.first)+line("2026-12-28", "differs", LokiReference)))
		h, err := Load(dir)
		if err != nil {
			t.Fatal(err)
		}
		a, err := h.Compare(Inputs{Spec: spec, Bounds: &judge.Bounds{}, Warn: io.Discard})
		if err != nil {
			t.Fatal(err)
		}
		var kinds []string
		for _, i := range a.Regressions {
			kinds = append(kinds, judge.Text(i, "kind"))
		}
		if !slices.Equal(kinds, c.kinds) {
			t.Errorf("%s: regressions %q, want %q", c.name, kinds, c.kinds)
		}
		var acc struct {
			Days []struct {
				Ref string `json:"loki_reference"`
			} `json:"days"`
		}
		if err := json.Unmarshal(h.Acceptance(spec), &acc); err != nil {
			t.Fatal(err)
		}
		var marks []string
		for _, d := range acc.Days {
			marks = append(marks, d.Ref)
		}
		if !slices.Equal(marks, c.marks) {
			t.Errorf("%s: acceptance marks %q, want %q", c.name, marks, c.marks)
		}
	}
}

// A line appended here carries the mark, so the next run compares with it.
func TestAppendedLineCarriesTheLokiReference(t *testing.T) {
	dir := t.TempDir()
	path, _, err := Append(dir, []byte(replaySummary), "c1")
	if err != nil {
		t.Fatal(err)
	}
	lines, err := Read(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := lines[len(lines)-1].LokiReference; got != LokiReference {
		t.Errorf("appended line has reference %q, want %q", got, LokiReference)
	}
}
