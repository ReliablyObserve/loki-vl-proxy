package patternsig

import (
	"compress/gzip"
	"encoding/json"
	"os"
	"reflect"
	"testing"
	"time"
)

type diffCase struct {
	Loki   json.RawMessage `json:"loki"`
	Proxy  json.RawMessage `json:"proxy"`
	Facets []Facet         `json:"facets"`
}

func loadCases(t *testing.T) []diffCase {
	t.Helper()
	f, err := os.Open("testdata/python_diff_cases.json.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var cases []diffCase
	if err := json.NewDecoder(zr).Decode(&cases); err != nil {
		t.Fatal(err)
	}
	return cases
}

// Diff without a cut answers the facets the harness's Python diff_patterns answered for the same two answers,
// field for field: recorded answers, mutations of them (a pattern or a sample dropped, a count, a level, a text
// changed; unicode and long texts) and invalid shapes.
func TestDiffEqualsThePythonOfRecordedAnswers(t *testing.T) {
	cases := loadCases(t)
	if len(cases) < 300 {
		t.Fatalf("only %d recorded cases", len(cases))
	}
	for i, c := range cases {
		got := Diff(c.Loki, c.Proxy, 0)
		if len(got) == 0 && len(c.Facets) == 0 {
			continue
		}
		if !reflect.DeepEqual(got, c.Facets) {
			t.Fatalf("case %d: got %+v want %+v", i, got, c.Facets)
		}
	}
}

// With the cut the two answers of a cold ask that differ only by patterns at Loki's retention edge are equal: a
// pattern with fewer than MinLines lines after the cut is left out of both, a sample before it is not compared.
func TestDiffWithTheCutLeavesOutTheEdge(t *testing.T) {
	end := int64(1_700_000_000)
	cut := EdgeCut(end, LokiRetainFor, LokiMaxChunkAge, 10)
	if cut != end-int64((2*time.Hour)/time.Second)+10 {
		t.Fatalf("cut %d", cut)
	}
	before, after := cut-100, cut+100
	loki := `[{"pattern":"a <_>","level":"info","samples":[[` + itoa(after) + `,40]]},` +
		`{"pattern":"rare <_>","level":"info","samples":[[` + itoa(before) + `,20],[` + itoa(after) + `,5]]}]`
	proxy := `[{"pattern":"a <_>","level":"info","samples":[[` + itoa(before) + `,7],[` + itoa(after) + `,40]]},` +
		`{"pattern":"rare <_>","level":"info","samples":[[` + itoa(before) + `,20],[` + itoa(after) + `,5]]},` +
		`{"pattern":"edge <_>","level":"info","samples":[[` + itoa(before) + `,50]]}]`
	if got := Diff([]byte(loki), []byte(proxy), 0); len(got) == 0 {
		t.Fatal("raw comparison must differ")
	}
	if got := Diff([]byte(loki), []byte(proxy), cut); len(got) != 0 {
		t.Fatalf("edge-aware comparison differs: %+v", got)
	}
	// A pattern with 30 lines after the cut in one answer only is a real difference.
	proxy2 := `[{"pattern":"a <_>","level":"info","samples":[[` + itoa(after) + `,40]]},` +
		`{"pattern":"x <_>","level":"info","samples":[[` + itoa(after) + `,30]]}]`
	if got := Diff([]byte(loki), []byte(proxy2), cut); len(got) == 0 {
		t.Fatal("a pattern with 30 lines after the cut in one answer must differ")
	}
	// A count that differs after the cut is a real difference.
	proxy3 := `[{"pattern":"a <_>","level":"info","samples":[[` + itoa(after) + `,41]]}]`
	if got := Diff([]byte(loki), []byte(proxy3), cut); len(got) == 0 {
		t.Fatal("a count after the cut must differ")
	}
}
