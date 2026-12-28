package judge

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// The pull request gate is in the bench module, which this one cannot import: the two hold the same numbers.
func TestTheNumbersAreTheGates(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "../../../bench/ab/gate/gate.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{"Ratio": Ratio, "MinGap": MinGap}
	found := 0
	ast.Inspect(f, func(n ast.Node) bool {
		spec, ok := n.(*ast.ValueSpec)
		if !ok || len(spec.Names) != 1 || len(spec.Values) != 1 {
			return true
		}
		if v, held := want[spec.Names[0].Name]; held {
			lit, ok := spec.Values[0].(*ast.BasicLit)
			if !ok {
				t.Fatalf("%s is no literal in the gate", spec.Names[0].Name)
			}
			found++
			if got, err := strconv.ParseFloat(lit.Value, 64); err != nil || got != v {
				t.Errorf("the gate's %s is %s, here %v", spec.Names[0].Name, lit.Value, v)
			}
		}
		return true
	})
	if found != len(want) {
		t.Errorf("found %d of the gate's numbers", found)
	}
}

func s(v float64) *Seconds { return &Seconds{V: v} }

func TestJudgeAndBand(t *testing.T) {
	for _, c := range []struct {
		name string
		p    Pair
		want Verdict
	}{
		{"above", Pair{s(0.30), s(0.10), OK, OK, false}, Above},
		{"at the ratio", Pair{s(0.20), s(0.10), OK, OK, false}, Within},
		{"inside the floor", Pair{s(0.05), s(0.001), OK, OK, false}, Within},
		{"Loki failed", Pair{s(9), s(1), OK, Status{"500", true}, false}, LokiFailed},
		{"the proxy failed", Pair{s(9), s(1), Status{}, OK, false}, NotComparable},
		{"served by Loki's cache", Pair{s(9), s(1), OK, OK, true}, NotComparable},
		{"no time", Pair{nil, s(1), OK, OK, false}, NotComparable},
	} {
		if got := Judge(c.p, Ratio); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
	for _, c := range []struct {
		proxy, loki float64
		want        Band
	}{{0.1, 0.5, BandBelow}, {0.1, 0.12, BandClose}, {0.18, 0.1, BandBetween}, {0.5, 0.1, BandAbove}} {
		if got := BandOf(c.proxy, c.loki); got != c.want {
			t.Errorf("BandOf(%v, %v) = %d, want %d", c.proxy, c.loki, got, c.want)
		}
	}
	if got := TimesOf(s(1), s(0)); got != "—" {
		t.Errorf("a zero Loki time: %s", got)
	}
	if got := Times(12.4); got != "12×" {
		t.Errorf("Times(12.4) = %s", got)
	}
	// Python rounds the exact value of the float, and a tie to even.
	for v, want := range map[float64]float64{2.675: 2.67, 0.125: 0.12, 0.375: 0.38} {
		if got := Round(v, 2); got != want {
			t.Errorf("Round(%v) = %v, want %v", v, got, want)
		}
	}
}

func TestRatchetMovesNeedBothMargins(t *testing.T) {
	d := func(rows, below, above int) Distribution {
		return Distribution{"cold": {Rows: rows, Below: below, Close: rows - below - above, Above: above}}
	}
	if got := RatchetMoves(d(100, 50, 0), d(100, 44, 6)); len(got) != 2 || !got[0].Share || got[1].Share {
		t.Errorf("moves %+v", got)
	}
	for name, now := range map[string]Distribution{"few rows": d(100, 45, 5), "other rows": d(99, 10, 50), "no rows": {}} {
		if got := RatchetMoves(d(100, 50, 0), now); len(got) != 0 {
			t.Errorf("%s: %+v", name, got)
		}
	}
	if got := RatchetMoves(d(1000, 500, 0), d(1000, 480, 15)); len(got) != 0 {
		t.Errorf("few points: %+v", got)
	}
}

func TestReadListRefusesABadFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), ListName)
	if got, err := ReadList(path); err != nil || len(got) != 0 {
		t.Errorf("a missing list: %v %v", got, err)
	}
	const row = `{"set":"a","shape":"b","range":"1h","mode":"cold","ratio":2.5`
	for text, ok := range map[string]bool{
		`{"rows":[` + row + `}]}`: true, `{"rows":[` + row + `,"profile":"loki-defaults"}]}`: true,
		`{`: false, `[]`: false, `{"rows":{}}`: false, `{"rows":[3]}`: false, `{"rows":[` + row + `,"profile":"x"}]}`: false,
		`{"rows":[{"set":"a","shape":"b","range":"1h","mode":"cold"}]}`: false, `{"rows":[{"shape":"b","range":"1h","mode":"cold","ratio":2}]}`: false,
	} {
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadList(path); (err == nil) != ok {
			t.Errorf("%s: %v", text, err)
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadList(path); err == nil {
		t.Error("a list that cannot be read is an error")
	}
}

func TestReadSpecRefusesABadFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shapes.json")
	if _, err := ReadSpec(path); err == nil {
		t.Error("a missing file is an error")
	}
	for text, want := range map[string]string{
		`{`: "unexpected end",
		`{"ranges":{"1h":[1]},"sets":{"a":{"ranges":["2h"],"shapes":[]}}}`:                                                        "not defined",
		`{"ranges":{},"sets":{"a":{"shapes":[{"name":"x","first_ask_max_s":{"1h":1}},{"name":"x","first_ask_max_s":{"1h":1}}]}}}`: "two shapes",
	} {
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadSpec(path); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", text, err, want)
		}
	}
}

func TestReadBoundsNeedsTheRegistry(t *testing.T) {
	if _, err := ReadBounds(filepath.Join(t.TempDir(), "none"), &Spec{}); err == nil {
		t.Error("a missing registry is an error")
	}
	var none *Bounds
	if b := none.For("a", "b", "cold"); none.Active() || b.Locked() || b.Ratio != Ratio {
		t.Errorf("no bounds: %+v", b)
	}
}
