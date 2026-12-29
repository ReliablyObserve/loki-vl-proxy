package judge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry"
)

// bench/ab/over2x.py still judges the pull request's rows in Python until the slices that port its importers delete
// it. Every function this package shares with it gives the same answer on the same inputs: the script answers them
// as a child process, from the repository it runs in, so a change of either side fails here until the other makes it
// too. The pairs are:
//
//	judge, above            Judge
//	band                    BandOf
//	slower                  Slower
//	ratio                   RatioOf
//	times                   Times, TimesOf
//	distribution            Distribution.Add, Counts.Green, ShareBelow, ShareGreen
//	ratchet_moves           RatchetMoves
//	key, parse_baseline     KeyOf, ReadList
//	write_baseline          WriteList
//	count_line              CountLine
//	entry                   NewItem
//	bound_for               Bounds.For
//	first_ask_bounds        Spec.FirstAsk
//	read_bounds             ReadBounds (registry blocks and shape covers)
const repoRoot = "../../.."

// over2xDriver answers a request with the script's functions.
const over2xDriver = `
import json, os, sys, tempfile
root = sys.argv[1]
sys.path.insert(0, os.path.join(root, "bench/ab"))
import over2x
req = json.load(sys.stdin)
out = {}
out["judge"] = [over2x.judge(p, l, ps, ls, served, bound) for p, l, ps, ls, served, bound in req["pairs"]]
out["band"] = [over2x.band(p, l) for p, l in req["times"]]
out["slower"] = [over2x.slower(o, n, over2x.DIST_NOISE, over2x.MIN_GAP) for o, n in req["times"]]
out["ratio"] = [over2x.ratio(p, l) for p, l in req["optional"]]
out["times_of"] = [over2x.times(over2x.ratio(p, l)) for p, l in req["optional"]]
out["times"] = [over2x.times(v) for v in req["ratios"]]
out["distribution"] = [over2x.distribution([tuple(p) for p in ps]) for ps in req["distributions"]]
out["moves"] = [over2x.ratchet_moves(over2x.distribution([tuple(p) for p in a]), over2x.distribution([tuple(p) for p in b]))
                for a, b in req["moves"]]
lists = []
for text in req["lists"]:
    try:
        lists.append(sorted("\x1f".join(k) for k in over2x.parse_baseline(text)))
    except ValueError:
        lists.append("refused")
out["lists"] = lists
written = []
for rows in req["write"]:
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "list.json")
        over2x.write_baseline(rows, path)
        with open(path) as f:
            written.append(f.read())
out["write"] = written
out["count_line"] = [over2x.count_line(rows) for rows in req["write"]]
out["entry"] = [over2x.entry(*e) for e in req["entries"]]
bounds = {"blocks": req["blocks"], "covers": {(c[0], c[1]): c[2] for c in req["covers"]}}
out["bound_for"] = [over2x.bound_for(bounds, *f) for f in req["for"]]
with open(os.path.join(root, "bench/ab/shapes.json")) as f:
    spec = json.load(f)
out["first_ask"] = sorted(shape + "\x1f" + rng for shape, rs in over2x.first_ask_bounds(spec).items() for rng in rs)
real = over2x.read_bounds(spec=spec)
out["registry"] = {k: {"MaxRatio": b["max_ratio"], "TargetRatio": b["target_ratio"], "Modes": b["modes"],
                       "Locked": b["locked"] is True, "LockedSince": b["locked_since"] or "",
                       "Exception": bool(b.get("effort_exception"))} for k, b in real["blocks"].items()}
out["covers"] = {s + "\x1f" + sh: ids for (s, sh), ids in real["covers"].items()}
json.dump(out, sys.stdout, ensure_ascii=False)
`

func TestTheJudgeAnswersAsOver2x(t *testing.T) {
	root, err := filepath.Abs(repoRoot)
	if err != nil {
		t.Fatal(err)
	}
	times := []any{nil, 0.0, 0.001, 0.01, 0.04, 0.05, 0.06, 0.1, 0.125, 0.2, 0.25, 0.3, 0.5, 1.0, 2.675, 12.4, 30.0}
	statuses := [][2]any{{"200", "200"}, {"500", "200"}, {"200", "500"}, {nil, "200"}, {"200", nil}}
	var pairs, both, optional [][]any
	for _, p := range times {
		for _, l := range times {
			optional = append(optional, []any{p, l})
			if p != nil && l != nil {
				both = append(both, []any{p, l})
			}
			for _, st := range statuses {
				for _, served := range []bool{false, true} {
					for _, bound := range []float64{2, 1.5} {
						pairs = append(pairs, []any{p, l, st[0], st[1], served, bound})
					}
				}
			}
		}
	}
	bands := []string{"below", "close", "between", "above"}
	modes := []string{"cold", "warm", "refresh"}
	spread := func(seed, n int) [][]string {
		out := make([][]string, n)
		for i := range out {
			out[i] = []string{modes[(i*7+seed)%len(modes)], bands[(i*i+seed)%len(bands)]}
		}
		return out
	}
	shift := func(ps [][]string, to string, n int) [][]string {
		out := slices.Clone(ps)
		for i := 0; i < len(out) && n > 0; i++ {
			if out[i][1] != to {
				out[i] = []string{out[i][0], to}
				n--
			}
		}
		return out
	}
	base := spread(1, 120)
	moves := [][2][][]string{{base, base}, {base, shift(base, "above", 6)}, {base, shift(base, "above", 30)}, {base, shift(base, "close", 40)},
		{base, spread(2, 120)}, {base, spread(1, 119)}, {{}, base}}
	row := func(profile any, set, shape, rng, mode string, ratio any) map[string]any {
		r := map[string]any{"set": set, "shape": shape, "range": rng, "mode": mode, "ratio": ratio, "proxy_s": 0.5, "loki_s": 0.1}
		if profile != nil {
			r["profile"] = profile
		}
		return r
	}
	rows := [][]map[string]any{{}, {row("loki-defaults", "b", "x | y", "1h", "warm", 5.0), row(nil, "a", "é \"q\"", "24h", "cold", 3), row("aligned", "a", "s", "1h", "refresh", 2.5),
		row("loki-defaults", "a", "s", "1h", "cold", 12.25)}}
	var lists []string
	for _, rs := range rows {
		b, _ := json.Marshal(map[string]any{"rows": rs})
		lists = append(lists, string(b))
	}
	lists = append(lists, `[]`, `{"rows": {}}`, `{"rows": [3]}`, `{"rows": [{"set": "a", "shape": "s", "range": "1h", "mode": "warm"}]}`,
		`{"rows": [{"set": "a", "shape": "s", "range": "1h", "mode": "warm", "ratio": "2"}]}`,
		`{"rows": [{"set": "a", "shape": "s", "range": "1h", "mode": "warm", "ratio": 2, "profile": "nope"}]}`,
		`{"rows": [{"set": "a", "shape": "s", "range": "1h", "mode": "warm", "ratio": 2, "profile": ""}]}`,
		`{"rows": [{"set": "a", "shape": 1, "range": "1h", "mode": "warm", "ratio": 2}]}`)
	blocks := map[string]any{
		"open":   map[string]any{"max_ratio": 2.0, "target_ratio": 1.0, "modes": []string{"cold", "warm"}, "locked": false, "locked_since": nil, "effort_exception": nil},
		"lock":   map[string]any{"max_ratio": 1.5, "target_ratio": 1.0, "modes": []string{"warm"}, "locked": true, "locked_since": "2026-10-27", "effort_exception": nil},
		"tight":  map[string]any{"max_ratio": 1.2, "target_ratio": 1.0, "modes": []string{"cold", "warm", "refresh"}, "locked": true, "locked_since": "2026-11-01", "effort_exception": map[string]any{"reason": "r", "follow_up": "f"}},
		"except": map[string]any{"max_ratio": 2.0, "target_ratio": 1.0, "modes": []string{"cold"}, "locked": false, "locked_since": nil, "effort_exception": map[string]any{"reason": "r", "follow_up": "f"}},
	}
	covers := [][]any{{"a", "s", []string{"open", "lock", "tight"}}, {"a", "t", []string{"except", "gone"}}, {"b", "s", []string{}}}
	var forRows [][]string
	for _, c := range [][2]string{{"a", "s"}, {"a", "t"}, {"b", "s"}, {"c", "s"}} {
		for _, m := range modes {
			forRows = append(forRows, []string{c[0], c[1], m})
		}
	}
	entries := [][]any{{"aligned", "a", "s", "1h", "warm", 0.5, 0.1}, {"loki-defaults", "b", "x", "24h", "cold", 0.123, 0.0}, {"aligned", "a", "s", "1h", "cold", nil, 0.2}}
	ratios := []any{nil, 0.0, 1.005, 2.0, 9.994, 9.995, 10.0, 12.5, 13.5}
	req := map[string]any{"pairs": pairs, "times": both, "optional": optional, "ratios": ratios, "distributions": [][][]string{{}, base, spread(3, 7)},
		"moves": moves, "lists": lists, "write": asPythonFloats(rows), "entries": entries, "blocks": blocks, "covers": covers, "for": forRows}
	in, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(python, "-I", "-c", over2xDriver, root)
	cmd.Dir, cmd.Stdin, cmd.Stderr = root, bytes.NewReader(in), os.Stderr
	raw, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	var want map[string]json.RawMessage
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	check := func(name string, got any) {
		t.Helper()
		b, err := json.Marshal(got)
		if err != nil {
			t.Fatal(err)
		}
		var g, w any
		if err := json.Unmarshal(b, &g); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(want[name], &w); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !reflect.DeepEqual(g, w) {
			t.Errorf("%s differs: %s", name, firstDiff(g, w))
		}
	}
	sec := func(v any) *Seconds {
		if v == nil {
			return nil
		}
		return &Seconds{V: v.(float64), Text: json.Number(fmt.Sprint(v))}
	}
	status := func(v any) Status {
		if v == nil {
			return Status{}
		}
		return Status{v.(string), true}
	}

	var judged []string
	for _, p := range pairs {
		judged = append(judged, string(Judge(Pair{sec(p[0]), sec(p[1]), status(p[2]), status(p[3]), p[4].(bool)}, p[5].(float64))))
	}
	check("judge", judged)
	var banded []string
	var slower []bool
	for _, p := range both {
		banded = append(banded, bands[BandOf(p[0].(float64), p[1].(float64))])
		slower = append(slower, Slower(p[0].(float64), p[1].(float64)))
	}
	check("band", banded)
	check("slower", slower)
	var ratioOf []any
	var timesOf []string
	for _, p := range optional {
		if r, ok := RatioOf(sec(p[0]), sec(p[1])); ok {
			ratioOf = append(ratioOf, r)
		} else {
			ratioOf = append(ratioOf, nil)
		}
		timesOf = append(timesOf, TimesOf(sec(p[0]), sec(p[1])))
	}
	check("ratio", ratioOf)
	check("times_of", timesOf)
	var texts []string
	for _, v := range ratios {
		if v == nil {
			texts = append(texts, "—")
		} else {
			texts = append(texts, Times(v.(float64)))
		}
	}
	check("times", texts)
	distribution := func(ps [][]string) Distribution {
		d := Distribution{}
		for _, p := range ps {
			d.Add(p[0], Band(slices.Index(bands, p[1])))
		}
		return d
	}
	asPython := func(d Distribution) map[string]any {
		out := map[string]any{}
		for m, c := range d {
			out[m] = map[string]any{"rows": c.Rows, "below": c.Below, "close": c.Close, "between": c.Between, "above": c.Above,
				"green": c.Green(), "share_below": c.ShareBelow(), "share_green": c.ShareGreen()}
		}
		return out
	}
	var dists []any
	for _, ps := range [][][]string{{}, base, spread(3, 7)} {
		dists = append(dists, asPython(distribution(ps)))
	}
	check("distribution", dists)
	var moved [][][]string
	for _, m := range moves {
		var out [][]string
		for _, mv := range RatchetMoves(distribution(m[0]), distribution(m[1])) {
			kind := "over_2x"
			if mv.Share {
				kind = "share_below"
			}
			out = append(out, []string{mv.Mode, kind, mv.Detail})
		}
		if out == nil {
			out = [][]string{}
		}
		moved = append(moved, out)
	}
	check("moves", moved)
	dir := t.TempDir()
	var read []any
	for i, text := range lists {
		path := filepath.Join(dir, fmt.Sprintf("list-%d.json", i))
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := ReadList(path)
		if err != nil {
			read = append(read, "refused")
			continue
		}
		keys := []string{}
		for k := range got {
			keys = append(keys, strings.Join([]string{k.Profile, k.Set, k.Shape, k.Range, k.Mode}, "\x1f"))
		}
		sort.Strings(keys)
		read = append(read, keys)
	}
	check("lists", read)
	var written, counted []string
	for i, rs := range rows {
		items := make([]Item, len(rs))
		for j, r := range rs {
			items[j] = maps.Clone(r)
		}
		path := filepath.Join(dir, fmt.Sprintf("written-%d.json", i))
		if err := WriteList(path, items); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		written = append(written, string(b))
		counted = append(counted, CountLine(items))
	}
	check("write", written)
	check("count_line", counted)
	var made []Item
	for _, e := range entries {
		made = append(made, NewItem(Key{e[0].(string), e[1].(string), e[2].(string), e[3].(string), e[4].(string)}, Pair{Proxy: sec(e[5]), Loki: sec(e[6])}))
	}
	check("entry", made)
	bounds := &Bounds{Blocks: map[string]registry.Perf{}, Covers: map[[2]string][]string{}}
	for id, b := range blocks {
		m := b.(map[string]any)
		since, _ := m["locked_since"].(string)
		bounds.Blocks[id] = registry.Perf{MaxRatio: m["max_ratio"].(float64), TargetRatio: m["target_ratio"].(float64), Modes: m["modes"].([]string),
			Locked: m["locked"] == true, LockedSince: since, Exception: m["effort_exception"] != nil}
	}
	for _, c := range covers {
		bounds.Covers[[2]string{c[0].(string), c[1].(string)}] = c[2].([]string)
	}
	var bound []map[string]any
	for _, f := range forRows {
		b := bounds.For(f[0], f[1], f[2])
		bound = append(bound, map[string]any{"locked": b.Locked(), "max_ratio": b.Ratio, "locked_by": orEmpty(b.LockedBy), "exception": orEmpty(b.Exception)})
	}
	check("bound_for", bound)
	spec, err := ReadSpec(filepath.Join(root, "bench/ab/shapes.json"))
	if err != nil {
		t.Fatal(err)
	}
	firstAsk := []string{}
	for k := range spec.FirstAsk() {
		firstAsk = append(firstAsk, k[0]+"\x1f"+k[1])
	}
	sort.Strings(firstAsk)
	check("first_ask", firstAsk)
	real, err := ReadBounds(filepath.Join(root, "conformance/registry"), spec)
	if err != nil {
		t.Fatal(err)
	}
	check("registry", real.Blocks)
	realCovers := map[string][]string{}
	for k, ids := range real.Covers {
		realCovers[k[0]+"\x1f"+k[1]] = orEmpty(ids)
	}
	check("covers", realCovers)
}

func orEmpty(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// firstDiff names where two decoded JSON values first differ: the list index or the object key on the way down,
// and for strings the bytes around the first differing one.
func firstDiff(g, w any) string {
	switch gv := g.(type) {
	case []any:
		wv, ok := w.([]any)
		if !ok {
			break
		}
		for i := range min(len(gv), len(wv)) {
			if !reflect.DeepEqual(gv[i], wv[i]) {
				return fmt.Sprintf("[%d] %s", i, firstDiff(gv[i], wv[i]))
			}
		}
		return fmt.Sprintf("lengths %d and %d", len(gv), len(wv))
	case map[string]any:
		wv, ok := w.(map[string]any)
		if !ok {
			break
		}
		keys := make([]string, 0, len(gv)+len(wv))
		for k := range gv {
			keys = append(keys, k)
		}
		for k := range wv {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if !reflect.DeepEqual(gv[k], wv[k]) {
				return fmt.Sprintf("[%q] %s", k, firstDiff(gv[k], wv[k]))
			}
		}
	case string:
		wv, ok := w.(string)
		if !ok {
			break
		}
		i := 0
		for i < len(gv) && i < len(wv) && gv[i] == wv[i] {
			i++
		}
		from := max(0, i-80)
		return fmt.Sprintf("at byte %d:\n  go     %q\n  python %q", i, gv[from:min(len(gv), i+80)], wv[from:min(len(wv), i+80)])
	}
	return fmt.Sprintf("\n  go     %.500v\n  python %.500v", g, w)
}

// asPythonFloats is rows as the request sends them to over2x.py: a float64 that holds a whole number goes as "5.0",
// not "5", so Python reads a float as the measured ratios are, and writes it back as 5.0 like WriteList does.
func asPythonFloats(rows [][]map[string]any) [][]map[string]any {
	out := make([][]map[string]any, len(rows))
	for i, rs := range rows {
		out[i] = make([]map[string]any, len(rs))
		for j, r := range rs {
			c := maps.Clone(r)
			for k, v := range c {
				if f, ok := v.(float64); ok && f == math.Trunc(f) {
					c[k] = json.Number(strconv.FormatFloat(f, 'f', 1, 64))
				}
			}
			out[i][j] = c
		}
	}
	return out
}
