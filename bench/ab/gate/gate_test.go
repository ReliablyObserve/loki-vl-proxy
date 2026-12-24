package gate

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"strings"
	"testing"
)

type replayCase struct {
	Name   string          `json:"name"`
	Input  json.RawMessage `json:"input"`
	Legacy string          `json:"legacy"`
}

type replayFile struct {
	Baseline   []Listed            `json:"baseline"`
	FirstAsk   map[string][]string `json:"first_ask"`
	RealBounds *Bounds             `json:"real_bounds"`
	Cases      []replayCase        `json:"cases"`
}

func loadReplay(t testing.TB) (*replayFile, []Input) {
	t.Helper()
	fh, err := os.Open("testdata/gate-replay.json.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer fh.Close()
	zr, err := gzip.NewReader(fh)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	var rf replayFile
	if err := json.Unmarshal(raw, &rf); err != nil {
		t.Fatal(err)
	}
	ins := make([]Input, len(rf.Cases))
	for i, c := range rf.Cases {
		var extra struct {
			Baseline   *[]Listed `json:"baseline"`
			RealBounds bool      `json:"real_bounds"`
		}
		if err := json.Unmarshal(c.Input, &extra); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(c.Input, &ins[i]); err != nil {
			t.Fatal(err)
		}
		if extra.Baseline != nil {
			ins[i].Baseline = *extra.Baseline
		} else {
			ins[i].Baseline = rf.Baseline
		}
		if extra.RealBounds {
			ins[i].Bounds = rf.RealBounds
		}
		ins[i].FirstAsk = rf.FirstAsk
	}
	return &rf, ins
}

// canonical is the text the Python side wrote the legacy findings as: sorted keys, compact, UTF-8, numbers as
// written (so an int and a float of the same value differ).
func canonical(t testing.TB, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var generic any
	if err := dec.Decode(&generic); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(generic); err != nil {
		t.Fatal(err)
	}
	return strings.TrimSuffix(out.String(), "\n")
}

// TestLegacyRulesReplayByteForByte: with the over-base rule off, Gate answers exactly what over2x.gate (Python)
// answered on the recorded summaries (two perf-smoke runs, the daily runs of 2026-12-21 and 2026-12-24, mutated
// copies and random two-profile summaries): the findings, as text, byte for byte.
// conformance: quality/perf-gate-over-base-go, ab-over-base-gate
func TestLegacyRulesReplayByteForByte(t *testing.T) {
	rf, ins := loadReplay(t)
	kinds := map[string]int{}
	for i, c := range rf.Cases {
		in := ins[i]
		in.OverBase = ""
		got := Gate(&in)
		for _, f := range got {
			kinds[f.Kind]++
		}
		if g := canonical(t, got); g != c.Legacy {
			t.Fatalf("%s:\n go: %s\n py: %s", c.Name, g, c.Legacy)
		}
	}
	for _, k := range []string{"known", "new", "worsened", "lost_below", "cleared", "loki_failed", "first_measurement"} {
		if kinds[k] == 0 {
			t.Errorf("the replay holds no %q finding", k)
		}
	}
}

// TestOverBaseOnlyAddsWorsened: the over-base rule only ever adds a "worsened" (or, on a first measurement,
// "over_base_pending") finding (or turns a "known" one of the same row into it) on a cold or warm mode; every other legacy finding is left as it was.
// conformance: quality/perf-gate-over-base-go, ab-over-base-gate
func TestOverBaseOnlyAddsWorsened(t *testing.T) {
	_, ins := loadReplay(t)
	slot := func(f Finding) string { return f.Profile + "|" + f.Set + "|" + f.Shape + "|" + f.Range + "|" + f.Mode }
	for _, variant := range []string{VariantA, VariantB} {
		added := 0
		for i := range ins {
			off, on := ins[i], ins[i]
			off.OverBase, on.OverBase = "", variant
			a, b := Gate(&off), Gate(&on)
			raised := map[string]bool{}
			var keptOn, keptOff []string
			for _, f := range b {
				if f.Note != nil && *f.Note == OverBaseNote {
					if (f.Kind != "worsened" && f.Kind != OverBasePending) || f.Mode == "refresh" {
						t.Fatalf("%s: over-base finding %s %s %s", variant, f.Kind, f.Shape, f.Mode)
					}
					raised[slot(f)] = true
					added++
					continue
				}
				keptOn = append(keptOn, canonical(t, f))
			}
			for _, f := range a {
				if f.Kind == "known" && raised[slot(f)] {
					continue
				}
				keptOff = append(keptOff, canonical(t, f))
			}
			if strings.Join(keptOn, "\n") != strings.Join(keptOff, "\n") {
				t.Fatalf("%s: %s: the rule moved a finding it does not own", variant, ins[i].Summary.Set)
			}
		}
		if added == 0 {
			t.Errorf("variant %s raised nothing on the replay", variant)
		}
		t.Logf("variant %s: %d findings raised on the replay", variant, added)
	}
}

func n(v float64) *Num { return &Num{V: v} }

const n0 = 0.0

func oneRow(base, pr, loki float64, mode string) *Input {
	row := Row{Shape: "LI6", Range: "24h", Cold: map[string]*Num{"base": n(base), "pr": n(pr), "loki": n(loki)},
		P50:         map[string]*Num{"base": n(base), "pr": n(pr), "loki": n(loki)},
		Status:      map[string]string{"base": "200", "pr": "200", "loki": "200"},
		Confirmed:   true,
		ColdSamples: map[string]any{"base": []float64{n0, n0}}}
	if mode == "refresh" {
		row.Refresh = row.P50
		row.RefreshStatus = row.Status
	}
	return &Input{Summary: Summary{Set: "logfmt-identity", Baseline: "base", Candidate: "pr", Reference: "loki",
		Rows: []Row{row}}, Noise: 0.30, MinDelta: 0.10, OverBase: OverBaseVariant}
}

func kindsOf(in *Input) map[string]string {
	out := map[string]string{}
	for _, f := range Gate(in) {
		out[f.Mode] = f.Kind
	}
	return out
}

// TestOverBaseRows pins the rule on the rows that motivated it and on the jitter it must ignore.
// conformance: quality/perf-gate-over-base-go, ab-over-base-gate
func TestOverBaseRows(t *testing.T) {
	const ms = 0.001
	cases := []struct {
		name          string
		base, pr, lok float64
		variant       string
		fails         bool
	}{
		{"LI6 24h: base 24, PR 72, Loki 5 (A)", 24 * ms, 72 * ms, 5 * ms, VariantA, true},
		{"LI6 24h (B)", 24 * ms, 72 * ms, 5 * ms, VariantB, true},
		{"LI7 24h: 41 -> 74, Loki 6 is 1.8x base: A does not stop it", 41 * ms, 74 * ms, 6 * ms, VariantA, false},
		{"LI7 24h (B stops it)", 41 * ms, 74 * ms, 6 * ms, VariantB, true},
		{"1 -> 3 ms jitter", 1 * ms, 3 * ms, 1 * ms, VariantA, false},
		{"1 -> 3 ms jitter (B)", 1 * ms, 3 * ms, 1 * ms, VariantB, false},
		{"under the 10 ms minimum: 4 -> 9 ms, Loki 1", 4 * ms, 9 * ms, 1 * ms, VariantB, false},
		{"10 ms exactly is judged: 3 -> 10.5 ms, Loki 2 (A)", 3 * ms, 10.5 * ms, 2 * ms, VariantA, true},
		{"B needs 10 ms of slowdown: 12 -> 20 ms, Loki 5 (A fails, 1.7x)", 12 * ms, 20 * ms, 5 * ms, VariantB, false},
		{"not above 2x Loki: 24 -> 72 ms, Loki 40", 24 * ms, 72 * ms, 40 * ms, VariantB, false},
		{"faster than base", 72 * ms, 24 * ms, 5 * ms, VariantB, false},
	}
	for _, c := range cases {
		for _, mode := range []string{"warm", "cold"} {
			in := oneRow(c.base, c.pr, c.lok, "")
			in.OverBase = c.variant
			got := kindsOf(in)[mode]
			if (got == "worsened") != c.fails {
				t.Errorf("%s [%s]: kind %q, fails want %v", c.name, mode, got, c.fails)
			}
		}
	}
}

// TestOverBaseGuards: statuses, Loki's cache, the profile's base and the refresh pass never fail on the rule.
// conformance: quality/perf-gate-over-base-go, ab-over-base-gate
func TestOverBaseGuards(t *testing.T) {
	mk := func(edit func(*Input)) *Input {
		in := oneRow(0.024, 0.072, 0.005, "")
		edit(in)
		return in
	}
	for name, in := range map[string]*Input{
		"proxy error":    mk(func(in *Input) { in.Summary.Rows[0].Status["pr"] = "500" }),
		"base error":     mk(func(in *Input) { in.Summary.Rows[0].Status["base"] = "500" }),
		"loki error":     mk(func(in *Input) { in.Summary.Rows[0].Status["loki"] = "500" }),
		"not like base":  mk(func(in *Input) { in.Summary.NotLikeForLike = []string{"base"} }),
		"rule off":       mk(func(in *Input) { in.OverBase = "" }),
		"unknown option": mk(func(in *Input) { in.OverBase = "C" }),
	} {
		for mode, kind := range kindsOf(in) {
			if kind == "worsened" && mode != "" {
				t.Errorf("%s: %s is worsened", name, mode)
			}
		}
	}
	in := mk(func(*Input) {})
	in.Summary.Rows[0].ColdCacheServed = []string{"loki"}
	if k := kindsOf(in)["cold"]; k == "worsened" {
		t.Errorf("a cache-served Loki cold run failed the rule")
	}
	if k := kindsOf(in)["warm"]; k != "worsened" {
		t.Errorf("warm stays judged when only the cold run was cache-served: %q", k)
	}
	rf := oneRow(0.024, 0.072, 0.005, "refresh")
	for mode, kind := range kindsOf(rf) {
		if mode == "refresh" && kind == "worsened" {
			t.Errorf("the refresh pass has no re-measure and is not judged")
		}
	}
}

// Replay timing: the Go gate over the whole replay (the Python one is timed in the PR body).
func BenchmarkGateReplay(b *testing.B) {
	_, ins := loadReplay(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range ins {
			Gate(&ins[j])
		}
	}
}

// conformance: quality/perf-gate-over-base-go, ab-over-base-gate
func TestOverBaseFailsOnlyOnARepeatedMeasurement(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Row)
		mode string
		want string
	}{
		{"warm confirmed", func(r *Row) {}, "warm", "worsened"},
		{"warm first pass", func(r *Row) { r.Confirmed = false }, "warm", OverBasePending},
		{"cold with flushed samples", func(r *Row) {}, "cold", "worsened"},
		{"cold first pass (confirm pass only)", func(r *Row) { r.ColdSamples = nil }, "cold", OverBasePending},
		{"cold whose samples could not be taken", func(r *Row) { r.ColdSamples = map[string]any{} }, "cold", OverBasePending},
	} {
		in := oneRow(0.024, 0.072, 0.005, "")
		tc.edit(&in.Summary.Rows[0])
		if got := kindsOf(in)[tc.mode]; got != tc.want {
			t.Errorf("%s: kind %q, want %q", tc.name, got, tc.want)
		}
	}
	// The pending kind is never one pr_smoke fails on.
	for _, k := range []string{"new", "worsened"} {
		if k == OverBasePending {
			t.Fatal("the pending kind must not be a failing kind")
		}
	}
}

// TestFinalFailsAnUnconfirmedFinding pins the closing judgement: a finding still on a first measurement fails as
// unconfirmed, a repeated one fails as before, and nothing else moves.
// conformance: quality/perf-gate-over-base-go, ab-over-base-gate
func TestFinalFailsAnUnconfirmedFinding(t *testing.T) {
	for _, tc := range []struct {
		name        string
		edit        func(*Row)
		mode        string
		want        string
		unconfirmed bool
	}{
		{"warm first pass", func(r *Row) { r.Confirmed = false }, "warm", "worsened", true},
		{"cold samples could not be taken", func(r *Row) { r.ColdSamples = map[string]any{} }, "cold", "worsened", true},
		{"warm confirmed", func(r *Row) {}, "warm", "worsened", false},
	} {
		in := oneRow(0.024, 0.072, 0.005, "")
		in.Final = true
		tc.edit(&in.Summary.Rows[0])
		var got *Finding
		for _, f := range Gate(in) {
			if f.Mode == tc.mode {
				f := f
				got = &f
			}
		}
		if got == nil || got.Kind != tc.want || got.Unconfirmed != tc.unconfirmed {
			t.Errorf("%s: %+v, want kind %q unconfirmed %v", tc.name, got, tc.want, tc.unconfirmed)
		}
	}
	// Rows the rule does not judge never fail unconfirmed under Final: the refresh mode, jitter under the
	// 10 ms floor, the rule off.
	for name, in := range map[string]*Input{"refresh": oneRow(0.024, 0.072, 0.005, "refresh"),
		"jitter": oneRow(0.001, 0.003, 0.001, ""), "off": oneRow(0.024, 0.072, 0.005, "")} {
		in.Final = true
		in.Summary.Rows[0].Confirmed = false
		if name == "off" {
			in.OverBase = ""
		}
		for _, f := range Gate(in) {
			if f.Unconfirmed && (name != "refresh" || f.Mode == "refresh") {
				t.Errorf("%s: %s must not fail unconfirmed", name, f.Mode)
			}
		}
	}
}

type mergeCase struct {
	Name     string          `json:"name"`
	Op       string          `json:"op"`
	Input    json.RawMessage `json:"input"`
	Expected string          `json:"expected"`
}

func loadMergeReplay(t testing.TB) []mergeCase {
	t.Helper()
	fh, err := os.Open("testdata/merge-replay.json.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer fh.Close()
	zr, err := gzip.NewReader(fh)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Cases []mergeCase `json:"cases"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f.Cases
}

// request is the line gate2x reads for a recorded case: its input object plus the op.
func (c mergeCase) request(t testing.TB) []byte {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(c.Input, &m); err != nil {
		t.Fatal(err)
	}
	m["op"], _ = json.Marshal(c.Op)
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestMergeAndColdReplayByteForByte: merge (over2x.merge_failing with the ratio table it reads) and cold_vs_base
// answer, as text, exactly what the Python functions answered on the recorded summaries (the replay's cases, with
// their findings as recorded and with kinds, locks and bounds forced, and the cold-held shapes all or half, at two
// noise levels).
// conformance: quality/perf-gate-over-base-go, ab-over-base-gate
func TestMergeAndColdReplayByteForByte(t *testing.T) {
	nonEmpty := map[string]int{}
	for _, c := range loadMergeReplay(t) {
		out, err := Handle(c.request(t))
		if err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		var v any
		dec := json.NewDecoder(bytes.NewReader(out))
		dec.UseNumber()
		if err := dec.Decode(&v); err != nil {
			t.Fatal(err)
		}
		if got := canonical(t, v); got != c.Expected {
			t.Fatalf("%s:\n go: %s\n py: %s", c.Name, got, c.Expected)
		}
		if c.Expected != "[]" {
			nonEmpty[c.Op]++
		}
	}
	if nonEmpty["merge"] < 100 || nonEmpty["cold_vs_base"] < 100 {
		t.Errorf("the replay holds too few non-empty answers: %v", nonEmpty)
	}
}

func BenchmarkMergeReplay(b *testing.B) {
	cases := loadMergeReplay(b)
	reqs := make([][]byte, len(cases))
	for i, c := range cases {
		reqs[i] = c.request(b)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, r := range reqs {
			if _, err := Handle(r); err != nil {
				b.Fatal(err)
			}
		}
	}
}

// TestNoResampleColdIsNotJudged: a cold row of a shape the harness cannot re-sample is never judged by the
// over-base rule (nothing could repeat it), while its warm row is.
// conformance: quality/perf-gate-over-base-go, ab-over-base-gate
func TestNoResampleColdIsNotJudged(t *testing.T) {
	in := oneRow(0.024, 0.072, 0.005, "")
	in.Final = true
	in.Summary.Rows[0].ColdSamples = nil
	in.Summary.Rows[0].Confirmed = true
	if got := kindsOf(in); got["cold"] != "worsened" || got["warm"] != "worsened" {
		t.Fatalf("without the list: %v", got)
	}
	in.NoResample = [][2]string{{"logfmt-identity", "LI6"}}
	if got := kindsOf(in); got["cold"] == "worsened" || got["warm"] != "worsened" {
		t.Fatalf("with the list: %v", got)
	}
}
