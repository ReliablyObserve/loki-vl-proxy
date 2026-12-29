package history

// The daily perf smoke: the main shapes of every set at 1h and 6h, cold and warm, both Loki profiles. bench/ab/daily.py
// --smoke measures it on the daily report's stack and hands the run summaries (bench/ab/report.py) to the perfhistory
// command, which judges them here. The main shapes of a set are the first SmokeShapesPerSet of its list in shapes.json
// (each set lists its headline shapes first); a set is measured at the ranges of SmokeRanges it defines, and a set that
// defines neither is left to the weekly run.
//
// The smoke's history is kept apart from the weekly full history: one line per set and profile per day in
// bench/ab/history/daily-smoke/<set>[.<profile>].jsonl, in the weekly format (Append). Nothing it writes is read by the
// weekly run, its trend, ratchet or above-2x list or the README: the weekly full run alone states the published figures.
//
// SmokeJudge is the smoke's verdict, red when
//   - a row is above 2x Loki (both answer 200, beyond the noise floor, on cold Loki's cache did not answer), cold, warm
//     or on refresh, under either profile;
//   - a row the weekly ratchet holds (bench/ab/history/ratchet.json, read only) lost it: a result that differs from Loki
//     or a new error at once, a cold run slower than Loki's computed cold on this and the previous smoke line;
//   - a first ask (the cold run of a shape whose state the proxy has not built, which Loki answers from a structure built
//     at ingest; shapes.json first_ask_max_s) took longer than its absolute bound; it is not compared with Loki;
//   - the cache reuse dropped against the previous smoke day (JudgeReuse).
//
// The distribution (below, close, between, above 2x Loki) is reported per mode beside it, and the reuse per row is kept in
// bench/ab/history/daily-smoke/reuse.jsonl, one line per day. Every file keeps the bytes the Python smoke it replaces wrote.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/rootio"
)

// What the smoke measures, and where its history is kept.
const (
	SmokeShapesPerSet = 2
	SmokeMaxRange     = "6h"
	SmokeRuns         = 3
	SmokeDir          = "bench/ab/history/daily-smoke"
)

// SmokeRanges is the ranges the smoke measures where a set defines them.
var SmokeRanges = []string{"1h", "6h"}

// SmokePlan is set -> [shape names, ranges] of the smoke, for the sets that define one of its ranges.
func SmokePlan(s *judge.Spec) map[string][2][]string {
	out := map[string][2][]string{}
	for name, set := range s.Sets {
		var ranges []string
		for _, r := range set.Ranges {
			if r == SmokeRanges[0] || r == SmokeRanges[1] {
				ranges = append(ranges, r)
			}
		}
		if len(ranges) == 0 {
			continue
		}
		shapes := []string{}
		for i, sh := range set.Shapes {
			if i < SmokeShapesPerSet {
				shapes = append(shapes, sh.Name)
			}
		}
		out[name] = [2][]string{shapes, ranges}
	}
	return out
}

// FirstAskBounds is (shape, range) -> the absolute bound in seconds of the shape's cold run at that range when it is a
// first ask, as shapes.json spells it. Read from the file itself: the bound is echoed in the verdict as it was written.
func FirstAskBounds(shapesPath string) (map[[2]string]json.Number, error) {
	data, err := rootio.ReadFile(shapesPath)
	if err != nil {
		return nil, err
	}
	var spec struct {
		Sets map[string]struct {
			Shapes []struct {
				Name     string                 `json:"name"`
				FirstAsk map[string]json.Number `json:"first_ask_max_s"`
			} `json:"shapes"`
		} `json:"sets"`
	}
	if err := json.Unmarshal(data, &spec); err != nil {
		return nil, fmt.Errorf("%s: %w", shapesPath, err)
	}
	out := map[[2]string]json.Number{}
	for _, set := range spec.Sets {
		for _, sh := range set.Shapes {
			for r, bound := range sh.FirstAsk {
				out[[2]string{sh.Name, r}] = bound
			}
		}
	}
	return out, nil
}

// ReadRatchet is the rows the weekly ratchet holds and what is wrong with its file, if anything (readRatchet).
func ReadRatchet(dir string, warn io.Writer) ([]judge.Item, string, error) {
	return readRatchet(dir, warn)
}

// obj is a field of a JSON object read by pyjson.DecodeOrdered; nil when it is not an object.
func obj(v any, key string) *pyjson.Object {
	o, _ := v.(*pyjson.Object)
	if o == nil {
		return nil
	}
	in, _ := o.Map[key].(*pyjson.Object)
	return in
}

// field is a value of an object, nil when there is none.
func field(o *pyjson.Object, key string) any {
	if o == nil {
		return nil
	}
	return o.Map[key]
}

func number(v any) (float64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := n.Float64()
	return f, err == nil
}

// smokePair is one mode of a summary row: the target's time and status, Loki's, and whether Loki's cache answered.
type smokePair struct {
	proxy, loki, status, lokiStatus any
	served                          bool
}

func (p smokePair) verdict() judge.Verdict {
	if p.lokiStatus != "200" {
		return judge.LokiFailed
	}
	proxy, okP := number(p.proxy)
	loki, okL := number(p.loki)
	if p.status != "200" || p.served || p.proxy == nil || p.loki == nil || !okP || !okL {
		return judge.NotComparable
	}
	if judge.BandOf(proxy, loki) == judge.BandAbove {
		return judge.Above
	}
	return judge.Within
}

// summaryPairs is mode -> pair of a summary row, in the modes' order. A target that is not like-for-like with the profile
// has no time and no status. A first ask has no cold pair: it is held to its bound, never to Loki's time. A summary of
// first runs only (timing "cold") has no warm pair.
func summaryPairs(summary, row *pyjson.Object, target string, firstAsk bool) []modeOf {
	ref, _ := field(summary, "reference").(string)
	served := has(field(row, "cold_cache_served"), ref) || has(field(row, "stale"), ref)
	mine := !has(field(summary, "not_like_for_like"), target)
	got := func(o *pyjson.Object) any {
		if !mine {
			return nil
		}
		return field(o, target)
	}
	status := obj(row, "status")
	var out []modeOf
	if !firstAsk {
		cold := obj(row, "cold")
		out = append(out, modeOf{"cold", smokePair{got(cold), field(cold, ref), got(status), field(status, ref), served}})
	}
	if field(summary, "timing") != "cold" {
		p50 := obj(row, "p50")
		out = append(out, modeOf{"warm", smokePair{got(p50), field(p50, ref), got(status), field(status, ref), false}})
	}
	if refresh := obj(row, "refresh"); refresh != nil && len(refresh.Keys) > 0 {
		rs := obj(row, "refresh_status")
		out = append(out, modeOf{"refresh", smokePair{got(refresh), field(refresh, ref), got(rs), field(rs, ref), false}})
	}
	return out
}

type modeOf struct {
	mode string
	pair smokePair
}

// previousLine is the newest line before date in the smoke history of a set and profile, nil when there is none. Of
// lines with one stamp the one written last counts.
func previousLine(dir, set, profile, date string) (*Line, error) {
	lines, err := Read(filepath.Join(dir, FileName(set, profile)))
	if err != nil {
		return nil, err
	}
	var newest *Line
	for _, l := range lines {
		if l.Date < date {
			newest = l
		}
	}
	return newest, nil
}

// SmokeInputs is what one judgement of the smoke reads besides the summaries.
type SmokeInputs struct {
	Ratchet  []judge.Item              // the weekly ratchet's rows
	Dir      string                    // the smoke history with the previous lines
	FirstAsk map[[2]string]json.Number // FirstAskBounds
}

func decodeSummary(data []byte) (*pyjson.Object, error) {
	v, err := pyjson.DecodeOrdered(data)
	if err != nil {
		return nil, err
	}
	o, ok := v.(*pyjson.Object)
	if !ok {
		return nil, errors.New("the summary is not an object")
	}
	return o, nil
}

// SmokeJudge is the verdict of one smoke: rows above 2x Loki, ratchet rows lost, first asks above their bound, the cache
// reuse against the previous day, and the distribution per mode. The keys and values are those smoke.json holds.
func SmokeJudge(summaries [][]byte, in SmokeInputs) (map[string]any, error) {
	held := map[rowKey]bool{}
	for _, r := range in.Ratchet {
		held[rowKeyOf(r)] = true
	}
	over2x, lost, first, firstOver := []any{}, []any{}, []any{}, []any{}
	rows, comparable, lokiFailed := 0, 0, 0
	dist := judge.Distribution{}
	for n, data := range summaries {
		summary, err := decodeSummary(data)
		if err != nil {
			return nil, fmt.Errorf("summary %d: %w", n+1, err)
		}
		line, err := NewLine(summary, "")
		if err != nil {
			return nil, fmt.Errorf("summary %d: %w", n+1, err)
		}
		set, _ := field(summary, "set").(string)
		candidate, _ := field(summary, "candidate").(string)
		reference, _ := field(summary, "reference").(string)
		profile, _ := line.Map["profile"].(string)
		date, _ := line.Map["date"].(string)
		old, err := previousLine(in.Dir, set, profile, date)
		if err != nil {
			return nil, err
		}
		byRow := map[Key]*pyjson.Object{}
		list, _ := field(summary, "rows").([]any)
		for _, v := range list {
			r, _ := v.(*pyjson.Object)
			shape, _ := field(r, "shape").(string)
			rng, _ := field(r, "range").(string)
			byRow[Key{shape, rng}] = r
		}
		cols, err := columns(line.Map["cols"])
		if err != nil {
			return nil, err
		}
		lineRows, _ := line.Map["rows"].([]any)
		for _, cells := range lineRows {
			row, err := cols.row(cells)
			if err != nil {
				return nil, fmt.Errorf("summary %d: %w", n+1, err)
			}
			rows++
			src := byRow[row.Key]
			bound, firstAsk := in.FirstAsk[[2]string{row.Shape, row.Range}]
			for _, m := range summaryPairs(summary, src, candidate, firstAsk) {
				switch v := m.pair.verdict(); v {
				case judge.LokiFailed:
					lokiFailed++
					continue
				case judge.NotComparable:
					continue
				case judge.Above:
					over2x = append(over2x, map[string]any{"set": set, "shape": row.Shape, "range": row.Range, "profile": profile,
						"mode": m.mode, "proxy_s": m.pair.proxy, "loki_s": m.pair.loki})
				}
				comparable++
				proxy, _ := number(m.pair.proxy)
				loki, _ := number(m.pair.loki)
				dist.Add(m.mode, judge.BandOf(proxy, loki))
			}
			if firstAsk {
				mine := !has(field(summary, "not_like_for_like"), candidate)
				var proxy, status any
				if mine {
					proxy, status = field(obj(src, "cold"), candidate), field(obj(src, "status"), candidate)
				}
				if state := firstAskState(proxy, status, bound); state != "not_comparable" {
					item := map[string]any{"set": set, "shape": row.Shape, "range": row.Range, "profile": profile,
						"proxy_s": proxy, "loki_s": field(obj(src, "cold"), reference), "max_s": bound, "state": state}
					first = append(first, item)
					if state == "above_bound" {
						firstOver = append(firstOver, item)
					}
				}
			}
			if held[rowKey{set, row.Shape, row.Range}] {
				var was *Row
				if old != nil {
					was = old.Row(row.Key)
				}
				if why := row.lost(was); why != "" {
					lost = append(lost, map[string]any{"set": set, "shape": row.Shape, "range": row.Range, "profile": profile,
						"detail": why})
				}
			}
		}
	}
	reuse, err := JudgeReuse(in.Dir, summaries)
	if err != nil {
		return nil, err
	}
	text, err := json.Marshal(reuse)
	if err != nil {
		return nil, err
	}
	decoded, err := pyjson.Decode(text)
	if err != nil {
		return nil, err
	}
	r, _ := decoded.(map[string]any)
	out := map[string]any{"rows": rows, "comparable": comparable, "over_2x": over2x, "ratchet_lost": lost,
		"loki_failed": lokiFailed, "first_ask": first, "first_ask_over": firstOver, "distribution": distributionJSON(dist),
		"reuse": r["reuse"], "exact_repeat_called": r["exact_repeat_called"], "reuse_lost": r["reuse_lost"],
		"reuse_rows": r["reuse_rows"]}
	out["red"] = len(over2x) > 0 || len(lost) > 0 || len(reuse.Lost) > 0 || len(firstOver) > 0
	return out, nil
}

// firstAskState holds a first ask to its bound: above_bound (answered 200, slower than the bound), within, or
// not_comparable.
func firstAskState(proxy, status any, bound json.Number) string {
	p, ok := number(proxy)
	b, _ := bound.Float64()
	if status != "200" || proxy == nil || !ok {
		return "not_comparable"
	}
	if p > b {
		return "above_bound"
	}
	return "within"
}

// g is Python's format(v, "g"): six significant digits, the exponent form outside 1e-4 to 1e6.
func g(v any) string {
	f, _ := number(v)
	return strconv.FormatFloat(f, 'g', 6, 64)
}

// f3 is Python's format(v, ".3f").
func f3(v any) string {
	f, _ := number(v)
	return strconv.FormatFloat(f, 'f', 3, 64)
}

func items(v any) []map[string]any {
	l, _ := v.([]any)
	out := make([]map[string]any, 0, len(l))
	for _, i := range l {
		m, _ := i.(map[string]any)
		out = append(out, m)
	}
	return out
}

func count(v any) int {
	l, _ := v.([]any)
	return len(l)
}

func text(m map[string]any, k string) string {
	switch v := m[k].(type) {
	case string:
		return v
	case json.Number:
		return v.String()
	case int:
		return strconv.Itoa(v)
	}
	return fmt.Sprint(m[k])
}

// SmokeMarkdown is the smoke's section of the daily report.
func SmokeMarkdown(v map[string]any, date, commit string) string {
	reuse, _ := v["reuse"].(map[string]any)
	short := commit
	if len(short) > 10 {
		short = short[:10]
	}
	lines := []string{fmt.Sprintf("### Daily perf smoke (%s, main `%s`)", date, short), "",
		fmt.Sprintf("%d shape x range rows, %d comparable timings (cold and warm, both Loki profiles), %d where Loki did not answer 200.",
			v["rows"], v["comparable"], v["loki_failed"]), "",
		fmt.Sprintf("Cache reuse: %s rows measured, VictoriaLogs calls %s cold and %s on the repeats; %s rows repeat without calling VictoriaLogs.",
			text(reuse, "rows"), g(reuse["cold_vl_calls"]), g(reuse["repeat_vl_calls"]), text(reuse, "repeat_without_vl_calls")), ""}
	lines = append(lines, smokeExact(reuse)...)
	lines = append(lines, "| Mode | Rows | Below Loki | Close | 1-2x | Above 2x |", "|---|---|---|---|---|---|")
	dist, _ := v["distribution"].(map[string]any)
	for _, mode := range judge.Modes {
		d, ok := dist[mode].(map[string]any)
		if !ok {
			continue
		}
		lines = append(lines, fmt.Sprintf("| %s | %s | %s | %s | %s | %s |", mode, text(d, "rows"), text(d, "below"),
			text(d, "close"), text(d, "between"), text(d, "above")))
	}
	lines = append(lines, "", fmt.Sprintf("First asks (the pattern state not built yet; held to an absolute bound, not to Loki's time): "+
		"%d rows, %d above their bound.", count(v["first_ask"]), count(v["first_ask_over"])))
	for i, r := range items(v["first_ask"]) {
		if i == 20 {
			break
		}
		l := fmt.Sprintf("- %s / %s / %s / %s: %ss, bound %ss", text(r, "set"), text(r, "shape"), text(r, "range"),
			text(r, "profile"), f3(r["proxy_s"]), g(r["max_s"]))
		if r["loki_s"] != nil {
			l += fmt.Sprintf(" (Loki %ss from its ingester's state)", f3(r["loki_s"]))
		}
		if r["state"] == "above_bound" {
			l += " **above the bound**"
		}
		lines = append(lines, l)
	}
	where := func(r map[string]any) string {
		return fmt.Sprintf("%s / %s / %s / %s", text(r, "set"), text(r, "shape"), text(r, "range"), text(r, "profile"))
	}
	for _, s := range []struct {
		title, key string
		line       func(map[string]any) string
	}{
		{"Rows above 2x Loki", "over_2x", func(r map[string]any) string {
			return fmt.Sprintf("%s / %s: %ss against Loki %ss", where(r), text(r, "mode"), f3(r["proxy_s"]), f3(r["loki_s"]))
		}},
		{"Exact repeats that called VictoriaLogs", "exact_repeat_called", func(r map[string]any) string {
			return fmt.Sprintf("%s: %s call(s), %s bytes", where(r), g(r["calls"]), g(r["bytes"]))
		}},
		{"Rows whose cache reuse dropped since the previous day", "reuse_lost", func(r map[string]any) string {
			return where(r) + ": " + text(r, "detail")
		}},
		{"Weekly ratchet rows lost", "ratchet_lost", func(r map[string]any) string { return where(r) + ": " + text(r, "detail") }},
	} {
		rows := items(v[s.key])
		lines = append(lines, "", fmt.Sprintf("#### %s: %d", s.title, len(rows)), "")
		for i, r := range rows {
			if i == 50 {
				break
			}
			lines = append(lines, "- "+s.line(r))
		}
	}
	return strings.Join(lines, "\n") + "\n"
}

// smokeExact is the reuse paragraph of both repeats: the exact repeat (the cache's to answer) and the one that moves the
// window.
func smokeExact(r map[string]any) []string {
	out := []string{fmt.Sprintf("The two repeats are measured apart. A repeat that moves the window by a minute reads the buckets it lacks: "+
		"%s VictoriaLogs calls, %s bytes against %s bytes cold, judged by bytes. The calls are each request's own count where the proxy "+
		"reports it, without its background calls.", g(r["repeat_vl_calls"]), g(r["repeat_vl_bytes"]), g(r["cold_vl_bytes"])), ""}
	if rows, _ := number(r["exact_rows"]); rows != 0 {
		l := fmt.Sprintf("An exact repeat (the same request asked again at a settled window) is the cache's to answer: %s rows "+
			"measured, %s without a VictoriaLogs call, %s calls in all", text(r, "exact_rows"), text(r, "exact_without_vl_calls"),
			g(r["exact_repeat_vl_calls"]))
		if problems, _ := number(r["exact_problems"]); problems != 0 {
			l += fmt.Sprintf(", %s not measured", text(r, "exact_problems"))
		}
		return append(out, l+".", "")
	}
	return append(out, "No exact repeat was measured in this run.", "")
}

// SmokeWrite judges the run, appends its lines to the smoke history and its reuse to reuse.jsonl, and writes smoke.json
// and smoke.md to out. The verdict also carries what is wrong with the ratchet file, the date and the commit.
func SmokeWrite(summaries [][]byte, in SmokeInputs, ratchetProblem, out, date, commit string) (map[string]any, error) {
	v, err := SmokeJudge(summaries, in)
	if err != nil {
		return nil, err
	}
	v["ratchet_problem"], v["date"], v["commit"] = ratchetProblem, date, commit
	for _, s := range summaries {
		if _, _, err := Append(in.Dir, s, commit); err != nil {
			return nil, err
		}
	}
	if rows, _ := v["reuse_rows"].(map[string]any); len(rows) > 0 {
		if err := os.MkdirAll(in.Dir, 0o750); err != nil {
			return nil, err
		}
		line := pyjson.LineSortedASCII(map[string]any{"date": date, "commit": commit, "rows": rows})
		if err := rootio.AppendFile(filepath.Join(in.Dir, ReuseName), append(line, '\n'), 0o644); err != nil {
			return nil, err
		}
	}
	if err := rootio.WriteFile(filepath.Join(out, "smoke.json"), pyjson.FileASCII(v), 0o644); err != nil {
		return nil, err
	}
	return v, rootio.WriteFile(filepath.Join(out, "smoke.md"), []byte(SmokeMarkdown(v, date, commit)), 0o644)
}
