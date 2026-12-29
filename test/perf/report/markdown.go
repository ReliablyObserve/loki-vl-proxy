package report

import (
	"bytes"
	"strconv"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// JSON is the summary as report.py saves it: json.dump(summary, f, indent=1), keys in their order, ensure_ascii on,
// no newline at the end.
func JSON(summary *obj) []byte {
	var b bytes.Buffer
	writeIndent1(&b, summary, 0)
	return b.Bytes()
}

func writeIndent1(b *bytes.Buffer, v any, depth int) {
	line := func(d int) {
		b.WriteByte('\n')
		b.WriteString(strings.Repeat(" ", d))
	}
	switch x := v.(type) {
	case *obj:
		if len(x.Keys) == 0 {
			b.WriteString("{}")
			return
		}
		b.WriteByte('{')
		for i, k := range x.Keys {
			if i > 0 {
				b.WriteByte(',')
			}
			line(depth + 1)
			b.WriteString(pyjson.Quote(k))
			b.WriteString(": ")
			writeIndent1(b, x.Map[k], depth+1)
		}
		line(depth)
		b.WriteByte('}')
	case []any:
		if len(x) == 0 {
			b.WriteString("[]")
			return
		}
		b.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				b.WriteByte(',')
			}
			line(depth + 1)
			writeIndent1(b, e, depth+1)
		}
		line(depth)
		b.WriteByte(']')
	case string:
		b.WriteString(pyjson.Quote(x))
	default:
		b.Write(pyjson.Line(x))
	}
}

func cell(text any) string { return strings.ReplaceAll(str(text), "|", `\|`) }

// fmtTime is a time with the status code in parentheses when it is not 200.
func fmtTime(v, status any, stale bool) string {
	text := "—"
	if v != nil {
		text = fixed(v, 2) + "s"
		if stale {
			text += "†"
		}
	}
	if truthy(status) && str(status) != "200" {
		return text + " (**" + str(status) + "**)"
	}
	return text
}

func contains(list any, t string) bool {
	l, _ := list.([]any)
	for _, e := range l {
		if equalTo(e, t) {
			return true
		}
	}
	return false
}

// Markdown is the summary's table and verdict, as report.py prints it (without the final newline).
func Markdown(s *obj) string {
	t := table{b: str(get(s, "baseline")), c: str(get(s, "candidate")), r: str(get(s, "reference")), unlike: map[string]bool{}}
	t.rows, _ = get(s, "rows").([]any)
	for _, e := range t.rows {
		t.refresh = t.refresh || has(e, "refresh")
	}
	if l, ok := get(s, "not_like_for_like").([]any); ok {
		for _, u := range l {
			t.unlike[str(u)] = true
		}
	}
	lines := t.header(s)
	for _, e := range t.rows {
		lines = append(lines, t.row(e))
	}
	lines = append(lines, t.notes(s)...)
	return strings.Join(lines, "\n")
}

// table is a summary being printed.
type table struct {
	b, c, r string
	rows    []any
	refresh bool
	unlike  map[string]bool
}

// mark is a timing of a build that is not like-for-like.
func (t table) mark(target, text string) string {
	if t.unlike[target] {
		return text + " ‡"
	}
	return text
}

func (t table) header(s *obj) []string {
	profile := ""
	if truthy(get(s, "profile")) {
		profile = ", Loki profile " + str(get(s, "profile"))
	}
	timing := "warm p50"
	if equalTo(get(s, "timing"), "cold") {
		timing = "cold (first run)"
	}
	invalid := ""
	if !truthy(get(s, "valid")) {
		invalid = ", INVALID"
	}
	lines := []string{"**" + str(get(s, "set")) + "** — " + str(get(s, "label")) + " (" + str(get(s, "date")) + ", " + str(get(s, "runs")) + " runs" +
		profile + ", " + timing + "; VictoriaLogs restarts " + str(get(s, "restart_before")) + "→" + str(get(s, "restart_after")) + invalid + ")", "",
		"| shape | range | " + t.b + " | " + t.c + " | " + t.r + " | change | result vs " + t.r + " |", "|---|---|---|---|---|---|---|"}
	if t.refresh {
		lines[2] += " refresh " + t.b + " | refresh " + t.c + " | refresh " + t.r + " |"
		lines[3] += "---|---|---|"
	}
	return lines
}

func (t table) row(e any) string {
	verdict := str(get(e, "verdict"))
	change, known := map[string]string{"fixed": "fixed", "broken": "**broken**", "slower": "**slower**", "n/a": "n/a"}[verdict]
	if !known {
		change = "same"
		if truthy(get(e, "speedup")) && verdict == "faster" {
			change = str(get(e, "speedup")) + "×"
		}
	}
	st := get(e, "stale")
	p50, status := get(e, "p50"), get(e, "status")
	line := "| " + cell(get(e, "shape")) + " | " + str(get(e, "range")) + " | " +
		t.mark(t.b, fmtTime(get(p50, t.b), get(status, t.b), contains(st, t.b))) + " | " +
		t.mark(t.c, fmtTime(get(p50, t.c), get(status, t.c), contains(st, t.c))) + " | " +
		fmtTime(get(p50, t.r), get(status, t.r), contains(st, t.r)) + " | " + change + " | " + str(get(e, "parity_vs_reference")) + " |"
	if t.refresh {
		for _, target := range []string{t.b, t.c, t.r} {
			line += " " + fmtTime(get(getOr(e, "refresh", newObj()), target), get(getOr(e, "refresh_status", newObj()), target), false) + " |"
		}
	}
	return line
}

// count is how many rows hold target in their list k.
func (t table) count(k, target string) int {
	n := 0
	for _, e := range t.rows {
		if contains(get(e, k), target) {
			n++
		}
	}
	return n
}

func (t table) notes(s *obj) []string {
	var lines []string
	total := strconv.Itoa(len(t.rows))
	if served := t.count("cold_cache_served", t.r); served > 0 {
		lines = append(lines, "", strconv.Itoa(served)+" of "+total+" "+t.r+" cold runs were answered from its results cache "+
			"(its own counters say so): not a computed cold time.")
	}
	if len(t.unlike) > 0 {
		lines = append(lines, "", "‡ "+strings.Join(sortedStrings(t.unlike), ", ")+": this build did not run the setting of the Loki profile "+
			"("+str(get(s, "profile"))+"), so its timings are not like-for-like with Loki's and are never compared.")
	}
	if skipped := t.skipped(); skipped != "" {
		lines = append(lines, "", skipped)
	}
	staleCount := newObj()
	for _, target := range []string{t.b, t.c, t.r} {
		set(staleCount, target, t.count("stale", target))
	}
	var staleParts []string
	for _, target := range staleCount.Keys {
		if n := staleCount.Map[target].(int); n > 0 {
			staleParts = append(staleParts, target+": "+strconv.Itoa(n)+" of "+total)
		}
	}
	if len(staleParts) > 0 {
		lines = append(lines, "", "† identical answers for windows a minute apart: served from a cache or a stale view, so the "+
			"timing is not a like-for-like reference ("+strings.Join(staleParts, ", ")+").")
	}
	var verdicts []string
	for _, k := range []string{"fixed", "faster", "same", "slower", "broken"} {
		if v := get(get(s, "verdicts"), k); truthy(v) {
			verdicts = append(verdicts, str(v)+" "+k)
		}
	}
	differs, _ := numOf(get(s, "result_differs_from_reference"))
	pre, _ := numOf(getOr(s, "result_differs_preexisting", 0))
	return append(lines, "", "Verdict: "+total+" shape×range — "+strings.Join(verdicts, ", ")+
		"; results: "+strconv.FormatInt(differs.i-pre.i, 10)+" new difference(s) from "+t.r+", "+strconv.FormatInt(pre.i, 10)+
		" pre-existing (also on "+t.b+").")
}

// skipped is the note on the reference runs left out of the comparison, or "".
func (t table) skipped() string {
	skipped := newObj()
	unchecked := 0
	for _, e := range t.rows {
		if sk, ok := get(e, "reference_skipped").(*obj); ok && truthy(sk) {
			for _, reason := range sk.Keys {
				set(skipped, reason, add(getOr(skipped, reason, 0), sk.Map[reason]))
			}
		}
		if equalTo(get(e, "parity_vs_reference"), "n/a") && truthy(get(e, "reference_skipped")) {
			unchecked++
		}
	}
	if len(skipped.Keys) == 0 {
		return ""
	}
	reasons := map[string]bool{}
	for _, k := range skipped.Keys {
		reasons[k] = true
	}
	var parts []string
	for _, k := range sortedStrings(reasons) {
		parts = append(parts, str(skipped.Map[k])+" "+skipReasons[k])
	}
	tail := "."
	if unchecked > 0 {
		tail = "; " + strconv.Itoa(unchecked) + " row(s) had no computed " + t.r + " run, so their result is n/a."
	}
	return "Results are compared only with the " + t.r + " runs " + t.r + " computed: " + strings.Join(parts, ", ") + " left out" + tail
}

// Compare lists what changed beyond noise between two saved summaries for one target, as report.py compare prints
// it (without the final newline).
func Compare(old, cur *obj, target string, noise, minDelta float64) string {
	index := map[string]any{}
	oldRows, _ := get(old, "rows").([]any)
	for _, e := range oldRows {
		index[pairKey(get(e, "shape"), get(e, "range"))] = e
	}
	lines := []string{"Comparing " + str(get(old, "label")) + " (" + str(get(old, "date")) + ") → " + str(get(cur, "label")) + " (" +
		str(get(cur, "date")) + "), target '" + target + "', warm p50", "",
		"| shape | range | before | after | change |", "|---|---|---|---|---|"}
	changed, common := 0, 0
	rows, _ := get(cur, "rows").([]any)
	for _, e := range rows {
		o, ok := index[pairKey(get(e, "shape"), get(e, "range"))]
		if !ok {
			continue
		}
		common++
		ob, nb := get(get(o, "p50"), target), get(get(e, "p50"), target)
		os, ns := get(get(o, "status"), target), get(get(e, "status"), target)
		verdict := timingVerdict(ob, nb, noise, minDelta)
		if !equalTo(os, ns) {
			verdict = "status " + str(os) + "→" + str(ns)
		}
		if verdict != "same" {
			changed++
			lines = append(lines, "| "+cell(get(e, "shape"))+" | "+str(get(e, "range"))+" | "+fmtTime(ob, os, false)+" | "+fmtTime(nb, ns, false)+" | "+verdict+" |")
		}
	}
	lines = append(lines, "", strconv.Itoa(common)+" shape×range in common; "+strconv.Itoa(changed)+" changed beyond noise ("+
		strconv.FormatFloat(noise*100, 'f', 0, 64)+"%, "+pyjson.FloatRepr(minDelta)+"s), "+strconv.Itoa(common-changed)+" unchanged.")
	if changed == 0 {
		lines = append(lines[:2:2], lines[len(lines)-1])
	}
	return strings.Join(lines, "\n")
}
