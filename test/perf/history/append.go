package history

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/rootio"
)

// Columns is the columns of a line written today.
// LokiReference marks a line measured against a Loki on a new process that holds each seeded line once; lines without it
// were measured against an earlier reference, and a line is compared only with lines of its own reference.
const LokiReference = "stored-once"

var Columns = []string{"shape", "range", "status", "p50", "cold", "loki_p50", "loki_cold", "loki_status", "parity",
	"base_p50", "verdict", "loki_cold_computed", "like_for_like",
	"vl_calls", "vl_bytes", "cpu_seconds"}

// builder makes a JSON object with its keys in the order they are added.
type builder struct{ *pyjson.Object }

func (b builder) add(key string, v any) {
	b.Keys = append(b.Keys, key)
	b.Map[key] = v
}

// NewLine is the history line of a run summary (bench/ab/report.py) at a commit.
func NewLine(summary *pyjson.Object, commit string) (*pyjson.Object, error) {
	s := summary.Map
	text := func(k string) string { t, _ := s[k].(string); return t }
	candidate, reference, baseline := text("candidate"), text("reference"), text("baseline")
	for _, k := range []string{"candidate", "reference", "baseline", "date", "set"} {
		if text(k) == "" {
			return nil, fmt.Errorf("the summary has no %s", k)
		}
	}
	list, ok := s["rows"].([]any)
	if !ok {
		return nil, errors.New("the summary has no rows")
	}
	rows := make([]any, 0, len(list))
	for n, v := range list {
		r, _ := v.(*pyjson.Object)
		row, err := newRow(r, candidate, reference, baseline)
		if err != nil {
			return nil, fmt.Errorf("row %d: %w", n+1, err)
		}
		row = append(row, !has(s["not_like_for_like"], candidate))
		rows = append(rows, append(row, work(r.Map, candidate)...))
	}
	cols := make([]any, len(Columns))
	for i, c := range Columns {
		cols[i] = c
	}
	profile := text("profile")
	if profile == "" {
		profile = judge.Aligned
	}
	valid, given := s["valid"]
	if !given {
		valid = true
	}
	b := builder{&pyjson.Object{Map: map[string]any{}}}
	b.add("date", s["date"])
	for _, k := range []string{"measured_at", "run"} {
		if text(k) != "" {
			b.add(k, s[k])
		}
	}
	b.add("commit", commit)
	b.add("set", s["set"])
	b.add("profile", profile)
	if restarted, _ := s["loki_restarted"].(bool); restarted {
		b.add("loki_restarted", true)
	}
	b.add("label", text("label"))
	b.add("baseline", baseline)
	b.add("candidate", candidate)
	b.add("reference", reference)
	b.add("runs", s["runs"])
	b.add("valid", valid)
	b.add("restarts", []any{s["restart_before"], s["restart_after"]})
	b.add("loki_reference", LokiReference)
	b.add("cols", cols)
	b.add("rows", rows)
	return b.Object, nil
}

func newRow(r *pyjson.Object, candidate, reference, baseline string) ([]any, error) {
	if r == nil {
		return nil, errors.New("not an object")
	}
	sides := map[string]map[string]any{}
	for _, k := range []string{"status", "p50", "cold"} {
		o, ok := r.Map[k].(*pyjson.Object)
		if !ok {
			return nil, fmt.Errorf("no %s", k)
		}
		sides[k] = o.Map
	}
	for _, k := range []string{"shape", "range", "verdict"} {
		if _, ok := r.Map[k].(string); !ok {
			return nil, fmt.Errorf("no %s", k)
		}
	}
	parity, given := r.Map["parity_vs_reference"]
	if !given {
		parity = "n/a"
	}
	return []any{r.Map["shape"], r.Map["range"], sides["status"][candidate], sides["p50"][candidate], sides["cold"][candidate],
		sides["p50"][reference], sides["cold"][reference], sides["status"][reference], parity,
		sides["p50"][baseline], r.Map["verdict"], coldComputed(r.Map, reference)}, nil
}

// work is the median repeat of the candidate: its calls to VictoriaLogs, the bytes it read and its CPU. A counter that
// did not move is left out of a summary, so it is 0 there; without counters there is nothing.
func work(row map[string]any, candidate string) []any {
	at := row["reuse"]
	for _, k := range []string{candidate, "repeat"} {
		o, _ := at.(*pyjson.Object)
		if o == nil {
			return []any{nil, nil, nil}
		}
		at = o.Map[k]
	}
	repeat, _ := at.(*pyjson.Object)
	if repeat == nil || len(repeat.Keys) == 0 {
		return []any{nil, nil, nil}
	}
	counter := func(k string) any {
		if v, given := repeat.Map[k]; given {
			return v
		}
		return json.Number("0")
	}
	return []any{counter("vl_calls"), counter("vl_bytes"), repeat.Map["cpu_seconds"]}
}

// coldComputed: whether Loki computed its cold run. False when its results cache answered (its own counters, or
// identical answers for moved windows), nothing without counters.
func coldComputed(row map[string]any, reference string) any {
	if has(row["cold_cache_served"], reference) || has(row["stale"], reference) {
		return false
	}
	at := row["cache"]
	for _, k := range []string{reference, "cold"} {
		o, _ := at.(*pyjson.Object)
		if o == nil {
			return nil
		}
		at = o.Map[k]
	}
	if cold, _ := at.(*pyjson.Object); cold == nil || len(cold.Keys) == 0 {
		return nil
	}
	return true
}

func has(list any, name string) bool {
	l, _ := list.([]any)
	return slices.ContainsFunc(l, func(v any) bool { return v == name })
}

// Append adds the line of a run summary to its file. It adds nothing, and says so, when this very line is there: the
// same run and label, a repeat of the same append. Any other line is added, whatever its date.
func Append(dir string, summary []byte, commit string) (path string, added bool, err error) {
	v, err := pyjson.DecodeOrdered(summary)
	if err != nil {
		return "", false, err
	}
	doc, ok := v.(*pyjson.Object)
	if !ok {
		return "", false, errors.New("the summary is not an object")
	}
	made, err := NewLine(doc, commit)
	if err != nil {
		return "", false, err
	}
	text := pyjson.Line(made)
	line, err := parseLine(text) // what is written can be read
	if err != nil {
		return "", false, err
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", false, err
	}
	path = filepath.Join(dir, FileName(line.Set, line.Profile))
	old, err := Read(path)
	if err != nil {
		return path, false, err
	}
	for _, l := range old {
		if l.ID() == line.ID() && l.Label == line.Label {
			return path, false, nil
		}
	}
	err = rootio.AppendFile(path, append(text, '\n'), 0o644)
	return path, err == nil, err
}
