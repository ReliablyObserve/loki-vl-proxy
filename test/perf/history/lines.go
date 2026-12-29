// Package history is the append-only record of the weekly A/B run and the reports built from it: one line per shape
// set, Loki profile and run in bench/ab/history/<set>[.<profile>].jsonl, the trend, the alerts between runs, the
// ratchet of the rows that are as good as Loki, the list of rows above 2× Loki, and the distribution per run. It is
// what bench/ab/history.py was before it was deleted; TestReplay and TestScenarios hold every file it writes to what
// that script wrote on the same inputs, byte for byte.
//
// A run is one invocation of the weekly run: one fresh stack, one commit, every set it measured. Its lines share a
// stamp ("measured_at", the start of the invocation in UTC; older lines have none and stand for their date), a commit
// and a CI run id. "Consecutive" means consecutive in the order of the stamps, however the lines were merged: two runs
// of one commit are two independent samples, because the rules that need two runs exist so one noisy sample decides
// nothing.
//
// A line describes itself: "cols" names the columns of its rows, so a column can be added without touching the lines
// before it. A row reads a column its line does not have as missing.
package history

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
)

// What one full measurement is: this many runs of every range of the set up to this one. A cut-down manual run is
// kept, but it is neither compared nor compared with.
const (
	FullRuns     = 7
	FullMaxRange = "24h"
)

// Key is one row of a line.
type Key struct{ Shape, Range string }

// Row is one shape over one range in one run.
type Row struct {
	Key
	Status, LokiStatus            judge.Status
	P50, Cold, LokiP50, LokiCold  *judge.Seconds
	Parity, Verdict               string
	LokiColdComputed, LikeForLike *bool // nil: not known
	// The median repeat of the proxy: calls to VictoriaLogs, bytes read from it, the proxy's CPU. nil: not recorded.
	Calls, Bytes, CPU *judge.Seconds
}

// coldServed: Loki's results cache answered its cold run, so its time is no reference.
func (r *Row) coldServed() bool { return r.LokiColdComputed != nil && !*r.LokiColdComputed }

func (r *Row) coldComputed() bool { return r.LokiColdComputed != nil && *r.LokiColdComputed }

// likeForLike: the build ran the setting of the line's Loki profile. When it did not, the row is kept and shown but
// compared with nothing of Loki's.
func (r *Row) likeForLike() bool { return r.LikeForLike == nil || *r.LikeForLike }

// Line is one set and profile of one run.
type Line struct {
	Date, MeasuredAt, Commit, Run, Set, Label, Profile string
	Runs                                               string // as written: a number, or None
	Valid, LokiRestarted                               bool
	LokiReference                                      string // the Loki the line was measured against; "" before the mark
	Rows                                               []Row  // a shape and range given twice keeps its first place and its last values
	index                                              map[Key]int
}

// Stamp is where a line stands in the history. A date sorts before the stamps of its day.
func (l *Line) Stamp() string {
	if l.MeasuredAt != "" {
		return l.MeasuredAt
	}
	return l.Date
}

// RunID is the run a line belongs to.
type RunID struct{ Stamp, Commit, Run string }

func (r RunID) less(o RunID) bool {
	return slices.Compare([]string{r.Stamp, r.Commit, r.Run}, []string{o.Stamp, o.Commit, o.Run}) < 0
}

// ID is the run of the line.
func (l *Line) ID() RunID { return RunID{l.Stamp(), l.Commit, l.Run} }

// Row is the row of a shape and range, nil when the line has none.
func (l *Line) Row(k Key) *Row {
	if i, ok := l.index[k]; ok {
		return &l.Rows[i]
	}
	return nil
}

// full: a complete measurement on a stack where VictoriaLogs did not restart.
func (l *Line) full(want []string) bool { return l.Valid && l.complete(want) }

func (l *Line) complete(want []string) bool {
	if len(want) == 0 || l.Runs != fmt.Sprint(FullRuns) {
		return false
	}
	for _, r := range want {
		if !slices.ContainsFunc(l.Rows, func(row Row) bool { return row.Range == r }) {
			return false
		}
	}
	return true
}

// FullRanges is the ranges one full measurement of a set covers; none for a set the spec does not define.
func FullRanges(s *judge.Spec, set string) []string {
	var out []string
	for _, r := range s.Sets[set].Ranges {
		if s.Ranges[r][0] <= s.Ranges[FullMaxRange][0] {
			out = append(out, r)
		}
	}
	return out
}

// FileName is <set>.jsonl for the aligned profile (and every line before the profiles existed), else
// <set>.<profile>.jsonl.
func FileName(set, profile string) string {
	if profile == judge.Aligned {
		return set + ".jsonl"
	}
	return set + "." + profile + ".jsonl"
}

func parseLine(data []byte) (*Line, error) {
	var m map[string]any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, errors.New("more than one object on the line")
	}
	text := func(k string) string { s, _ := m[k].(string); return s }
	l := &Line{Date: text("date"), MeasuredAt: text("measured_at"), Commit: text("commit"), Run: text("run"),
		Set: text("set"), Label: text("label"), Profile: text("profile"), Runs: "None", Valid: true, index: map[Key]int{}}
	if l.Profile == "" {
		l.Profile = judge.Aligned
	}
	if _, err := time.Parse(time.DateOnly, l.Date); err != nil || l.Set == "" {
		return nil, fmt.Errorf("a line needs a set and a date (YYYY-MM-DD), has %q and %q", l.Set, l.Date)
	}
	if n, ok := m["runs"].(json.Number); ok {
		l.Runs = n.String()
	}
	if v, given := m["valid"]; given {
		l.Valid, _ = v.(bool)
	}
	l.LokiRestarted, _ = m["loki_restarted"].(bool)
	l.LokiReference = text("loki_reference")
	cols, err := columns(m["cols"])
	if err != nil {
		return nil, err
	}
	rows, _ := m["rows"].([]any)
	for n, r := range rows {
		row, err := cols.row(r)
		if err != nil {
			return nil, fmt.Errorf("row %d: %w", n+1, err)
		}
		if i, again := l.index[row.Key]; again {
			l.Rows[i] = row
			continue
		}
		l.index[row.Key] = len(l.Rows)
		l.Rows = append(l.Rows, row)
	}
	return l, nil
}

// layout is the place of each column in the rows of a line.
type layout map[string]int

func columns(v any) (layout, error) {
	list, _ := v.([]any)
	out := layout{}
	for i, c := range list {
		name, _ := c.(string)
		out[name] = i
	}
	for _, need := range []string{"shape", "range", "status", "p50", "cold", "loki_p50", "loki_cold", "loki_status", "parity", "verdict"} {
		if _, ok := out[need]; !ok {
			return nil, fmt.Errorf("no column %q", need)
		}
	}
	return out, nil
}

func (c layout) row(v any) (Row, error) {
	cells, _ := v.([]any)
	var bad error
	cell := func(name string) any {
		i, ok := c[name]
		if !ok || i >= len(cells) {
			return nil
		}
		return cells[i]
	}
	text := func(name string) string {
		s, ok := cell(name).(string)
		if !ok && cell(name) != nil {
			bad = fmt.Errorf("%s is no text: %v", name, cell(name))
		}
		return s
	}
	seconds := func(name string) *judge.Seconds {
		if cell(name) == nil {
			return nil
		}
		s := secondsOf(cell(name))
		if s == nil {
			bad = fmt.Errorf("%s is no number: %v", name, cell(name))
		}
		return s
	}
	flag := func(name string) *bool {
		b, ok := cell(name).(bool)
		if !ok {
			return nil
		}
		return &b
	}
	status := func(name string) judge.Status { return judge.Status{Text: text(name), Given: cell(name) != nil} }
	r := Row{Key: Key{text("shape"), text("range")}, Status: status("status"), LokiStatus: status("loki_status"),
		P50: seconds("p50"), Cold: seconds("cold"), LokiP50: seconds("loki_p50"), LokiCold: seconds("loki_cold"),
		Parity: text("parity"), Verdict: text("verdict"),
		LokiColdComputed: flag("loki_cold_computed"), LikeForLike: flag("like_for_like"),
		Calls: seconds("vl_calls"), Bytes: seconds("vl_bytes"), CPU: seconds("cpu_seconds")}
	if bad == nil && (r.Shape == "" || r.Range == "") {
		bad = errors.New("no shape or range")
	}
	return r, bad
}

func secondsOf(v any) *judge.Seconds {
	n, ok := v.(json.Number)
	if !ok {
		return nil
	}
	f, err := n.Float64()
	if err != nil {
		return nil
	}
	return &judge.Seconds{V: f, Text: n}
}

// Read is the lines of a file in the order they were measured; lines of one stamp keep their place. A missing file
// has none.
func Read(path string) ([]*Line, error) {
	data, err := os.ReadFile(filepath.Clean(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []*Line
	for n, text := range bytes.Split(data, []byte("\n")) {
		if len(bytes.TrimSpace(text)) == 0 {
			continue
		}
		l, err := parseLine(text)
		if err != nil {
			return nil, fmt.Errorf("%s:%d: %w", path, n+1, err)
		}
		out = append(out, l)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Stamp() < out[j].Stamp() })
	return out, nil
}

// File is one set and profile of the history.
type File struct {
	Path  string
	Lines []*Line // oldest first, at least one
}

// Newest is the line measured last. The set and the profile of a file are those of this line.
func (f File) Newest() *Line { return f.Lines[len(f.Lines)-1] }

// History is every file of a directory that has lines, by name.
type History struct {
	Dir   string
	Files []File
	// Any: the directory holds a history file, if only an empty one.
	Any bool
}

// Load reads a history directory; one that is not there is empty.
func Load(dir string) (*History, error) {
	h := &History{Dir: dir}
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".jsonl") || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		h.Any = true
		p := filepath.Join(dir, e.Name())
		lines, err := Read(p)
		if err != nil {
			return nil, err
		}
		if len(lines) > 0 {
			h.Files = append(h.Files, File{p, lines})
		}
	}
	return h, nil
}

// of is the lines of a set and profile, by the name of their file.
func (h *History) of(set, profile string) []*Line {
	p := filepath.Join(h.Dir, FileName(set, profile))
	for _, f := range h.Files {
		if f.Path == p {
			return f.Lines
		}
	}
	return nil
}

// LastCommit is the commit every current set's newest full measurement was taken at, or "" when they disagree, when a
// set has none, or when a line records no commit. The newest of a set is the newest of its profiles' files: a profile
// that does not run, for want of a build that supports its setting, leaves its file behind.
func (h *History) LastCommit(s *judge.Spec) string {
	commit, first := "", true
	for set := range s.Sets {
		want := FullRanges(s, set)
		if len(want) == 0 {
			continue // the weekly run skips a set with no range that short
		}
		var newest *Line
		for _, profile := range judge.Profiles {
			for _, l := range h.of(set, profile) {
				if l.complete(want) && (newest == nil || l.Stamp() >= newest.Stamp()) {
					newest = l
				}
			}
		}
		if newest == nil || !first && newest.Commit != commit {
			return ""
		}
		commit, first = newest.Commit, false
	}
	return commit
}
