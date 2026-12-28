package history

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/rootio"
)

// ReuseName is the file of the cache reuse per day: one line with every measured row.
const ReuseName = "reuse.jsonl"

const (
	// ratioNoise is how far a hit ratio moves between two days without meaning anything.
	ratioNoise = 0.1
	// A moved-window repeat reads more bytes than the day before only when it grew by this factor and by more than the
	// floor: its data volume moves with the day's lines, a bucket more or less is not a cache that stopped working.
	bytesNoise = 1.5
	bytesFloor = 4096
)

// ReuseRow is one shape over one range of one set and profile. The names stay apart: a shape may be called
// "logs | json", so nothing may take them from a joined key again.
type ReuseRow struct {
	Set     string `json:"set"`
	Shape   string `json:"shape"`
	Range   string `json:"range"`
	Profile string `json:"profile"`
}

// key is the name of the row in reuse.jsonl. It is only looked up, never split.
func (r ReuseRow) key() string {
	return strings.Join([]string{r.Set, r.Shape, r.Range, r.Profile}, "|")
}

// ReuseCounts is what the candidate asked VictoriaLogs for in each phase, and the repeats' hit ratio per cache layer
// and tier. The numbers keep the spelling of the summary. A nil exact figure was not measured; it is never 0 calls.
type ReuseCounts struct {
	ColdCalls    json.Number            `json:"cold_vl_calls"`
	ColdBytes    json.Number            `json:"cold_vl_bytes"`
	RepeatCalls  json.Number            `json:"repeat_vl_calls"`
	RepeatBytes  json.Number            `json:"repeat_vl_bytes"`
	RefreshCalls json.Number            `json:"refresh_vl_calls"`
	Hits         map[string]json.Number `json:"repeat_hits"`
	ExactCalls   *json.Number           `json:"exact_repeat_vl_calls,omitempty"`
	ExactBytes   *json.Number           `json:"exact_repeat_vl_bytes,omitempty"`
	FillCalls    *json.Number           `json:"exact_fill_vl_calls,omitempty"`
	ExactProblem string                 `json:"exact_repeat_problem,omitempty"`
}

// ReuseCalled is a row whose exact repeat called VictoriaLogs.
type ReuseCalled struct {
	ReuseRow
	Calls json.Number `json:"calls"`
	Bytes json.Number `json:"bytes"`
}

// ReuseLost is a row whose reuse dropped against the day before, and why.
type ReuseLost struct {
	ReuseRow
	Detail string `json:"detail"`
}

// ReuseTotals sums the rows of a run.
type ReuseTotals struct {
	Rows               int         `json:"rows"`
	ColdCalls          json.Number `json:"cold_vl_calls"`
	RepeatCalls        json.Number `json:"repeat_vl_calls"`
	RepeatBytes        json.Number `json:"repeat_vl_bytes"`
	ColdBytes          json.Number `json:"cold_vl_bytes"`
	RepeatWithoutCalls int         `json:"repeat_without_vl_calls"`
	ExactRows          int         `json:"exact_rows"`
	ExactCalls         json.Number `json:"exact_repeat_vl_calls"`
	ExactWithoutCalls  int         `json:"exact_without_vl_calls"`
	ExactProblems      int         `json:"exact_problems"`
}

// Reuse is the cache reuse of one run, judged against the newest recorded day before it.
type Reuse struct {
	Totals ReuseTotals            `json:"reuse"`
	Called []ReuseCalled          `json:"exact_repeat_called"`
	Lost   []ReuseLost            `json:"reuse_lost"`
	Rows   map[string]ReuseCounts `json:"reuse_rows"`
}

type counters map[string]any

func (c counters) number(key string) json.Number {
	if n, ok := c[key].(json.Number); ok {
		return n
	}
	return "0.0"
}

type reusePhases struct {
	Cold         counters `json:"cold"`
	Repeat       counters `json:"repeat"`
	Refresh      counters `json:"refresh"`
	ExactFill    counters `json:"exact_fill"`
	ExactRepeat  counters `json:"exact_repeat"`
	ExactProblem string   `json:"exact_repeat_problem"`
}

type reuseSummary struct {
	Date      string `json:"date"`
	Set       string `json:"set"`
	Profile   string `json:"profile"`
	Candidate string `json:"candidate"`
	Rows      []struct {
		Shape string                  `json:"shape"`
		Range string                  `json:"range"`
		Reuse map[string]*reusePhases `json:"reuse"`
	} `json:"rows"`
}

// JudgeReuse reads the run summaries (bench/ab/report.py) of one run and judges their reuse against the newest line in
// dir before the date of the first summary.
func JudgeReuse(dir string, summaries [][]byte) (*Reuse, error) {
	out := &Reuse{Called: []ReuseCalled{}, Lost: []ReuseLost{}, Rows: map[string]ReuseCounts{}}
	names, date := map[string]ReuseRow{}, ""
	for n, data := range summaries {
		var s reuseSummary
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		if err := dec.Decode(&s); err != nil {
			return nil, fmt.Errorf("summary %d: %w", n+1, err)
		}
		if s.Date == "" || s.Set == "" || s.Candidate == "" {
			return nil, fmt.Errorf("summary %d has no date, set or candidate", n+1)
		}
		if n == 0 {
			date = s.Date
		}
		if s.Profile == "" {
			s.Profile = judge.Aligned
		}
		for _, r := range s.Rows {
			phases := r.Reuse[s.Candidate]
			if phases == nil || phases.empty() {
				continue
			}
			row := ReuseRow{s.Set, r.Shape, r.Range, s.Profile}
			if other, taken := names[row.key()]; taken && other != row {
				return nil, fmt.Errorf("%+v and %+v would share the key %q", other, row, row.key())
			}
			names[row.key()] = row
			out.Rows[row.key()] = phases.counts()
		}
	}
	before, err := reuseBefore(dir, date)
	if err != nil {
		return nil, err
	}
	keys := slices.Sorted(maps.Keys(out.Rows))
	for _, k := range keys {
		now := out.Rows[k]
		if now.ExactCalls != nil && float(*now.ExactCalls) > 0 {
			out.Called = append(out.Called, ReuseCalled{names[k], *now.ExactCalls, *now.ExactBytes})
		}
		if old, known := before[k]; known {
			if why := now.lost(old); len(why) > 0 {
				out.Lost = append(out.Lost, ReuseLost{names[k], strings.Join(why, "; ")})
			}
		}
	}
	out.Totals = totals(out.Rows, keys)
	return out, nil
}

func (p *reusePhases) empty() bool {
	return p.Cold == nil && p.Repeat == nil && p.Refresh == nil && p.ExactFill == nil && p.ExactRepeat == nil && p.ExactProblem == ""
}

func (p *reusePhases) counts() ReuseCounts {
	c := ReuseCounts{
		ColdCalls: p.Cold.number("vl_calls"), ColdBytes: p.Cold.number("vl_bytes"),
		RepeatCalls: p.Repeat.number("vl_calls"), RepeatBytes: p.Repeat.number("vl_bytes"),
		RefreshCalls: p.Refresh.number("vl_calls"), Hits: map[string]json.Number{},
	}
	for k := range p.Repeat {
		tier, counted := strings.CutSuffix(k, ":requests")
		if asked := float(p.Repeat.number(k)); counted && asked > 0 {
			c.Hits[tier] = six(float(p.Repeat.number(tier+":hits")) / asked)
		}
	}
	if p.ExactRepeat == nil {
		c.ExactProblem = p.ExactProblem
		return c
	}
	calls, read, fill := p.ExactRepeat.number("vl_calls"), p.ExactRepeat.number("vl_bytes"), p.ExactFill.number("vl_calls")
	c.ExactCalls, c.ExactBytes, c.FillCalls = &calls, &read, &fill
	return c
}

// lost says why a row reuses less than the day before. The exact repeat is judged by its calls (expected: none), the
// moved-window repeat by the bytes it reads. A lower hit ratio alone is no loss: a cache asked fewer times for the
// same work has a lower ratio too. It counts when the repeat also cost more, and a ratio that fell to zero counts as
// soon as the repeat read any more bytes.
func (c ReuseCounts) lost(old ReuseCounts) []string {
	var why []string
	if c.ExactCalls != nil && old.ExactCalls != nil && float(*c.ExactCalls) > float(*old.ExactCalls) {
		why = append(why, fmt.Sprintf("exact repeat VictoriaLogs calls %s -> %s", figure(*old.ExactCalls), figure(*c.ExactCalls)))
	}
	if now, was := float(c.RepeatBytes), float(old.RepeatBytes); now > was*bytesNoise && now-was > bytesFloor {
		why = append(why, fmt.Sprintf("moved-window repeat VictoriaLogs bytes %s -> %s", figure(old.RepeatBytes), figure(c.RepeatBytes)))
	}
	costlier := len(why) > 0 || float(c.RepeatCalls) > float(old.RepeatCalls)
	reads := float(c.RepeatBytes) > float(old.RepeatBytes)
	for _, tier := range slices.Sorted(maps.Keys(old.Hits)) {
		was, now := float(old.Hits[tier]), float(c.Hits[tier])
		if was-now > ratioNoise && (costlier || now == 0 && reads) {
			why = append(why, fmt.Sprintf("%s hit ratio %.2f -> %.2f (moved-window repeat VictoriaLogs calls %s -> %s, bytes %s -> %s)",
				tier, was, now, figure(old.RepeatCalls), figure(c.RepeatCalls), figure(old.RepeatBytes), figure(c.RepeatBytes)))
		}
	}
	return why
}

// reuseBefore is the rows of the newest line before a date; none when there is no such line.
func reuseBefore(dir, date string) (map[string]ReuseCounts, error) {
	path := filepath.Join(filepath.Clean(dir), ReuseName)
	data, err := rootio.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var newest string
	var rows map[string]ReuseCounts
	dec := json.NewDecoder(bytes.NewReader(data))
	for {
		var line struct {
			Date string                 `json:"date"`
			Rows map[string]ReuseCounts `json:"rows"`
		}
		if err := dec.Decode(&line); errors.Is(err, io.EOF) {
			return rows, nil
		} else if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if line.Date < date && line.Date > newest {
			newest, rows = line.Date, line.Rows
		}
	}
}

func totals(rows map[string]ReuseCounts, keys []string) ReuseTotals {
	t := ReuseTotals{Rows: len(rows)}
	var coldCalls, repeatCalls, repeatBytes, coldBytes, exactCalls float64
	for _, k := range keys {
		r := rows[k]
		coldCalls += float(r.ColdCalls)
		coldBytes += float(r.ColdBytes)
		repeatCalls += float(r.RepeatCalls)
		repeatBytes += float(r.RepeatBytes)
		if float(r.RepeatCalls) == 0 {
			t.RepeatWithoutCalls++
		}
		if r.ExactProblem != "" {
			t.ExactProblems++
		}
		if r.ExactCalls != nil {
			t.ExactRows++
			exactCalls += float(*r.ExactCalls)
			if float(*r.ExactCalls) == 0 {
				t.ExactWithoutCalls++
			}
		}
	}
	t.ColdCalls, t.ColdBytes, t.RepeatCalls, t.RepeatBytes, t.ExactCalls =
		six(coldCalls), six(coldBytes), six(repeatCalls), six(repeatBytes), six(exactCalls)
	return t
}

// float is the value of a number; a missing one is 0.
func float(n json.Number) float64 {
	f, _ := n.Float64()
	return f
}

// six is a number rounded to six decimals.
func six(f float64) json.Number {
	r, _ := strconv.ParseFloat(strconv.FormatFloat(f, 'f', 6, 64), 64)
	return json.Number(pyjson.FloatRepr(r))
}

// figure is a number with six significant digits.
func figure(n json.Number) string { return strconv.FormatFloat(float(n), 'g', 6, 64) }
