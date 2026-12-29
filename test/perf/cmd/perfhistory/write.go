package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/history"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/rootio"
)

// writeCommand parses the flags of one of the commands that write a run's history, after the common ones (-dir,
// -shapes, -registry), and runs it.
type writeCommand func(fs *flag.FlagSet, dir, shapes, registry *string, args []string, stdout, stderr io.Writer) error

var writeCommands = map[string]writeCommand{
	"weekly-write": func(fs *flag.FlagSet, dir, shapes, registry *string, args []string, stdout, stderr io.Writer) error {
		commit := fs.String("commit", "", "the measured commit")
		out := fs.String("out", "", "the directory the alerts are written to")
		if fs.Parse(args) != nil || *out == "" {
			return errUsage
		}
		return weeklyWrite(weekly{dir: *dir, out: *out, commit: *commit, shapes: *shapes, registry: *registry}, fs.Args(), stdout, stderr)
	},
	"weekly-plan": func(fs *flag.FlagSet, _, shapes, _ *string, args []string, stdout, _ io.Writer) error {
		if fs.Parse(args) != nil || fs.NArg() > 0 {
			return errUsage
		}
		return weeklyPlan(*shapes, stdout)
	},
	"smoke-plan": func(fs *flag.FlagSet, _, shapes, _ *string, args []string, stdout, _ io.Writer) error {
		if fs.Parse(args) != nil || fs.NArg() > 0 {
			return errUsage
		}
		return smokePlan(*shapes, stdout)
	},
	"smoke-judge": func(fs *flag.FlagSet, _, shapes, _ *string, args []string, stdout, stderr io.Writer) error {
		out := fs.String("out", "", "the verdict")
		ratchetDir := fs.String("ratchet-dir", "bench/ab/history", "the weekly history holding ratchet.json")
		if fs.Parse(args) != nil || *out == "" {
			return errUsage
		}
		return smokeJudge(*out, *ratchetDir, *shapes, fs.Args(), stdout, stderr)
	},
	"smoke-write": func(fs *flag.FlagSet, dir, shapes, _ *string, args []string, _, stderr io.Writer) error {
		*dir = history.SmokeDir
		commit := fs.String("commit", "", "the measured commit")
		out := fs.String("out", "", "the directory smoke.json and smoke.md are written to")
		date := fs.String("date", "", "the day of the run (YYYY-MM-DD)")
		ratchetDir := fs.String("ratchet-dir", "bench/ab/history", "the weekly history holding ratchet.json")
		if fs.Parse(args) != nil || *out == "" || *date == "" {
			return errUsage
		}
		return smokeWrite(smoke{dir: *dir, out: *out, date: *date, commit: *commit, ratchetDir: *ratchetDir, shapes: *shapes},
			fs.Args(), stderr)
	},
}

// readSummaries is the run summaries of the files, in order: a file holds one summary or a list of them.
func readSummaries(paths []string) ([][]byte, error) {
	var out [][]byte
	for _, path := range paths {
		data, err := rootio.ReadFile(path)
		if err != nil {
			return nil, err
		}
		v, err := pyjson.DecodeOrdered(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		list, isList := v.([]any)
		if !isList {
			out = append(out, data)
			continue
		}
		for _, s := range list {
			out = append(out, pyjson.Line(s))
		}
	}
	return out, nil
}

// logf is a line of the harness's log (bench/ab/stack.py log).
func logf(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, "[stack] "+format+"\n", args...)
}

type weekly struct{ dir, out, commit, shapes, registry string }

// weeklyWrite is the weekly history after a run: the summaries' lines, the trend, the acceptance, and the alerts of the
// sets that gained a line, with the files they keep (ratchet.json, over-2x-loki.json). Alerts are a report: their failure
// is logged and the day is still delivered.
func weeklyWrite(w weekly, paths []string, stdout, stderr io.Writer) error {
	summaries, err := readSummaries(paths)
	if err != nil {
		return err
	}
	written, seen := []string{}, map[string]bool{}
	for _, s := range summaries {
		_, added, err := history.Append(w.dir, s, w.commit)
		if err != nil {
			return err
		}
		var named struct{ Set string }
		if err := json.Unmarshal(s, &named); err != nil {
			return err
		}
		if added && !seen[named.Set] {
			seen[named.Set] = true
			written = append(written, named.Set)
		}
	}
	h, err := history.Load(w.dir)
	if err != nil {
		return err
	}
	if err := rootio.WriteFile(filepath.Join(w.dir, "trend.md"), []byte(h.Trend()), 0o644); err != nil {
		return err
	}
	spec, err := judge.ReadSpec(w.shapes)
	if err != nil {
		return err
	}
	// The distribution per day, from the history lines (apart from the alerts: their failure must not leave it stale).
	if h, err = history.Load(w.dir); err != nil {
		return err
	}
	if _, err := h.WriteAcceptance(spec); err != nil {
		return err
	}
	// Only the sets this run wrote: a manual run of one set must not report the others' old lines again.
	if err := alerts(w, spec, written, stderr); err != nil {
		logf(stderr, "alerts failed, the day is delivered without them: %v", err)
	}
	for _, set := range written {
		if _, err := fmt.Fprintln(stdout, set); err != nil {
			return err
		}
	}
	return nil
}

func alerts(w weekly, spec *judge.Spec, sets []string, stderr io.Writer) error {
	h, err := history.Load(w.dir)
	if err != nil {
		return err
	}
	in := history.Inputs{Spec: spec, Warn: stderr, Sets: sets}
	if in.Bounds, err = judge.ReadBounds(w.registry, spec); err != nil {
		in.Bounds, in.BoundsProblem = nil, fmt.Sprintf("the registry's perf: blocks cannot be read (%v); no row is locked this run", err)
	}
	a, err := h.Compare(in)
	if err != nil {
		return err
	}
	files := history.Outputs{JSON: filepath.Join(w.out, "alerts.json"), Markdown: filepath.Join(w.out, "alerts.md"),
		Body: filepath.Join(w.out, "alerts-body.md")}
	if err := a.Write(w.dir, files); err != nil {
		return err
	}
	// The log line reads what alerts.json holds.
	var found struct {
		Regressions   []json.RawMessage `json:"regressions"`
		Improvements  []json.RawMessage `json:"improvements"`
		RatchetLost   []json.RawMessage `json:"ratchet_lost"`
		LokiFailed    []json.RawMessage `json:"loki_failed"`
		Ratchet       []json.RawMessage `json:"ratchet"`
		RatchetAdded  []json.RawMessage `json:"ratchet_added"`
		Unmeasured    json.RawMessage   `json:"ratchet_unmeasured"`
		Over2x        []json.RawMessage `json:"over_2x"`
		Over2xAdded   []json.RawMessage `json:"over_2x_added"`
		Over2xRemoved []json.RawMessage `json:"over_2x_removed"`
		Over2xNew     []json.RawMessage `json:"over_2x_new"`
	}
	if err := json.Unmarshal(a.JSON(), &found); err != nil {
		return err
	}
	logf(stderr, "alerts: %d regressions, %d improvements, %d ratchet losses, %d Loki failures, ratchet %d rows (+%d, %s not measured), "+
		"above 2x Loki %d rows (+%d, -%d, %d pending add)", len(found.Regressions), len(found.Improvements), len(found.RatchetLost),
		len(found.LokiFailed), len(found.Ratchet), len(found.RatchetAdded), found.Unmeasured, len(found.Over2x), len(found.Over2xAdded),
		len(found.Over2xRemoved), len(found.Over2xNew))
	return nil
}

// weeklyPlan prints what one full weekly measurement is: its runs, its longest range and the sets it measures (those with
// a range that short), sorted. bench/ab/daily.py takes its defaults from it and calls a run complete when it matches.
func weeklyPlan(shapes string, stdout io.Writer) error {
	spec, err := judge.ReadSpec(shapes)
	if err != nil {
		return err
	}
	sets := []string{}
	for name := range spec.Sets {
		if len(history.FullRanges(spec, name)) > 0 {
			sets = append(sets, name)
		}
	}
	slices.Sort(sets)
	enc := json.NewEncoder(stdout)
	enc.SetEscapeHTML(false)
	return enc.Encode(map[string]any{"max_range": history.FullMaxRange, "runs": history.FullRuns, "sets": sets})
}

// smokePlan prints the smoke's plan: what bench/ab/daily.py --smoke measures.
func smokePlan(shapes string, stdout io.Writer) error {
	spec, err := judge.ReadSpec(shapes)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(stdout)
	enc.SetEscapeHTML(false)
	return enc.Encode(map[string]any{"max_range": history.SmokeMaxRange, "runs": history.SmokeRuns, "sets": history.SmokePlan(spec)})
}

func smokeInputs(dir, ratchetDir, shapes string, stderr io.Writer) (history.SmokeInputs, string, error) {
	ratchet, problem, err := history.ReadRatchet(ratchetDir, stderr)
	if err != nil {
		return history.SmokeInputs{}, "", err
	}
	bounds, err := history.FirstAskBounds(shapes)
	return history.SmokeInputs{Ratchet: ratchet, Dir: dir, FirstAsk: bounds}, problem, err
}

// smokeJudge writes the verdict of summaries of any run, judged with no history to compare with.
func smokeJudge(out, ratchetDir, shapes string, paths []string, stdout, stderr io.Writer) error {
	summaries, err := readSummaries(paths)
	if err != nil {
		return err
	}
	empty, err := os.MkdirTemp("", "smoke-judge-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(empty) }()
	in, problem, err := smokeInputs(empty, ratchetDir, shapes, stderr)
	if err != nil {
		return err
	}
	v, err := history.SmokeJudge(summaries, in)
	if err != nil {
		return err
	}
	v["ratchet_problem"] = problem
	if err := rootio.WriteFile(out, pyjson.FileASCII(v), 0o644); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "%d rows, %d above 2x Loki, %d ratchet rows lost\n", v["rows"], len(v["over_2x"].([]any)),
		len(v["ratchet_lost"].([]any)))
	return err
}

type smoke struct{ dir, out, date, commit, ratchetDir, shapes string }

// smokeWrite judges a smoke run against its history, keeps its lines and reuse there, and writes smoke.json and smoke.md.
func smokeWrite(s smoke, paths []string, stderr io.Writer) error {
	summaries, err := readSummaries(paths)
	if err != nil {
		return err
	}
	in, problem, err := smokeInputs(s.dir, s.ratchetDir, s.shapes, stderr)
	if err != nil {
		return err
	}
	v, err := history.SmokeWrite(summaries, in, problem, s.out, s.date, s.commit)
	if err != nil {
		return err
	}
	logf(stderr, "smoke: %d rows, %d above 2x Loki, %d ratchet rows lost; history in %s", v["rows"], len(v["over_2x"].([]any)),
		len(v["ratchet_lost"].([]any)), s.dir)
	return nil
}
