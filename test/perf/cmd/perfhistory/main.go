// Command perfhistory keeps the history of the weekly A/B run and writes the reports built from it (test/perf/history).
//
//	perfhistory append [-commit SHA] [-dir DIR] SUMMARY.json...
//	perfhistory trend [-dir DIR] [-out FILE]
//	perfhistory last-commit [-dir DIR]
//	perfhistory alerts [-dir DIR] [-sets a,b] [-json FILE] [-markdown FILE] [-body FILE]
//	perfhistory acceptance [-dir DIR]
//	perfhistory reuse [-dir DIR] SUMMARY.json...
//	perfhistory weekly-write -out DIR [-commit SHA] [-dir DIR] SUMMARIES.json...
//	perfhistory weekly-plan [-shapes FILE]
//	perfhistory smoke-plan [-shapes FILE]
//	perfhistory smoke-judge -out FILE [-ratchet-dir DIR] SUMMARIES.json...
//	perfhistory smoke-write -out DIR -date YYYY-MM-DD [-commit SHA] [-dir DIR] [-ratchet-dir DIR] SUMMARIES.json...
//
// weekly-plan prints what one full weekly measurement is, as JSON: its runs, its longest range and the sets it measures.
//
// It runs from the root of the repository. alerts looks at all sets, or at those of -sets; an empty -sets is none (a run that
// recorded no line of its own has nothing to report). alerts updates ratchet.json and over-2x-loki.json in DIR; without -markdown
// it prints its report. reuse prints the cache reuse of the daily smoke's summaries, and the rows that lost some against
// the day before, as JSON; its DIR is that smoke's history. Without summaries, append does nothing and reuse judges nothing.
//
// weekly-write is what the weekly A/B run (bench/ab/daily.py) does with its summaries: it appends their lines to the history,
// renders trend.md and acceptance.json, and writes the alerts of the sets that gained a line to alerts.json, alerts.md and
// alerts-body.md in -out. An alerts failure is logged and the day is still delivered. It prints the sets that gained a line.
//
// The smoke commands are the daily perf smoke (test/perf/history SmokeJudge): smoke-plan prints its plan as JSON (the
// sets with their shapes and ranges, its runs and its longest range); smoke-judge writes the verdict of summaries of any
// run, with no history to compare with (the weekly run uses it for the A/B on the oldest supported VictoriaLogs and on the
// pin); smoke-write judges a smoke run against its history in DIR (bench/ab/history/daily-smoke), appends its lines and
// its reuse there and writes smoke.json and smoke.md to -out.
//
// A SUMMARIES.json file holds one run summary (bench/ab/report.py) or a list of them.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/history"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/rootio"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

var errUsage = errors.New("usage")

func run(args []string, stdout, stderr io.Writer) int {
	err := command(args, stdout, stderr)
	switch {
	case errors.Is(err, errUsage):
		fmt.Fprintln(stderr, "usage: perfhistory append | trend | last-commit | alerts | acceptance | reuse | weekly-write | weekly-plan | smoke-plan | "+
			"smoke-judge | smoke-write [flags]")
		return 2
	case err != nil:
		fmt.Fprintln(stderr, "perfhistory:", err)
		return 1
	}
	return 0
}

func command(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errUsage
	}
	name, fs := args[0], flag.NewFlagSet("perfhistory "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "bench/ab/history", "the history directory")
	shapes := fs.String("shapes", "bench/ab/shapes.json", "the shape sets")
	registry := fs.String("registry", "conformance/registry", "the registry, for its perf: blocks")
	if write, ok := writeCommands[name]; ok {
		return write(fs, dir, shapes, registry, args[1:], stdout, stderr)
	}
	var commit, sets, out *string
	var files history.Outputs
	switch name {
	case "append":
		commit = fs.String("commit", "", "the measured commit")
	case "trend":
		out = fs.String("out", "", "the report (default: trend.md in the history directory of the repository)")
	case "alerts":
		sets = fs.String("sets", "", "comma-separated sets (default: all; an empty list is none)")
		fs.StringVar(&files.JSON, "json", "", "the alerts as JSON")
		fs.StringVar(&files.Markdown, "markdown", "", "the alerts as markdown")
		fs.StringVar(&files.Body, "body", "", "markdown shortened for a pull request body")
	case "last-commit", "acceptance":
	case "reuse":
		*dir = "bench/ab/history/daily-smoke"
	default:
		return errUsage
	}
	if fs.Parse(args[1:]) != nil || (fs.NArg() > 0 && name != "append" && name != "reuse") {
		return errUsage
	}
	if name == "append" {
		return appendAll(*dir, *commit, fs.Args(), stdout)
	}
	if name == "reuse" {
		return judgeReuse(*dir, fs.Args(), stdout)
	}
	h, err := history.Load(*dir)
	if err != nil {
		return err
	}
	if name == "trend" {
		if *out == "" {
			*out = filepath.Join("bench/ab/history", "trend.md")
		}
		if err := rootio.WriteFile(*out, []byte(h.Trend()), 0o644); err != nil {
			return err
		}
		_, err = fmt.Fprintln(stdout, "wrote", *out)
		return err
	}
	spec, err := judge.ReadSpec(*shapes)
	if err != nil {
		return err
	}
	switch name {
	case "last-commit":
		_, err = fmt.Fprintln(stdout, h.LastCommit(spec))
		return err
	case "acceptance":
		path, err := h.WriteAcceptance(spec)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(stdout, "wrote", path)
		return err
	}
	in := history.Inputs{Spec: spec, Warn: stderr}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "sets" {
			in.Sets = []string{}
		}
	})
	for _, s := range strings.Split(*sets, ",") {
		if s != "" {
			in.Sets = append(in.Sets, s)
		}
	}
	if in.Bounds, err = judge.ReadBounds(*registry, spec); err != nil {
		in.Bounds, in.BoundsProblem = nil, fmt.Sprintf("the registry's perf: blocks cannot be read (%v); no row is locked this run", err)
	}
	a, err := h.Compare(in)
	if err != nil {
		return err
	}
	if err := a.Write(*dir, files); err != nil {
		return err
	}
	if files.Markdown == "" {
		_, err = io.WriteString(stdout, a.Markdown(false))
	}
	return err
}

func appendAll(dir, commit string, summaries []string, stdout io.Writer) error {
	for _, path := range summaries {
		data, err := rootio.ReadFile(path)
		if err != nil {
			return err
		}
		target, added, err := history.Append(dir, data, commit)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		done := "already recorded in"
		if added {
			done = "appended to"
		}
		if _, err := fmt.Fprintln(stdout, done, target); err != nil {
			return err
		}
	}
	return nil
}

func judgeReuse(dir string, paths []string, stdout io.Writer) error {
	summaries := make([][]byte, len(paths))
	for i, path := range paths {
		data, err := rootio.ReadFile(path)
		if err != nil {
			return err
		}
		summaries[i] = data
	}
	got, err := history.JudgeReuse(dir, summaries)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(stdout)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", " ")
	return enc.Encode(got)
}
