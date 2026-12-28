// Command perfhistory keeps the history of the weekly A/B run and writes the reports built from it (test/perf/history).
//
//	perfhistory append [-commit SHA] [-dir DIR] SUMMARY.json...
//	perfhistory trend [-dir DIR] [-out FILE]
//	perfhistory last-commit [-dir DIR]
//	perfhistory alerts [-dir DIR] [-sets a,b] [-json FILE] [-markdown FILE] [-body FILE]
//	perfhistory acceptance [-dir DIR]
//
// It runs from the root of the repository. alerts updates ratchet.json and over-2x-loki.json in DIR; without -markdown
// it prints its report.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/history"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

var errUsage = errors.New("usage")

func run(args []string, stdout, stderr io.Writer) int {
	err := command(args, stdout, stderr)
	switch {
	case errors.Is(err, errUsage):
		fmt.Fprintln(stderr, "usage: perfhistory append | trend | last-commit | alerts | acceptance [flags]")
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
	var commit, sets, out *string
	var files history.Outputs
	switch name {
	case "append":
		commit = fs.String("commit", "", "the measured commit")
	case "trend":
		out = fs.String("out", "", "the report (default: trend.md in the history directory of the repository)")
	case "alerts":
		sets = fs.String("sets", "", "comma-separated sets (default: all)")
		fs.StringVar(&files.JSON, "json", "", "the alerts as JSON")
		fs.StringVar(&files.Markdown, "markdown", "", "the alerts as markdown")
		fs.StringVar(&files.Body, "body", "", "markdown shortened for a pull request body")
	case "last-commit", "acceptance":
	default:
		return errUsage
	}
	if fs.Parse(args[1:]) != nil || (name == "append") != (fs.NArg() > 0) {
		return errUsage
	}
	if name == "append" {
		return appendAll(*dir, *commit, fs.Args(), stdout)
	}
	h, err := history.Load(*dir)
	if err != nil {
		return err
	}
	if name == "trend" {
		if *out == "" {
			*out = filepath.Join("bench/ab/history", "trend.md")
		}
		if err := os.WriteFile(*out, []byte(h.Trend()), 0o644); err != nil { // #nosec G306 -- a report committed to the repository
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
		data, err := os.ReadFile(path) // #nosec G304 -- the file the caller names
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
