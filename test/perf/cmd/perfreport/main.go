// Command perfreport reduces perf_matrix.py output to a compact, comparable summary: the Go port of
// bench/ab/report.py's command line, writing the same bytes.
//
//	perfreport summarize RAW.json --baseline main --candidate branch [--reference loki] --label NAME
//	           [--save FILE|DIR] [--refresh REFRAW.json] [--cold] [--tolerance 0.01] [--noise 0.25] [--min-delta 0.05]
//	    Prints one Markdown row per shape x range (baseline / candidate / reference warm p50, speedup, result
//	    parity) and a one-line verdict. --save writes the summary JSON, as <DIR>/<date>-<label>.json for a directory.
//	    --refresh adds the refresh p50 of a perf_matrix.py --refresh-s run of the same set. --cold compares the first
//	    run's timings instead of the warm p50.
//
//	perfreport compare OLD.json NEW.json [--target branch] [--noise 0.25] [--min-delta 0.05]
//	    Compares two saved summaries shape by shape and lists only what changed beyond noise.
//
// The rules (what a verdict, a parity and a reference skip are) are documented on the report package. --date sets the
// summary's date (default: today, local time); a replay uses it.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/report"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, time.Now))
}

const usage = "usage: perfreport summarize RAW.json --baseline B --candidate C --label L [flags] | perfreport compare OLD.json NEW.json [flags]"

func run(args []string, stdout, stderr io.Writer, now func() time.Time) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	var err error
	switch args[0] {
	case "summarize":
		err = summarize(args[1:], stdout, stderr, now)
	case "compare":
		err = compare(args[1:], stdout, stderr)
	default:
		err = fmt.Errorf("unknown command %q", args[0])
	}
	if err != nil {
		fmt.Fprintln(stderr, "perfreport:", err)
		if errors.Is(err, errUsage) {
			fmt.Fprintln(stderr, usage)
		}
		return 2
	}
	return 0
}

var errUsage = errors.New("bad arguments")

// parse reads flags before and after the positional arguments, as argparse does, and returns the positionals.
func parse(fs *flag.FlagSet, args []string) ([]string, error) {
	fs.SetOutput(io.Discard)
	var positional []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, fmt.Errorf("%w: %v", errUsage, err)
		}
		if fs.NArg() == 0 {
			return positional, nil
		}
		positional = append(positional, fs.Arg(0))
		args = fs.Args()[1:]
	}
}

func load(path string) (any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return pyjson.DecodeOrdered(data)
}

func summarize(args []string, stdout, stderr io.Writer, now func() time.Time) error {
	fs := flag.NewFlagSet("summarize", flag.ContinueOnError)
	var o report.Options
	var save, refresh string
	fs.StringVar(&o.Baseline, "baseline", "", "the base target (required)")
	fs.StringVar(&o.Candidate, "candidate", "", "the candidate target (required)")
	fs.StringVar(&o.Reference, "reference", "loki", "the reference target")
	fs.StringVar(&o.Label, "label", "", "the summary's label (required)")
	fs.StringVar(&save, "save", "", "write the summary JSON here (a directory: <date>-<label>.json in it)")
	fs.Float64Var(&o.Tolerance, "tolerance", 0.01, "relative sum difference still counted as same result")
	fs.StringVar(&refresh, "refresh", "", "raw rows of a perf_matrix.py --refresh-s run of the same set; adds the refresh p50")
	fs.BoolVar(&o.Cold, "cold", false, "compare first-run (cold) timings instead of warm p50")
	fs.Float64Var(&o.Noise, "noise", 0.25, "relative change a verdict needs")
	fs.Float64Var(&o.MinDelta, "min-delta", 0.05, "seconds a verdict needs")
	fs.StringVar(&o.Date, "date", "", "the summary's date (default: today)")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 || o.Baseline == "" || o.Candidate == "" || o.Label == "" {
		return fmt.Errorf("%w: summarize needs one RAW file, --baseline, --candidate and --label", errUsage)
	}
	if o.Date == "" {
		o.Date = now().Format("2006-01-02")
	}
	raw, err := load(pos[0])
	if err != nil {
		return err
	}
	var refreshRaw any
	if refresh != "" {
		if refreshRaw, err = load(refresh); err != nil {
			return err
		}
	}
	s, err := report.Summarize(raw, refreshRaw, o)
	if err != nil {
		return err
	}
	fmt.Fprintln(stdout, report.Markdown(s))
	if save == "" {
		return nil
	}
	path := save
	if info, err := os.Stat(path); err == nil && info.IsDir() {
		path = filepath.Join(path, o.Date+"-"+o.Label+".json")
	}
	if err := os.WriteFile(path, report.JSON(s), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(stderr, "\nsaved %s\n", path)
	return nil
}

func compare(args []string, stdout, _ io.Writer) error {
	fs := flag.NewFlagSet("compare", flag.ContinueOnError)
	target := fs.String("target", "branch", "the target whose timings are compared")
	noise := fs.Float64("noise", 0.25, "relative change a verdict needs")
	minDelta := fs.Float64("min-delta", 0.05, "seconds a verdict needs")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 2 {
		return fmt.Errorf("%w: compare needs OLD and NEW", errUsage)
	}
	var sums [2]*pyjson.Object
	for i, p := range pos {
		v, err := load(p)
		if err != nil {
			return err
		}
		o, ok := v.(*pyjson.Object)
		if !ok {
			return fmt.Errorf("%s: not a summary", p)
		}
		sums[i] = o
	}
	fmt.Fprintln(stdout, report.Compare(sums[0], sums[1], *target, *noise, *minDelta))
	return nil
}
