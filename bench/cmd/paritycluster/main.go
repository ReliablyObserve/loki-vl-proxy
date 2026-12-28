// Command paritycluster clusters a differential run's differing requests (bench/parity/cluster).
//
//	paritycluster RUN_DIR [-top 40]   reads RUN_DIR/results.jsonl (and health.json), writes clusters.json and report.md
//	paritycluster -ids                reads results.jsonl rows on stdin, writes each row's cluster id ("-" for a row
//	                                  that does not differ), one per line
//	paritycluster -serve              answers the Python adapter bench/parity/cluster.py (cluster.Serve)
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/ReliablyObserve/Loki-VL-proxy/bench/parity/cluster"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("paritycluster", flag.ContinueOnError)
	fs.SetOutput(stderr)
	top := fs.Int("top", 40, "gap signatures listed in report.md")
	ids := fs.Bool("ids", false, "write the cluster id of each row read on stdin")
	serve := fs.Bool("serve", false, "answer the Python adapter's requests on stdin")
	// Flags may follow the run directory too (cluster.py RUN_DIR --top 40).
	var positional []string
	for {
		if err := fs.Parse(args); err != nil {
			return 2
		}
		if fs.NArg() == 0 {
			break
		}
		positional = append(positional, fs.Arg(0))
		args = fs.Args()[1:]
	}
	var err error
	switch {
	case *serve && !*ids && len(positional) == 0:
		err = cluster.Serve(stdin, stdout)
	case *ids && !*serve && len(positional) == 0:
		err = writeIDs(stdin, stdout)
	case !*ids && !*serve && len(positional) == 1:
		err = clusterRun(positional[0], *top, stdout)
	default:
		fmt.Fprintln(stderr, "usage: paritycluster RUN_DIR [-top N] | paritycluster -ids < results.jsonl | paritycluster -serve")
		return 2
	}
	if err != nil {
		fmt.Fprintln(stderr, "paritycluster:", err)
		return 1
	}
	return 0
}

func writeIDs(stdin io.Reader, stdout io.Writer) error {
	rows, err := cluster.ReadRows(stdin)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(stdout)
	for _, row := range rows {
		id := "-"
		if cluster.Differs(row) {
			id = cluster.SignatureID(cluster.SignatureOf(row))
		}
		fmt.Fprintln(w, id)
	}
	return w.Flush()
}

func clusterRun(dir string, top int, stdout io.Writer) error {
	rows, err := cluster.LoadRows(filepath.Join(dir, "results.jsonl"))
	if err != nil {
		return err
	}
	var health any = map[string]any{}
	raw, err := os.ReadFile(filepath.Join(dir, "health.json")) // #nosec G304 -- the run directory the caller names
	switch {
	case err == nil:
		if health, err = cluster.Decode(raw); err != nil {
			return fmt.Errorf("health.json: %w", err)
		}
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	clusters := cluster.List(cluster.Clusters(rows))
	stats, err := cluster.Summary(rows)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "clusters.json"), []byte(cluster.File(clusters, stats)), 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "report.md"), []byte(cluster.Markdown(clusters, stats, health, top)), 0o600); err != nil {
		return err
	}
	gaps := 0
	for _, c := range clusters {
		if _, ranked := c.(map[string]any)["rank"]; ranked {
			gaps++
		}
	}
	_, err = fmt.Fprintf(stdout, "%d requests, %d gap signatures, %d documented; %s\n", len(rows), gaps, len(clusters)-gaps,
		filepath.Join(dir, "report.md"))
	return err
}
