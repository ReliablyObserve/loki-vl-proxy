// Command gate2x reads one gate.Input as JSON on stdin and writes the findings as JSON on stdout. It is the
// process the Python adapter (bench/ab/over2x.py, gate) runs; the decision logic is in bench/ab/gate.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/ReliablyObserve/Loki-VL-proxy/bench/ab/gate"
)

func run(r io.Reader, w io.Writer) error {
	raw, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	var in gate.Input
	if err := json.Unmarshal(raw, &in); err != nil {
		return err
	}
	out, err := json.Marshal(gate.Gate(&in))
	if err != nil {
		return err
	}
	_, err = w.Write(append(out, '\n'))
	return err
}

// serve answers one request per input line (a gate.Input, or an {"op": ...} request: gate.Handle) with one output line, until the input ends: one process for all the
// gate calls of a run (the Python adapter keeps it open), so no call pays a process start. A bad line is answered
// with {"error": ...} and the process goes on.
func serve(r io.Reader, w io.Writer) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 1<<30)
	for sc.Scan() {
		out, err := gate.Handle(sc.Bytes())
		if err != nil {
			out, _ = json.Marshal(map[string]string{"error": err.Error()})
		}
		if _, err := w.Write(append(out, '\n')); err != nil {
			return err
		}
	}
	return sc.Err()
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "-serve" {
		if err := serve(os.Stdin, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "gate2x:", err)
			os.Exit(2)
		}
		return
	}
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "gate2x:", err)
		os.Exit(2)
	}
}
