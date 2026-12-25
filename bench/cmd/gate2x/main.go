// Command gate2x reads one gate.Input as JSON on stdin and writes the findings as JSON on stdout. It is the
// process the Python adapter (bench/ab/over2x.py, gate) runs; the decision logic is in bench/ab/gate.
package main

import (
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

func main() {
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "gate2x:", err)
		os.Exit(2)
	}
}
