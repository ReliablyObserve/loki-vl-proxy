// Command patternsig prints the fingerprint of a /loki/api/v1/patterns answer read from stdin as JSON
// {"data": [...], "end": <unix seconds>, "step": <seconds>}; with "end" set it leaves out the retention edge
// (patternsig.EdgeCut). It is the thin adapter of bench/ab/perf_matrix.py.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/patternsig"
)

func main() {
	in, err := io.ReadAll(os.Stdin)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var req struct {
		Data json.RawMessage `json:"data"`
		End  int64           `json:"end"`
		Step int64           `json:"step"`
	}
	if err := json.Unmarshal(in, &req); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var cut int64
	if req.End > 0 {
		cut = patternsig.EdgeCut(req.End, patternsig.LokiRetainFor, patternsig.LokiMaxChunkAge, req.Step)
	}
	out, err := patternsig.Fingerprint(req.Data, cut)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(out)
}
