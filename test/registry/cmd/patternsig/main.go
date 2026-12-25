// Command patternsig prints the fingerprint of a /loki/api/v1/patterns answer read from stdin as JSON
// one JSON line each {"data": [...], "end": <unix seconds>, "step": <seconds>}; with "end" set it leaves out the retention edge
// (patternsig.EdgeCut). It is the thin adapter of bench/ab/perf_matrix.py.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/patternsig"
)

type request struct {
	Data json.RawMessage `json:"data"`
	// Loki and Proxy, when set, ask for the facets of the difference between the two "data" lists instead of a fingerprint.
	Loki  json.RawMessage `json:"loki"`
	Proxy json.RawMessage `json:"proxy"`
	End   int64           `json:"end"`
	Step  int64           `json:"step"`
}

// main answers one request per input line, one fingerprint per output line: the harness keeps one process for a
// whole run instead of starting one per answer.
func main() {
	in := bufio.NewReaderSize(os.Stdin, 1<<20)
	out := bufio.NewWriter(os.Stdout)
	defer func() { _ = out.Flush() }()
	for {
		line, err := in.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			fmt.Fprintln(out, answer(line))
			if out.Flush() != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// answer is the fingerprint of one request, or "error: ..." (never a line a fingerprint can be).
func answer(line []byte) string {
	var req request
	if err := json.Unmarshal(line, &req); err != nil {
		return "error: " + err.Error()
	}
	var cut int64
	if req.End > 0 {
		cut = patternsig.EdgeCut(req.End, patternsig.LokiRetainFor, patternsig.LokiMaxChunkAge, req.Step)
	}
	if req.Loki != nil || req.Proxy != nil {
		facets := patternsig.Diff(req.Loki, req.Proxy, cut)
		if facets == nil {
			facets = []patternsig.Facet{}
		}
		out, err := json.Marshal(facets)
		if err != nil {
			return "error: " + err.Error()
		}
		return string(out)
	}
	sig, err := patternsig.Fingerprint(req.Data, cut)
	if err != nil {
		return "error: " + err.Error()
	}
	return sig
}
