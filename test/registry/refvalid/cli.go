package refvalid

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// Run reads one request from in and writes the answer to out. The request holds the Loki query timeout in seconds
// and the rows to decide: {"timeout": 60, "rows": [{"row": {...}, "endpoint": "query_range"}]}. The answer is
// {"ok": true, "failures": ["loki_timeout", "", ...]} with one entry per row. It returns the exit status: 0 for an
// answer, 2 for a request it cannot read.
func Run(in io.Reader, out io.Writer) int {
	var req struct {
		Timeout float64 `json:"timeout"`
		Rows    []struct {
			Row      any    `json:"row"`
			Endpoint string `json:"endpoint"`
		} `json:"rows"`
	}
	dec := json.NewDecoder(in)
	dec.UseNumber()
	if err := dec.Decode(&req); err != nil {
		_, _ = fmt.Fprintln(out, "refvalid: bad request:", err)
		return 2
	}
	failures := make([]any, len(req.Rows))
	for i, r := range req.Rows {
		failures[i] = Failure(r.Row, r.Endpoint, req.Timeout)
	}
	_, _ = out.Write(pyjson.Marshal(map[string]any{"ok": true, "failures": failures}))
	return 0
}
