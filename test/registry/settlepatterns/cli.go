package settlepatterns

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// Run reads one request from in (stage, timeout, targets, initial counters) and writes the answer to out: ok with
// the receipt and the line the script printed, or not ok with the error text the script raised. It returns the
// process's exit status: 0 whenever the wait ran (a failed wait is an answer), 2 for a request it cannot read.
func Run(in io.Reader, out io.Writer, env Env) int {
	var raw struct {
		Stage   string   `json:"stage"`
		Timeout *float64 `json:"timeout"`
		Targets []struct {
			Name      string `json:"name"`
			URL       string `json:"url"`
			FullRange *bool  `json:"full_range"`
		} `json:"targets"`
		Initial map[string]Snapshot `json:"initial"`
	}
	dec := json.NewDecoder(in)
	if err := dec.Decode(&raw); err != nil {
		_, _ = fmt.Fprintln(out, "settlepatterns: bad request:", err)
		return 2
	}
	timeout := 120.0
	if raw.Timeout != nil {
		timeout = *raw.Timeout
	}
	targets := make([]Target, 0, len(raw.Targets))
	for _, t := range raw.Targets {
		targets = append(targets, Target{Name: t.Name, URL: t.URL, FullRange: t.FullRange == nil || *t.FullRange})
	}
	receipt, err := Settle(targets, raw.Initial, raw.Stage, timeout, env)
	if err != nil {
		_, _ = out.Write(pyjson.Marshal(map[string]any{"ok": false, "error": err.Error()}))
		return 0
	}
	_, _ = out.Write(pyjson.Marshal(map[string]any{"ok": true, "line": receipt.Line, "receipt": receipt.Value()}))
	return 0
}
