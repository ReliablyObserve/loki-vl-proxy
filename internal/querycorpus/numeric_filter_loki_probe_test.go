package querycorpus_test

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// nfKinds are the three numeric filter kinds and their bound.
var nfKinds = []struct{ kind, cmp string }{
	{"number", ">= 500"},
	{"duration", ">= 1s"},
	{"bytes", ">= 1KB"},
}

// nfKindValues are the spellings probed per kind, on top of nfProbeValues.
var nfKindValues = map[string][]string{
	"duration": {"1s", "999ms", "500ms", "1.5h", "1h30m", "1000000000", "5", "5us", "5µs", "1d", "-1s", "+1s", " 1s", "1S", "1sec", ".5s", "1.s", "0"},
	"bytes":    {"1KB", "1kb", "1 KB", "1KiB", "1Ki", "1000", "999", "1,000", "1.5MB", "1KB ", "1B", "1b", "1e3", "0x10", "1kB", "1K", "1k", "2 kb", "-1KB", "+1KB", "1.0004KB"},
}

// TestNumericFilterLokiProbe prints Loki's answer (engine oracle) for a numeric, duration and size filter over every
// spelling, on a logfmt label, structured metadata and a stream label: the status and error of the bare metric, and
// the count once `| __error__=""` drops the conversion errors. LVP_NUMERIC_PROBE=1 runs it.
func TestNumericFilterLokiProbe(t *testing.T) {
	if os.Getenv("LVP_NUMERIC_PROBE") != "1" {
		t.Skip("a probe: LVP_NUMERIC_PROBE=1 runs it")
	}
	const end = int64(1_800_000_000)
	type cell struct{ origin, kind, value, id string }
	var cells []cell
	var set oraclerun.EngineDataSet
	n := 0
	for _, k := range nfKinds {
		values := append(append([]string{}, nfProbeValues...), nfKindValues[k.kind]...)
		for _, v := range values {
			for _, origin := range []string{"logfmt", "metadata", "label"} {
				n++
				app := "e" + strconv.Itoa(n)
				s := oraclerun.EngineStream{Labels: map[string]string{"app": app}}
				e := oraclerun.EngineEntry{TS: (end - 60) * 1e9, Line: "m"}
				pipe := ""
				switch origin {
				case "logfmt":
					e.Line = "x=" + strconv.Quote(v)
					pipe = " | logfmt"
				case "metadata":
					e.Metadata = map[string]string{"x": v}
				case "label":
					s.Labels["x"] = v
				}
				s.Entries = []oraclerun.EngineEntry{e}
				set.Streams = append(set.Streams, s)
				id := strconv.Itoa(n)
				sel := `{app="` + app + `"}` + pipe + ` | x ` + k.cmp
				set.Requests = append(set.Requests,
					oraclerun.EngineRequest{ID: "b" + id, Instant: true, Form: url.Values{"query": {`count_over_time(` + sel + ` [5m])`}, "time": {strconv.FormatInt(end, 10)}}.Encode()},
					oraclerun.EngineRequest{ID: "c" + id, Instant: true, Form: url.Values{"query": {`count_over_time(` + sel + ` | __error__="" [5m])`}, "time": {strconv.FormatInt(end, 10)}}.Encode()})
				cells = append(cells, cell{origin, k.kind, v, id})
			}
		}
	}
	answers, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), []oraclerun.EngineDataSet{set})
	if err != nil {
		t.Fatal(err)
	}
	type outRow struct {
		Origin, Kind, Value string
		Status              int
		Error               string
		Kept                bool
	}
	var out []outRow
	for _, c := range cells {
		b, k := answers["b"+c.id], answers["c"+c.id]
		errType := ""
		if b.Status != 200 {
			errType = b.Error
			if i := strings.Index(errType, "'"); i >= 0 {
				if j := strings.Index(errType[i+1:], "'"); j >= 0 {
					errType = errType[i+1 : i+1+j]
				}
			}
		}
		kept := k.Status == 200 && strings.Contains(string(k.Body), `"value"`)
		out = append(out, outRow{c.origin, c.kind, c.value, b.Status, errType, kept})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Kind < out[j].Kind })
	for _, r := range out {
		t.Logf("loki %-8s %-8s %-22q status=%d err=%s kept=%v", r.Kind, r.Origin, r.Value, r.Status, r.Error, r.Kept)
	}
	if path := os.Getenv("LVP_NUMERIC_PROBE_OUT"); path != "" {
		b, _ := json.MarshalIndent(out, "", " ")
		if err := os.WriteFile(path, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	fmt.Fprintln(os.Stderr, "cells", len(out))
}
