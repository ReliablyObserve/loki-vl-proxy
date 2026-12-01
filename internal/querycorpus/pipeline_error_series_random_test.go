package querycorpus_test

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// pipelineErrorSeries is the series Loki's pipeline error names.
var pipelineErrorSeries = regexp.MustCompile(`for series: '(\{.*?\})'\.\n`)

// Loki's engine names a series of its first erroring step at random: the same request over the same data, asked again
// and again, names different series of that step. So a proxy answer can equal Loki's in status, error type and
// template but not in the series it quotes, and the perf smoke accepts a series only when it is one Loki could have
// named (bench/ab/error_series.py). Recorded with the Loki engine oracle (LVP_RUN_ORACLES=1): a JSON parser error
// on six streams at one time, and unwrap conversion errors on three streams, every erroring line in the first step.
//
// conformance: quality/pipeline-error-series-chosen-at-random
func TestLokiPipelineErrorSeriesIsChosenAtRandom(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs the Loki engine oracle: LVP_RUN_ORACLES=1")
	}
	const s, runs = int64(1_000_000_000), 40
	form := func(q string) string {
		return url.Values{"query": {q}, "start": {"0"}, "end": {"600"}, "step": {"60"}}.Encode()
	}
	var jsonStreams, unwrapStreams []oraclerun.EngineStream
	for i, app := range []string{"a", "b", "c", "d", "e", "f"} {
		var entries []oraclerun.EngineEntry
		for j := 0; j < 10; j++ {
			entries = append(entries, oraclerun.EngineEntry{TS: (100 + int64(j)*30) * s, Line: `{"level":"info","msg":"x"}`})
		}
		entries = append(entries, oraclerun.EngineEntry{TS: 110*s + int64(i), Line: `plain text line`})
		jsonStreams = append(jsonStreams, oraclerun.EngineStream{Labels: map[string]string{"env": "p", "app": app}, Entries: entries})
	}
	for i, pod := range []string{"a", "b", "c"} {
		var entries []oraclerun.EngineEntry
		for j := 0; j < 8; j++ {
			entries = append(entries, oraclerun.EngineEntry{TS: (100+int64(j)*5)*s + int64(i)*1000, Line: fmt.Sprintf("level=info ttl=%ds", 1000*i+j)})
		}
		unwrapStreams = append(unwrapStreams, oraclerun.EngineStream{Labels: map[string]string{"service_name": "cache", "pod": pod}, Entries: entries})
	}
	sets := []oraclerun.EngineDataSet{{Streams: jsonStreams}, {Streams: unwrapStreams}}
	queries := []string{`sum by (level) (rate({env="p"} | json [5m]))`,
		`max by (service_name) (max_over_time({service_name="cache"} | logfmt | unwrap ttl [1m]))`}
	for k := range sets {
		for r := 0; r < runs; r++ {
			sets[k].Requests = append(sets[k].Requests, oraclerun.EngineRequest{ID: fmt.Sprintf("%d-%d", k, r), Form: form(queries[k])})
		}
	}
	answers, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), sets)
	if err != nil {
		t.Fatal(err)
	}
	for k, q := range queries {
		named := map[string]int{}
		for r := 0; r < runs; r++ {
			a := answers[fmt.Sprintf("%d-%d", k, r)]
			m := pipelineErrorSeries.FindStringSubmatch(a.Error)
			if a.Status != 400 || m == nil {
				t.Fatalf("%s: Loki %d %q, want a pipeline error", q, a.Status, a.Error)
			}
			named[m[1]]++
		}
		if len(named) < 2 {
			t.Errorf("%s: %d identical requests named one series %v; Loki's choice is recorded as random", q, runs, named)
		}
		for series := range named {
			if !strings.Contains(series, `__error__=`) {
				t.Errorf("%s: named %s, which carries no error", q, series)
			}
		}
		t.Logf("%s: %d requests named %d series: %v", q, runs, len(named), named)
	}
}
