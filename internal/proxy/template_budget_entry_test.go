package proxy

import (
	"context"
	"strconv"
	"testing"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// The template pipeline evaluator runs one compiled template over every entry it reads: the execution budget bounds
// one execution, so a read of more entries than the budget has steps (Grafana's log volume over a busy hour read
// 50,014) is answered, not failed with "line_format execution limit exceeded".
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplatePipelineBudgetPerEntry(t *testing.T) {
	stages := []logqlpkg.Stage{
		&logqlpkg.LineFormatStage{Template: `{{ __line__ | lower }}`},
		&logqlpkg.LabelFormatStage{Formats: []logqlpkg.LabelFormat{{Name: "x", Value: `{{ .env | upper }}`}}},
	}
	run, err := newTemplatePipelineRun(context.Background(), stages)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 120000; i++ {
		e := &templatePipelineEntry{ts: strconv.Itoa(i), ns: int64(i), line: "GET /X " + strconv.Itoa(i), labels: map[string]templateLabel{"env": {value: "dev"}}}
		keep, err := run.apply(e)
		if err != nil {
			t.Fatalf("entry %d: %v", i, err)
		}
		if !keep || e.line != "get /x "+strconv.Itoa(i) || e.labels["x"].value != "DEV" {
			t.Fatalf("entry %d: keep %v, line %q, x %q", i, keep, e.line, e.labels["x"].value)
		}
	}
}
