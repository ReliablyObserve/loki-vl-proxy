package querycorpus_test

import (
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The rows of the template cases the plan now serves equal Loki's recorded answers on every request kind and
// VictoriaLogs version, through the proxy's handlers: pattern line filters and `or` alternatives after the template
// stages run as Loki runs them (Loki answered 200 where the proxy answered 500), and a SampleExtractionErr series names
// the empty label a label_format template writes.
//
// conformance: semantics/template-metric-internal-error, semantics/average-first-by-level
func TestTemplateStageCasesMatchLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	want := map[string]bool{
		`count by (level) (min_over_time({namespace="prod"} | line_format "{{ .a | b64dec }}" | detected_level="error" |> "x" | unwrap duration_ms [5m]))`:                                              true,
		`sum by (level) (count_over_time({namespace="prod"} | line_format "{{ .a | duration_seconds }}" |> "<_>x" | drop a!="b" [5m]))`:                                                                 true,
		`max by (level) (quantile_over_time(0.9, {service_name="payment-service"} | line_format "{{ .a | b64enc }}" |> "x" | logfmt --strict --keep-empty a | unwrap duration_ms | __error__="" [5m]))`: true,
		`sort(min_over_time({service_name="api-gateway"} | unpack | label_format a="{{ .b | trim }}" !> "<_> <_>" | unwrap duration_ms | __error__="" [5m]))`:                                           true,
		`sort(count_over_time({service_name="api-gateway"} | line_format "{{ .a | unixEpoch }}" |> "<_>x" | unpack [5m]))`:                                                                              true,
		`avg by (level) (first_over_time({service_name="api-gateway"} | json | label_format code="{{.status}}" | unwrap duration_ms [5m]))`:                                                             true,
	}
	answers := readMetricAnswers(t)
	seen := 0
	for _, mq := range metricDiffQueries(t).queries {
		if !want[mq.q] {
			continue
		}
		seen++
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() || len(mq.reqs) != len(metricKinds()) {
			t.Fatalf("%s: no current recording of every request kind", mq.q)
		}
		for _, mr := range mq.reqs {
			loki := rec.Loki[mr.kind]
			for _, prof := range diffProfiles() {
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) != 0 {
					t.Fatalf("%s %s %s: requests the recording lacks: %v", prof.name, mr.kind, mq.q, missing)
				}
				if run.status == 500 {
					t.Errorf("%s %s %s: the proxy answers 500", prof.name, mr.kind, mq.q)
				}
				if d, _ := compareMetricLoki(mq.q, loki, run); len(d.classes) != 0 {
					t.Errorf("%s %s %s: differs from Loki: %v", prof.name, mr.kind, mq.q, d.classes)
				}
			}
		}
	}
	if seen != len(want) {
		t.Fatalf("%d of the %d case rows are in the metric differential", seen, len(want))
	}
}
