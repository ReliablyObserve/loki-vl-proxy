package proxy

import (
	"strings"
	"testing"
)

// BenchmarkOrderedLogfmtParse is the raw-row evaluator's `| logfmt` stage over a line of the issue's data (a 600 byte
// logfmt line with an escaped quote), with the label hints of a by (detected_level) shape and with none.
func BenchmarkOrderedLogfmtParse(b *testing.B) {
	escaped := `ts=2026-12-02T14:00:27.605Z level=info msg="request handled for tenant t-107 path=/api/v1/q3" ID="ab\"cd" host_id=h-2 caller=handler6.go:486 k8s_pod_name=pod-abc-116 payload=` + strings.Repeat("cf4b1ca3a2", 50)
	plain := strings.Replace(escaped, `ID="ab\"cd"`, `ID=0xabc123def4567890`, 1)
	hinted, ok := compileOrderedJSONMetric(`sum by (level, detected_level) (count_over_time({app="a"} | logfmt | ID="ab\"cd" | drop __error__, __error_details__ [1m]))`)
	if !ok {
		b.Fatal("not an ordered metric plan")
	}
	stream := map[string]string{"app": "a"}
	for _, bc := range []struct {
		name, line string
		plan       *orderedJSONMetricPlan
	}{{"plain/hinted", plain, hinted}, {"plain/every_label", plain, &orderedJSONMetricPlan{}},
		{"escaped/hinted", escaped, hinted}, {"escaped/every_label", escaped, &orderedJSONMetricPlan{}}} {
		line := bc.line
		b.Run(bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				labels := map[string]string{"app": "a", "detected_level": "info"}
				_ = bc.plan.parseLogfmt(line, stream, labels, map[string]bool{})
			}
		})
	}
}

// BenchmarkOrderedJSONParse is the evaluator's `| json` stage, which names its keys with the same orderedJSONLabelName.
func BenchmarkOrderedJSONParse(b *testing.B) {
	line := `{"ts":"2026-12-02T14:00:27.605Z","level":"info","msg":"request handled","ID":"0xabc123def4567890","host_id":"h-2","caller":"handler6.go:486","k8s_pod_name":"pod-abc-116","payload":"` + strings.Repeat("cf4b1ca3a2", 50) + `"}`
	plan, ok := compileOrderedJSONMetric(`sum without (app) (count_over_time({app="a"} | json [1m]))`)
	if !ok {
		b.Fatal("not an ordered metric plan")
	}
	stream := map[string]string{"app": "a"}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		labels := map[string]string{"app": "a"}
		_ = plan.parseJSON(line, stream, stream, false, labels, map[string]bool{})
	}
}
