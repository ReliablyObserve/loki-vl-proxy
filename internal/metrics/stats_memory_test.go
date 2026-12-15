package metrics

import (
	"reflect"
	"testing"
)

func TestStatsMemoryOTLP(t *testing.T) {
	m := NewMetrics()
	m.RecordStatsMemorySplit(1, false)
	m.RecordStatsMemorySplit(17, true)
	m.RecordStatsMemorySplit(2, true)
	m.RecordStatsMemorySplit(2, true)
	m.RecordStatsMemorySplit(16, false)
	p := NewOTLPPusher(OTLPConfig{Endpoint: "http://localhost"}, m)
	for _, metric := range p.internalOperationMetrics(123) {
		if metric["name"] != statsMemoryMetric {
			continue
		}
		want := p.sumMetric(statsMemoryMetric, statsMemoryHelp, "",
			p.counterDP(statsMemoryMetric, 2, 123, attr("parts", "2"), attr("outcome", "recovered")),
			p.counterDP(statsMemoryMetric, 1, 123, attr("parts", "16"), attr("outcome", "failed")))
		if !reflect.DeepEqual(metric, want) {
			t.Fatalf("got %v want %v", metric, want)
		}
		return
	}
	t.Fatal("missing memory split counter")
}
