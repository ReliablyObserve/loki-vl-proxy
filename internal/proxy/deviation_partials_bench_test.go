package proxy

import (
	"strconv"
	"testing"
	"time"
)

// BenchmarkDeviationPartialsAdd gathers the stddev partials of 10,000 series of one group each (a series per line, as
// a chunk of a day reads them): three results a series.
func BenchmarkDeviationPartialsAdd(b *testing.B) {
	keys := make([]string, 10000)
	for i := range keys {
		keys[i] = `{__lvp_p_trace_id="` + strconv.Itoa(i*7919) + `"}`
	}
	values := []byte(`[[1700000000,"1"]]`)
	start := time.Unix(1700000000, 0)
	b.ReportAllocs()
	for b.Loop() {
		d := newDeviationPartials(deviationBucketStats)
		for _, k := range keys {
			group := k + "\xff__lvp_bad=0"
			d.add(k, group, nil, deviationMeanName, values, start, time.Minute)
			d.add(k, group, nil, "__sample_count", values, start, time.Minute)
			d.add(k, group, nil, deviationBucketName, values, start, time.Minute)
		}
	}
}
