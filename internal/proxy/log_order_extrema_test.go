package proxy

import (
	"encoding/json"
	"testing"
	"time"
)

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricExtremaRejects(t *testing.T) {
	now := time.Unix(1798412405, 0)
	m := orderMetric{from: now, to: now, window: time.Hour, source: "app", value: "test", group: "tag", field: "ms", fn: "first"}
	base := metricExtremaRow{Time: "2026-12-27T23:00:00Z", Stream: `{app="test"}`, ID: "id", G: "Łódź", N: "65", Dup: "1", Invalid: "0", Lo: `{"v":"42"}`, Hi: `{"v":"2"}`}
	encode := func(rows ...metricExtremaRow) []byte {
		var b []byte
		for _, row := range rows {
			line, err := json.Marshal(row)
			if err != nil {
				t.Fatal(err)
			}
			b = append(append(b, line...), '\n')
		}
		return b
	}
	for fn, want := range map[string]float64{"first": 42, "last": 2} {
		m.fn = fn
		got := m.decodeExtrema(encode(base), 65, 64, 256)
		if got == nil || len(got.series) != 1 {
			t.Fatal("valid reduction rejected")
		}
		for _, series := range got.series {
			if series.Samples[0].value != want {
				t.Fatal(fn, series)
			}
		}
	}
	for name, change := range map[string]func(*metricExtremaRow){
		"partial":   func(r *metricExtremaRow) { r.N = "64" },
		"duplicate": func(r *metricExtremaRow) { r.Dup = "2" },
		"invalid":   func(r *metricExtremaRow) { r.Invalid = "1" },
		"source":    func(r *metricExtremaRow) { r.Stream = `{app="other"}` },
		"collision": func(r *metricExtremaRow) { r.Stream = `{app="test",tag="x"}` },
		"boundary":  func(r *metricExtremaRow) { r.Time = now.Add(-time.Hour).UTC().Format(time.RFC3339Nano) },
		"bad first": func(r *metricExtremaRow) { r.Lo = `{"v":"-1"}` },
		"bad last":  func(r *metricExtremaRow) { r.Hi = "{}" },
	} {
		row := base
		change(&row)
		if m.decodeExtrema(encode(row), 65, 64, 256) != nil {
			t.Error(name)
		}
	}
	near := base
	near.Time = "2026-12-27T23:00:00.000000001Z"
	if m.decodeExtrema(encode(base, near), 130, 64, 256) != nil || m.decodeExtrema(encode(base), 65, 64, 1) != nil || m.extremaQuery("*", "seq", 4097, 64) != "" {
		t.Fatal("unsafe reduction")
	}
}
