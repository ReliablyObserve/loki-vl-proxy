package proxy

import (
	"context"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"
)

// BenchmarkLabelValuesLookup times a label values lookup under a selector
// with no value for the label, against a VictoriaLogs stand-in, with the
// proxy's field-name cache warm: a declared field (one values read) and a
// field resolved from the stored names (the unscoped names and one values
// read; the two-pass lookup also read the selector's names and the values
// again).
func BenchmarkLabelValuesLookup(b *testing.B) {
	vl := &resolutionVL{streams: []resolutionStream{
		{stream: map[string]string{"app": "api", "k8s.pod.name": "api-1", "host.name": "h1"}},
		{stream: map[string]string{"app": "batch", "service.name": "batch"}},
	}}
	srv := httptest.NewServer(vl)
	defer srv.Close()
	p := newMappingProxy(b, srv.URL, nil, Config{
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
		FieldMappingLabelMode: FieldMappingLabelModeBoth,
		FieldMappings:         []FieldMapping{{VLField: "k8s.pod.name", LokiLabel: "pod"}},
		ExtraLabelFields:      []string{"k8s.pod.name"},
	})
	end := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	params := url.Values{
		"query": {`{app="batch"}`},
		"start": {strconv.FormatInt(end.Add(-5*time.Minute).UnixNano(), 10)},
		"end":   {strconv.FormatInt(end.UnixNano(), 10)},
	}
	for _, label := range []string{"pod", "host_name"} {
		b.Run(label, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := p.fetchPreferredLabelValues(context.Background(), label, params); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
