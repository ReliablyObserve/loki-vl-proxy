package proxy

import (
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// conformance: semantics/metric-sample-precision
func TestMetricSamplePrecisionMatchesLoki(t *testing.T) {
	const start = 1_700_000_000
	stream := oraclerun.EngineStream{Labels: map[string]string{"app": "large", "service_name": "large", "detected_level": "unknown"}}
	var rows []vlemu.Row
	for i, text := range []string{"1152921504606846976", "1e19", "-1e19", "1e300"} {
		ts := int64(start+i*60-1) * int64(time.Second)
		line := "amount=" + text
		stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: ts, Line: line})
		v, err := strconv.ParseFloat(text, 64)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, vlemu.Row{TS: ts, Stream: `{app="large",service_name="large"}`, Labels: map[string]string{}, Value: v, Msg: line})
	}
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{stream}}
	for _, op := range []string{"sum_over_time", "max_over_time"} {
		q := op + `({app="large"} | logfmt a="amount" | unwrap a [1m])`
		set.Requests = append(set.Requests,
			lokiMetricRequest(op, q, start, start+180, time.Minute),
			lokiMetricRequest(op+"-shift", q, start+60, start+240, time.Minute),
			lokiMetricRequest(op+"-instant", q, start, start+180, 0),
		)
	}
	answers := lokiEngineAnswers(t, "metric_sample_precision", []oraclerun.EngineDataSet{set})
	for _, version := range []string{"v1.49.0", "v1.56.0"} {
		for _, lowering := range []bool{false, true} {
			t.Run(version+"/lowering="+strconv.FormatBool(lowering), func(t *testing.T) {
				emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: version, ParsedFieldsOnUnpack: true}
				backend := httptest.NewServer(emu.Handler())
				defer backend.Close()
				p, err := New(Config{
					BackendURL: backend.URL, LogLevel: "error",
					BackendMinVersion: "v1.49.0", BackendVersionCheckTimeout: time.Second,
					LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
					DisableQueryPlanLowering: !lowering,
				})
				if err != nil {
					t.Fatal(err)
				}
				defer closeTestProxy(p)
				if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
					t.Fatal(err)
				}
				for _, r := range set.Requests {
					want := answers[r.ID]
					ref, err := decodeLokiSeries(want.Body)
					if err != nil || want.Status != http.StatusOK || len(ref.Points) != 1 {
						t.Fatalf("%s: Loki %d %s %v", r.ID, want.Status, want.Body, err)
					}
					path := "/loki/api/v1/query_range?"
					if r.Instant {
						path = "/loki/api/v1/query?"
					}
					for attempt := range 2 {
						res := doCompatProxyRequest(p, path+r.Form, map[string]string{"X-Scope-OrgID": "0"})
						got, err := decodeLokiSeries(res.Body.Bytes())
						if err != nil || res.Code != want.Status || !reflect.DeepEqual(got, ref) {
							t.Errorf("%s attempt %d: got %d %s, Loki %d %s (%v)", r.ID, attempt, res.Code, res.Body, want.Status, want.Body, err)
						}
					}
				}
			})
		}
	}
}

// conformance: semantics/metric-sample-precision
func FuzzMetricSamplePrecision(f *testing.F) {
	for _, v := range []float64{0, math.Copysign(0, -1), -1, 0.125, 1<<53 - 1, 1 << 53, 1<<53 + 2, 1 << 60, 1e19, -1e19, 1e300, math.MaxFloat64, math.SmallestNonzeroFloat64, math.Inf(1), math.Inf(-1), math.NaN()} {
		f.Add(v)
	}
	f.Fuzz(func(t *testing.T, v float64) {
		want := strconv.FormatFloat(v, 'f', -1, 64)
		got := formatMetricSampleValue(v)
		b := appendMetricSampleValue([]byte("x"), v)
		if got != want || string(b) != "x"+want {
			t.Fatalf("value %g: string %q, appended %q, want %q", v, got, b, want)
		}
	})
}

// conformance: semantics/metric-sample-precision
func BenchmarkMetricSamplePrecision(b *testing.B) {
	for _, tc := range []struct {
		name  string
		value float64
	}{
		{"positive", 12},
		{"negative", -47},
		{"fraction", 0.125},
		{"large", 1e19},
	} {
		b.Run("text/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = formatMetricSampleValue(tc.value)
			}
		})
		b.Run("append/"+tc.name, func(b *testing.B) {
			buf := make([]byte, 0, 320)
			b.ReportAllocs()
			for b.Loop() {
				_ = appendMetricSampleValue(buf, tc.value)
			}
		})
	}
}
