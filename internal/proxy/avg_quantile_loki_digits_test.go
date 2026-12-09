package proxy

import (
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// avg_over_time and quantile_over_time to Loki's last digit. Loki's avg is a running mean over a window's samples in
// time order (mean += v/n - mean/n) and its quantile interpolates as lower*(1-w) + upper*w; a sum divided by a count,
// or lower + (upper-lower)*w, differ from them in the last places. The answers are held to Loki's engine (test/oracle/
// loki engine, recorded in testdata/loki_engine/avg_quantile_digits.jsonl.gz; LVP_RUN_ORACLES=1 records again) point
// by point, as text: lines a few seconds apart (each 1 s bucket of the bucket merge holds one sample) and instant
// queries. Bursts of lines within one second and instant avg (buckets of several samples, whose sum alone the merge reads) are held
// within 1e-12 of Loki on these values (cancelling values, or values near the float range, differ more): the open
// part of semantics/avg-over-time-loki-mean.

const (
	digitsStart  = int64(1_700_000_000)
	digitsSpan   = int64(600)
	digitsWindow = int64(60)
)

// digitsValue is pod's line i: a seventh, whose sums and means are not exact in a float64; quant takes whole numbers,
// whose interpolation the compiler's fused multiply-add changes on fewer windows (digitsQuantileFused).
func digitsValue(set string, pod, i int) string {
	n := (i*37 + pod*11) % 997
	if set == "quant" {
		return strconv.Itoa(n)
	}
	return strconv.FormatFloat(float64(n)/7, 'f', -1, 64)
}

// digitsLines is a set's lines per pod (ns, value text): every 7 s, or for burst three lines within a second every 5 s.
func digitsLines(set string, pod int) (ts []int64, values []string) {
	from := (digitsStart - digitsWindow - 10) * int64(time.Second)
	to := (digitsStart + digitsSpan) * int64(time.Second)
	offset := int64(pod) * int64(time.Second) / 4
	i := 0
	if set == "burst" {
		for at := from; at <= to; at += 5 * int64(time.Second) {
			for _, in := range []int64{100, 400, 700} {
				ts = append(ts, at+offset/4+in*int64(time.Millisecond))
				values = append(values, digitsValue(set, pod, i))
				i++
			}
		}
		return ts, values
	}
	for at := from + offset; at <= to; at += 7 * int64(time.Second) {
		ts = append(ts, at)
		values = append(values, digitsValue(set, pod, i))
		i++
	}
	return ts, values
}

type digitsCase struct {
	set, id, query string
	instant        bool
}

// held reports an avg whose buckets hold several samples (bursts within a second, and an instant avg, whose one bucket
// is the window): its points are held within 1e-12 of Loki's, not to its text.
func (c digitsCase) held() bool { return c.set == "burst" || c.instant && c.set != "quant" }

// withinRelative reports two values' texts within a relative difference of tol (or the same text).
func withinRelative(a, b string, tol float64) bool {
	if a == b {
		return true
	}
	x, errX := strconv.ParseFloat(a, 64)
	y, errY := strconv.ParseFloat(b, 64)
	if errX != nil || errY != nil || math.IsNaN(x) || math.IsNaN(y) || math.IsInf(x, 0) || math.IsInf(y, 0) {
		return false
	}
	return math.Abs(x-y) <= tol*math.Max(math.Abs(x), math.Abs(y))
}

func digitsCases() []digitsCase {
	unwrap := func(set string) string { return `{app="` + set + `"} | logfmt | unwrap v [1m]` }
	return []digitsCase{
		{"steady", "steady-range", `avg_over_time(` + unwrap("steady") + `)`, false},
		{"steady", "steady-by-pod", `avg_over_time(` + unwrap("steady") + `) by (pod)`, false},
		{"steady", "steady-instant", `avg_over_time(` + unwrap("steady") + `)`, true},
		{"burst", "burst-range", `avg_over_time(` + unwrap("burst") + `)`, false},
		{"burst", "burst-by-pod", `avg_over_time(` + unwrap("burst") + `) by (pod)`, false},
		{"burst", "burst-instant", `avg_over_time(` + unwrap("burst") + `)`, true},
		{"quant", "quant-range", `quantile_over_time(0.9, ` + unwrap("quant") + `)`, false},
		{"quant", "quant-instant", `quantile_over_time(0.9, ` + unwrap("quant") + `)`, true},
	}
}

const digitsPods = 4

// digitsSets are the engine's data sets, one per set of lines with its requests, and the emulator's rows of each.
func digitsSets() ([]oraclerun.EngineDataSet, map[string][]vlemu.Row) {
	var sets []oraclerun.EngineDataSet
	rows := map[string][]vlemu.Row{}
	for _, name := range []string{"steady", "burst", "quant"} {
		var set oraclerun.EngineDataSet
		for pod := 0; pod < digitsPods; pod++ {
			podName := fmt.Sprintf("p%d", pod)
			stream := oraclerun.EngineStream{Labels: map[string]string{"app": name, "pod": podName, "service_name": name, "detected_level": "unknown"}}
			ts, values := digitsLines(name, pod)
			for i := range ts {
				line := "v=" + values[i]
				stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: ts[i], Line: line})
				v, _ := strconv.ParseFloat(values[i], 64)
				rows[name] = append(rows[name], vlemu.Row{TS: ts[i], Stream: `{app="` + name + `",pod="` + podName + `",service_name="` + name + `"}`, Labels: map[string]string{}, Value: v, Msg: line})
			}
			set.Streams = append(set.Streams, stream)
		}
		for _, c := range digitsCases() {
			if c.set != name {
				continue
			}
			step := time.Second
			if c.instant {
				step = 0
			}
			set.Requests = append(set.Requests, lokiMetricRequest(c.id, c.query, digitsStart, digitsStart+digitsSpan, step))
		}
		sets = append(sets, set)
	}
	return sets, rows
}

// digitsWindowValues is pod's values in the window (t-60s, t], t in ms, in time order.
func digitsWindowValues(set string, pod int, tMS int64) []float64 {
	ts, values := digitsLines(set, pod)
	var out []float64
	hi := tMS * int64(time.Millisecond)
	lo := hi - digitsWindow*int64(time.Second)
	for i := range ts {
		if ts[i] > lo && ts[i] <= hi {
			v, _ := strconv.ParseFloat(values[i], 64)
			out = append(out, v)
		}
	}
	return out
}

// digitsQuantileParts are the two ends of the interpolation of quantile phi over values and its weight.
func digitsQuantileParts(values []float64, phi float64) (lower, upper, weight float64, ok bool) {
	if len(values) < 2 {
		return 0, 0, 0, false
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	rank := float64(phi * float64(len(sorted)-1)) // the conversions keep the compiler from fusing these operations
	lo := int(math.Max(0, math.Floor(rank)))
	hi := int(math.Min(float64(len(sorted)-1), float64(lo+1)))
	return sorted[lo], sorted[hi], float64(rank - math.Floor(rank)), true
}

// digitsQuantileFused reports a window whose quantile a fused multiply-add changes: its digits depend on how the
// engine that answered was compiled (arm64 fuses, amd64 does not), so it is not compared. The compiler may fuse the
// interpolation (either product with the sum) and the weight (the rank's product with the subtraction of its floor,
// across statements, as the Go spec allows).
func digitsQuantileFused(values []float64, phi float64) bool {
	lower, upper, w, ok := digitsQuantileParts(values, phi)
	if !ok {
		return false
	}
	interpolate := func(w float64) float64 { return float64(lower*(1-w)) + float64(upper*w) }
	plain := interpolate(w)
	rank := float64(phi * float64(len(values)-1))
	fusedWeight := math.FMA(phi, float64(len(values)-1), -math.Floor(rank))
	for _, weight := range []float64{w, fusedWeight} {
		if interpolate(weight) != plain || math.FMA(upper, weight, float64(lower*(1-weight))) != plain ||
			math.FMA(lower, 1-weight, float64(upper*weight)) != plain {
			return true
		}
	}
	return false
}

// TestAvgAndQuantileMatchLokiDigits: every point of avg_over_time and quantile_over_time(0.9) equals Loki's text, on
// the bucket merge (one sample a bucket) and instant; buckets of several samples within 1e-12 (held). Each check also counts the
// points a sum over a count, or lower + (upper-lower)*w, would have answered otherwise, so the test holds the change.
//
// conformance: semantics/avg-over-time-loki-mean, semantics/quantile-over-time-loki-interpolation
func TestAvgAndQuantileMatchLokiDigits(t *testing.T) {
	sets, rows := digitsSets()
	answers := lokiEngineAnswers(t, "avg_quantile_digits", sets)
	differs := map[string]int{}
	for _, c := range digitsCases() {
		t.Run(c.id, func(t *testing.T) {
			want := answers[c.id]
			if want.Status != http.StatusOK {
				t.Fatalf("recorded Loki answer %d %s", want.Status, want.Error)
			}
			emu := &vlemu.Emulator{T: t, Rows: rows[c.set], Field: "v", Version: "v1.54.0"}
			backend := httptest.NewServer(emu.Handler())
			defer backend.Close()
			cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
			cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
			p, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
				t.Fatal(err)
			}
			path := "/loki/api/v1/query_range?"
			if c.instant {
				path = "/loki/api/v1/query?"
			}
			var req oraclerun.EngineRequest
			for _, set := range sets {
				for _, r := range set.Requests {
					if r.ID == c.id {
						req = r
					}
				}
			}
			res := doCompatProxyRequest(p, path+req.Form, map[string]string{"X-Scope-OrgID": "0"})
			if res.Code != http.StatusOK {
				t.Fatalf("proxy %d: %.300s", res.Code, res.Body.String())
			}
			got, err := decodeLokiSeries(res.Body.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			loki, err := decodeLokiSeries(want.Body)
			if err != nil {
				t.Fatal(err)
			}
			if len(got.Points) != len(loki.Points) {
				t.Fatalf("proxy %d series, Loki %d", len(got.Points), len(loki.Points))
			}
			compared := 0
			for key, points := range loki.Points {
				pod, _ := strconv.Atoi(strings.TrimPrefix(loki.Labels[key]["pod"], "p"))
				gotPoints, ok := got.Points[key]
				if !ok {
					t.Fatalf("no series %s from the proxy", key)
				}
				if len(gotPoints) != len(points) {
					t.Errorf("%s: proxy %d points, Loki %d", key, len(gotPoints), len(points))
				}
				for at, v := range points {
					values := digitsWindowValues(c.set, pod, at)
					if c.set == "quant" && digitsQuantileFused(values, 0.9) {
						continue
					}
					compared++
					if c.held() {
						if !withinRelative(gotPoints[at], v, 1e-12) {
							t.Errorf("%s at %d: proxy %s, Loki %s, more than 1e-12 apart (window %v)", key, at, gotPoints[at], v, values)
						}
						continue
					}
					if gotPoints[at] != v {
						t.Errorf("%s at %d: proxy %s, Loki %s (window %v)", key, at, gotPoints[at], v, values)
					}
					if digitsOtherFormula(c.set, values) != v {
						differs[c.id]++
					}
				}
			}
			t.Logf("%s: %d points compared", c.id, compared)
			if compared == 0 {
				t.Fatal("no point compared")
			}
		})
	}
	// Each case of a range of points has some whose digits the other formula gets wrong.
	for _, c := range digitsCases() {
		if !c.instant && !c.held() && differs[c.id] == 0 {
			t.Errorf("%s: no point where the other formula differs from Loki", c.id)
		}
	}
}

// digitsOtherFormula is a window's value by the formula Loki does not use: the sum over the count, or lower +
// (upper-lower)*w, as text.
func digitsOtherFormula(set string, values []float64) string {
	if set == "quant" {
		lower, upper, w, ok := digitsQuantileParts(values, 0.9)
		if !ok {
			return strconv.FormatFloat(values[0], 'f', -1, 64)
		}
		return strconv.FormatFloat(lower+float64((upper-lower)*w), 'f', -1, 64)
	}
	var sum float64
	for _, v := range values {
		sum += v
	}
	return strconv.FormatFloat(sum/float64(len(values)), 'f', -1, 64)
}

// TestBareWindowQuantileIsQuantileFloat64: the raw evaluator's quantile is quantileFloat64's over the window, the
// interpolation Loki's is (the same expression, so compiled alike), on random windows with infinities and NaN.
//
// conformance: semantics/quantile-over-time-loki-interpolation
func TestBareWindowQuantileIsQuantileFloat64(t *testing.T) {
	rnd := rand.New(rand.NewSource(20261209))
	specials := []float64{math.Inf(1), math.Inf(-1), math.NaN(), 0, math.Copysign(0, -1)}
	for i := 0; i < 2000; i++ {
		n := 1 + rnd.Intn(12)
		window := make([]bareParserMetricSample, n)
		values := make([]float64, n)
		for j := range window {
			v := float64(rnd.Intn(100000)) / 7
			if rnd.Intn(10) == 0 {
				v = specials[rnd.Intn(len(specials))]
			}
			window[j], values[j] = bareParserMetricSample{value: v}, v
		}
		phi := []float64{0, 0.1, 0.5, 0.9, 0.99, 1}[rnd.Intn(6)]
		got := bareParserMetricWindowValue("quantile_over_time", window, bareParserMetricCompatSpec{quantile: phi})
		want := quantileFloat64(values, phi)
		if math.Float64bits(got) != math.Float64bits(want) && !(math.IsNaN(got) && math.IsNaN(want)) {
			t.Fatalf("window %v phi %v: %v, quantileFloat64 %v", values, phi, got, want)
		}
	}
}

// TestLokiMean: the running mean with Loki's infinity rule.
//
// conformance: semantics/avg-over-time-loki-mean
func TestLokiMean(t *testing.T) {
	inf, nan := math.Inf(1), math.NaN()
	for _, c := range []struct {
		values []float64
		want   float64
	}{
		{[]float64{1, 2, 3, 4}, 2.5},
		{[]float64{inf, 1, 2}, inf},
		{[]float64{inf, inf}, inf},
		{[]float64{inf, -inf}, nan},
		{[]float64{1, nan, 2}, nan},
		{[]float64{inf, nan}, nan},
		{[]float64{-inf, 5}, -inf},
	} {
		var m lokiMean
		for _, v := range c.values {
			m.add(v)
		}
		if m.mean != c.want && !(math.IsNaN(m.mean) && math.IsNaN(c.want)) {
			t.Errorf("%v: %v, want %v", c.values, m.mean, c.want)
		}
	}
	// The running mean is not the sum over the count: 11081, 13474, 1580.857142857143 (the stack's own window).
	var m lokiMean
	for _, v := range []float64{11081, 13474, 1580.857142857143} {
		m.add(v)
	}
	if got := strconv.FormatFloat(m.mean, 'f', -1, 64); got != "8711.952380952382" {
		t.Fatalf("mean %s", got)
	}
}
