package proxy

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// lineStreamFixture is a proxy, a sum without's leaf over a busy service's line read and the answer's grid.
type lineStreamFixture struct {
	p          *Proxy
	spec       bareParserMetricCompatSpec
	tp         *templatePipelinePlan
	perSecond  float64
	fetchStart time.Time
	start, end time.Time
	grid       logfmtIdentityGrid
}

func newLineStreamFixture(t testing.TB) *lineStreamFixture {
	t.Helper()
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 1_000_000})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeTestProxy(p) })
	ctx := context.Background()
	spec, _ := p.bareParserMetricSpec(p.labelsFor(ctx), `bytes_over_time({app="payments"} | logfmt [5m])`)
	expr, _ := sharedLogQLExpr(`sum without (pod) (bytes_rate({app="payments"} | logfmt [5m]))`)
	tp := logfmtFlaggedPlan(ctx, expr, false, false)
	leaf, ra := innermostRangeAggregation(expr)
	_, perSecond := countingLeaf(tp, ra, leaf.String())
	fetchStart := time.Unix(1_800_000_000, 0)
	start, end := fetchStart.Add(5*time.Minute), fetchStart.Add(60*time.Minute)
	return &lineStreamFixture{p: p, spec: spec, tp: tp, perSecond: perSecond, fetchStart: fetchStart, start: start, end: end,
		grid: logfmtIdentityGrid{evalStart: start.UnixNano(), evalEnd: end.UnixNano(), step: int64(time.Minute), rng: int64(5 * time.Minute)}}
}

// whole names the line read read whole (logfmtIdentityLineSeriesOf).
func (f *lineStreamFixture) whole(t testing.TB, body []byte) (map[string]manualSeriesSamples, error) {
	t.Helper()
	ctx := context.Background()
	namer := f.p.newRootNamer(ctx, nil, f.spec)
	defer namer.close()
	return logfmtIdentityLineSeriesOf(ctx, namer, logfmtIdentityStage, f.p.newLogRowLevels(), body, f.grid, f.fetchStart, time.Minute, true, 1_000_000)
}

// streamed names it as it arrives from r, folding the sum's groups when prefold is set.
func (f *lineStreamFixture) streamed(t testing.TB, r *bytes.Reader, maxBytes int, prefold bool, oneByte bool) (map[string]manualSeriesSamples, error) {
	t.Helper()
	ctx := context.Background()
	namer := f.p.newRootNamer(ctx, nil, f.spec)
	defer namer.close()
	var level *foldLevel
	if prefold {
		l := foldLevelOf(f.tp.aggs[0])
		level = &l
	}
	var in io.Reader = r
	if oneByte {
		in = iotest.OneByteReader(r)
	}
	return logfmtIdentityLineSeriesRead(ctx, namer, logfmtIdentityStage, f.p.newLogRowLevels(), in, f.grid, f.fetchStart, time.Minute, true, 1_000_000, maxBytes, level, level != nil)
}

// answer is the leaf's matrix of series, or the sum's when folded (the leaf's series folded as the answer folds them).
func (f *lineStreamFixture) answer(t testing.TB, series map[string]manualSeriesSamples, fold bool) []byte {
	t.Helper()
	var mf *matrixFold
	fn := "bytes_rate"
	if fold {
		mf, fn = &matrixFold{levels: []foldLevel{foldLevelOf(f.tp.aggs[0])}, divide: f.perSecond}, "bytes_over_time"
	}
	body, err := buildHitsRangeMetricMatrixStreamed(fn, series, f.start, f.end, time.Minute, 5*time.Minute, 1<<30, mf, nil, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// podsLineBody is a line read of n lines, each written by three pods (a group per pod and line): without the pod, three
// groups are one series.
func podsLineBody(n int, fetchStart time.Time, buckets int) []byte {
	var body strings.Builder
	body.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
	for g := range 3 * n {
		if g > 0 {
			body.WriteByte(',')
		}
		fmt.Fprintf(&body, `{"metric":{"__name__":"c","_stream":"{app=\"payments\",pod=\"payments-%d\",service_name=\"payments\"}","level":"info","detected_level":"info","_msg":"level=info msg=\"payment processed\" tx_id=tx-%d amount=%d.5"},"values":[[%d,"%d"],[%d,"1"]]}`,
			g%3, g/3, (g/3)%97, fetchStart.Unix()+int64(g%buckets)*60, 1+g%5, fetchStart.Unix()+int64((g+7)%buckets)*60)
	}
	body.WriteString(`]}}`)
	return []byte(body.String())
}

// sortedKeysBody is body with its keys in sorted order, as a recording's canonical answer holds them.
func sortedKeysBody(body []byte) []byte {
	inner := bytes.TrimSuffix(bytes.TrimPrefix(body, []byte(`{"status":"success","data":`)), []byte(`}`))
	return append(append([]byte(`{"data":`), inner...), []byte(`,"status":"success"}`)...)
}

// A line read named as its bytes arrive is the line read named whole: in VictoriaLogs' key order and in sorted order,
// a byte at a time or in larger reads, within and past the buffered bound, and a sum's groups folded as the lines are
// named give the answer the sum's fold gives over the lines' own series.
//
// conformance: semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityLineSeriesReadMatchesTheWholeRead(t *testing.T) {
	f := newLineStreamFixture(t)
	raw := podsLineBody(200, f.fetchStart, 60)
	want, err := f.whole(t, raw)
	if err != nil || len(want) != 600 {
		t.Fatalf("%d series, %v", len(want), err)
	}
	leaf, sum := f.answer(t, want, false), f.answer(t, want, true)
	for _, body := range [][]byte{raw, sortedKeysBody(raw)} {
		for _, maxBytes := range []int{len(raw) * 2, len(raw) / 3, 1} {
			for _, oneByte := range []bool{false, true} {
				got, err := f.streamed(t, bytes.NewReader(body), maxBytes, false, oneByte)
				if err != nil {
					t.Fatalf("bound %d, one byte %v: %v", maxBytes, oneByte, err)
				}
				if a := f.answer(t, got, false); !bytes.Equal(a, leaf) {
					t.Fatalf("bound %d, one byte %v: the leaf differs from the whole read's:\n%.300s\n%.300s", maxBytes, oneByte, a, leaf)
				}
				folded, err := f.streamed(t, bytes.NewReader(body), maxBytes, true, oneByte)
				if err != nil {
					t.Fatalf("prefold, bound %d: %v", maxBytes, err)
				}
				if len(folded) != len(got)/3 {
					t.Fatalf("prefold kept %d series of %d: want the sum's groups", len(folded), len(got))
				}
				if a := f.answer(t, folded, false); !bytes.Equal(a, sum) {
					t.Fatalf("prefold, bound %d, one byte %v: the sum differs from the fold's:\n%.300s\n%.300s", maxBytes, oneByte, a, sum)
				}
			}
		}
	}
}

// An answer that is not a stats_query_range matrix of objects, or that ends early, is an error; one opened otherwise
// (a failure's status) is read whole within the bound as before.
func TestLogfmtIdentityLineSeriesReadRejectsOtherAnswers(t *testing.T) {
	f := newLineStreamFixture(t)
	raw := string(busyWithoutLineBody(3, f.fetchStart, 60))
	item := raw[strings.Index(raw, `[{`)+1 : strings.Index(raw, `},{`)+1]
	for name, body := range map[string]string{
		"truncated":       raw[:len(raw)-40],
		"no closing":      strings.TrimSuffix(raw, `}}`),
		"trailing":        raw + `{}`,
		"not an object":   `{"status":"success","data":{"resultType":"matrix","result":[1]}}`,
		"no comma":        `{"status":"success","data":{"resultType":"matrix","result":[` + item + item + `]}}`,
		"failure":         `{"status":"error","errorType":"bad_data","error":"x"}`,
		"other closing":   `{"status":"success","data":{"resultType":"matrix","result":[` + item + `]},"status":"success"}`,
		"unclosed string": `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"_msg":"a}]}}`,
		"empty":           ``,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := f.streamed(t, bytes.NewReader([]byte(body)), 1<<20, false, false); err == nil {
				t.Fatalf("%s: no error", body)
			}
		})
	}
	if got, err := f.streamed(t, bytes.NewReader([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`)), 1<<20, false, false); err != nil || len(got) != 0 {
		t.Fatalf("an empty answer: %d series, %v", len(got), err)
	}
}

// FuzzLineReadScanner holds the streamed read to the whole read: on any answer, both fail or both name the same leaf,
// whatever the bound, and neither panics.
func FuzzLineReadScanner(f *testing.F) {
	fx := newLineStreamFixture(f)
	raw := busyWithoutLineBody(3, fx.fetchStart, 60)
	f.Add(raw, 64)
	f.Add(sortedKeysBody(raw), 1)
	f.Add([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"_msg":"a=\"}\\\"{"},"values":[]}]}}`), 8)
	f.Add([]byte(`{"status":"success","data":{"resultType":"matrix","result":[`), 1)
	f.Fuzz(func(t *testing.T, body []byte, maxBytes int) {
		if maxBytes <= 0 || maxBytes > 1<<20 || len(body) > 1<<16 {
			return
		}
		whole, werr := fx.whole(t, body)
		got, err := fx.streamed(t, bytes.NewReader(body), max(maxBytes, len(body)+1), false, false)
		if (err == nil) != (werr == nil) && err == nil {
			t.Fatalf("the streamed read named %d series where the whole read failed: %v", len(got), werr)
		}
		if err == nil && werr == nil && !bytes.Equal(fx.answer(t, got, false), fx.answer(t, whole, false)) {
			t.Fatal("the streamed read differs from the whole read")
		}
		_, _ = fx.streamed(t, bytes.NewReader(body), maxBytes, true, true)
	})
}
