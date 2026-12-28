package proxy

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// busyWithoutLineBody is a line read's answer over a window of n distinct lines that each name a series of their own
// (a key whose value differs on every line): one group per line, one bucket each, on a one-minute bucket grid, the
// lines spread over the window as a busy service writes them.
func busyWithoutLineBody(n int, fetchStart time.Time, buckets int) []byte {
	var body strings.Builder
	body.Grow(n * 330)
	body.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
	for g := range n {
		if g > 0 {
			body.WriteByte(',')
		}
		fmt.Fprintf(&body, `{"metric":{"__name__":"c","_stream":"{app=\"payments\",env=\"dev\",pod=\"payments-%d\",service_name=\"payments\"}","level":"info","detected_level":"info","_msg":"level=info msg=\"payment processed\" tx_id=tx-%08x amount=%d.%02d currency=EUR duration_ms=%d status=ok"},"values":[[%d,"1"]]}`,
			g%3, g*2654435761, g%997, g%100, g%250, fetchStart.Unix()+int64(g%buckets)*60)
	}
	body.WriteString(`]}}`)
	return []byte(body.String())
}

// BenchmarkLogfmtIdentityWithoutBusy reads a `sum without (pod) (bytes_rate(... | logfmt [5m]))` leaf over a busy
// service whose every line is a series: the line read's answer read whole and named into series ("lines"), the named
// series folded into the without aggregation's answer ("fold"), and the route past the line ceiling: the answer named
// as it arrives with the sum's groups folded at once and their matrix built ("prefolded"; "lines" and "fold" are
// what it replaces). LVP_BUSY_LINES sets the lines (default 50,000; a day of the A/B stack's busiest service is about
// 520,000).
func BenchmarkLogfmtIdentityWithoutBusy(b *testing.B) {
	n := 50000
	if v, err := strconv.Atoi(os.Getenv("LVP_BUSY_LINES")); err == nil && v > 0 {
		n = v
	}
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 10_000_000})
	if err != nil {
		b.Fatal(err)
	}
	defer closeTestProxy(p)
	ctx := context.Background()
	q := `sum without (pod) (bytes_rate({app="payments"} | logfmt [5m]))`
	spec, _ := p.bareParserMetricSpec(p.labelsFor(ctx), `bytes_over_time({app="payments"} | logfmt [5m])`)
	const buckets = 1440
	fetchStart := time.Unix(1_800_000_000, 0)
	start, end := fetchStart.Add(5*time.Minute), fetchStart.Add(buckets*time.Minute)
	raw := busyWithoutLineBody(n, fetchStart, buckets)
	grid := logfmtIdentityGrid{evalStart: start.UnixNano(), evalEnd: end.UnixNano(), step: int64(time.Minute), rng: int64(5 * time.Minute)}
	name := func() map[string]manualSeriesSamples {
		namer := p.newRootNamer(ctx, nil, spec)
		defer namer.close()
		series, err := logfmtIdentityLineSeriesOf(ctx, namer, logfmtIdentityStage, p.newLogRowLevels(), raw, grid, fetchStart, time.Minute, true, 10_000_000)
		if err != nil || len(series) != n {
			b.Fatalf("%d series, %v", len(series), err)
		}
		return series
	}
	expr, _ := sharedLogQLExpr(q)
	tp := logfmtFlaggedPlan(ctx, expr, false, false)
	leaf, ra := innermostRangeAggregation(expr)
	_, perSecond := countingLeaf(tp, ra, leaf.String())
	b.Logf("line read %d bytes, %d lines", len(raw), n)
	b.Run("lines", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			name()
		}
	})
	series := name()
	b.Run("fold", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			body, err := buildHitsRangeMetricMatrixStreamed("bytes_over_time", series, start, end, time.Minute, 5*time.Minute, 4<<30,
				&matrixFold{levels: []foldLevel{foldLevelOf(tp.aggs[0])}, divide: perSecond}, nil, context.Background())
			if err != nil || len(body) == 0 {
				b.Fatalf("%d bytes, %v", len(body), err)
			}
		}
	})
	level := foldLevelOf(tp.aggs[0])
	b.Run("prefolded", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			namer := p.newRootNamer(ctx, nil, spec)
			series, err := logfmtIdentityLineSeriesRead(ctx, namer, logfmtIdentityStage, p.newLogRowLevels(), bytes.NewReader(raw), grid, fetchStart, time.Minute, true, 10_000_000, 64<<20, &level, true)
			namer.close()
			if err != nil {
				b.Fatal(err)
			}
			body, err := buildHitsRangeMetricMatrixStreamed("bytes_rate", series, start, end, time.Minute, 5*time.Minute, 4<<30, nil, nil, context.Background())
			if err != nil || len(body) == 0 {
				b.Fatalf("%d bytes, %v", len(body), err)
			}
		}
	})
}
