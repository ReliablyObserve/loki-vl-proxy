package proxy

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// BenchmarkNumericCountingRead is the proxy's work for one request's marked range reads of a numeric filter metric:
// the translation (cached after the first run) with the numeric check, the step-equal read and a bucket read of the
// same base rewritten into their counting form. Base vs head shows the cost of building and admitting the projected
// unpack (numeric_unpack_projection.go).
func BenchmarkNumericCountingRead(b *testing.B) { benchNumericCountingRead(b, false) }

// BenchmarkNumericCountingReadCold is the first request of a query: no translation cached, nothing remembered.
func BenchmarkNumericCountingReadCold(b *testing.B) { benchNumericCountingReadCold(b) }

// BenchmarkNumericCountingReadMemoMiss is BenchmarkNumericCountingRead with the projection memo emptied before every
// request: the cost of a text no request built before (the lowering of the typed stats read, its print and the
// projection).
func BenchmarkNumericCountingReadMemoMiss(b *testing.B) { benchNumericCountingRead(b, true) }

func benchNumericCountingRead(b *testing.B, miss bool) {
	p, err := New(Config{BackendURL: "http://unused", Cache: cache.New(time.Minute, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	const query = `sum by (method) (count_over_time({app="a"} | json | status >= 400 [5m]))`
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		b.Fatal("query must parse")
	}
	probes := unwrapErrorProbes(expr)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if miss {
			b.StopTimer()
			numericProjectionMemo.reset(false)
			b.StartTimer()
		}
		check := &unwrapCheck{probes: probes}
		ctx := context.WithValue(context.Background(), unwrapCheckKey{}, check)
		translated, err := p.translateQueryWithContext(ctx, query)
		if err != nil {
			b.Fatal(err)
		}
		_, base, _ := numericFilterCountingQuery(translated)
		bucket := base + " | stats by (method) " + countRowsAgg
		check.admitStatsRead(base, bucket, []string{"method"})
		for _, q := range []string{translated, bucket} {
			if _, _, _, ok := check.countingStatsQuery("/select/logsql/stats_query_range", url.Values{"query": {q}}); !ok {
				b.Fatal("not rewritten")
			}
		}
	}
}

// BenchmarkNumericCountingReadWindowPhase is the bucket read of a step longer than the range, with a start off the
// step's grid that changes on every request: each request writes a new window phase text, which the memo never
// holds.
func BenchmarkNumericCountingReadWindowPhase(b *testing.B) {
	p, err := New(Config{BackendURL: "http://unused", Cache: cache.New(time.Minute, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	const query = `sum by (method) (count_over_time({app="a"} | json | status >= 400 [5m]))`
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		b.Fatal("query must parse")
	}
	probes := unwrapErrorProbes(expr)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		check := &unwrapCheck{probes: probes}
		ctx := context.WithValue(context.Background(), unwrapCheckKey{}, check)
		translated, err := p.translateQueryWithContext(ctx, query)
		if err != nil {
			b.Fatal(err)
		}
		_, base, _ := numericFilterCountingQuery(translated)
		phased := withWindowPhaseFilter(ctx, base, time.Unix(1700000000, int64(i)*1000+17), 15*time.Minute, 5*time.Minute)
		bucket := phased + " | stats by (method) " + countRowsAgg
		check.admitStatsRead(phased, bucket, []string{"method"})
		if _, _, _, ok := check.countingStatsQuery("/select/logsql/stats_query_range", url.Values{"query": {bucket}}); !ok {
			b.Fatal("not rewritten")
		}
	}
}

func benchNumericCountingReadCold(b *testing.B) {
	p, err := New(Config{BackendURL: "http://unused", Cache: cache.New(time.Minute, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	p.translationCache = nil
	const query = `sum by (method) (count_over_time({app="a"} | json | status >= 400 [5m]))`
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		b.Fatal("query must parse")
	}
	probes := unwrapErrorProbes(expr)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		numericProjectionMemo.reset(true)
		b.StartTimer()
		check := &unwrapCheck{probes: probes}
		ctx := context.WithValue(context.Background(), unwrapCheckKey{}, check)
		translated, err := p.translateQueryWithContext(ctx, query)
		if err != nil {
			b.Fatal(err)
		}
		_, base, _ := numericFilterCountingQuery(translated)
		bucket := base + " | stats by (method) " + countRowsAgg
		check.admitStatsRead(base, bucket, []string{"method"})
		for _, q := range []string{translated, bucket} {
			if _, _, _, ok := check.countingStatsQuery("/select/logsql/stats_query_range", url.Values{"query": {q}}); !ok {
				b.Fatal("not rewritten")
			}
		}
	}
}
