package proxy

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// splitRowsFront serves VictoriaLogs' /metrics and stream listing for a split decision in front of the rows backend,
// and counts the raw reads running at once.
type splitRowsFront struct {
	url            string
	metrics        atomic.Pointer[string]
	streams        atomic.Int32
	inFlight, peak atomic.Int32
}

func newSplitRowsFront(t *testing.T, backend string) *splitRowsFront {
	t.Helper()
	target, err := url.Parse(backend)
	if err != nil {
		t.Fatal(err)
	}
	rp := httputil.NewSingleHostReverseProxy(target)
	f := &splitRowsFront{}
	f.set(1, idleSelectGauges)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			fmt.Fprint(w, *f.metrics.Load())
			return
		case "/select/logsql/streams":
			values := make([]string, f.streams.Load())
			for i := range values {
				values[i] = fmt.Sprintf(`{"value":"{app=\"a\",pod=\"p%d\"}","hits":1}`, i)
			}
			fmt.Fprintf(w, `{"values":[%s]}`, strings.Join(values, ","))
			return
		case "/select/logsql/query":
			n := f.inFlight.Add(1)
			for old := f.peak.Load(); n > old && !f.peak.CompareAndSwap(old, n); old = f.peak.Load() {
			}
			time.Sleep(5 * time.Millisecond)
			defer f.inFlight.Add(-1)
		}
		rp.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	f.url = srv.URL
	return f
}

func (f *splitRowsFront) set(streams int32, metrics string) {
	f.streams.Store(streams)
	f.metrics.Store(&metrics)
}

// newSplitRowsProxy is newRestrictionProxy with the read-slot gating of a split read: parts as
// -backend-stats-split-max-parts, the metadata-scan limiter on, one heavy-query slot.
func newSplitRowsProxy(t *testing.T, backend string, parts int) *Proxy {
	t.Helper()
	p, err := New(Config{
		BackendURL: backend, Cache: cache.NewDisabled(), LogLevel: "error", BackendCompression: "gzip",
		MetadataInventoryParallelism: -1, BackendStatsSplitMaxParts: parts, BackendHeavyQueryMinRange: 30 * time.Minute,
		BackendMaxConcurrentHeavyQueries: 1, BackendHeavyQueryQueueWait: 200 * time.Millisecond,
		BackendMaxConcurrentMetadataScans: DefaultBackendMaxConcurrentMetadataScans,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.storeBackendVersion("v1.50.0", "v1.50.0")
	p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
	return p
}

// TestOrderedJSONGridRowsSplitMatchOneRead: a raw-row grid read over at least an hour from a selector of few streams,
// with VictoriaLogs' read slots free, is read in -backend-stats-split-max-parts time parts side by side from the start
// (ordered_json_rows_split.go), and answers byte for byte what one read answers, and what main's one read with a sample
// per row answers: mixed parsers, grouped and ungrouped, every function, rows on steps and at one nanosecond, and Loki's
// pipeline error without the drop. A short window, a selector of many streams, other clients' selects and another split
// read of the replica keep one read. The one read is held to Loki by the recorded differentials
// (TestParsedKeyParsersMatchLoki, TestMixedParserForwardOrderSumsMatchLoki).
// conformance: semantics/bounded-raw-row-evaluator, semantics/two-parsers-keep-one
func TestOrderedJSONGridRowsSplitMatchOneRead(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	rows := mixedParserGridRows(s0, 3000, rand.New(rand.NewSource(1937)))
	for i := range rows {
		// Stretch the 7 minutes of rows over 140: rows on steps stay on steps, rows at one nanosecond stay together.
		rows[i].ts = s0.Add(rows[i].ts.Sub(s0) * 20)
	}
	start, end := s0.Add(10*time.Minute), s0.Add(140*time.Minute)
	b := newRestrictionBackend(t, rows)
	front := newSplitRowsFront(t, b.url)
	answer := func(p *Proxy, plan *orderedJSONMetricPlan, perRow bool) ([]byte, error) {
		var series map[string]manualSeriesSamples
		var err error
		if perRow {
			series, err = fullReadSeries(t, p, plan, start, end, time.Minute)
		} else {
			series, err = p.collectOrderedJSONMetric(context.Background(), plan, start, end, time.Minute)
		}
		if err != nil {
			return nil, err
		}
		return buildOrderedJSONMetric(context.Background(), plan, series, start, end, time.Minute, true, 1<<30)
	}
	one := newSplitRowsProxy(t, front.url, 1)
	split := newSplitRowsProxy(t, front.url, 4)
	drop := ` | drop __error__, __error_details__`
	for _, query := range []string{
		`sum by (k8s_pod_name) (count_over_time({app="a"} | json | logfmt` + drop + ` [1m]))`,
		`sum by (host_id) (count_over_time({app="a"} | json | logfmt` + drop + ` | host_id!="" [1m]))`,
		`sum by (host_id) (count_over_time({app="a"} | logfmt | json` + drop + ` | host_id!="" [1m]))`,
		`sum(count_over_time({app="a"} | json | logfmt` + drop + ` | caller!="" [1m]))`,
		`sum by (k8s_pod_name) (rate({app="a"} | json | logfmt` + drop + ` [90s]))`,
		`sum by (k8s_pod_name, level) (bytes_over_time({app="a"} | json | logfmt` + drop + ` [45s]))`,
		`sum by (host_id) (bytes_rate({app="a"} | logfmt | json` + drop + ` | host_id="h3" [2m]))`,
	} {
		plan, ok := compileOrderedJSONMetric(query)
		if !ok || plan.projectedLabel != "" {
			t.Fatalf("not a grid plan: %s", query)
		}
		b.reset()
		want, wantErr := answer(one, plan, true)
		if wantErr != nil || b.rawReads != 1 || len(want) < 100 {
			t.Fatalf("%s per row: %v, %d reads, %.200s", query, wantErr, b.rawReads, want)
		}
		b.reset()
		if got, err := answer(one, plan, false); err != nil || b.rawReads != 1 || !bytes.Equal(got, want) {
			t.Fatalf("%s one read: %v, %d reads\ngot  %.300s\nwant %.300s", query, err, b.rawReads, got, want)
		}
		b.reset()
		front.peak.Store(0)
		got, err := answer(split, plan, false)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s split: %v\ngot  %.300s\nwant %.300s", query, err, got, want)
		}
		if b.rawReads != 4 || front.peak.Load() < 2 {
			t.Fatalf("%s split: %d raw reads, peak %d at once, want 4 side by side", query, b.rawReads, front.peak.Load())
		}
		if split.statsSplitActive.Load() {
			t.Fatalf("%s: split mark left set", query)
		}
		if inUse, _ := split.heavyQueryLimiter.stats(); inUse != 0 {
			t.Fatalf("%s: %d heavy slots held after the read", query, inUse)
		}
	}
	// Without the drop the cut JSON lines answer Loki's pipeline error: the same error from one read and from parts.
	plan, _ := compileOrderedJSONMetric(`sum by (k8s_pod_name) (count_over_time({app="a"} | json | logfmt [1m]))`)
	_, wantErr := answer(one, plan, true)
	if wantErr == nil || !strings.Contains(wantErr.Error(), "JSONParserErr") {
		t.Fatalf("one read: %v, want the pipeline error", wantErr)
	}
	if _, err := answer(split, plan, false); err == nil || err.Error() != wantErr.Error() {
		t.Fatalf("split: %v, want %v", err, wantErr)
	}

	// Each of these keeps one read (a fresh backend: the parts the failed read cancelled may still reach the first).
	b = newRestrictionBackend(t, rows)
	front = newSplitRowsFront(t, b.url)
	plan, _ = compileOrderedJSONMetric(`sum by (k8s_pod_name) (count_over_time({app="a"} | json | logfmt` + drop + ` [1m]))`)
	for _, tc := range []struct {
		name  string
		setup func(p *Proxy)
		start time.Time
	}{
		{name: "short window", start: end.Add(-50 * time.Minute)},
		{name: "many streams", setup: func(*Proxy) { front.set(presenceSplitFewStreams, idleSelectGauges) }},
		{name: "other clients select", setup: func(*Proxy) { front.set(1, "vl_concurrent_select_current 3\nvl_concurrent_select_capacity 16\n") }},
		{name: "no select gauges", setup: func(*Proxy) { front.set(1, "process_resident_memory_bytes 1\n") }},
		{name: "split in flight", setup: func(p *Proxy) { p.statsSplitActive.Store(true) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			front.set(1, idleSelectGauges)
			p := newSplitRowsProxy(t, front.url, 4)
			if tc.setup != nil {
				tc.setup(p)
			}
			from := start
			if !tc.start.IsZero() {
				from = tc.start
			}
			b.reset()
			series, err := p.collectOrderedJSONMetric(context.Background(), plan, from, end, time.Minute)
			if err != nil || len(series) == 0 {
				t.Fatalf("%v, %d series", err, len(series))
			}
			if b.rawReads != 1 {
				t.Fatalf("%d raw reads, want one", b.rawReads)
			}
		})
	}

	// A read an exact filter restricts (ordered_json_value_restriction.go) holds only the rows the filter lets through:
	// one read with idle slots too, answering what one read answers.
	t.Run("restricted read", func(t *testing.T) {
		front.set(1, idleSelectGauges)
		restricted, ok := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | logfmt | drop __error__, __error_details__ | host_id="h3" [1m]))`)
		if !ok {
			t.Fatal("not an ordered plan")
		}
		p := newSplitRowsProxy(t, front.url, 4)
		if p.parsedValueRestriction(p.labelsFor(context.Background()), restricted) == nil {
			t.Fatal("the exact filter does not restrict the read")
		}
		b.reset()
		want, err := answer(newSplitRowsProxy(t, front.url, 1), restricted, false)
		if err != nil || len(want) < 50 {
			t.Fatalf("one read: %v, %.200s", err, want)
		}
		b.reset()
		got, err := answer(p, restricted, false)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%v\ngot  %.300s\nwant %.300s", err, got, want)
		}
		if b.rawReads != 1 {
			t.Fatalf("%d raw reads, want one", b.rawReads)
		}
	})
}
