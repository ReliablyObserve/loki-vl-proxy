package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// conformance: semantics/bounded-raw-row-evaluator
func TestSplitTimeSpan(t *testing.T) {
	for _, tc := range []struct {
		s    timeSpan
		n    int64
		want []timeSpan
	}{
		{timeSpan{0, 99}, 4, []timeSpan{{0, 24}, {25, 49}, {50, 74}, {75, 99}}},
		{timeSpan{0, 100}, 4, []timeSpan{{0, 25}, {26, 51}, {52, 77}, {78, 100}}},
		{timeSpan{10, 12}, 4, []timeSpan{{10, 10}, {11, 11}, {12, 12}}},
		{timeSpan{5, 5}, 4, nil},
		{timeSpan{0, 9}, 1, nil},
		{timeSpan{math.MinInt64, math.MaxInt64}, 2, []timeSpan{{math.MinInt64, -1}, {0, math.MaxInt64}}},
		{timeSpan{math.MaxInt64 - 2, math.MaxInt64}, 4, []timeSpan{{math.MaxInt64 - 2, math.MaxInt64 - 2}, {math.MaxInt64 - 1, math.MaxInt64 - 1}, {math.MaxInt64, math.MaxInt64}}},
	} {
		if got := splitTimeSpan(tc.s, tc.n); fmt.Sprint(got) != fmt.Sprint(tc.want) {
			t.Errorf("splitTimeSpan(%v, %d) = %v, want %v", tc.s, tc.n, got, tc.want)
		}
	}
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 2000; i++ {
		first := r.Int63n(1<<40) - 1<<39
		s := timeSpan{first, first + r.Int63n(1<<20)}
		n := int64(2 + r.Intn(9))
		parts := splitTimeSpan(s, n)
		if s.last == s.first {
			if parts != nil {
				t.Fatalf("%v split into %v", s, parts)
			}
			continue
		}
		if len(parts) < 2 || int64(len(parts)) > n || parts[0].first != s.first || parts[len(parts)-1].last != s.last {
			t.Fatalf("%v by %d: %v", s, n, parts)
		}
		for j := 1; j < len(parts); j++ {
			if parts[j].first != parts[j-1].last+1 || parts[j].last < parts[j].first {
				t.Fatalf("%v by %d: parts %v do not tile it", s, n, parts)
			}
		}
	}
}

// timeChunks hands every result to add in span order, splits a span whose read is over and reads its parts in its
// turn, runs no more than readers reads at once over every level, and holds no more than readers results per level.
// conformance: semantics/bounded-raw-row-evaluator
func TestTimeChunksReadsInOrderWithinBounds(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		r := rand.New(rand.NewSource(seed))
		var mu sync.Mutex
		delays := map[timeSpan]time.Duration{}
		delay := func(s timeSpan) time.Duration {
			mu.Lock()
			defer mu.Unlock()
			if d, ok := delays[s]; ok {
				return d
			}
			d := time.Duration(r.Intn(300)) * time.Microsecond
			delays[s] = d
			return d
		}
		readers := 1 + int(seed%4)
		var inFlight, most atomic.Int64
		// A span is over while it holds more than 37 units.
		c := timeChunks[timeSpan]{
			readers: readers,
			read: func(ctx context.Context, s timeSpan) (timeSpan, bool, error) {
				n := inFlight.Add(1)
				for {
					m := most.Load()
					if n <= m || most.CompareAndSwap(m, n) {
						break
					}
				}
				time.Sleep(delay(s))
				inFlight.Add(-1)
				return s, s.last-s.first >= 37, nil
			},
			split: func(_ context.Context, s timeSpan, _ timeSpan) []timeSpan { return splitTimeSpan(s, 3) },
		}
		var added []timeSpan
		c.add = func(s timeSpan, v timeSpan) error {
			if s != v {
				t.Fatalf("add(%v) got the result of %v", s, v)
			}
			added = append(added, s)
			return nil
		}
		spans := splitTimeSpan(timeSpan{0, 999}, 7)
		if err := c.run(context.Background(), spans); err != nil {
			t.Fatal(err)
		}
		if most.Load() > int64(readers) {
			t.Fatalf("readers %d, %d reads at once", readers, most.Load())
		}
		if added[0].first != 0 || added[len(added)-1].last != 999 {
			t.Fatalf("added %v", added)
		}
		for i, s := range added {
			if s.last-s.first >= 37 {
				t.Fatalf("an over span %v was added", s)
			}
			if i > 0 && s.first != added[i-1].last+1 {
				t.Fatalf("added out of order: %v", added)
			}
		}
	}
}

// The first error ends the read: an add error, or the read error of a span that cannot be split (an over span of one
// unit keeps its read's error). run returns only after every read it started has ended.
// conformance: semantics/bounded-raw-row-evaluator
func TestTimeChunksStopsOnFirstError(t *testing.T) {
	stop := errors.New("stop")
	over := errors.New("over its bound")
	for _, tc := range []struct {
		name string
		read func(timeSpan) (bool, error)
		add  func(timeSpan) error
		want error
	}{
		{"add", func(timeSpan) (bool, error) { return false, nil }, func(s timeSpan) error {
			if s.first >= 500 {
				return stop
			}
			return nil
		}, stop},
		{"unsplittable", func(s timeSpan) (bool, error) {
			if s.first <= 333 && 333 <= s.last {
				return true, over
			}
			return false, nil
		}, func(timeSpan) error { return nil }, over},
		{"read", func(s timeSpan) (bool, error) {
			if s.first <= 700 && 700 <= s.last {
				return false, stop
			}
			return false, nil
		}, func(timeSpan) error { return nil }, stop},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var running atomic.Int64
			c := timeChunks[struct{}]{
				readers: 3,
				read: func(ctx context.Context, s timeSpan) (struct{}, bool, error) {
					running.Add(1)
					defer running.Add(-1)
					select {
					case <-ctx.Done():
						return struct{}{}, false, ctx.Err()
					case <-time.After(time.Duration(s.first%5) * 100 * time.Microsecond):
					}
					o, err := tc.read(s)
					return struct{}{}, o, err
				},
				split: func(_ context.Context, s timeSpan, _ struct{}) []timeSpan { return splitTimeSpan(s, 4) },
				add:   func(s timeSpan, _ struct{}) error { return tc.add(s) },
			}
			err := c.run(context.Background(), splitTimeSpan(timeSpan{0, 999}, 50))
			if !errors.Is(err, tc.want) {
				t.Fatalf("err %v, want %v", err, tc.want)
			}
			if n := running.Load(); n != 0 {
				t.Fatalf("%d reads still running after run returned", n)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := timeChunks[int]{readers: 2, read: func(context.Context, timeSpan) (int, bool, error) { return 0, false, nil },
		split: func(context.Context, timeSpan, int) []timeSpan { return nil }, add: func(timeSpan, int) error { return nil }}
	if err := c.run(ctx, []timeSpan{{0, 1}, {2, 3}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
	if err := c.run(context.Background(), nil); err != nil {
		t.Fatalf("no spans: %v", err)
	}
}

// gridMembers is the evaluations of g that count a row at ts.
func gridMembers(g *orderedJSONSampleGrid, ts int64) []int64 {
	var evals []int64
	for e, ok := g.start, true; ok && e <= g.end; e, ok = addNs(e, g.step) {
		if from, fine := addNs(e, -g.window); (!fine || from < ts) && ts <= e {
			evals = append(evals, e)
		}
	}
	return evals
}

// A row's canonical timestamp is counted by exactly the evaluations that count the row.
// conformance: semantics/bounded-raw-row-evaluator
func TestOrderedJSONSampleGridCanonicalKeepsEvaluations(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	for i := 0; i < 3000; i++ {
		step := int64(1 + r.Intn(50))
		g := &orderedJSONSampleGrid{start: r.Int63n(1000) - 500, step: step, window: int64(1 + r.Intn(200))}
		g.end = g.start + step*int64(r.Intn(12))
		ts := g.start - g.window - 5 + r.Int63n(g.end-g.start+g.window+10)
		c := g.canonical(ts)
		if c < ts {
			t.Fatalf("%+v: canonical(%d) = %d is earlier", g, ts, c)
		}
		if want, got := gridMembers(g, ts), gridMembers(g, c); fmt.Sprint(want) != fmt.Sprint(got) {
			t.Fatalf("%+v: ts %d counted at %v, canonical %d at %v", g, ts, want, c, got)
		}
	}
	// Past int64 the row keeps its timestamp.
	g := &orderedJSONSampleGrid{start: math.MaxInt64 - 10, end: math.MaxInt64 - 10, step: 100, window: 5}
	if c := g.canonical(math.MaxInt64 - 1); gridMembers(g, c) != nil && c != math.MaxInt64-1 {
		t.Fatalf("canonical %d", c)
	}
	if got := newOrderedJSONSampleGrid(time.Unix(10, 0), time.Unix(5, 0), time.Second, time.Second); got != nil {
		t.Fatalf("an empty grid %+v", got)
	}
}

func FuzzOrderedJSONSampleGrid(f *testing.F) {
	f.Add(int64(0), int64(60), int64(300), uint8(10), int64(125))
	f.Add(int64(-7), int64(7), int64(3), uint8(3), int64(-10))
	f.Add(int64(math.MaxInt64-100), int64(30), int64(45), uint8(2), int64(math.MaxInt64-60))
	f.Add(int64(math.MinInt64+5), int64(30), int64(45), uint8(2), int64(math.MinInt64+1))
	f.Fuzz(func(t *testing.T, start, step, window int64, steps uint8, ts int64) {
		if step <= 0 || window <= 0 {
			return
		}
		end, ok := addNs(start, step*int64(steps%16))
		if !ok || step > 1<<40 || window > 1<<40 {
			return
		}
		g := &orderedJSONSampleGrid{start: start, end: end, step: step, window: window}
		c := g.canonical(ts)
		if c < ts {
			t.Fatalf("canonical(%d) = %d is earlier", ts, c)
		}
		for e, n := start, 0; n <= int(steps%16); n++ {
			from, ok := addNs(e, -window)
			counts := func(x int64) bool { return (!ok || from < x) && x <= e }
			if counts(ts) != counts(c) {
				t.Fatalf("%+v: eval %d counts ts %d %v, canonical %d %v", g, e, ts, counts(ts), c, counts(c))
			}
			if e, ok = addNs(e, step); !ok {
				break
			}
		}
	})
}

// Samples added on a grid, compacted as they grow, build the answer the per-row samples build: for every function,
// range and step, with rows on the grid's points, and in any order.
// conformance: semantics/bounded-raw-row-evaluator
func TestOrderedJSONGridSamplesBuildPerRowAnswer(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	for i := 0; i < 300; i++ {
		step := time.Duration(1+r.Intn(5)) * 15 * time.Second
		window := time.Duration(1+r.Intn(12)) * 10 * time.Second
		start := time.Unix(1700000000+int64(r.Intn(100)), 0)
		end := start.Add(step * time.Duration(r.Intn(40)))
		plan := &orderedJSONMetricPlan{function: []string{"count_over_time", "rate", "bytes_over_time", "bytes_rate"}[i%4], window: window}
		g := newOrderedJSONSampleGrid(start, end, step, window)
		perRow, onGrid := map[string]manualSeriesSamples{}, map[string]manualSeriesSamples{}
		for n := r.Intn(3000); n > 0; n-- {
			key := "s" + strconv.Itoa(r.Intn(3))
			ts := start.Add(-window).UnixNano() + r.Int63n(end.Sub(start.Add(-window)).Nanoseconds()+1)
			if r.Intn(5) == 0 { // a grid point, or one less range
				ts = start.Add(step*time.Duration(r.Intn(40)) - window*time.Duration(r.Intn(2))).UnixNano()
			}
			if !orderedJSONSampleVisible(ts, start.UnixNano(), end.UnixNano(), int64(step), int64(window)) {
				continue
			}
			value := float64(r.Intn(4)) // bytes of a line: a zero-byte line is a present sample
			a, b := perRow[key], onGrid[key]
			a.Metric, b.Metric = map[string]string{"k": key}, map[string]string{"k": key}
			a.Samples = append(a.Samples, rangeMetricSample{ts: ts, value: value})
			b.Samples = appendGridSample(b.Samples, rangeMetricSample{ts: g.canonical(ts), value: value})
			perRow[key], onGrid[key] = a, b
		}
		for key, s := range onGrid {
			if len(s.Samples) > 2*int(end.Sub(start)/step+2)*2+orderedJSONGridCompactMin {
				t.Fatalf("series %s holds %d samples on %d steps", key, len(s.Samples), end.Sub(start)/step+1)
			}
		}
		want, err := buildOrderedJSONMetric(context.Background(), plan, perRow, start, end, step, true, 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		got, err := buildOrderedJSONMetric(context.Background(), plan, onGrid, start, end, step, true, 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s [%s] step %s: grid %s\nper row %s", plan.function, window, step, got, want)
		}
	}
}

// The raw rows read in time chunks answer what one read answers: over random rows (several at one nanosecond, rows
// on the chunks' edges), random decoded-body caps that split the window at random points, and every function.
// conformance: semantics/bounded-raw-row-evaluator
func TestOrderedJSONGridRowsMatchOneRead(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(7*time.Minute)
	r := rand.New(rand.NewSource(5))
	rows := restrictionRows(s0, 1500, "json")
	for i := range rows {
		switch r.Intn(6) {
		case 0: // on a step
			rows[i].ts = s0.Add(time.Duration(r.Intn(8)) * time.Minute)
		case 1: // at the nanosecond of another row
			rows[i].ts = rows[r.Intn(len(rows))].ts
		default:
			rows[i].ts = s0.Add(time.Duration(r.Int63n(int64(7 * time.Minute))))
		}
	}
	b := newRestrictionBackend(t, rows)
	answer := func(p *Proxy, query string) ([]byte, error) {
		plan, ok := compileOrderedJSONMetric(query)
		if !ok {
			t.Fatalf("not an ordered plan: %s", query)
		}
		series, err := p.collectOrderedJSONMetric(context.Background(), plan, start, end, time.Minute)
		if err != nil {
			return nil, err
		}
		return buildOrderedJSONMetric(context.Background(), plan, series, start, end, time.Minute, true, 1<<30)
	}
	for _, query := range []string{
		`sum by (level) (count_over_time({app="a"} | json | ID="vvv" [1m]))`,
		`sum by (ID) (rate({app="a"} | json [90s]))`,
		`sum(bytes_over_time({app="a"} | json | level="info" [30s]))`,
		`sum by (level) (bytes_rate({app="a"} | json | ID=~"other[12]" [2m]))`,
		`count_over_time({app="a"} | json | ID!="vvv" | drop msg, pad [45s])`,
	} {
		b.reset()
		want, wantErr := answer(newRestrictionProxy(t, b.url, 0), query)
		if wantErr != nil || b.rawReads != 1 || len(want) < 100 {
			t.Fatalf("%s uncapped: %v, %d reads, %s", query, wantErr, b.rawReads, want)
		}
		read := b.rawBytes
		// A cap above the rows of the busiest nanosecond (about 31 rows on a step: one in six rows sits on one of eight
		// steps); a single nanosecond past the cap keeps the cap's error (TestParsedValueRestrictionFailedReadCountsOutcome).
		for _, limit := range []int{20 << 10, 33 << 10, 47 << 10, 90 << 10} {
			b.reset()
			got, err := answer(newRestrictionProxy(t, b.url, limit), query)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%s at %d: %v\ngot  %s\nwant %s", query, limit, err, got, want)
			}
			if read > int64(limit) && (b.rawReads < 3 || b.fake.counts == 0) {
				t.Fatalf("%s at %d: %d raw reads, %d counts, want the window in chunks sized by a count", query, limit, b.rawReads, b.fake.counts)
			}
			// Parts sized by the count: about two reads per cap's worth of rows, not a cascade of quarters.
			if most := 4*int(read/int64(limit)) + 8; b.rawReads > most {
				t.Fatalf("%s at %d: %d raw reads for %d bytes, want at most %d", query, limit, b.rawReads, read, most)
			}
		}
	}
	// Without a drop of __error__ a broken line answers Loki's pipeline error: the same error from one read and from
	// chunks.
	broken := rows[700]
	broken.msg = `{"level":"info","ID":"other1","msg":"cut`
	b = newRestrictionBackend(t, append(append([]pushdownRow(nil), rows...), broken))
	query := `count_over_time({app="a"} | json | ID!="vvv" | drop msg, pad [45s])`
	_, wantErr := answer(newRestrictionProxy(t, b.url, 0), query)
	if wantErr == nil || !strings.Contains(wantErr.Error(), "JSONParserErr") {
		t.Fatalf("%s: %v, want the pipeline error", query, wantErr)
	}
	for _, limit := range []int{20 << 10, 47 << 10} {
		if _, err := answer(newRestrictionProxy(t, b.url, limit), query); err == nil || err.Error() != wantErr.Error() {
			t.Fatalf("%s at %d: %v, want %v", query, limit, err, wantErr)
		}
	}
}

// mixedParserGridRows are JSON and logfmt lines in one stream, as a service with mixed formats writes them: keys both
// parsers read, a JSON line that holds a logfmt key in a value, empty values, lines that are neither (no key, cut
// JSON), on random timestamps (several at one nanosecond, rows on steps).
func mixedParserGridRows(s0 time.Time, n int, r *rand.Rand) []pushdownRow {
	pad := strings.Repeat("x", 120)
	rows := make([]pushdownRow, 0, n)
	for i := 0; i < n; i++ {
		pod, host, level := "pod-"+strconv.Itoa(i%5), "h"+strconv.Itoa(i%9), []string{"info", "warn", "error"}[i%3]
		if i%13 == 0 {
			host = ""
		}
		var msg string
		switch i % 7 {
		case 0, 2, 4:
			msg = fmt.Sprintf(`{"level":%q,"caller":"mix.go:%d","k8s_pod_name":%q,"host_id":%q,"pad":%q}`, level, i%40, pod, host, pad)
		case 1, 3:
			msg = fmt.Sprintf(`level=%s caller=mix.go:%d k8s_pod_name=%s host_id=%s pad=%s`, level, i%40, pod, host, pad)
		case 5:
			msg = fmt.Sprintf(`{"level":%q,"msg":"x host_id=%s k8s_pod_name=%s","pad":%q}`, level, host, pod, pad)
		default:
			msg = fmt.Sprintf(`{"level":%q,"caller":"cut %d`, level, i)
		}
		ts := s0.Add(time.Duration(r.Int63n(int64(7 * time.Minute))))
		switch r.Intn(6) {
		case 0: // on a step
			ts = s0.Add(time.Duration(r.Intn(8)) * time.Minute)
		case 1: // at the nanosecond of another row
			if len(rows) > 0 {
				ts = rows[r.Intn(len(rows))].ts
			}
		}
		rows = append(rows, pushdownRow{ts: ts, stream: map[string]string{"app": "a"}, msg: msg})
	}
	return rows
}

// A mixed-parser plan (`| json` and `| logfmt`) read in time chunks answers what main's one read with a sample per row
// answers: grouped by a parsed key, with a label filter after both parsers, both parser orders, every function, and
// Loki's pipeline error without the drop. The one read is held to Loki by the recorded differentials
// (TestParsedKeyParsersMatchLoki, TestMixedParserForwardOrderSumsMatchLoki).
// conformance: semantics/bounded-raw-row-evaluator, semantics/two-parsers-keep-one
func TestOrderedJSONGridRowsMatchOneReadMixedParsers(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(7*time.Minute)
	rows := mixedParserGridRows(s0, 1500, rand.New(rand.NewSource(1937)))
	drop := ` | drop __error__, __error_details__`
	b := newRestrictionBackend(t, rows)
	answer := func(p *Proxy, plan *orderedJSONMetricPlan, oneRead bool) ([]byte, error) {
		var series map[string]manualSeriesSamples
		var err error
		if oneRead {
			series, err = fullReadSeries(t, p, plan, start, end, time.Minute)
		} else {
			series, err = p.collectOrderedJSONMetric(context.Background(), plan, start, end, time.Minute)
		}
		if err != nil {
			return nil, err
		}
		return buildOrderedJSONMetric(context.Background(), plan, series, start, end, time.Minute, true, 1<<30)
	}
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
		if !ok || !plan.mixedParsers {
			t.Fatalf("not a mixed-parser plan: %s", query)
		}
		b.reset()
		want, wantErr := answer(newRestrictionProxy(t, b.url, 0), plan, true)
		if wantErr != nil || b.rawReads != 1 || len(want) < 100 {
			t.Fatalf("%s one read: %v, %d reads, %s", query, wantErr, b.rawReads, want)
		}
		read := b.rawBytes
		for _, limit := range []int{20 << 10, 33 << 10, 47 << 10, 90 << 10} {
			b.reset()
			got, err := answer(newRestrictionProxy(t, b.url, limit), plan, false)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%s at %d: %v\ngot  %s\nwant %s", query, limit, err, got, want)
			}
			if read > int64(limit) && (b.rawReads < 3 || b.fake.counts == 0) {
				t.Fatalf("%s at %d: %d raw reads, %d counts, want the window in chunks sized by a count", query, limit, b.rawReads, b.fake.counts)
			}
		}
	}
	// Without the drop the cut JSON lines answer Loki's pipeline error: the same error from one read and from chunks.
	query := `sum by (k8s_pod_name) (count_over_time({app="a"} | json | logfmt [1m]))`
	plan, _ := compileOrderedJSONMetric(query)
	_, wantErr := answer(newRestrictionProxy(t, b.url, 0), plan, true)
	if wantErr == nil || !strings.Contains(wantErr.Error(), "JSONParserErr") {
		t.Fatalf("%s: %v, want the pipeline error", query, wantErr)
	}
	for _, limit := range []int{20 << 10, 47 << 10} {
		if _, err := answer(newRestrictionProxy(t, b.url, limit), plan, false); err == nil || err.Error() != wantErr.Error() {
			t.Fatalf("%s at %d: %v, want %v", query, limit, err, wantErr)
		}
	}
}

// A row whose line alone passes a byte bound fits no read, however small its span: the read that meets it first keeps
// the bound's error and its span is not split again (one row or one nanosecond cannot be split either). Before, such a
// window was split down to single nanoseconds, about a hundred VictoriaLogs reads for a request that fails anyway.
// Both byte bounds: the decoded body (-backend-max-decoded-response-bytes) and the bytes of the rows
// (-ordered-json-metric-max-bytes); single-parser and mixed-parser plans; the row first in the window and in its
// middle.
// conformance: semantics/bounded-raw-row-evaluator
func TestOrderedJSONGridRowsStopOnRowOverBound(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(7*time.Minute)
	const limit = 32 << 10
	for _, at := range []int{0, 900} {
		rows := restrictionRows(s0, 1500, "json")
		rows[at].msg = `{"level":"info","ID":"vvv","msg":"wide","pad":"` + strings.Repeat("y", 2*limit) + `"}`
		b := newRestrictionBackend(t, rows)
		for _, query := range []string{
			`sum by (level) (count_over_time({app="a"} | json | ID!="zzz" [1m]))`,
			`sum by (ID) (count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ | ID!="" [1m]))`,
		} {
			plan, ok := compileOrderedJSONMetric(query)
			if !ok {
				t.Fatalf("not an ordered plan: %s", query)
			}
			for _, bound := range []string{"decoded", "rows"} {
				b.reset()
				var p *Proxy
				if bound == "decoded" {
					p = newRestrictionProxy(t, b.url, limit)
				} else {
					p = newRestrictionProxy(t, b.url, 0)
					p.orderedJSONMaxBytes = limit
				}
				_, err := p.collectOrderedJSONMetric(context.Background(), plan, start, end, time.Minute)
				if err == nil || !strings.Contains(err.Error(), "ResourceExhausted") {
					t.Fatalf("%s, row %d, %s bound: %v, want the size error", query, at, bound, err)
				}
				// The row first in the window: the first read alone. In the middle: the reads of the parts up to
				// the one that holds the row, sized from one count (about two parts per bound's worth of rows),
				// and no part split again.
				most := 1
				if at > 0 {
					most = 4*int(int64(len(rows))*220/limit) + 8
				}
				if b.rawReadCount() > most {
					t.Fatalf("%s, row %d, %s bound: %d raw reads, want at most %d", query, at, bound, b.rawReadCount(), most)
				}
			}
		}
	}
	// A first row just under the bound fits a read of its own: the window is still split and answers.
	rows := restrictionRows(s0, 1500, "json")
	rows[0].msg = `{"level":"info","ID":"vvv","msg":"wide","pad":"` + strings.Repeat("y", limit-1024) + `"}`
	b := newRestrictionBackend(t, rows)
	query := `sum by (level) (count_over_time({app="a"} | json | ID!="zzz" [1m]))`
	plan, _ := compileOrderedJSONMetric(query)
	answer := func(p *Proxy) ([]byte, error) {
		series, err := p.collectOrderedJSONMetric(context.Background(), plan, start, end, time.Minute)
		if err != nil {
			return nil, err
		}
		return buildOrderedJSONMetric(context.Background(), plan, series, start, end, time.Minute, true, 1<<30)
	}
	want, err := answer(newRestrictionProxy(t, b.url, 0))
	if err != nil {
		t.Fatal(err)
	}
	for _, bound := range []string{"decoded", "rows"} {
		b.reset()
		var p *Proxy
		if bound == "decoded" {
			p = newRestrictionProxy(t, b.url, limit)
		} else {
			p = newRestrictionProxy(t, b.url, 0)
			p.orderedJSONMaxBytes = limit
		}
		got, err := answer(p)
		if err != nil || !bytes.Equal(got, want) || b.rawReadCount() < 3 {
			t.Fatalf("row under the %s bound: %v, %d raw reads\ngot  %s\nwant %s", bound, err, b.rawReadCount(), got, want)
		}
	}
}

// A label regexp that spells only a literal is Loki's exact matcher: Loki anchors it at both ends.
// conformance: semantics/bounded-raw-row-evaluator, semantics/nested-value-guard
func TestLiteralRegexpMatcher(t *testing.T) {
	for _, c := range []struct{ cmp, value, wantCmp, wantValue string }{
		{"=~", "ErrX", "=", "ErrX"},
		{"!~", "ErrX", "!=", "ErrX"},
		{"=~", `a\.b`, "=", "a.b"},
		{"=~", `\Qa.b*\E`, "=", "a.b*"},
		{"=~", "x", "=", "x"},
		{"=~", "Err.*", "=~", "Err.*"},
		{"=~", "a|b", "=~", "a|b"},
		{"=~", "(?i)errx", "=~", "(?i)errx"},
		{"=~", "", "=~", ""},
		{"=~", "(", "=~", "("},
		{"=", "a.b", "=", "a.b"},
		{"!=", "x", "!=", "x"},
	} {
		if cmp, value := lower.LiteralRegexpMatcher(c.cmp, c.value); cmp != c.wantCmp || value != c.wantValue {
			t.Errorf("%s%q: %s%q, want %s%q", c.cmp, c.value, cmp, value, c.wantCmp, c.wantValue)
		}
	}
}

// A window read in many parts holds one heavy-query slot for all of them and waits for it once: with one slot and a
// queue wait shorter than the parts take, the request answers every row, where a slot per part would exhaust the
// request's queue-wait budget and answer 429.
// conformance: semantics/bounded-raw-row-evaluator
func TestOrderedJSONGridRowsHoldOneHeavySlot(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	const rows = 400
	var calls, counts, inFlight, most atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		query := r.FormValue("query")
		if r.URL.Path != "/select/logsql/query" || strings.HasSuffix(query, " | limit 1") {
			_, _ = w.Write([]byte("{}\n"))
			return
		}
		from, _ := time.Parse(time.RFC3339Nano, r.FormValue("start"))
		to, _ := time.Parse(time.RFC3339Nano, r.FormValue("end"))
		n, lineBytes := 0, 0
		var body strings.Builder
		for i := 0; i < rows; i++ {
			ts := s0.Add(time.Duration(i) * 1500 * time.Millisecond)
			if ts.Before(from) || !ts.Before(to) {
				continue
			}
			line := fmt.Sprintf(`{"n":%d,"pad":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}`, i)
			n, lineBytes = n+1, lineBytes+len(line)
			_ = json.NewEncoder(&body).Encode(map[string]string{"_time": ts.Format(time.RFC3339Nano), "_stream": `{app="a"}`, "_msg": line})
		}
		if strings.HasSuffix(query, " "+orderedJSONCountPipe.String()) {
			counts.Add(1)
			fmt.Fprintf(w, "{\"n\":\"%d\",\"b\":\"%d\"}\n", n, lineBytes)
			return
		}
		calls.Add(1)
		c := inFlight.Add(1)
		defer inFlight.Add(-1)
		for m := most.Load(); c > m && !most.CompareAndSwap(m, c); m = most.Load() {
		}
		time.Sleep(15 * time.Millisecond)
		_, _ = w.Write([]byte(body.String()))
	}))
	defer backend.Close()
	p := newTestProxy(t, backend.URL)
	p.heavyQueryLimiter = newHeavyQueryLimiter(1, 60*time.Millisecond)
	p.backendHeavyQueryMinRange = 0
	p.orderedJSONMaxBytes = 4 << 10
	plan, _ := compileOrderedJSONMetric(`sum(count_over_time({app="a"} | json [1m]))`)
	start, end := s0.Add(time.Minute), s0.Add(11*time.Minute)
	series, err := p.collectOrderedJSONMetric(context.Background(), plan, start, end, time.Minute)
	if err != nil {
		t.Fatalf("collect: %v (%d reads, %d counts)", err, calls.Load(), counts.Load())
	}
	total := 0.0
	for _, s := range series {
		for _, sample := range s.Samples {
			total += sample.value
		}
	}
	// The row at s0 is in no window: the first evaluation, at s0+1m, counts (s0, s0+1m].
	if total != rows-1 || calls.Load() < 8 || counts.Load() == 0 {
		t.Fatalf("rows %v of %d, %d reads, %d counts", total, rows, calls.Load(), counts.Load())
	}
	if most.Load() > orderedJSONRowReaders {
		t.Fatalf("%d reads at once", most.Load())
	}
}
