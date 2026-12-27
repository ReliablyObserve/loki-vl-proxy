package proxy

import (
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// BenchmarkRankedRootRepeat is an exact repeat of a ranked root (sort_desc, stddev) over a range function: the
// request after the first one, on a proxy that answered it. Reported with the VictoriaLogs requests per repeat.
func BenchmarkRankedRootRepeat(b *testing.B) {
	s0 := time.Unix(1_700_001_000, 0).UTC()
	rows := queryStepsRows(s0, 4*time.Hour, nil)
	for _, query := range []string{
		`sort_desc(sum by (app) (count_over_time({env="production"}[2m])))`,
		`stddev(sum by (app) (rate({env="production"}[2m])))`,
	} {
		b.Run(query[:min(len(query), 12)], func(b *testing.B) {
			srv, shim := newExtentShim(b, (&vlemu.Emulator{T: b, Rows: rows, Field: "amount", Version: "v1.50.0"}).Handler())
			p := newExtentTestProxy(b, srv.URL, true, 256<<20)
			from := s0.Add(90 * time.Minute)
			if code, _ := extentQueryRange(b, p, query, from, from.Add(time.Hour), 10*time.Second, nil); code != 200 {
				b.Fatalf("status %d", code)
			}
			shim.mu.Lock()
			before := len(shim.calls)
			shim.mu.Unlock()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				extentQueryRange(b, p, query, from, from.Add(time.Hour), 10*time.Second, nil)
			}
			b.StopTimer()
			shim.mu.Lock()
			b.ReportMetric(float64(len(shim.calls)-before)/float64(b.N), "vl-calls/op")
			shim.mu.Unlock()
		})
	}
}

// TestTumblingRankedRootsReadOnlyTheDelta: a moved window under a step equal to the range (tumbling buckets) and under
// a step over it asks VictoriaLogs only for the buckets the stats extent cache does not hold, for the ranked roots as
// for the plain function: a window moved by one step reads at most the new bucket, an exact repeat none, and every
// answer is the uncached one. A window moved by a part of a step lies on another bucket grid (the bucket edges are the
// request's start plus whole steps): nothing of the earlier window is reusable, and the answer is still the uncached
// one.
//
// conformance: quality/query-range-settled-steps, semantics/unwrap-stream-label-dropped-from-series
func TestTumblingRankedRootsReadOnlyTheDelta(t *testing.T) {
	s0 := time.Unix(1_700_001_000, 0).UTC()
	rows := queryStepsRows(s0, 4*time.Hour, nil)
	for _, step := range []time.Duration{2 * time.Minute, 4 * time.Minute} {
		for _, query := range []string{
			`sum by (app) (count_over_time({env="production"}[2m]))`,
			`sort_desc(sum by (app) (count_over_time({env="production"}[2m])))`,
			`stddev(sum by (app) (count_over_time({env="production"}[2m])))`,
		} {
			t.Run(step.String()+"/"+query[:min(len(query), 14)], func(t *testing.T) {
				onSrv, shim := newExtentShim(t, (&vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.50.0"}).Handler())
				offSrv, _ := newExtentShim(t, (&vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.50.0"}).Handler())
				on := newExtentTestProxy(t, onSrv.URL, true, 256<<20)
				off := newExtentTestProxy(t, offSrv.URL, false, 256<<20)
				from := s0.Add(90 * time.Minute)
				ask := func(name string, start time.Time) (calls int, buckets int64) {
					c0, b0 := shim.bucketsRead()
					wantCode, want := extentQueryRange(t, off, query, start, start.Add(time.Hour), step, nil)
					gotCode, got := extentQueryRange(t, on, query, start, start.Add(time.Hour), step, nil)
					if gotCode != wantCode || !sameQueryStepsAnswer(got, want) {
						t.Fatalf("%s: %d %s\nwithout: %d %s", name, gotCode, got, wantCode, want)
					}
					c1, b1 := shim.bucketsRead()
					return c1 - c0, b1 - b0
				}
				_, cold := ask("cold", from)
				if _, again := ask("repeat", from); again != 0 {
					t.Errorf("an exact repeat read %d buckets", again)
				}
				_, moved := ask("moved a step", from.Add(step))
				if moved > 2 {
					t.Errorf("a window moved by a step read %d buckets (cold %d)", moved, cold)
				}
				_, part := ask("moved a part of a step", from.Add(step+30*time.Second))
				t.Logf("buckets read: cold %d, moved a step %d, moved a part of a step %d", cold, moved, part)
			})
		}
	}
}
