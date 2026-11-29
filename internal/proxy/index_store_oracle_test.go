package proxy

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Label values answered from index store segments (index_store.go) equal, on
// VictoriaLogs v1.49.0 and v1.54.0, those of one stream_field_values call over
// the same window, and those of the read cache's inventory, for:
//   - a high-cardinality stream label whose hour buckets are over 64 KiB (so
//     they live in the index store), with structured metadata repeating its
//     name on some rows and on a stream without it;
//   - unscoped listings and selectors, both label styles, two tenants (a
//     tenant never reads the other's segments);
//   - the first listing (fills the segments), a repeat and a restart over the
//     same disk file (answered from them, without a stream_field_values call
//     for a sealed hour);
//   - rows written late into an old hour: the index answers what the read
//     cache's inventory answers at the same moment (the same revalidation);
//   - deleted streams after a delete request through the proxy: the segments
//     are dropped and the answer is the changed data's.
//
// conformance: semantics/label-values-index-store, loki_api_v1_label_name_values
func TestIndexStoreLabelValuesOnVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("LVP_RUN_ORACLES=1 runs VictoriaLogs")
	}
	t.Cleanup(querycorpus.PauseRecording())
	end0 := time.Now().Truncate(time.Hour).Add(-2*time.Hour + 26*time.Minute + 50*time.Second)
	var t0, t1 oraclerun.ServeDataSet
	t1.Tenant = 1
	row := func(set *oraclerun.ServeDataSet, ts time.Time, stream [][2]string, fields ...[2]string) {
		set.Rows = append(set.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: stream, Fields: append([][2]string{{"_msg", "line"}}, fields...)})
	}
	i := 0
	for ts := end0.Add(-7 * time.Hour); ts.Before(end0); ts = ts.Add(time.Second) {
		i++
		// About 3,600 pods an hour, each name about 30 bytes: hour buckets of
		// well over 64 KiB.
		pod := "pod-" + strconv.FormatInt(ts.Unix()/3600, 10) + "-" + strconv.Itoa(i%3600) + "-abcdefghijk"
		app := []string{"api", "batch"}[i%2]
		if i%7 == 0 {
			// Structured metadata repeating the stream label's name.
			row(&t0, ts, [][2]string{{"app", app}, {"pod", pod}}, [2]string{"pod", "meta-" + strconv.Itoa(i%5)})
		} else {
			row(&t0, ts, [][2]string{{"app", app}, {"pod", pod}})
		}
		if i%11 == 0 {
			row(&t0, ts, [][2]string{{"app", "meta"}}, [2]string{"pod", "meta-only"})
			row(&t1, ts, [][2]string{{"app", "api"}, {"pod", "t1-" + strconv.Itoa(i%400)}})
		}
	}
	type window struct{ start, end time.Time }
	windows := []window{{end0.Add(-6 * time.Hour), end0}, {end0.Add(-4*time.Hour + 5*time.Second), end0.Add(-5 * time.Second)}}
	selectors := []string{"", `{app="batch"}`, `{app=~"api|meta"}`}

	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(v.version, func(t *testing.T) {
			srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{t0, t1})
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Stop()
			counted := newRouteCounter(srv.URL)
			front := httptest.NewServer(counted)
			defer front.Close()
			for _, style := range []LabelStyle{"", LabelStyleUnderscores} {
				path := filepath.Join(t.TempDir(), "cache.db.index")
				idx, closeIdx := openTestIndexCacheClosable(t, path)
				p := newIndexOracleProxy(t, front.URL, style, idx)
				stored := false
				for pass := 0; pass < 3; pass++ {
					if pass == 2 {
						closeIdx()
						idx, closeIdx = openTestIndexCacheClosable(t, path)
						p = newIndexOracleProxy(t, front.URL, style, idx)
					}
					for _, sel := range selectors {
						for wi, w := range windows {
							for _, org := range []string{"0", "1"} {
								storesBefore := p.indexStore.stores.Load()
								got := labelValuesAnswer(t, p, org, "pod", sel, w.start, w.end)
								rewritten := p.indexStore.stores.Load() - storesBefore
								want := labelValuesAnswer(t, newStreamProofOracleProxy(t, srv.URL, -1, style), org, "pod", sel, w.start, w.end)
								if got != want {
									t.Fatalf("style %q pass %d org %s %q window %d: index %s, stream_field_values %s", style, pass, org, sel, wi, got, want)
								}
								// A repeat or a restart reads only the window's edges and
								// finer pieces (the read cache of this test has no disk):
								// it never reads a sealed hour into the index again.
								if pass > 0 && rewritten != 0 {
									t.Fatalf("style %q pass %d %q window %d: %d index segments written again, want the sealed hours read from it", style, pass, sel, wi, rewritten)
								}
							}
						}
					}
					stored = stored || p.indexStore.stores.Load() > 0
				}
				if !stored || p.indexStore.hits.Load() == 0 {
					t.Fatalf("style %q: segments stored %v, read after the restart %d", style, stored, p.indexStore.hits.Load())
				}

				// Late rows: the index answers what the read cache's inventory
				// answers at the same moment. A delete request drops the
				// segments, and the answer is the changed data's.
				late := t0
				late.Rows = append(append([]oraclerun.ServeRow(nil), t0.Rows...),
					oraclerun.ServeRow{TS: end0.Add(-5 * time.Hour).UnixNano(), Stream: [][2]string{{"app", "batch"}, {"pod", "late-pod"}}, Fields: [][2]string{{"_msg", "late"}}})
				deleted := oraclerun.ServeDataSet{}
				for _, r := range t0.Rows {
					if r.Stream[0][1] != "batch" {
						deleted.Rows = append(deleted.Rows, r)
					}
				}
				readCache := newStreamProofOracleProxy(t, front.URL, 4, style)
				w := windows[0]
				for _, sel := range selectors {
					_ = labelValuesAnswer(t, readCache, "0", "pod", sel, w.start, w.end)
				}
				for step, set := range []oraclerun.ServeDataSet{late, deleted} {
					changed, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{set, t1})
					if err != nil {
						t.Fatal(err)
					}
					counted.retarget(changed.URL)
					answering := p
					if step == 1 {
						// The delete request drops the tenant's segments; a proxy with
						// no response cache of its own (another replica, a restart)
						// over the same store reads the new epoch from it.
						p.indexStore.dropTenantScopes("0")
						answering = newIndexOracleProxy(t, front.URL, style, idx)
						readCache = newStreamProofOracleProxy(t, front.URL, 4, style)
					}
					for _, sel := range selectors {
						got := labelValuesAnswer(t, answering, "0", "pod", sel, w.start, w.end)
						want := labelValuesAnswer(t, readCache, "0", "pod", sel, w.start, w.end)
						if got != want {
							t.Fatalf("style %q data step %d %q: index %s, read cache inventory %s", style, step, sel, got, want)
						}
						if step == 1 {
							if exact := labelValuesAnswer(t, newStreamProofOracleProxy(t, changed.URL, -1, style), "0", "pod", sel, w.start, w.end); got != exact {
								t.Fatalf("style %q after a delete %q: index %s, stream_field_values %s", style, sel, got, exact)
							}
						}
					}
					counted.retarget(srv.URL)
					changed.Stop()
				}
				closeIdx()
			}
		})
	}
}

func newIndexOracleProxy(t *testing.T, backend string, style LabelStyle, idx *cache.Cache) *Proxy {
	t.Helper()
	p, err := New(Config{
		BackendURL:                   backend,
		Cache:                        cache.New(time.Hour, 100000),
		IndexStore:                   idx,
		LogLevel:                     "error",
		MetadataInventoryParallelism: 4,
		LabelStyle:                   style,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}
