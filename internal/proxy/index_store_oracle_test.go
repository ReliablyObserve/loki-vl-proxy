package proxy

import (
	"context"
	"encoding/json"
	"fmt"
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
				dir := t.TempDir()
				var idx, read *cache.Cache
				var closeIdx, closeRead func()
				// The index store and the read cache (which holds the listing's
				// marker) each have a disk, as in a deployment.
				reopen := func(labelTTL time.Duration) *Proxy {
					if closeIdx != nil {
						closeIdx()
						closeRead()
					}
					idx, closeIdx = openTestIndexCacheClosable(t, filepath.Join(dir, "cache.db.index"))
					read, closeRead = openTestIndexCacheClosable(t, filepath.Join(dir, "cache.db"))
					return newIndexOracleProxy(t, front.URL, style, idx, read, labelTTL)
				}
				p := reopen(0)
				stored := false
				for pass := 0; pass < 3; pass++ {
					if pass == 2 {
						p = reopen(0)
					}
					for _, sel := range selectors {
						for wi, w := range windows {
							for _, org := range []string{"0", "1"} {
								storesBefore := oracleStores(p)
								// Each pass shifts the window past the 5-minute answer key bucket: new answer keys, the
								// same sealed hours.
								from, to := w.start.Add(time.Duration(pass)*7*time.Minute), w.end.Add(time.Duration(pass)*7*time.Minute)
								got := labelValuesAnswer(t, p, org, "pod", sel, from, to)
								rewritten := oracleStores(p) - storesBefore
								want := labelValuesAnswer(t, newStreamProofOracleProxy(t, srv.URL, -1, style), org, "pod", sel, from, to)
								if got != want {
									t.Fatalf("style %q pass %d org %s %q window %d: index and stream_field_values differ: %s", style, pass, org, sel, wi, answerDiff(got, want))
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
					stored = stored || oracleStores(p) > 0
				}
				if !stored || oracleHits(p) == 0 {
					t.Fatalf("style %q: segments stored %v, read after the restart %d", style, stored, oracleHits(p))
				}

				// Late rows: after the inventory's revalidation interval (three
				// label TTLs for a counted bucket; 1s here) the index answers the
				// changed data's values. A delete request drops the segments, and
				// a proxy over the same stores answers the changed data's values
				// at once.
				late := t0
				late.Rows = append(append([]oraclerun.ServeRow(nil), t0.Rows...),
					oraclerun.ServeRow{TS: end0.Add(-5 * time.Hour).UnixNano(), Stream: [][2]string{{"app", "batch"}, {"pod", "late-pod"}}, Fields: [][2]string{{"_msg", "late"}}})
				deleted := oraclerun.ServeDataSet{}
				for _, r := range t0.Rows {
					if r.Stream[0][1] != "batch" {
						deleted.Rows = append(deleted.Rows, r)
					}
				}
				w := windows[0]
				for step, set := range []oraclerun.ServeDataSet{late, deleted} {
					changed, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{set, t1})
					if err != nil {
						t.Fatal(err)
					}
					counted.retarget(changed.URL)
					answering := reopen(time.Second)
					if step == 1 {
						answering.indexStore.dropTenantScopes("0")
						answering = newIndexOracleProxy(t, front.URL, style, oracleIndexOrNil(idx), read, time.Second)
					}
					// The read cache's own (finer) buckets revalidate after three
					// label TTLs, as without the index store.
					time.Sleep(3500 * time.Millisecond)
					// A window shifted past the answer key bucket has new answer keys and the same
					// sealed hours, so it reads the stored segments.
					shift := time.Duration(step+3) * 7 * time.Minute
					hits := oracleHits(answering)
					for _, sel := range selectors {
						got := labelValuesAnswer(t, answering, "0", "pod", sel, w.start.Add(shift), w.end.Add(shift))
						want := labelValuesAnswer(t, newStreamProofOracleProxy(t, changed.URL, -1, style), "0", "pod", sel, w.start.Add(shift), w.end.Add(shift))
						if got != want {
							t.Fatalf("style %q data step %d %q: index and stream_field_values differ: %s", style, step, sel, answerDiff(got, want))
						}
					}
					if step == 0 && oracleHits(answering) == hits {
						t.Fatalf("style %q: the late-rows step read no index segment", style)
					}
					if step == 1 && answering.indexStore != nil && (answering.indexStore.hits.Load() != 0 || answering.indexStore.misses.Load() == 0) {
						t.Fatalf("style %q: after the delete request the index store was read %d times with %d hits, want only misses", style, answering.indexStore.hits.Load()+answering.indexStore.misses.Load(), answering.indexStore.hits.Load())
					}
					counted.retarget(srv.URL)
					changed.Stop()
				}
				closeRead()
				closeIdx()
			}
		})
	}
}

func newIndexOracleProxy(t *testing.T, backend string, style LabelStyle, idx, read *cache.Cache, labelTTL time.Duration) *Proxy {
	t.Helper()
	p, err := New(Config{
		BackendURL:                   backend,
		Cache:                        read,
		IndexStore:                   oracleIndexOrNil(idx),
		LogLevel:                     "error",
		MetadataInventoryParallelism: 4,
		LabelStyle:                   style,
		LabelCacheTTL:                labelTTL,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

// answerDiff names the values one label values answer has and the other lacks.
func answerDiff(got, want string) string {
	var g, w struct{ Data []string }
	_ = json.Unmarshal([]byte(got), &g)
	_ = json.Unmarshal([]byte(want), &w)
	in := func(list []string) map[string]bool {
		m := map[string]bool{}
		for _, v := range list {
			m[v] = true
		}
		return m
	}
	gs, ws := in(g.Data), in(w.Data)
	var extra, missing []string
	for _, v := range g.Data {
		if !ws[v] && len(extra) < 5 {
			extra = append(extra, v)
		}
	}
	for _, v := range w.Data {
		if !gs[v] && len(missing) < 5 {
			missing = append(missing, v)
		}
	}
	return fmt.Sprintf("%d vs %d values; extra %q; missing %q", len(g.Data), len(w.Data), extra, missing)
}

func oracleIndexOrNil(c *cache.Cache) *cache.Cache {
	if os.Getenv("LVP_ORACLE_NO_INDEX") == "1" {
		return nil
	}
	return c
}

func oracleStores(p *Proxy) uint64 {
	if p.indexStore == nil {
		return 0
	}
	return p.indexStore.stores.Load()
}

func oracleHits(p *Proxy) uint64 {
	if p.indexStore == nil {
		return 1
	}
	return p.indexStore.hits.Load()
}
