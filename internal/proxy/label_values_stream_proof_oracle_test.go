package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Label values answered by the stream proof (label_values_stream_proof.go)
// equal, on VictoriaLogs v1.49.0 and v1.56.0, those of one stream_field_values
// call over the same window, for every name, selector and window below:
//   - structured metadata that repeats a stream label's name on every row of a
//     stream (field_values lists the metadata value and misses the label's),
//     on some rows only, and on a stream without that label;
//   - an empty field value, quotes, backslashes, unicode and a dotted name;
//   - a name with more values than the proof probes (the wide fallback);
//   - values that only the first or last seconds of a window hold;
//   - selectors that keep or drop the adversarial streams, and the
//     underscore label style, where a selector's own field names resolve a
//     label to another field than the unscoped names do;
//   - a second tenant whose values must never appear in the first's;
//   - rows written late into old hours, and deleted streams.
//
// It also checks that the proof answered (no stream_field_values call) where
// it can and fell back where it cannot, so equality is not vacuous.
//
// conformance: semantics/label-browser-cold-first-listing, loki_api_v1_label_name_values
func TestLabelValuesStreamProofOnVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("LVP_RUN_ORACLES=1 runs VictoriaLogs")
	}
	t.Cleanup(querycorpus.PauseRecording())
	for _, bounded := range []bool{false, true} {
		t.Run("bounded="+strconv.FormatBool(bounded), func(t *testing.T) {
			runStreamProofOracle(t, bounded)
		})
	}
}

func runStreamProofOracle(t *testing.T, bounded bool) {
	newProof := func(t *testing.T, backend string, style LabelStyle) *Proxy {
		p := newStreamProofOracleProxy(t, backend, 4, style)
		if bounded {
			p.metadataScanLimiter = newMetadataScanLimiter(8, 1, 0, 0.3, 1.5, nil)
		}
		return p
	}
	end0 := time.Now().Truncate(time.Hour).Add(-2*time.Hour + 26*time.Minute + 50*time.Second)
	var t0, t1 oraclerun.ServeDataSet
	t1.Tenant = 1
	row := func(set *oraclerun.ServeDataSet, ts time.Time, stream [][2]string, fields ...[2]string) {
		set.Rows = append(set.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: stream, Fields: append([][2]string{{"_msg", "line"}}, fields...)})
	}
	i := 0
	for ts := end0.Add(-26 * time.Hour); ts.Before(end0); ts = ts.Add(time.Minute) {
		i++
		ns := []string{"prod", "data", `q"uote`, `back\slash`, "ünïcode"}[i%5]
		row(&t0, ts, [][2]string{{"app", "api"}, {"env", "prod"}, {"namespace", ns}, {"cluster", "c" + strconv.Itoa(i%2)}})
		// Structured metadata repeating the stream label on every row.
		row(&t0, ts, [][2]string{{"app", "dup"}, {"env", "dup-stream"}, {"cluster", "c1"}}, [2]string{"env", "dup-row-" + strconv.Itoa(i%3)})
		// Metadata only, on a stream without the label.
		row(&t0, ts, [][2]string{{"app", "meta"}, {"cluster", "c0"}}, [2]string{"env", "meta-only"}, [2]string{"namespace", ""})
		// A dotted stream label, and an underscore one, in different streams.
		row(&t0, ts, [][2]string{{"app", "otel"}, {"k8s.cluster", "kc-dotted"}})
		row(&t0, ts, [][2]string{{"app", "plain"}, {"k8s_cluster", "kc-under"}})
		// A wide label.
		row(&t0, ts, [][2]string{{"app", "batch"}, {"pod", "pod-" + strconv.Itoa(i%150)}})
		row(&t1, ts, [][2]string{{"app", "api"}, {"env", "tenant-one"}, {"namespace", "t1"}})
	}
	// Metadata repeating the label on some rows of a stream only.
	for ts := end0.Add(-3 * time.Hour); ts.Before(end0); ts = ts.Add(10 * time.Minute) {
		row(&t0, ts, [][2]string{{"app", "api"}, {"env", "prod"}, {"namespace", "data"}, {"cluster", "c1"}}, [2]string{"namespace", "sm-some"})
	}
	// Values only the ends of a window hold.
	row(&t0, end0.Add(-24*time.Hour+3*time.Second), [][2]string{{"app", "edge"}, {"env", "left-edge"}, {"namespace", "left-ns"}})
	row(&t0, end0.Add(-2*time.Second), [][2]string{{"app", "edge"}, {"env", "right-edge"}, {"namespace", "right-ns"}})

	type window struct{ start, end time.Time }
	windows := []window{
		{end0.Add(-24 * time.Hour), end0},
		{end0.Add(-24*time.Hour + 5*time.Second), end0.Add(-5 * time.Second)}, // drops both edge rows
		{end0.Add(-6 * time.Hour), end0},
		{end0.Add(-time.Hour), end0},
	}
	names := []string{"env", "namespace", "cluster", "pod", "app", "k8s_cluster", "missing"}
	selectors := []string{"", `{cluster="c1"}`, `{app="dup"}`, `{app="otel"}`, `{app=~"api|meta"}`}

	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}} {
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
				proved, sfvCalls := 0, 0
				for _, name := range names {
					for _, sel := range selectors {
						for wi, w := range windows {
							for _, org := range []string{"0", "1"} {
								// Fresh proxies: no answer, bucket or wide mark is reused between cases.
								proof := newProof(t, front.URL, style)
								ref := newStreamProofOracleProxy(t, srv.URL, -1, style)
								before := counted.get("/select/logsql/stream_field_values")
								got := labelValuesAnswer(t, proof, org, name, sel, w.start, w.end)
								if counted.get("/select/logsql/stream_field_values") == before {
									proved++
								} else {
									sfvCalls++
								}
								want := labelValuesAnswer(t, ref, org, name, sel, w.start, w.end)
								if got != want {
									t.Fatalf("style %q org %s %s %q window %d: proof %s, stream_field_values %s", style, org, name, sel, wi, got, want)
								}
							}
						}
					}
				}
				// Equality on a column may match only structured metadata.
				// An unrelated stream name must not disappear behind that hint.
				for _, selector := range []string{`{env="prod"}`, `{env="dup-row-1"}`, `{env="meta-only"}`, `{env="absent"}`} {
					proof := newProof(t, front.URL, style)
					ref := newStreamProofOracleProxy(t, srv.URL, -1, style)
					w := windows[0]
					before := counted.get("/select/logsql/field_values")
					got := labelValuesAnswer(t, proof, "0", "env", selector, w.start, w.end)
					want := labelValuesAnswer(t, ref, "0", "env", selector, w.start, w.end)
					if got != want {
						t.Fatalf("style %q %s: proof %s, full listing %s", style, selector, got, want)
					}
					if selector == `{env="prod"}` && counted.get("/select/logsql/field_values") != before {
						t.Fatalf("style %q: unexpected column listing for exact value", style)
					}
				}
				t.Logf("style %q: %d listings without stream_field_values, %d with", style, proved, sfvCalls)
				if proved == 0 || sfvCalls == 0 {
					t.Fatalf("style %q: the proof answered %d listings and fell back on %d; both must occur", style, proved, sfvCalls)
				}
			}

			// Late rows and deletes: on the changed data the proof answers like one stream_field_values call. The
			// proof keeps no answer of its own (its only state, the wide mark, routes to the exact fallback); what a
			// proxy that cached the earlier listing serves is the response cache's and the inventory's freshness,
			// unchanged here. late adds a new value to an old hour, a stream label value whose every row repeats
			// the name in structured metadata, and a metadata-only value; deleted drops the streams that held the
			// window's edge values.
			late := t0
			late.Rows = append(append([]oraclerun.ServeRow(nil), t0.Rows...),
				oraclerun.ServeRow{TS: end0.Add(-20 * time.Hour).UnixNano(), Stream: [][2]string{{"app", "late"}, {"env", "late-env"}, {"namespace", "late-ns"}}, Fields: [][2]string{{"_msg", "late"}}},
				oraclerun.ServeRow{TS: end0.Add(-19 * time.Hour).UnixNano(), Stream: [][2]string{{"app", "late"}, {"env", "late-dup"}}, Fields: [][2]string{{"_msg", "late"}, {"env", "late-dup-row"}}},
				oraclerun.ServeRow{TS: end0.Add(-18 * time.Hour).UnixNano(), Stream: [][2]string{{"app", "late"}}, Fields: [][2]string{{"_msg", "late"}, {"namespace", "late-meta"}}})
			deleted := oraclerun.ServeDataSet{}
			for _, r := range t0.Rows {
				if r.Stream[0][1] != "edge" {
					deleted.Rows = append(deleted.Rows, r)
				}
			}
			for step, set := range []oraclerun.ServeDataSet{t0, late, deleted} {
				changed := srv
				if step > 0 {
					changed, err = oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{set, t1})
					if err != nil {
						t.Fatal(err)
					}
					defer changed.Stop()
				}
				counted.retarget(changed.URL)
				shift := time.Duration(step) * 61 * time.Minute
				for _, style := range []LabelStyle{"", LabelStyleUnderscores} {
					proof := newProof(t, front.URL, style)
					for _, name := range []string{"env", "namespace", "pod"} {
						for _, sel := range []string{"", `{app=~"late|edge|api"}`} {
							w := windows[0]
							got := labelValuesAnswer(t, proof, "0", name, sel, w.start.Add(-shift), w.end.Add(-shift))
							want := labelValuesAnswer(t, newStreamProofOracleProxy(t, changed.URL, -1, style), "0", name, sel, w.start.Add(-shift), w.end.Add(-shift))
							if got != want {
								t.Fatalf("data step %d style %q %s %q: proof %s, stream_field_values %s", step, style, name, sel, got, want)
							}
						}
					}
				}
			}
		})
	}
}

func newStreamProofOracleProxy(t *testing.T, backend string, parallelism int, style LabelStyle) *Proxy {
	t.Helper()
	p, err := New(Config{
		BackendURL:                   backend,
		Cache:                        cache.New(time.Hour, 100000),
		LogLevel:                     "error",
		MetadataInventoryParallelism: parallelism,
		LabelStyle:                   style,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

func labelValuesAnswer(t testing.TB, p *Proxy, org, name, selector string, start, end time.Time) string {
	t.Helper()
	q := url.Values{"start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	if selector != "" {
		q.Set("query", selector)
	}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/label/"+name+"/values?"+q.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", org)
	rec := httptest.NewRecorder()
	p.handleLabelValues(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/label/%s/values %q: %d %s", name, selector, rec.Code, rec.Body.String())
	}
	return rec.Body.String()
}

// routeCounter forwards to its current target and counts calls by path.
type routeCounter struct {
	mu    sync.Mutex
	proxy *httputil.ReverseProxy
	calls map[string]int
}

func newRouteCounter(target string) *routeCounter {
	c := &routeCounter{calls: map[string]int{}}
	c.retarget(target)
	return c
}

func (c *routeCounter) retarget(target string) {
	u, _ := url.Parse(target)
	c.mu.Lock()
	c.proxy = httputil.NewSingleHostReverseProxy(u)
	c.mu.Unlock()
}

func (c *routeCounter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	c.calls[r.URL.Path]++
	proxy := c.proxy
	c.mu.Unlock()
	proxy.ServeHTTP(w, r)
}

func (c *routeCounter) get(path string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[path]
}
