package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// seriesOracleMatcher is one label matcher of a selector the reference reads.
type seriesOracleMatcher struct {
	name, op, value string
}

func (m seriesOracleMatcher) text() string { return fmt.Sprintf(`%s%s%q`, m.name, m.op, m.value) }

func (m seriesOracleMatcher) matches(labels map[string]string) bool {
	v := labels[m.name] // a missing label is the empty string, as in Loki
	switch m.op {
	case "=":
		return v == m.value
	case "!=":
		return v != m.value
	case "=~":
		return regexp.MustCompile("^(?:" + m.value + ")$").MatchString(v)
	default:
		return !regexp.MustCompile("^(?:" + m.value + ")$").MatchString(v)
	}
}

// The union of several match[] selectors is what real VictoriaLogs (v1.49.0 and
// v1.54.0, its own streams handler through the serve oracle) lists for the
// proxy's one `or` query: the streams a reference evaluation of every selector
// over the stored streams finds, each once, for random selector sets that
// overlap, repeat, match nothing and match every stream.
// LVP_RUN_ORACLES=1 runs it.
// conformance: loki_api_v1_series
func TestSeriesUnion_VictoriaLogsOracle(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("builds the VictoriaLogs serve oracles: LVP_RUN_ORACLES=1 runs it")
	}
	end := time.Now().UTC().Truncate(time.Second)
	rng := rand.New(rand.NewSource(11))
	apps := []string{"a", "b", "c", "d"}
	pods := []string{"p1", "p2", "p3", "café", `q"x`}
	envs := []string{"prod", "dev"}
	var (
		streams []map[string]string
		store   oraclerun.ServeDataSet
	)
	for _, app := range apps {
		for _, pod := range pods {
			for _, env := range envs {
				if rng.Intn(3) == 0 {
					continue
				}
				labels := map[string]string{"app": app, "pod": pod, "env": env}
				if rng.Intn(4) == 0 {
					delete(labels, "pod")
				}
				streams = append(streams, labels)
			}
		}
	}
	for i, labels := range streams {
		var lbl [][2]string
		for k, v := range labels {
			lbl = append(lbl, [2]string{k, v})
		}
		sort.Slice(lbl, func(a, b int) bool { return lbl[a][0] < lbl[b][0] })
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: end.Add(-time.Duration(10+i) * time.Second).UnixNano(), Stream: lbl, Fields: [][2]string{{"_msg", "x"}}})
	}
	key := func(l map[string]string) string {
		b, _ := json.Marshal(l)
		return string(b)
	}
	pick := func(vals []string) string { return vals[rng.Intn(len(vals))] }
	randomSelector := func() []seriesOracleMatcher {
		var ms []seriesOracleMatcher
		for len(ms) == 0 {
			if rng.Intn(2) == 0 {
				ms = append(ms, seriesOracleMatcher{"app", pickOp(rng), pickValue(rng, pick(apps), apps)})
			}
			if rng.Intn(2) == 0 {
				ms = append(ms, seriesOracleMatcher{"env", pickOp(rng), pickValue(rng, pick(envs), envs)})
			}
			if rng.Intn(3) == 0 {
				ms = append(ms, seriesOracleMatcher{"pod", pickOp(rng), pickValue(rng, pick(pods), []string{"p1", "p2", "p3"})})
			}
			// A selector needs a non-empty-compatible matcher (Loki's own rule): keep a positive app matcher.
			if len(ms) > 0 {
				ms = append(ms, seriesOracleMatcher{"app", "=~", ".+"})
			}
		}
		return ms
	}
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{store})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Stop)
			p, err := New(Config{BackendURL: backend.URL, Cache: cache.NewDisabled(), LogLevel: "error", MetadataInventoryParallelism: -1})
			if err != nil {
				t.Fatal(err)
			}
			p.storeBackendVersion(version.name, version.name)
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })

			for round := 0; round < 60; round++ {
				var groups [][]seriesOracleMatcher
				for i := 0; i <= rng.Intn(4); i++ {
					groups = append(groups, randomSelector())
				}
				want := map[string]bool{}
				params := url.Values{"start": {end.Add(-time.Hour).Format(time.RFC3339)}, "end": {end.Add(time.Second).Format(time.RFC3339)}}
				for _, g := range groups {
					var parts []string
					for _, m := range g {
						parts = append(parts, m.text())
					}
					params.Add("match[]", "{"+strings.Join(parts, ",")+"}")
					for _, labels := range streams {
						ok := true
						for _, m := range g {
							ok = ok && m.matches(labels)
						}
						if ok {
							want[key(labels)] = true
						}
					}
				}
				w := doCompatProxyRequest(p, "/loki/api/v1/series?"+params.Encode(), map[string]string{"X-Scope-OrgID": "0"})
				if w.Code != http.StatusOK {
					t.Fatalf("round %d %v: %d %s", round, params["match[]"], w.Code, w.Body)
				}
				var got struct {
					Data []map[string]string `json:"data"`
				}
				if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
					t.Fatal(err)
				}
				seen := map[string]bool{}
				for _, l := range got.Data {
					delete(l, "service_name") // the synthetic label the proxy adds for Loki's Drilldown
					k := key(l)
					if seen[k] {
						t.Fatalf("round %d %v: series %s listed twice", round, params["match[]"], k)
					}
					seen[k] = true
				}
				if len(seen) != len(want) {
					t.Fatalf("round %d %v: %d series, want %d\n got %v\nwant %v", round, params["match[]"], len(seen), len(want), seen, want)
				}
				for k := range want {
					if !seen[k] {
						t.Fatalf("round %d %v: series %s missing", round, params["match[]"], k)
					}
				}
			}
		})
	}
}

func pickOp(rng *rand.Rand) string { return []string{"=", "=", "!=", "=~", "!~"}[rng.Intn(5)] }

func pickValue(rng *rand.Rand, v string, all []string) string {
	if rng.Intn(3) == 0 && len(all) > 1 {
		return v + "|" + all[rng.Intn(len(all))]
	}
	return v
}
