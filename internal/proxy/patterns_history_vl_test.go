package proxy

import (
	"context"
	"fmt"
	"math/rand"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The history's counts, on VictoriaLogs itself (v1.49.0, the oldest supported, and v1.56.0 through the
// serve oracle): a 21h history whose timeline over the whole span holds more rows than -patterns-max-counts-rows,
// read in chunks within it, answers every line of every level in every step of the range, a step that crosses a
// window's or a read's edge included, whichever windows were cached already. LVP_RUN_ORACLES=1 runs it.
//
// conformance: semantics/patterns-history-window-row-bound, drilldown/patterns-full-range-counts, loki_api_v1_patterns
func TestPatternHistoryCountsMatchTheLinesOnVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("VictoriaLogs through the serve oracle: LVP_RUN_ORACLES=1 runs it")
	}
	rng := rand.New(rand.NewSource(20261202))
	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC) // settled: every window is cached
	origin := now.Add(-25 * time.Hour)
	type line struct {
		at    time.Time
		level string
	}
	var lines []line
	var rows []oraclerun.ServeRow
	texts := []string{"order %d shipped to berlin", "disk %d nearly full on node", "user %d logged in from gateway", "job %d of export finished", "cache %d evicted under pressure"}
	levels := []string{"info", "warn", "error"}
	for i := 0; i < 12000; i++ {
		at := origin.Add(time.Duration(rng.Int63n(int64(25 * time.Hour)))).Truncate(time.Millisecond)
		if i%40 == 0 {
			at = origin.Add(time.Duration(rng.Intn(25)) * time.Hour) // on a window's edge
		}
		level := levels[rng.Intn(len(levels))]
		msg := strings.ReplaceAll(texts[rng.Intn(len(texts))], "%d", fmt.Sprint(rng.Intn(5000)))
		at = at.Add(time.Duration(i)) // unique times: VictoriaLogs stores each line at this time
		lines = append(lines, line{at, level})
		rows = append(rows, oraclerun.ServeRow{TS: at.UnixNano(), Stream: [][2]string{{"app", "api"}}, Fields: [][2]string{{"level", level}, {"_msg", msg}}})
	}
	sort.Slice(rows, func(a, b int) bool { return rows[a].TS < rows[b].TS })
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{{Tenant: 0, Rows: rows}})
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Stop()
			for round := 0; round < 4; round++ {
				// 15 groups (5 texts x 3 levels) over 21h at 345 s: about 3,300 timeline rows, 300 a window.
				p := newPatternCountsProxy(t, srv.URL, 1000)
				p.queryRangeHistoryCacheTTL = time.Hour
				u, _ := url.Parse(srv.URL)
				p.backend = u
				r := patternHistoryRequest(context.Background())
				filter, _ := p.patternSelectorFilter(p.labelTranslator, `{app="api"}`)
				start := now.Add(-24 * time.Hour).Add(-time.Duration(rng.Intn(3600)) * time.Second)
				step, _ := patternCountsStep(start.UnixNano(), now.UnixNano(), "")
				scope := patternQueryScope{filter: filter, startNs: start.UnixNano(), endNs: now.Add(-lokiPatternRetention).UnixNano(), step: step}
				if round > 0 {
					// An earlier read cached the windows; some are lost since, so cached windows and runs read again mix.
					if _, err := p.patternHistoryInputsWith(r, scope, 1); err != nil {
						t.Fatalf("round %d: first history read failed", round)
					}
					for _, w := range patternHistoryWindows(scope) {
						if rng.Intn(2) == 0 {
							p.cache.Invalidate(p.patternHistoryWindowKey(r, filter, step, w))
						}
					}
				}
				inputs, err := p.patternHistoryInputsWith(r, scope, 1+rng.Intn(3))
				if err != nil {
					t.Fatalf("round %d: history not counted", round)
				}
				got := map[string]int{}
				for _, w := range inputs {
					for _, row := range w.Timeline {
						// The key holds the level fields in patternCountsLevelFields order: "level" is the second.
						got[fmt.Sprintf("%s@%d", strings.Split(w.Keys[row.Group], "\x00")[1], row.Bucket)] += row.Count
					}
				}
				want := map[string]int{}
				stepS := int64(step / time.Second)
				for _, l := range lines {
					bucket := l.at.Unix() / 10 * 10 / stepS * stepS
					if bucket*int64(time.Second) < scope.startNs || l.at.UnixNano() > scope.endNs {
						continue
					}
					want[fmt.Sprintf("%s@%d", l.level, bucket)]++
				}
				if !reflect.DeepEqual(got, want) {
					diff := 0
					for k, n := range want {
						if got[k] != n {
							diff++
							t.Logf("%s: counted %d, lines %d", k, got[k], n)
						}
					}
					for k, n := range got {
						if _, ok := want[k]; !ok {
							t.Logf("%s: counted %d, no line", k, n)
						}
					}
					t.Logf("scope %d..%d", scope.startNs, scope.endNs)
					t.Fatalf("round %d (step %s): %d of %d level steps differ from the lines", round, step, diff, len(want))
				}
			}
		})
	}
}
