package proxy

import (
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// TestVolumeDirectTargetSegmentsOnVictoriaLogs runs the direct-target differential against VictoriaLogs itself
// (test/oracle/vl serve, v1.49.0 and v1.54.0): a volume whose target is one stored field, summed from segments
// that carry no sort and no limit, equals the whole-window call that VictoriaLogs sorted and limited. The windows,
// targets, limits (with ties at the cut) and aggregateBy=series vary, and a repeat with the window moved by
// seconds is compared too.
//
// conformance: quality/volume-direct-target-segments
func TestVolumeDirectTargetSegmentsOnVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs VictoriaLogs' own storage and query code: LVP_RUN_ORACLES=1")
	}
	now := time.Now()
	rng := rand.New(rand.NewSource(20261205))
	var rows []oraclerun.ServeRow
	for i := 0; i < 3000; i++ {
		ts := now.Add(-26 * time.Hour).Add(time.Duration(rng.Int63n(int64(26 * time.Hour))))
		if i%5 == 0 {
			ts = ts.Truncate(time.Hour)
		}
		// Equal line lengths make ties at a limit's cut.
		line := strings.Repeat("x", 10*(1+rng.Intn(3)))
		rows = append(rows, oraclerun.ServeRow{
			TS: ts.UnixNano(),
			Stream: [][2]string{
				{"env", []string{"prod", "staging", "dev"}[rng.Intn(3)]},
				{"namespace", fmt.Sprintf("ns%d", rng.Intn(9))},
				{"pod", fmt.Sprintf("pod-%02d", rng.Intn(40))},
			},
			Fields: [][2]string{{"_msg", line}},
		})
	}
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(v.version, func(t *testing.T) {
			vl, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{{Rows: rows}})
			if err != nil {
				t.Fatal(err)
			}
			defer vl.Stop()
			target, err := url.Parse(vl.URL)
			if err != nil {
				t.Fatal(err)
			}
			// Counts the segment reads (stats_query_range) that reach VictoriaLogs.
			var rangeCalls atomic.Int64
			fwd := httputil.NewSingleHostReverseProxy(target)
			counted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/stats_query_range") {
					rangeCalls.Add(1)
				}
				fwd.ServeHTTP(w, r)
			}))
			defer counted.Close()
			seg := newSegProxy(t, counted.URL, 0, DefaultMaxStatsCacheFreshness)
			whole := newSegProxy(t, vl.URL, -1, DefaultMaxStatsCacheFreshness)
			r := rand.New(rand.NewSource(7))
			compared, nonEmpty := 0, 0
			for it := 0; it < 40; it++ {
				end := segRepeatEnd(now).Add(-time.Duration(r.Intn(180)) * time.Minute)
				start := end.Add(-time.Duration(20+r.Intn(23*60)) * time.Minute)
				target := []string{"env", "namespace", "pod"}[r.Intn(3)]
				limit := []string{"1", "2", "5", "5000"}[r.Intn(4)]
				params := url.Values{"query": {`{` + target + `=~".+"}`}, "targetLabels": {target}, "limit": {limit}}
				if it%2 == 0 {
					params.Set("aggregateBy", "series")
				}
				for _, moved := range []time.Duration{0, 7 * time.Second} {
					w := segWindow(params, start.Add(moved), end.Add(moved))
					got := segVolume(t, seg, "", w, drilldownHeaders)
					want := segVolume(t, whole, "", w, drilldownHeaders)
					if got != want {
						t.Fatalf("%s (%s): segmented answer differs from VictoriaLogs' whole-window answer\n got: %s\nwant: %s", v.version, w.Encode(), got, want)
					}
					compared++
					if len(got) > 60 {
						nonEmpty++
					}
				}
			}
			// A window whose segments an earlier one kept reads only its edges, so the
			// reads are counted over the whole run.
			if n := rangeCalls.Load(); n < 20 {
				t.Fatalf("%s: the segmented proxy made %d segment reads over %d requests; the segment path was not taken", v.version, n, compared)
			}
			if nonEmpty < compared/2 {
				t.Fatalf("%s: only %d of %d answers hold rows; the fixture is not searchable", v.version, nonEmpty, compared)
			}
		})
	}
}
