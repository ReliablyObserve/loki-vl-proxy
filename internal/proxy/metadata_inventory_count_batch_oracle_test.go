package proxy

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// VictoriaLogs v1.49.0 and v1.54.0 count every UTC hour of a run in one `stats by (_time:1h) count()` call exactly
// as one `count()` per hour does: rows on the hour boundaries, the first and last nanosecond of an hour, empty hours
// (absent from the answer, so zero), a run that starts and ends inside the data, a run that starts or ends inside an
// hour (its first hour is answered under the floored hour and counts only the run's part), and a field filter.
//
// conformance: semantics/label-browser-cold-first-listing, semantics/label-inventory-exact-and-incremental
func TestInventoryHourCountsOnVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("LVP_RUN_ORACLES=1 runs VictoriaLogs")
	}
	t.Cleanup(querycorpus.PauseRecording())
	base := time.Now().Truncate(time.Hour).Add(-30 * time.Hour)
	var rows oraclerun.ServeDataSet
	add := func(ts time.Time, app string) {
		rows.Rows = append(rows.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", app}}, Fields: [][2]string{{"_msg", "line"}}})
	}
	for ts := base.Add(37 * time.Second); ts.Before(base.Add(12 * time.Hour)); ts = ts.Add(47 * time.Second) {
		add(ts, []string{"api", "web"}[ts.Unix()%2])
	}
	// Hours 14-16 are empty; rows on and next to hour boundaries after them.
	for h := 17; h < 26; h++ {
		at := base.Add(time.Duration(h) * time.Hour)
		add(at, "api")
		add(at.Add(-time.Nanosecond), "web")
		add(at.Add(time.Hour-time.Nanosecond), "api")
		add(at.Add(29*time.Minute), "web")
	}
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(v.version, func(t *testing.T) {
			srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{rows})
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Stop()
			p := newInventoryTestProxyAt(t, srv.URL, 4)
			for _, query := range []string{"*", `{app="api"}`, `app:="web"`} {
				// In minutes from base: runs on hour bounds, and runs of live
				// buckets that start or end inside an hour (confirmRunByHour).
				for _, run := range [][2]int{{0, 1800}, {180, 540}, {660, 1140}, {840, 1020}, {190, 575}, {1048, 1500}, {1021, 1079}} {
					start, end := base.Add(time.Duration(run[0])*time.Minute).UnixNano(), base.Add(time.Duration(run[1])*time.Minute).UnixNano()
					hours, err := p.countInventoryHoursOnce(context.Background(), query, start, end)
					if err != nil {
						t.Fatalf("%s %v: %v", query, run, err)
					}
					for h := start - start%int64(time.Hour); h < end; h += int64(time.Hour) {
						part := inventorySegment{start: max(start, h), end: h + int64(time.Hour), level: -1}
						if end < part.end {
							part.end = end
						}
						want, err := p.countInventoryRowsOnce(context.Background(), query, part)
						if err != nil {
							t.Fatal(err)
						}
						if hours[h] != want {
							t.Fatalf("%s run %v hour %s: batched %d, one count %d", query, run, time.Unix(0, h).UTC(), hours[h], want)
						}
					}
				}
			}
		})
	}
}
