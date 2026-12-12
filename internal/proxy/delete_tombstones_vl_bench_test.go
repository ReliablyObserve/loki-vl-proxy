package proxy

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// BenchmarkDeleteTombstoneVictoriaLogsRead: what a tombstone costs VictoriaLogs itself on a 24h read (the "block-level
// pruning" claim), on v1.49.0 and v1.54.0 through test/oracle/vl serve with LVP_RUN_ORACLES=1. A day of rows in five
// streams (four nginx pods, one api), 180,000 lines; the reads the proxy sends for a tenant's query_range (stats
// count per hour, hits per hour, the newest 1,000 lines), each without extra_filters and with one negated tombstone
// of four shapes: an hour's rows holding a word no other hour has (the delete handler's shape: a _time range and the
// query's filter; blocks outside the hour or without the word exit before any row work), a word no row has (every
// block exits on its bloom), another stream (every nginx block exits on its stream), and a filter most rows match
// over the whole day (per-row work everywhere, the worst case), plus two tombstones at once.
func BenchmarkDeleteTombstoneVictoriaLogsRead(b *testing.B) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		b.Skip("runs against VictoriaLogs itself with LVP_RUN_ORACLES=1")
	}
	s0 := time.Date(2026, 11, 12, 0, 0, 0, 0, time.UTC)
	const rows = 180_000
	var store oraclerun.ServeDataSet
	for i := 0; i < rows; i++ {
		ts := s0.Add(time.Duration(i) * (24 * time.Hour / rows))
		app, pod := "nginx", "p"+strconv.Itoa(i%4)
		if i%5 == 4 {
			app, pod = "api", "a0"
		}
		word := "served"
		if h := ts.Sub(s0) / time.Hour; h == 13 && i%3 == 0 { // the deleted hour: a third of its rows hold the word
			word = "refund"
		}
		level := "info"
		if i%10 == 0 {
			level = "error"
		}
		line := fmt.Sprintf(`{"level":%q,"msg":"request %s","user":"u%d","n":%d}`, level, word, i%500, i)
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", app}, {"pod", pod}},
			Fields: [][2]string{{"_msg", line}, {"level", level}}})
	}
	hour := "_time:[" + s0.Add(13*time.Hour).Format(time.RFC3339) + ", " + s0.Add(14*time.Hour).Format(time.RFC3339) + "]"
	tombstones := []struct{ name, filter string }{
		{"none", ""},
		{"hour-word", "-(" + hour + ` {app="nginx"} "refund")`},
		{"no-such-word", `-({app="nginx"} "zzqxnomatch")`},
		{"other-stream", `-({app="api"} "served")`},
		{"most-rows", `-({app="nginx"} level:info)`},
		{"two", "-(" + hour + ` {app="nginx"} "refund")` + "\x00" + `-({app="nginx"} "zzqxnomatch")`},
		// The parts of the delete handler's shape on their own, to see which carries the cost, and the same
		// condition written as a disjunction (NOT time OR NOT rest), which VictoriaLogs may plan differently.
		{"hour-only", "-(" + hour + ")"},
		{"word-only", `-({app="nginx"} "refund")`},
		{"hour-or-word", "(-(" + hour + `)) or (-({app="nginx"} "refund"))`},
	}
	start, end := strconv.FormatInt(s0.UnixNano(), 10), strconv.FormatInt(s0.Add(24*time.Hour).UnixNano(), 10)
	reads := []struct {
		name, path string
		params     url.Values
	}{
		{"stats-count-1h", "/select/logsql/stats_query_range", url.Values{"query": {`{app="nginx"} | stats count() n`}, "step": {"1h"}}},
		{"hits-1h", "/select/logsql/hits", url.Values{"query": {`{app="nginx"}`}, "step": {"1h"}}},
		{"newest-1000", "/select/logsql/query", url.Values{"query": {`{app="nginx"}`}, "limit": {"1000"}}},
	}
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		b.Run(version.name, func(b *testing.B) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{store})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(backend.Stop)
			client := &http.Client{Timeout: time.Minute}
			for _, rd := range reads {
				for _, tb := range tombstones {
					params := cloneURLValues(rd.params)
					params.Set("start", start)
					params.Set("end", end)
					if tb.filter != "" {
						for _, f := range strings.Split(tb.filter, "\x00") {
							params.Add("extra_filters", f)
						}
					}
					body := params.Encode()
					call := func() int64 {
						resp, err := client.Post(backend.URL+rd.path, "application/x-www-form-urlencoded", strings.NewReader(body))
						if err != nil {
							b.Fatal(err)
						}
						n, _ := io.Copy(io.Discard, resp.Body)
						_ = resp.Body.Close()
						if resp.StatusCode != http.StatusOK {
							b.Fatalf("%s %s: %d", rd.path, tb.name, resp.StatusCode)
						}
						return n
					}
					b.Run(rd.name+"/"+tb.name, func(b *testing.B) {
						call() // warm: the file cache and the bloom blocks, as a second read of the day finds them
						var bytes int64
						for b.Loop() {
							bytes = call()
						}
						b.ReportMetric(float64(bytes), "resp_bytes")
					})
				}
			}
		})
	}
}
