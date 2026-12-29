package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The sample-by-sample read keeps Loki's answers at its edges: a value that is not a number, the tenant's series
// limit, and a body bound small enough that the window is read in parts.
//
// conformance: semantics/sum-over-time-bucket-fold-digits, semantics/unwrap-conversion-error
func TestExactSumEdgesMatchLoki(t *testing.T) {
	line := func(set string, i int) string {
		if set == "bad" && i%5 == 3 {
			return "route=r0 amount=abc"
		}
		route := 0
		if set == "two" {
			route = i % 2
		}
		return fmt.Sprintf("route=r%d amount=%s", route, []string{"0.1", "1.89", "1.755", "33.3", "-0.3"}[i%5])
	}
	var store oraclerun.ServeDataSet
	streams := map[string]oraclerun.EngineStream{}
	for _, name := range []string{"bad", "two"} {
		stream := oraclerun.EngineStream{Labels: map[string]string{"app": name, "service_name": name, "detected_level": "unknown"}}
		i := 0
		for at := (exactStart - 70) * int64(time.Second); at <= (exactStart+exactSpan)*int64(time.Second); at += 1_150 * int64(time.Millisecond) {
			stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: at, Line: line(name, i)})
			store.Rows = append(store.Rows, oraclerun.ServeRow{TS: at, Stream: [][2]string{{"app", name}, {"service_name", name}}, Fields: [][2]string{{"_msg", line(name, i)}}})
			i++
		}
		streams[name] = stream
	}
	query := func(app string) string {
		return `sum_over_time({app="` + app + `"} | logfmt route,amount | unwrap amount [1m])`
	}
	cases := []struct {
		id, app        string
		maxSeries      int
		bufferedBytes  int
		moreThanOneGet bool
	}{
		{id: "non-number", app: "bad"},
		{id: "series-limit", app: "two", maxSeries: 1},
		{id: "parts", app: "two", bufferedBytes: 6 << 10, moreThanOneGet: true},
	}
	var sets []oraclerun.EngineDataSet
	for _, c := range cases {
		sets = append(sets, oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{streams[c.app]}, MaxSeries: c.maxSeries,
			Requests: []oraclerun.EngineRequest{lokiMetricRequest(c.id, query(c.app), exactStart, exactStart+exactSpan, 10*time.Second)}})
	}
	answers := lokiEngineAnswers(t, "exact_digits_edges", sets)
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			vl, done := openRecordedVL(t, "edges_"+version.name, version.modfile, store)
			defer done()
			backend := httptest.NewServer(vl)
			defer backend.Close()
			defer func(rows int64) { exactWholeProbeRows = rows }(exactWholeProbeRows)
			for n, c := range cases {
				t.Run(c.id, func(t *testing.T) {
					cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: c.maxSeries}
					cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
					p, err := New(cfg)
					if err != nil {
						t.Fatal(err)
					}
					defer closeTestProxy(p)
					if c.bufferedBytes > 0 {
						p.execLimits.BufferedBackendBodyBytes = c.bufferedBytes
						decodedBackendBodyFloorOverride.Store(int64(c.bufferedBytes))
						defer decodedBackendBodyFloorOverride.Store(0)
					}
					vl.reads = 0
					res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+sets[n].Requests[0].Form, map[string]string{"X-Scope-OrgID": "0"})
					if len(vl.missing) > 0 {
						t.Fatalf("VictoriaLogs request not recorded (LVP_RUN_ORACLES=1 records): %.600s", vl.missing[0])
					}
					want := answers[c.id]
					if res.Code != want.Status {
						t.Fatalf("proxy %d, Loki %d %s: %.300s", res.Code, want.Status, want.Error, res.Body.String())
					}
					if want.Status != http.StatusOK {
						var body struct {
							Error string `json:"error"`
						}
						if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil {
							body.Error = res.Body.String()
						}
						if body.Error != want.Error {
							t.Errorf("proxy error %q, Loki %q", body.Error, want.Error)
						}
						return
					}
					got, err := decodeLokiSeries(res.Body.Bytes())
					if err != nil {
						t.Fatal(err)
					}
					loki, err := decodeLokiSeries(want.Body)
					if err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(got.Points, loki.Points) {
						t.Errorf("points differ from Loki: proxy %.400v, Loki %.400v", got.Points, loki.Points)
					}
					if c.moreThanOneGet && vl.reads < 2 {
						t.Errorf("%d bucket reads: the window was not read in parts", vl.reads)
					}
				})
			}
		})
	}
}
