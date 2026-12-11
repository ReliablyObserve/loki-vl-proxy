package proxy

import (
	"bufio"
	"encoding/json"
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

// TestDeleteTombstoneExtraFiltersOnVictoriaLogs: the behaviour the tombstones rely on, on VictoriaLogs itself
// (test/oracle/vl serve, v1.49.0 and v1.54.0, with LVP_RUN_ORACLES=1): a negated LogsQL filter in extra_filters,
// with a _time range, a stream filter and a phrase inside, leaves the matching rows out of query, stats_query,
// stats_query_range and hits, and out of the field_values, streams and field_names listings; several extra_filters
// values are all applied; and the filter reaches a subquery (in(...)) too. The live tail is not served by the oracle.
//
// conformance: vl-extra-filters-negated-task-filter
func TestDeleteTombstoneExtraFiltersOnVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs against VictoriaLogs itself with LVP_RUN_ORACLES=1")
	}
	s0 := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	var store oraclerun.ServeDataSet
	row := func(i int, app, level, msg string) {
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: s0.Add(time.Duration(i) * time.Minute).UnixNano(),
			Stream: [][2]string{{"app", app}}, Fields: [][2]string{{"_msg", msg}, {"level", level}}})
	}
	// nginx: the stream a delete task runs over; api: a stream a subquery reads levels from.
	row(1, "nginx", "error", "error one")
	row(2, "nginx", "warn", "error two")
	row(3, "nginx", "info", "info three")
	row(4, "nginx", "warn", "warn four")
	row(5, "api", "error", "api error")
	row(6, "api", "warn", "api warn")
	row(7, "api", "info", "api info")
	window := "_time:[" + s0.Format(time.RFC3339) + ", " + s0.Add(time.Hour).Format(time.RFC3339) + "]"
	// The delete handler's filter shape: the request's time range and the query's filter.
	tombTwo := "-(" + window + ` {app="nginx"} "two")`
	tombWarn := "-(" + window + ` {app="nginx"} level:warn)`
	start, end := strconv.FormatInt(s0.UnixNano(), 10), strconv.FormatInt(s0.Add(2*time.Hour).UnixNano(), 10)
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{store})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Stop)
			call := func(path string, params url.Values) []byte {
				t.Helper()
				params.Set("start", start)
				params.Set("end", end)
				resp, err := http.PostForm(backend.URL+path, params)
				if err != nil {
					t.Fatal(err)
				}
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("%s %v: %d %s", path, params, resp.StatusCode, body)
				}
				return body
			}
			lines := func(body []byte) []string {
				var out []string
				sc := bufio.NewScanner(strings.NewReader(string(body)))
				for sc.Scan() {
					var r struct {
						Msg string `json:"_msg"`
					}
					if json.Unmarshal(sc.Bytes(), &r) == nil && r.Msg != "" {
						out = append(out, r.Msg)
					}
				}
				return out
			}
			count := func(body []byte) float64 { // a stats_query vector or stats_query_range matrix: the sum of its values
				var resp struct {
					Data struct {
						Result []struct {
							Value  []any   `json:"value"`
							Values [][]any `json:"values"`
						} `json:"result"`
					} `json:"data"`
				}
				if err := json.Unmarshal(body, &resp); err != nil {
					t.Fatalf("decode %s: %v", body, err)
				}
				sum := 0.0
				for _, s := range resp.Data.Result {
					values := s.Values
					if s.Value != nil {
						values = [][]any{s.Value}
					}
					for _, v := range values {
						f, _ := strconv.ParseFloat(v[1].(string), 64)
						sum += f
					}
				}
				return sum
			}
			hits := func(body []byte) float64 {
				var resp struct {
					Hits []struct {
						Total float64 `json:"total"`
					} `json:"hits"`
				}
				if err := json.Unmarshal(body, &resp); err != nil {
					t.Fatalf("decode %s: %v", body, err)
				}
				sum := 0.0
				for _, h := range resp.Hits {
					sum += h.Total
				}
				return sum
			}
			// query: the negated filter leaves the row out; two values are both applied.
			if got := lines(call("/select/logsql/query", url.Values{"query": {`{app="nginx"} | sort by (_time)`}})); len(got) != 4 {
				t.Fatalf("no extra_filters: %q", got)
			}
			if got := lines(call("/select/logsql/query", url.Values{"query": {`{app="nginx"} | sort by (_time)`}, "extra_filters": {tombTwo}})); strings.Join(got, ",") != "error one,info three,warn four" {
				t.Errorf("one tombstone: %q", got)
			}
			if got := lines(call("/select/logsql/query", url.Values{"query": {`{app="nginx"} | sort by (_time)`}, "extra_filters": {tombTwo, tombWarn}})); strings.Join(got, ",") != "error one,info three" {
				t.Errorf("two tombstones: %q", got)
			}
			// stats_query, stats_query_range and hits count without the row.
			if got := count(call("/select/logsql/stats_query", url.Values{"query": {`{app="nginx"} | stats count() n`}, "time": {end}, "extra_filters": {tombTwo}})); got != 3 {
				t.Errorf("stats_query with the tombstone: %v, want 3", got)
			}
			if got := count(call("/select/logsql/stats_query_range", url.Values{"query": {`{app="nginx"} | stats count() n`}, "step": {"1h"}, "extra_filters": {tombTwo}})); got != 3 {
				t.Errorf("stats_query_range with the tombstone: %v, want 3", got)
			}
			if got := hits(call("/select/logsql/hits", url.Values{"query": {`{app="nginx"}`}, "step": {"1h"}, "extra_filters": {tombTwo}})); got != 3 {
				t.Errorf("hits with the tombstone: %v, want 3", got)
			}
			// The field and stream listings apply the filter too (detected fields and detected field values read them).
			listing := func(path string, params url.Values) string {
				t.Helper()
				return string(call(path, params))
			}
			if got := listing("/select/logsql/field_values", url.Values{"query": {`{app="nginx"}`}, "field": {"level"}, "extra_filters": {tombWarn}}); strings.Contains(got, `"warn"`) {
				t.Errorf("field_values with the tombstone still lists warn: %s", got)
			}
			if got := listing("/select/logsql/streams", url.Values{"query": {`{app="nginx"}`}, "extra_filters": {`-({app="nginx"})`}}); strings.Contains(got, `app="nginx"`) {
				t.Errorf("streams with a tombstone on every nginx row still lists the stream: %s", got)
			}
			if got := listing("/select/logsql/field_names", url.Values{"query": {`*`}, "extra_filters": {`-(level:*)`}}); strings.Contains(got, `"level"`) {
				t.Errorf("field_names with a tombstone on every row holding level still lists it: %s", got)
			}
			// A subquery: the api rows whose level some nginx row has. Without the tombstone every level (3 rows);
			// with the tombstone on the nginx warn rows, which only the subquery reads, the api warn row goes too.
			sub := `{app="api"} level:in({app="nginx"} | fields level) | sort by (_time)`
			if got := lines(call("/select/logsql/query", url.Values{"query": {sub}})); len(got) != 3 {
				t.Fatalf("subquery without extra_filters: %q", got)
			}
			if got := lines(call("/select/logsql/query", url.Values{"query": {sub}, "extra_filters": {tombWarn}})); strings.Join(got, ",") != "api error,api info" {
				t.Errorf("subquery with the tombstone: %q, want the api error and info rows", got)
			}
		})
	}
}
