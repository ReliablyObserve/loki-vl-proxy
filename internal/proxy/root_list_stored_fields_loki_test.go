package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// A JSON line pushed with VictoriaLogs' default message parsing is stored as fields, without the line. A root function
// over an extraction list cannot then prove that its series carry the listed labels alone (the other fields could be
// structured metadata), so it keeps the route the main branch had: every answer below is main's, recorded by running
// this test there (testdata/list_stored_json_main.json). The sum, max and min of a json list also give Loki's points.
//
// conformance: semantics/unwrap-bare-root-sum-series
func TestListOverStoredJSONFieldsAnswersAsMain(t *testing.T) {
	stream := oraclerun.EngineStream{Labels: map[string]string{"app": "stored", "service_name": "stored", "detected_level": "unknown"}}
	var store oraclerun.ServeDataSet
	i := 0
	for at := (exactStart - 70) * int64(time.Second); at <= (exactStart+exactSpan)*int64(time.Second); at += 7 * int64(time.Second) {
		amount, id := []string{"1", "2", "5"}[i%3], fmt.Sprint(i)
		stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: at, Line: `{"currency":"USD","provider":"acme","amount":"` + amount + `","id":"` + id + `"}`})
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: at, Stream: [][2]string{{"app", "stored"}, {"service_name", "stored"}},
			Fields: [][2]string{{"_msg", "missing _msg field"}, {"currency", "USD"}, {"provider", "acme"}, {"amount", amount}, {"id", id}}})
		i++
	}
	type query struct {
		id, text string
		loki     bool
	}
	var queries []query
	for _, parser := range []struct{ id, text string }{
		{"json-list", "json currency,amount"},
		{"json-alias", `json cur="currency",amount="amount"`},
		{"logfmt-list", "logfmt currency,amount"},
		{"logfmt-alias", `logfmt cur="currency",amount="amount"`},
	} {
		for _, fn := range []string{"sum", "avg", "max", "min"} {
			text := fn + `_over_time({app="stored"} | ` + parser.text + ` | unwrap amount [1m])`
			loki := fn != "avg" && (parser.id == "json-list" || parser.id == "json-alias")
			queries = append(queries, query{parser.id + "-" + fn, text, loki})
		}
	}
	full := `sum_over_time({app="stored"} | logfmt | unwrap amount [1m])`
	queries = append(queries, query{"logfmt-full-sum", full, false}, query{"logfmt-full-operand", full + " * 2", false}, query{"logfmt-full-ranked", "topk(3, " + full + ")", false})
	sum := `sum_over_time({app="stored"} | json currency,amount | unwrap amount [1m])`
	queries = append(queries, query{"operand", sum + " * 2", false}, query{"ranked", "topk(3, " + sum + ")", false})
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{stream}}
	for _, q := range queries {
		set.Requests = append(set.Requests, lokiMetricRequest(q.id, q.text, exactStart, exactStart+exactSpan, 10*time.Second))
	}
	answers := lokiEngineAnswers(t, "stored_json", []oraclerun.EngineDataSet{set})
	golden := filepath.Join("testdata", "list_stored_json_main.json")
	record := os.Getenv("LVP_RECORD_AS_MAIN") == "1"
	want := map[string]map[string]map[string]map[int64]string{}
	if !record {
		raw, err := os.ReadFile(golden)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &want); err != nil {
			t.Fatal(err)
		}
	}
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			vl, done := openRecordedVL(t, "stored_json_"+version.name, version.modfile, store)
			defer done()
			backend := httptest.NewServer(vl)
			defer backend.Close()
			got := map[string]map[string]map[int64]string{}
			for n, q := range queries {
				cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
				cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
				p, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+set.Requests[n].Form, map[string]string{"X-Scope-OrgID": "0"})
				closeTestProxy(p)
				if res.Code != http.StatusOK {
					t.Fatalf("%s: %d %.300s (not recorded: %v)", q.text, res.Code, res.Body.String(), vl.missing)
				}
				series, err := decodeLokiSeries(res.Body.Bytes())
				if err != nil {
					t.Fatal(err)
				}
				got[q.id] = series.Points
				if !record && !reflect.DeepEqual(series.Points, want[version.name][q.id]) {
					t.Errorf("%s: %d series %.300v, main answered %d %.300v", q.id, len(series.Points), series.Points, len(want[version.name][q.id]), want[version.name][q.id])
				}
				if !q.loki {
					continue
				}
				loki, err := decodeLokiSeries(answers[q.id].Body)
				if err != nil {
					t.Fatal(err)
				}
				// Loki's one series carries the listed label; main's does not (a difference main has), its points are Loki's.
				if len(loki.Points) != 1 || len(series.Points) != 1 {
					t.Fatalf("%s: proxy %d series, Loki %d", q.id, len(series.Points), len(loki.Points))
				}
				if !reflect.DeepEqual(onlySeries(series.Points), onlySeries(loki.Points)) {
					t.Errorf("%s: proxy %v, Loki %v", q.id, onlySeries(series.Points), onlySeries(loki.Points))
				}
			}
			if record {
				want[version.name] = got
			}
		})
	}
	if record {
		raw, err := json.MarshalIndent(want, "", " ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(golden, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func onlySeries(series map[string]map[int64]string) map[int64]string {
	for _, points := range series {
		return points
	}
	return nil
}
