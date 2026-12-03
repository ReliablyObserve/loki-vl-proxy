package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// An ungrouped sum over both `| json` and `| logfmt` with a label filter after them, over a stream holding JSON lines,
// logfmt lines and logfmt lines with a JSON body: Loki runs both parsers on every line, so a JSON line keeps the labels
// the JSON parser wrote. The parser probe dropped one parser for such a query (preferWorkingParser), so the lines only
// the dropped parser reads lost the label the filter reads.

func mixedUngroupedData(s0 time.Time) (oraclerun.EngineStream, oraclerun.ServeDataSet) {
	stream := oraclerun.EngineStream{Labels: map[string]string{"app": "mixed-ungrouped"}}
	var store oraclerun.ServeDataSet
	levels := []string{"info", "warn", "error", "debug"}
	for i := 0; i < 60; i++ {
		ts := s0.Add(time.Duration(i) * 5 * time.Second)
		level := levels[i%4]
		var line string
		switch i % 5 {
		case 0, 1: // JSON only
			line = fmt.Sprintf(`{"level":%q,"msg":"request handled","caller":"handler%d.go:1","pod_id":"p-%d","payload":"x%d"}`, level, i%3, i%2, i)
		case 2, 3: // logfmt only
			line = fmt.Sprintf(`level=%s msg="request handled" caller=handler%d.go:1 pod_id=p-%d payload=x%d`, level, i%3, i%2, i)
		default: // a logfmt prefix with a JSON body
			line = fmt.Sprintf(`level=%s caller=handler%d.go:1 msg="forwarded body" {"pod_id":"p-%d","payload":"x%d"}`, level, i%3, i%2, i)
		}
		stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line, Metadata: map[string]string{"detected_level": level}})
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", "mixed-ungrouped"}}, Fields: [][2]string{{"_msg", line}}})
	}
	return stream, store
}

var mixedUngroupedQueries = []string{
	`sum(count_over_time({app="mixed-ungrouped"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`,
	`sum by () (count_over_time({app="mixed-ungrouped"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`,
	`sum(rate({app="mixed-ungrouped"} | json | logfmt | drop __error__, __error_details__ | caller="handler1.go:1" [1m]))`,
	`sum(count_over_time({app="mixed-ungrouped"} | json | logfmt | drop __error__, __error_details__ | pod_id="p-1" [1m]))`,
	`sum(count_over_time({app="mixed-ungrouped"} | logfmt | json | drop __error__, __error_details__ | caller!="" [1m]))`,
	`sum(count_over_time({app="mixed-ungrouped"} | json | logfmt | caller!="" [1m]))`,
	`sum(bytes_over_time({app="mixed-ungrouped"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`,
	// The parser-skip controls: no stage reads a label, Loki runs no parser.
	`sum(count_over_time({app="mixed-ungrouped"} | json | logfmt [1m]))`,
	`sum(count_over_time({app="mixed-ungrouped"} | json | logfmt | drop __error__, __error_details__ [1m]))`,
	// A label filter before the parsers reads no parsed label (perf-smoke DL4): the sum keeps the route it had before
	// the class, held to Loki here as a range and an instant query.
	`sum(count_over_time({app="mixed-ungrouped"} | detected_level="info" | json | logfmt | drop __error__, __error_details__ [1m]))`,
	`sum(count_over_time({app="mixed-ungrouped"} | detected_level="info" | json | logfmt | drop __error__, __error_details__ [5m]))`,
}

// mixedUngroupedInstant are the queries of mixedUngroupedQueries also asked as instant queries at the end of the data.
var mixedUngroupedInstant = []string{
	`sum(count_over_time({app="mixed-ungrouped"} | detected_level="info" | json | logfmt | drop __error__, __error_details__ [5m]))`,
	`sum(count_over_time({app="mixed-ungrouped"} | json | logfmt | drop __error__, __error_details__ | caller!="" [5m]))`,
}

// TestMixedParserUngroupedSumMatchesLoki: the ungrouped sums answer what Loki answers (recorded with the engine
// oracle) over VictoriaLogs v1.49.0 and v1.54.0 themselves (test/oracle/vl serve, LVP_RUN_ORACLES=1).
//
// conformance: semantics/ungrouped-mixed-parser-sum-filter, semantics/two-parsers-keep-one
func TestMixedParserUngroupedSumMatchesLoki(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	stream, store := mixedUngroupedData(s0)
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{stream}}
	queries := append([]string{}, mixedUngroupedQueries...)
	for i, q := range mixedUngroupedQueries {
		set.Requests = append(set.Requests, lokiMetricRequest(fmt.Sprintf("mixed-ungrouped/%d", i), q, s0.Add(time.Minute).UnixNano(), s0.Add(5*time.Minute).UnixNano(), time.Minute))
	}
	for i, q := range mixedUngroupedInstant {
		queries = append(queries, q)
		set.Requests = append(set.Requests, lokiMetricRequest(fmt.Sprintf("mixed-ungrouped/instant/%d", i), q, 0, s0.Add(5*time.Minute).UnixNano(), 0))
	}
	answers := lokiEngineAnswers(t, "mixed_parser_ungrouped_sum", []oraclerun.EngineDataSet{set})
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("requires VictoriaLogs (test/oracle/vl serve): LVP_RUN_ORACLES=1")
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
			p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			for i, request := range set.Requests {
				path := "/loki/api/v1/query_range?"
				if request.Instant {
					path = "/loki/api/v1/query?"
				}
				got := doCompatProxyRequest(p, path+request.Form, nil)
				want := answers[request.ID]
				reference := recordedParserCase{Status: want.Status, Response: want.Body}
				if want.Status != 200 {
					reference.Response, _ = json.Marshal(want.Error) // Loki's error text
				}
				if err := recordedParserDifference(reference, got.Code, got.Body.Bytes()); err != nil {
					t.Errorf("%s %s: %v", request.ID, queries[i], err)
				}
			}
		})
	}
}
