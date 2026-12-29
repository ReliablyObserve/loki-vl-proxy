package proxy

import (
	stdjson "encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The verdict probe against Loki's engine. A window of more canonical series than the series limit is read in time
// chunks, and the probe answers Loki's series-limit 400 from a count and a key listing when the parsed keys are
// alike-free. The rows below hold what the proof must tell apart; each is held to the status and the answer Loki's
// engine gives the same lines under the same limit (recorded: LVP_RUN_ORACLES=1 records them again):
//
//   - plain keys over the limit: Loki answers 400, and the probe decides it;
//   - two spellings of one key whose canonical count passes the limit while Loki's named count does not: Loki answers
//     200, the probe must not abort;
//   - the same two spellings with Loki's count over the limit too (400);
//   - a key named like a stream label (Loki names it app_extracted), over and within the limit;
//   - a key beside its own renamed spelling (app and app_extracted name one Loki label) whose canonical count passes the
//     limit while Loki's does not: Loki answers 200, the probe must not abort;
//   - a dotted key Loki sanitizes to a stream label's name (service.name, named service_name_extracted), over the limit;
//   - a nested key over the limit.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge, semantics/unwrap-bare-root-alike-keys-merge
func TestRootSeriesVerdictMatchesLoki(t *testing.T) {
	enableRootSeriesVerdict(t)
	const limit = 10_000
	start := int64(1_700_000_000_000_000_000)
	start -= start % int64(time.Minute)
	step, window := 20*time.Second, 40*time.Second
	_ = step
	end := start + int64(time.Hour)
	span := end - start + int64(window)
	from := start - int64(window)
	for _, tc := range []struct {
		name   string
		n      int
		labels func(i int) map[string]string
		nested bool
		status int
		// chunked is false for a window of few series: one stats read holds it, and no chunks (no probe) are read.
		chunked bool
	}{
		{"plain keys over the limit", 10_200, func(i int) map[string]string { return map[string]string{"req": "r" + strconv.Itoa(i)} }, false, 400, true},
		{"alike keys, Loki within the limit", 12_000, func(i int) map[string]string {
			return map[string]string{alikeSpelling(i): "e" + strconv.Itoa(i/2)}
		}, false, 200, true},
		{"alike keys, Loki over the limit", 22_000, func(i int) map[string]string {
			return map[string]string{alikeSpelling(i): "e" + strconv.Itoa(i/2)}
		}, false, 400, true},
		{"a key named like a stream label, over the limit", 10_200, func(i int) map[string]string { return map[string]string{"app": "x" + strconv.Itoa(i)} }, false, 400, true},
		{"a key named like a stream label, within the limit", 10_200, func(i int) map[string]string { return map[string]string{"app": "x" + strconv.Itoa(i%5)} }, false, 200, false},
		{"a key beside its renamed spelling, Loki within the limit", 12_000, func(i int) map[string]string {
			if i%2 == 1 {
				return map[string]string{"app_extracted": "e" + strconv.Itoa(i/2)}
			}
			return map[string]string{"app": "e" + strconv.Itoa(i/2)}
		}, false, 200, true},
		{"a dotted key named like a stream label, over the limit", 10_200, func(i int) map[string]string { return map[string]string{"service.name": "x" + strconv.Itoa(i)} }, false, 400, true},
		{"a nested key over the limit", 10_200, func(i int) map[string]string { return map[string]string{"o.p": "v" + strconv.Itoa(i)} }, true, 400, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rows []vlemu.Row
			stream := oraclerun.EngineStream{Labels: map[string]string{"app": "dw", "pod": "a", "service_name": "dw"}}
			for i := 0; i < tc.n; i++ {
				ts := from + int64(i)*span/int64(tc.n) + 1
				labels := tc.labels(i)
				row := dynWindowRow(ts, "a", "json", labels, float64(i%7))
				if tc.nested {
					row.Msg = `{"amount":` + strconv.Itoa(i%7) + `,"o":{"p":` + strconv.Quote(labels["o.p"]) + `}}`
				}
				rows = append(rows, row)
				stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: ts, Line: row.Msg, Metadata: map[string]string{"detected_level": "unknown"}})
			}
			query := `sum_over_time({app="dw"} | json | unwrap amount [40s])`
			req := lokiMetricRequest("r", query, start/1e9, end/1e9, step)
			answers := lokiEngineAnswers(t, "root-series-verdict-"+strings.NewReplacer(" ", "-", ",", "").Replace(tc.name),
				[]oraclerun.EngineDataSet{{Streams: []oraclerun.EngineStream{stream}, Requests: []oraclerun.EngineRequest{req}, MaxSeries: limit}})
			loki := answers["r"]
			if loki.Status != tc.status {
				t.Fatalf("Loki answered %d, the row expects %d: %s", loki.Status, tc.status, loki.Error)
			}
			old := maxStatsBucketResponseBytes
			maxStatsBucketResponseBytes = 256 << 10
			t.Cleanup(func() { maxStatsBucketResponseBytes = old })
			target := "/loki/api/v1/query_range?" + url.Values{"query": {query}, "start": {strconv.FormatInt(start/1e9, 10)},
				"end": {strconv.FormatInt(end/1e9, 10)}, "step": {"20"}}.Encode()
			// The key listing names the parsed keys of the rows, as VictoriaLogs lists the fields the parser unpacked.
			keys := map[string]bool{}
			for _, row := range rows {
				for k := range row.Labels {
					keys["__lvp_p_"+k] = true
				}
			}
			wrap := func(h http.Handler) http.Handler {
				inner := listing(len(rows))(h)
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_ = r.ParseForm()
					if r.URL.Path == "/select/logsql/query" && strings.HasSuffix(r.Form.Get("query"), "| field_names") {
						for k := range keys {
							_, _ = w.Write([]byte(`{"name":` + strconv.Quote(k) + `,"hits":"1"}` + "\n"))
						}
						return
					}
					inner.ServeHTTP(w, r)
				})
			}
			code, got, _, outcomes, body := rootRunOutcomes(t, rows, limit, wrap, target)
			if code != loki.Status {
				t.Fatalf("answered %d, Loki %d: %s (Loki: %s)", code, loki.Status, body, loki.Error)
			}
			if outcomes["eligible"] != map[bool]int{true: 1, false: 0}[tc.chunked] {
				t.Fatalf("the request did not reach the verdict probe: %v", outcomes)
			}
			if loki.Status == 200 {
				var want any
				if err := stdjson.Unmarshal(loki.Body, &want); err != nil {
					t.Fatal(err)
				}
				sortMatrix(want)
				if diff := raceAnswerDiff(got, want, "$"); diff != "" {
					t.Fatalf("answer differs from Loki's: %s", diff)
				}
				if outcomes["over"] != 0 {
					t.Fatalf("the probe aborted a window Loki answers: %v", outcomes)
				}
			} else if !strings.Contains(string(body), "maximum number of series (10000) reached") || !strings.Contains(loki.Error+string(loki.Body), "maximum number of series (10000) reached") {
				t.Fatalf("answer %s, Loki %s%s", body, loki.Error, loki.Body)
			}
			t.Logf("Loki %d, verdict outcomes %v", loki.Status, outcomes)
		})
	}
}

// alikeSpelling is the key of the i-th line: two spellings Loki names zone_code.
func alikeSpelling(i int) string {
	if i%2 == 1 {
		return "zone.code"
	}
	return "zone_code"
}
