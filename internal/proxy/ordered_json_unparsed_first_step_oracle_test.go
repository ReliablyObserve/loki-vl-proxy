package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

var (
	oracleSeriesPodRE = regexp.MustCompile(`for series: '\{.*?pod="([^"]*)".*?\}'\.`)
	oracleAnySeriesRE = regexp.MustCompile(`for series: '\{.*?\}'\.`)
)

// The series a `| json` metric's pipeline error names, against Loki's engine and VictoriaLogs v1.49.0 and v1.54.0
// over one data set: streams of logfmt lines (every one a line the parser rejects) whose pod changes every two
// minutes, as on the bench stack. Loki, asked each request again and again, names only series of the first step
// whose window holds such a line (the meaning lokiFirstStepPods writes, checked here against Loki itself); the
// proxy, over the real VictoriaLogs query server, answers Loki's status and error text with a series of that step
// too. Before the earliest-row lookup the proxy named whichever row VictoriaLogs' `limit 1` reached first, which on
// this data lies after the first step's window.
//
// conformance: quality/pipeline-error-series-chosen-at-random
func TestUnparsedLineErrorSeriesMatchesLokiFirstStep(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs the Loki engine and VictoriaLogs oracles: LVP_RUN_ORACLES=1")
	}
	quietProxyLog(t)
	const s = int64(time.Second)
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	var rows []firstStepRow
	var streams []oraclerun.EngineStream
	var vlRows []oraclerun.ServeRow
	for _, app := range []string{"payment", "worker", "auth"} {
		for slot := 0; slot < 45; slot++ { // 90 minutes, a new pod every two minutes
			pod := fmt.Sprintf("%s-%02d", app, slot)
			labels := map[string]string{"env": "p", "app": app, "level": "info", "pod": pod}
			var entries []oraclerun.EngineEntry
			for k := 0; k < 12; k++ {
				at := t0.Add(time.Duration(slot)*2*time.Minute + time.Duration(k)*10*time.Second + time.Duration(len(app))*time.Millisecond)
				line := fmt.Sprintf(`level=info msg="payment processed" n=%d`, k)
				entries = append(entries, oraclerun.EngineEntry{TS: at.UnixNano(), Line: line})
				rows = append(rows, firstStepRow{at, pod})
				vlRows = append(vlRows, oraclerun.ServeRow{TS: at.UnixNano(),
					Stream: [][2]string{{"app", app}, {"env", "p"}, {"level", "info"}, {"pod", pod}},
					Fields: [][2]string{{"_msg", line}}})
			}
			streams = append(streams, oraclerun.EngineStream{Labels: labels, Entries: entries})
		}
	}
	type request struct {
		name          string
		start, end    time.Time
		step, window  time.Duration
		wantFirstPods map[string]bool
	}
	var requests []request
	for _, r := range []struct {
		name         string
		offset, span time.Duration
		step, window time.Duration
	}{
		{"1h step 5s range 5m", 20 * time.Minute, time.Hour, 5 * time.Second, 5 * time.Minute},
		{"1h step 60s range 1m", 30 * time.Minute, time.Hour, time.Minute, time.Minute},
		{"start before the data", -3 * time.Minute, time.Hour, 15 * time.Second, 5 * time.Minute},
	} {
		start := t0.Add(r.offset)
		requests = append(requests, request{r.name, start, start.Add(r.span), r.step, r.window,
			lokiFirstStepPods(rows, start, start.Add(r.span), r.step, r.window)})
	}
	query := func(r request) string {
		return fmt.Sprintf(`sum by (level) (rate({env="p"} | json [%ds]))`, int(r.window/time.Second))
	}
	form := func(r request) url.Values {
		return url.Values{"query": {query(r)}, "start": {strconv.FormatInt(r.start.Unix(), 10)}, "end": {strconv.FormatInt(r.end.Unix(), 10)}, "step": {strconv.FormatInt(int64(r.step/time.Second), 10)}}
	}

	// Loki: every series it names, over repeats of each request, is one of the first failing step's.
	const repeats = 20
	set := oraclerun.EngineDataSet{Streams: streams}
	for i, r := range requests {
		for k := 0; k < repeats; k++ {
			set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: fmt.Sprintf("%d-%d", i, k), Form: form(r).Encode()})
		}
	}
	loki, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), []oraclerun.EngineDataSet{set})
	if err != nil {
		t.Fatal(err)
	}
	lokiText := map[int]string{}
	for i, r := range requests {
		named := map[string]int{}
		for k := 0; k < repeats; k++ {
			a := loki[fmt.Sprintf("%d-%d", i, k)]
			m := oracleSeriesPodRE.FindStringSubmatch(a.Error)
			if a.Status != http.StatusBadRequest || m == nil {
				t.Fatalf("%s: Loki %d %q, want a pipeline error", r.name, a.Status, a.Error)
			}
			if !r.wantFirstPods[m[1]] {
				t.Fatalf("%s: Loki named %s, outside the first failing step %v: the model is wrong", r.name, m[1], r.wantFirstPods)
			}
			named[m[1]]++
			lokiText[i] = a.Error
		}
		t.Logf("%s: Loki named %v of the first step's %d series", r.name, named, len(r.wantFirstPods))
	}

	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile,
				[]oraclerun.ServeDataSet{{Tenant: 10, Rows: vlRows}}) // team-a's account in the test proxy
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Stop)
			for i, r := range requests {
				// A fresh proxy per request: nothing remembered from another request.
				p := newCompatTestProxy(t, backend.URL)
				p.storeBackendVersion(version.name, version.name)
				rec := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+form(r).Encode(), map[string]string{"X-Scope-OrgID": "team-a"})
				m := oracleSeriesPodRE.FindStringSubmatch(rec.Body.String())
				if rec.Code != http.StatusBadRequest || m == nil {
					t.Fatalf("%s: proxy %d %s, want Loki's pipeline error", r.name, rec.Code, rec.Body.String())
				}
				if !r.wantFirstPods[m[1]] {
					t.Errorf("%s: the proxy named %s, a series Loki could not have named (its first failing step holds %v)", r.name, m[1], r.wantFirstPods)
				}
				// Status and text are Loki's but for the series.
				text := rec.Body.String()
				var body struct {
					Error string `json:"error"`
				}
				if json.Unmarshal(rec.Body.Bytes(), &body) == nil && body.Error != "" {
					text = body.Error
				}
				if got, want := oracleAnySeriesRE.ReplaceAllString(text, "for series: <series>."), oracleAnySeriesRE.ReplaceAllString(lokiText[i], "for series: <series>."); strings.TrimSpace(got) != strings.TrimSpace(want) {
					t.Errorf("%s: text %q, Loki's %q", r.name, got, want)
				}
			}
		})
	}
}
