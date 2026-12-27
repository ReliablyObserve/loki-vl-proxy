//go:build e2e

package e2e_compat

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
)

// jsonVolumeStreamLine is one fixture line of a stream; level is the stream
// label, empty for a stream without one. meta is optional structured
// metadata in its Loki spelling and vlMeta the same values as VictoriaLogs
// stores them (service_version as service.version).
type jsonVolumeStreamLine struct {
	ts     time.Time
	level  string
	msg    string
	meta   map[string]string
	vlMeta map[string]string
	// labels are further stream labels (severity, detected_level, ...).
	labels map[string]string
}

// vlQueryRecorder forwards to VictoriaLogs and records each request path with
// its LogsQL query.
type vlQueryRecorder struct {
	mu      sync.Mutex
	calls   []string
	windows [][2]time.Time
}

func (rec *vlQueryRecorder) reset() []string {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	calls := rec.calls
	rec.calls = nil
	rec.windows = nil
	return calls
}

// newJSONVolumeRouteProxy starts an in-process proxy with the
// patterns-autodetect label flags whose backend requests are recorded.
func newJSONVolumeRouteProxy(t *testing.T) (string, *vlQueryRecorder) {
	t.Helper()
	return newJSONVolumeRouteProxyWithRowLimit(t, 0)
}

// newJSONVolumeRouteProxyWithRowLimit is newJSONVolumeRouteProxy with
// -manual-range-metric-row-limit set (0: the default), so a query that falls
// back to the raw-row evaluator over more rows fails with the limit error.
func newJSONVolumeRouteProxyWithRowLimit(t *testing.T, rowLimit int) (string, *vlQueryRecorder) {
	t.Helper()
	return newJSONVolumeRouteProxyWithLimits(t, rowLimit, 0)
}

// newJSONVolumeRouteProxyWithLimits is newJSONVolumeRouteProxyWithRowLimit with
// -max-stats-query-series set too (0: the default).
func newJSONVolumeRouteProxyWithLimits(t *testing.T, rowLimit, seriesLimit int) (string, *vlQueryRecorder) {
	t.Helper()
	return newJSONVolumeRouteProxyWithConfig(t, func(cfg *proxy.Config) {
		cfg.RangeMetricRowLimit = rowLimit
		cfg.MaxStatsQuerySeries = seriesLimit
	})
}

// newJSONVolumeRouteProxyWithConfig is newJSONVolumeRouteProxy with the proxy's
// configuration adjusted by set (a series limit, a row limit).
func newJSONVolumeRouteProxyWithConfig(t *testing.T, set func(*proxy.Config)) (string, *vlQueryRecorder) {
	t.Helper()
	return newJSONVolumeRouteProxyServing(t, set, false)
}

// newJSONVolumeRouteProxyDeterministic is newJSONVolumeRouteProxy with every request marked
// proxy.WithDeterministicProbes: the probes of a request all run out, so the recorder counts each of them. Unmarked, the
// first risky verdict cancels the probes beside it, and a probe cancelled before it reached the recorder is not counted
// (1 in 25 requests on v1.49.0 and on v1.56.0, main included).
func newJSONVolumeRouteProxyDeterministic(t *testing.T) (string, *vlQueryRecorder) {
	t.Helper()
	return newJSONVolumeRouteProxyServing(t, func(*proxy.Config) {}, true)
}

func newJSONVolumeRouteProxyServing(t *testing.T, set func(*proxy.Config), deterministic bool) (string, *vlQueryRecorder) {
	t.Helper()
	target, err := url.Parse(vlURL)
	if err != nil {
		t.Fatal(err)
	}
	rec := &vlQueryRecorder{}
	forward := httputil.NewSingleHostReverseProxy(target)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		form, _ := url.ParseQuery(string(body))
		query := form.Get("query")
		if query == "" {
			query = r.URL.Query().Get("query")
		}
		rec.mu.Lock()
		rec.calls = append(rec.calls, r.URL.Path+" "+query)
		if r.URL.Path == "/select/logsql/query" {
			start, end := form.Get("start"), form.Get("end")
			if start == "" {
				start = r.URL.Query().Get("start")
			}
			if end == "" {
				end = r.URL.Query().Get("end")
			}
			from, e1 := time.Parse(time.RFC3339Nano, start)
			to, e2 := time.Parse(time.RFC3339Nano, end)
			if e1 == nil && e2 == nil {
				rec.windows = append(rec.windows, [2]time.Time{from, to})
			}
		}
		rec.mu.Unlock()
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(backend.Close)

	cfg := proxy.Config{
		BackendURL: backend.URL, Cache: cache.NewDisabled(), LogLevel: "error",
		LabelStyle: proxy.LabelStyleUnderscores, MetadataFieldMode: proxy.MetadataFieldModeHybrid, EmitStructuredMetadata: true,
	}
	set(&cfg)
	p, err := proxy.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Shutdown(context.Background()) })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.ValidateBackendVersionCompatibility(ctx); err != nil {
		t.Fatalf("backend version probe: %v", err)
	}
	mux := http.NewServeMux()
	p.RegisterProxyRoutes(mux)
	p.RegisterMetricsRoute(mux)
	var handler http.Handler = mux
	if deterministic {
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mux.ServeHTTP(w, r.WithContext(proxy.WithDeterministicProbes(r.Context())))
		})
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server.URL, rec
}

// ingestJSONVolumeFixture writes byte-identical lines into Loki and
// VictoriaLogs, with level as a stream label where the stream has one, and
// proves both backends hold every line of each app.
func ingestJSONVolumeFixture(t *testing.T, apps map[string][]jsonVolumeStreamLine) {
	t.Helper()
	var streams []any
	for app, lines := range apps {
		var vlRows strings.Builder
		// Structured metadata is no stream field: each app names its own.
		streamFields := map[string]bool{"app": true}
		type lokiStream struct {
			labels map[string]string
			values []any
		}
		byLabels := map[string]*lokiStream{}
		for _, line := range lines {
			fields := map[string]string{"_time": line.ts.UTC().Format(time.RFC3339Nano), "_msg": line.msg, "app": app}
			labels := map[string]string{"app": app}
			if line.level != "" {
				fields["level"] = line.level
				labels["level"] = line.level
				streamFields["level"] = true
			}
			for k, v := range line.labels {
				fields[k], labels[k] = v, v
				streamFields[k] = true
			}
			for k, v := range line.vlMeta {
				fields[k] = v
			}
			row, _ := json.Marshal(fields)
			vlRows.Write(row)
			vlRows.WriteByte('\n')
			entry := []any{strconv.FormatInt(line.ts.UnixNano(), 10), line.msg}
			if len(line.meta) > 0 {
				entry = append(entry, line.meta)
			}
			key := fmt.Sprint(labels)
			if byLabels[key] == nil {
				byLabels[key] = &lokiStream{labels: labels}
			}
			byLabels[key].values = append(byLabels[key].values, entry)
		}
		for _, stream := range byLabels {
			streams = append(streams, map[string]any{"stream": stream.labels, "values": stream.values})
		}
		names := make([]string, 0, len(streamFields))
		for name := range streamFields {
			names = append(names, name)
		}
		sort.Strings(names)
		status, body := hardeningRequest(t, http.MethodPost, vlURL+"/insert/jsonline?_stream_fields="+strings.Join(names, ","), vlRows.String(), map[string]string{"Content-Type": "application/stream+json"})
		if status != http.StatusOK {
			t.Fatalf("VL ingest: %d %s", status, body)
		}
	}
	payload, _ := json.Marshal(map[string]any{"streams": streams})
	status, body := hardeningRequest(t, http.MethodPost, lokiURL+"/loki/api/v1/push", string(payload), map[string]string{"Content-Type": "application/json", "X-Scope-OrgID": "0"})
	if status != http.StatusNoContent {
		t.Fatalf("Loki ingest: %d %s", status, body)
	}
	forceVLFlush(t)
	// The fixture is older than query_ingesters_within, so Loki serves it only
	// after the ingester flushes it to the store.
	if status, body := hardeningRequest(t, http.MethodPost, lokiURL+"/flush", "", nil); status >= 300 {
		t.Fatalf("Loki flush: %d %s", status, body)
	}
	deadline := time.Now().Add(180 * time.Second)
	for {
		pending := ""
		for app, lines := range apps {
			fx := slidingLiveFixture{app: app}
			for _, line := range lines {
				fx.lines = append(fx.lines, slidingLiveLine{ts: line.ts, msg: line.msg})
			}
			if lokiCount, vlCount := slidingFixtureCounts(t, fx); lokiCount != len(lines) || vlCount != len(lines) {
				pending += fmt.Sprintf(" %s: fixture=%d loki=%d victorialogs=%d;", app, len(lines), lokiCount, vlCount)
			}
		}
		if pending == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("backends not healthy:%s", pending)
		}
		time.Sleep(time.Second)
	}
}

// Grafana Explore's logs volume for `{...} | json` groups by level and
// detected_level with parser errors dropped. It must match Loki without
// scanning raw rows, including unparseable lines, levels stored only in the
// JSON body and JSON keys that collide with stream labels; a level-less line
// that Loki parses partially keeps the exact raw evaluator.
func TestRangeMetricCompatibilityJSONLogsVolume(t *testing.T) {
	now := time.Now()
	app := fmt.Sprintf("json-volume-%d", now.UnixNano())
	partial := fmt.Sprintf("json-volume-partial-%d", now.UnixNano())
	plain := fmt.Sprintf("level-volume-plain-%d", now.UnixNano())
	logfmt := fmt.Sprintf("level-volume-logfmt-%d", now.UnixNano())
	logfmtRisk := fmt.Sprintf("level-volume-logfmt-risk-%d", now.UnixNano())
	s0 := now.Add(-9 * time.Hour).Truncate(time.Hour)
	fixture := map[string][]jsonVolumeStreamLine{}
	for i := 0; i < 60; i++ { // one tick every 10s for 10 minutes
		tick := s0.Add(time.Duration(i) * 10 * time.Second)
		at := func(k int) time.Time { return tick.Add(time.Duration(k) * time.Second) }
		fixture[app] = append(fixture[app],
			// A JSON key colliding with a stream label becomes level_extracted.
			jsonVolumeStreamLine{ts: at(0), level: "info", msg: fmt.Sprintf(`{"level":"error","msg":"collision %d"}`, i)},
			jsonVolumeStreamLine{ts: at(1), level: "warn", msg: fmt.Sprintf(`{"msg": "truncated %d`, i)},
			jsonVolumeStreamLine{ts: at(2), level: "", msg: fmt.Sprintf(`{"level":"debug","n":%d}`, i)},
			jsonVolumeStreamLine{ts: at(3), level: "", msg: fmt.Sprintf(`{"counter":%d}`, i)},
			jsonVolumeStreamLine{ts: at(4), level: "", msg: fmt.Sprintf("plain text line %d", i)},
			jsonVolumeStreamLine{ts: at(5), level: "info", msg: fmt.Sprintf(`{"app":"json-shadow","level":"info","n":%d}`, i)},
		)
		fixture[partial] = append(fixture[partial],
			jsonVolumeStreamLine{ts: at(0), level: "info", msg: fmt.Sprintf(`{"msg":"ok %d"}`, i)},
			jsonVolumeStreamLine{ts: at(1), level: "", msg: fmt.Sprintf(`{"level":"error","msg": truncated %d`, i)},
			jsonVolumeStreamLine{ts: at(2), level: "", msg: fmt.Sprintf(` {"level":"warn","n":%d}`, i)},
			// Loki trims spaces around keys and skips array values.
			jsonVolumeStreamLine{ts: at(3), level: "", msg: fmt.Sprintf(`{" level ":"debug","n":%d}`, i)},
			jsonVolumeStreamLine{ts: at(4), level: "", msg: fmt.Sprintf(`{"level":["error"],"n":%d}`, i)},
		)
		// Level-less lines carry no level in the body, so Loki's ingest-time
		// detected_level is unknown for them; the last line's body holds one.
		fixture[plain] = append(fixture[plain],
			jsonVolumeStreamLine{ts: at(0), level: "info", msg: fmt.Sprintf("request served %d", i)},
			jsonVolumeStreamLine{ts: at(1), level: "debug", msg: fmt.Sprintf("cache probe %d", i)},
			jsonVolumeStreamLine{ts: at(2), level: "", msg: fmt.Sprintf("op=select n=%d", i)},
			// Loki's ingest reads a level key of the body whatever the query parses.
			jsonVolumeStreamLine{ts: at(3), level: "", msg: fmt.Sprintf("level=warn op=update n=%d", i)},
		)
		fixture[logfmt] = append(fixture[logfmt],
			jsonVolumeStreamLine{ts: at(0), level: "info", msg: fmt.Sprintf("level=error msg=collision n=%d", i)},
			jsonVolumeStreamLine{ts: at(1), level: "", msg: fmt.Sprintf(`level=warn op=update msg="slow query" n=%d`, i)},
			jsonVolumeStreamLine{ts: at(2), level: "", msg: fmt.Sprintf("op=select n=%d", i)},
			jsonVolumeStreamLine{ts: at(3), level: "", msg: fmt.Sprintf(`{"msg":"json body","n":%d}`, i)},
		)
		fixture[logfmtRisk] = append(fixture[logfmtRisk],
			jsonVolumeStreamLine{ts: at(0), level: "", msg: fmt.Sprintf("n=%d\tlevel=warn", i)},
		)
	}
	ingestJSONVolumeFixture(t, fixture)

	route, recorder := newJSONVolumeRouteProxy(t)
	targets := map[string]string{"proxy": proxyURL, "patterns-autodetect": patternsAutodetectProxyURL, "in-process": route}
	start, end := s0.Add(-2*time.Minute), s0.Add(12*time.Minute)
	for _, tc := range []struct {
		query   string
		step    time.Duration
		pushed  bool
		minimum int // Loki series expected for the fixture
		guards  int // probes of a pushed query: the label parse risk, and three for detected_level
	}{
		// Grafana's exact supplementary logs volume query.
		{`sum by (level, detected_level) (count_over_time({app="` + app + `"} | json | drop __error__[1m]))`, time.Minute, true, 4, 4},
		{`sum by (level) (count_over_time({app="` + app + `"} | json | drop __error__, __error_details__ [2m]))`, time.Minute, true, 4, 1},
		{`sum by (app) (count_over_time({app=~"` + app + `"} | json | drop __error__[1m]))`, time.Minute, true, 1, 1},
		{`sum by (detected_level) (bytes_over_time({app="` + app + `"} | json | drop __error__[90s]))`, 30 * time.Second, true, 4, 3},
		{`sum by (level) (count_over_time({app="` + partial + `"} | json | drop __error__[1m]))`, time.Minute, false, 3, 1},
		// Grafana's logs volume for plain and logfmt selectors.
		{`sum by (level, detected_level) (count_over_time({app="` + plain + `"} | drop __error__[1m]))`, time.Minute, true, 3, 0},
		{`sum by (level, detected_level) (count_over_time({app="` + logfmt + `"} | logfmt | drop __error__[1m]))`, time.Minute, true, 3, 4},
	} {
		t.Run(tc.query, func(t *testing.T) {
			loki := slidingRangeSeries(t, lokiURL, tc.query, start, end, tc.step, nil)
			if len(loki) < tc.minimum {
				t.Fatalf("Loki sanity: expected at least %d series, got %d: %v", tc.minimum, len(loki), loki)
			}
			for name, base := range targets {
				recorder.reset()
				assertSlidingParity(t, tc.query+" ["+name+"]", loki, slidingRangeSeries(t, base, tc.query, start, end, tc.step, nil))
				if name != "in-process" {
					continue
				}
				stats, attempts, guards, raw := 0, 0, 0, 0
				for _, call := range recorder.reset() {
					switch {
					case isStoredLevelAttempt(call):
						attempts++
					case strings.HasPrefix(call, "/select/logsql/stats_query_range "):
						stats++
					case isLogfmtCandidateCall(call): // beside the logfmt label probe, counted with it
					case strings.HasPrefix(call, "/select/logsql/query ") && strings.HasSuffix(call, " | limit 1"):
						guards++
					case isLevelPresenceCall(call):
					case strings.HasPrefix(call, "/select/logsql/query "):
						raw++
					}
				}
				if tc.pushed {
					// Every shape here reads detected_level: tc.guards counts the
					// labels' probes and the chain's three.
					plain, level := tc.guards-3, 3
					if tc.guards == 0 { // the plain plan has no guard to run
						plain, level = 0, 0
					}
					lo, hi, ok := levelStatsOutcome(plain, level, attempts, stats)
					if !ok || guards < lo || guards > hi || raw != 0 {
						t.Fatalf("expected %d to %d guards and one stats_query_range answer without raw rows: stored-level attempts=%d chain stats=%d guards=%d raw=%d", lo, hi, attempts, stats, guards, raw)
					}
				}
				// The bucket query runs beside the guard and is cancelled when the
				// guard finds a line the parsers read differently, so a stats
				// request may be observed; the answer must still come from the
				// raw evaluator.
				if !tc.pushed && (guards != 1 || raw != 1) {
					t.Fatalf("expected the guard to keep the raw evaluator: stats=%d guards=%d raw=%d", stats, guards, raw)
				}
			}
		})
	}

	// Loki's logfmt decoder ends a token at any whitespace, VictoriaLogs'
	// unpack_logfmt does not, so the stats pushdown must stay out and the
	// pipeline has to be evaluated over the rows. The proof is the values:
	// they must equal Loki's.
	t.Run("logfmt parse risk", func(t *testing.T) {
		query := `sum by (level, detected_level) (count_over_time({app="` + logfmtRisk + `"} | logfmt | drop __error__[1m]))`
		loki := slidingRangeSeries(t, lokiURL, query, start, end, time.Minute, nil)
		if len(loki) == 0 {
			t.Fatal("Loki sanity: expected the tab-separated fixture to produce a series")
		}
		recorder.reset()
		assertSlidingParity(t, query+" [in-process]", loki, slidingRangeSeries(t, route, query, start, end, time.Minute, nil))
		guards, rows := 0, 0
		for _, call := range recorder.reset() {
			switch {
			case isLogfmtCandidateCall(call):
			case strings.HasSuffix(call, " | limit 1"):
				guards++
			case isLevelPresenceCall(call):
			case strings.HasPrefix(call, "/select/logsql/query "):
				rows++
			}
		}
		// The detected_level probes run beside the label's; a risky line cancels the rest.
		if guards == 0 || guards > 4 || rows != 1 {
			t.Fatalf("expected the risk checks and one row fetch: guards=%d rows=%d", guards, rows)
		}
	})
}
