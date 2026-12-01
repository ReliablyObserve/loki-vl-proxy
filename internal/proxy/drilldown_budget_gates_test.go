package proxy

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// ddSeed stores the gate's data, relative to now: two busy services over the
// last 26 hours, one JSON (api) and one logfmt (worker), with pods that rotate
// every two hours, and a quiet service whose last row is 40 minutes old.
func ddSeed(vl *ddFakeVL, now time.Time) {
	rng := rand.New(rand.NewPCG(7, 11))
	levels := []string{"info", "info", "info", "warn", "error", "debug"}
	methods := []string{"GET", "GET", "POST", "PUT", "DELETE"}
	var rows []ddRow
	start := now.Add(-26 * time.Hour)
	for ts := start; ts.Before(now); ts = ts.Add(10 * time.Second) {
		lvl := levels[rng.IntN(len(levels))]
		pod := "api-" + strconv.Itoa(int(ts.Unix()/7200)%5)
		rows = append(rows, ddRow{ts: ts.UnixNano(),
			msg:    fmt.Sprintf(`{"level":%q,"method":%q,"status":%d,"latency_ms":%d,"msg":"request served"}`, lvl, methods[rng.IntN(len(methods))], 200+100*rng.IntN(4), rng.IntN(900)),
			stream: map[string]string{"service_name": "api", "env": "prod", "namespace": "shop", "pod": pod},
			fields: map[string]string{"level": lvl},
		})
		if ts.Unix()%30 == 0 {
			wl := levels[rng.IntN(len(levels))]
			rows = append(rows, ddRow{ts: ts.UnixNano() + int64(time.Second),
				msg:    fmt.Sprintf("level=%s job=%s took=%dms", wl, []string{"sync", "mail", "report"}[rng.IntN(3)], rng.IntN(5000)),
				stream: map[string]string{"service_name": "worker", "env": "prod", "namespace": "jobs", "pod": "worker-" + strconv.Itoa(int(ts.Unix()/7200)%3)},
				fields: map[string]string{"level": wl},
			})
		}
		if ts.Before(now.Add(-40*time.Minute)) && ts.Unix()%300 == 0 {
			rows = append(rows, ddRow{ts: ts.UnixNano() + 2*int64(time.Second),
				msg:    "level=info cron run finished",
				stream: map[string]string{"service_name": "cron", "env": "prod", "namespace": "jobs", "pod": "cron-0"},
				fields: map[string]string{"level": "info"},
			})
		}
	}
	vl.add(rows...)
}

// ddRange is a Drilldown time range and the step Grafana resolves $__auto to.
type ddRange struct {
	name  string
	width time.Duration
	step  time.Duration
}

var ddRanges = []ddRange{{"1h", time.Hour, 5 * time.Second}, {"24h", 24 * time.Hour, 2 * time.Minute}}

func ddWindow(now time.Time, rg ddRange) map[string]string {
	return map[string]string{
		"start": strconv.FormatInt(now.Add(-rg.width).UnixNano(), 10),
		"end":   strconv.FormatInt(now.UnixNano(), 10),
	}
}

func ddWith(base map[string]string, kv ...string) map[string]string {
	out := map[string]string{}
	for k, v := range base {
		out[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		out[kv[i]] = kv[i+1]
	}
	return out
}

// ddPage is one Drilldown page or tab: the requests it sends when it opens.
type ddPage struct {
	name     string
	requests func(now time.Time, rg ddRange) []ddRequest
}

func ddStep(rg ddRange) string { return strconv.Itoa(int(rg.step.Seconds())) + "s" }

// ddPages are the Drilldown pages the gates load, with the requests Logs
// Drilldown 3.x sends for them (paths per page as captured from Grafana 13.3.1
// with Drilldown 3.2.0, internal/clientprofile/testdata; parameters as the
// plugin builds them: $__auto resolved to the range's step).
var ddPages = []ddPage{
	{"landing", func(now time.Time, rg ddRange) []ddRequest {
		w := ddWindow(now, rg)
		reqs := []ddRequest{
			{name: "drilldown_limits", path: "/loki/api/v1/drilldown-limits", params: map[string]string{}},
			{name: "labels", path: "/loki/api/v1/labels", params: w, content: true},
			{name: "index_volume", path: "/loki/api/v1/index/volume", params: ddWith(w, "query", `{service_name=~".+"}`, "limit", "5000", "targetLabels", "service_name", "aggregateBy", "series"), content: true},
			{name: "detected_labels", path: "/loki/api/v1/detected_labels", params: ddWith(w, "query", `{service_name=~".+"}`), content: true},
		}
		for _, svc := range []string{"api", "worker", "cron"} {
			reqs = append(reqs, ddRequest{name: "volume_by_level_" + svc, path: "/loki/api/v1/query_range", content: true,
				params: ddWith(w, "query", `sum by (detected_level) (count_over_time({service_name="`+svc+`"} | drop __error__ [`+ddStep(rg)+`]))`, "step", ddStep(rg))})
		}
		return reqs
	}},
	{"landing_tab_namespace", func(now time.Time, rg ddRange) []ddRequest {
		w := ddWindow(now, rg)
		return []ddRequest{
			{name: "labels", path: "/loki/api/v1/labels", params: w, content: true},
			{name: "index_volume", path: "/loki/api/v1/index/volume", params: ddWith(w, "query", `{namespace=~".+"}`, "limit", "5000", "targetLabels", "namespace", "aggregateBy", "series"), content: true},
		}
	}},
	{"service_logs", func(now time.Time, rg ddRange) []ddRequest {
		w := ddWindow(now, rg)
		sel := `{service_name="api"}`
		return []ddRequest{
			{name: "detected_labels", path: "/loki/api/v1/detected_labels", params: ddWith(w, "query", sel), content: true},
			{name: "detected_fields", path: "/loki/api/v1/detected_fields", params: ddWith(w, "query", sel), content: true},
			{name: "logs", path: "/loki/api/v1/query_range", params: ddWith(w, "query", sel, "limit", "100", "direction", "backward", "step", ddStep(rg)), content: true},
			{name: "volume_by_level", path: "/loki/api/v1/query_range", params: ddWith(w, "query", `sum by (detected_level) (count_over_time(`+sel+` | drop __error__ [`+ddStep(rg)+`]))`, "step", ddStep(rg)), content: true},
			{name: "patterns", path: "/loki/api/v1/patterns", params: ddWith(w, "query", sel, "step", ddStep(rg)), content: true},
		}
	}},
	{"service_labels", func(now time.Time, rg ddRange) []ddRequest {
		w := ddWindow(now, rg)
		reqs := []ddRequest{{name: "labels", path: "/loki/api/v1/labels", params: ddWith(w, "query", `{service_name="api"}`), content: true}}
		for _, l := range []string{"pod", "namespace"} {
			reqs = append(reqs, ddRequest{name: "breakdown_" + l, path: "/loki/api/v1/query_range", content: true,
				params: ddWith(w, "query", `sum(count_over_time({service_name="api", `+l+` != ""} [`+ddStep(rg)+`])) by (`+l+`)`, "step", ddStep(rg))})
		}
		return reqs
	}},
	{"service_fields", func(now time.Time, rg ddRange) []ddRequest {
		w := ddWindow(now, rg)
		return []ddRequest{
			{name: "detected_fields", path: "/loki/api/v1/detected_fields", params: ddWith(w, "query", `{service_name="api"}`), content: true},
			{name: "breakdown_method", path: "/loki/api/v1/query_range", content: true,
				params: ddWith(w, "query", `sum by (method) (count_over_time({service_name="api"} | json | drop __error__, __error_details__ | method!="" [`+ddStep(rg)+`]))`, "step", ddStep(rg))},
		}
	}},
}

// ddEpoch is the UTC midnight every scenario starts from. A bubble's clock
// starts at 2000-01-01, where Unix nanoseconds have 18 digits; the proxy reads
// a numeric time below 1e18 (before 2001-09-09) as microseconds
// (normalizeUnixNanos), so at 2000 every 5-minute inventory piece looked like
// an 83-hour metadata scan and queued for the metadata-scan limiter. Today's
// clock has 19 digits, as every real request does.
var ddEpoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// ddPosition is where "now" lies when a scenario runs: mid-hour, and just
// after a UTC midnight (each scenario first moves the bubble's clock to
// ddEpoch, a UTC midnight).
type ddPosition struct {
	name  string
	since time.Duration // after ddEpoch
}

var ddPositions = []ddPosition{{"12:26", 12*time.Hour + 26*time.Minute + 50*time.Second}, {"00:07", 7*time.Minute + 50*time.Second}}

// ddMode is how a page is opened: cold on a replica that just started (the
// first page after a rollout), repeated with the same window once the
// background work it started settled, and refreshed a minute later (Grafana
// moves the window to the new now).
type ddMode struct {
	name  string
	after time.Duration // virtual time before the page opens
}

var ddModes = []ddMode{{"cold", 0}, {"repeat", 0}, {"refresh", time.Minute}}

// ddPageAt is when, after a scenario starts, its page phase opens: a fixed
// instant, so the page's window sits at the same place against the label
// inventory's pieces whatever the answer times of the per-request phase
// before it (at most 13m39s on main of 2026-12-01, the 24h landing page,
// behind a VictoriaLogs answering in 4 s). 14m11.2s is where the 1h landing
// pages opened when the budgets were first recorded. A change
// that makes the per-request phase run past it fails the gate.
var ddPageAt = 14*time.Minute + 11200*time.Millisecond

// ddSettle is how long the background work a page started runs before the
// next page opens.
const ddSettle = 30 * time.Second

// ddSample is one run's numbers, by budget key and metric.
type ddSample map[string]map[string]float64

func (s ddSample) put(key, metric string, v float64) {
	if s[key] == nil {
		s[key] = map[string]float64{}
	}
	s[key][metric] = v
}

// ddFailed is 1 for a request that did not answer 200 (a 429 from the heavy
// query queue, a 5xx): the page shows an error panel instead of data.
func ddFailed(r ddResult) float64 {
	if r.Status != http.StatusOK {
		return 1
	}
	return 0
}

func ddSeconds(d time.Duration) float64 { return math.Round(d.Seconds()*10) / 10 }

// ddRunScenario runs one page at one position and range, at every mode, and
// returns its numbers: each request alone (calls, rounds, answer_s), on one
// replica, then the whole page at once (calls, first_answer_s, complete_s) on
// another. tune changes the shipped settings.
func ddRunScenario(t *testing.T, d ddDefaults, pos ddPosition, rg ddRange, pg ddPage, tune func(*Config)) ddSample {
	out := ddSample{}
	ddWarmGlobals()
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Until(ddEpoch) + pos.since)
		scenarioStart := time.Now()
		vl := &ddFakeVL{}
		ddSeed(vl, time.Now())
		prefix := pos.name + "/" + rg.name + "/" + pg.name + "/"
		each := ddNewReplica(t, d, vl, tune)
		defer func() { out.put(prefix+"replica", "leaked_scan_slots", float64(each.close())) }()
		for _, m := range ddModes {
			time.Sleep(m.after)
			results := each.loadEach(t, pg.requests(time.Now(), rg), ddSettle)
			if rel := each.p.caps.Backend().Release(); !rel.Known || rel.String() != "v1.54.0" {
				// An unknown release takes other paths: the numbers would be of those.
				t.Fatalf("the replica read the fake VictoriaLogs release as %q, want v1.54.0", rel.String())
			}
			for _, res := range results {
				key := prefix + m.name + "/" + res.Name
				out.put(key, "calls", float64(res.Calls+res.background))
				out.put(key, "rounds", float64(res.Rounds))
				out.put(key, "answer_s", ddSeconds(res.AnswerAt))
				out.put(key, "errors", ddFailed(res))
			}
		}
		// The page phase opens at a fixed instant of the scenario, whatever the
		// answer times of the phase before: its window's position against the
		// inventory pieces then never moves with them.
		if wait := time.Until(scenarioStart.Add(ddPageAt)); wait > 0 {
			time.Sleep(wait)
		} else {
			t.Fatalf("%s: the per-request phase ran past ddPageAt (%s)", prefix, ddPageAt)
		}
		page := ddNewReplica(t, d, vl, tune)
		defer func() { out.put(prefix+"page_replica", "leaked_scan_slots", float64(page.close())) }()
		for _, m := range ddModes {
			time.Sleep(m.after)
			results := page.loadPage(t, pg.requests(time.Now(), rg), ddSettle)
			calls, errors, first, complete := 0, 0.0, time.Duration(-1), time.Duration(0)
			for _, res := range results {
				calls += res.Calls + res.background
				errors += ddFailed(res)
				if !res.content {
					continue
				}
				if first < 0 || res.AnswerAt < first {
					first = res.AnswerAt
				}
				complete = max(complete, res.AnswerAt)
			}
			key := prefix + m.name
			out.put(key, "calls", float64(calls))
			out.put(key, "first_answer_s", ddSeconds(max(first, 0)))
			out.put(key, "complete_s", ddSeconds(complete))
			out.put(key, "errors", errors)
		}
	})
	return out
}

// ddBudgetConditions runs the gate under the conditions its budgets were
// recorded at, which are CI's: the race detector on (every CI run of this
// package uses it) and four scheduler threads. Which of two goroutines
// reaching the same virtual instant runs first changes a few counts, and how
// often depends on both.
func ddBudgetConditions(t *testing.T) {
	t.Helper()
	if !raceDetectorEnabled {
		t.Skip("the Drilldown budgets are recorded with -race, as CI runs this package; run with -race")
	}
	prev := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
}

// ddBudgets is conformance/registry/drilldown-request-budgets.json.
type ddBudgets struct {
	About           string                           `json:"about"`
	LatencyPerCallS float64                          `json:"latency_per_call_s"`
	RunsPerUpdate   int                              `json:"runs_per_update"`
	Targets         map[string]float64               `json:"targets"`
	Rows            map[string]map[string][2]float64 `json:"rows"`
	// ReportOnly names key/metric pairs whose band is too wide to gate (more
	// than one call, one round or one call's latency), with why and who owns
	// the fix; the gate prints them and does not fail on them.
	ReportOnly map[string]string `json:"report_only,omitempty"`
}

const ddBudgetsPath = "../../conformance/registry/drilldown-request-budgets.json"

// ddCompare checks runs of one key against its budget, the band of values the
// update runs saw. Most rows are one value. A few vary by a call or a round
// with the order in which background work and the request reach the same
// virtual instant, so a breach is a shift of every run: every run above the
// band is a regression (a change that adds a call adds it to every run), and
// every run below it is a gain that must lower the budget. It returns one line
// per breach.
func ddCompare(key string, budget map[string][2]float64, runs []map[string]float64) []string {
	var out []string
	if budget == nil {
		return []string{key + ": no budget (add it with LVP_DRILLDOWN_BUDGETS_UPDATE=1)"}
	}
	metrics := make([]string, 0, len(budget))
	for m := range budget {
		metrics = append(metrics, m)
	}
	sort.Strings(metrics)
	for _, m := range metrics {
		band := budget[m]
		hi, lo := math.Inf(-1), math.Inf(1)
		for _, r := range runs {
			v, ok := r[m]
			if !ok {
				out = append(out, fmt.Sprintf("%s: %s not measured", key, m))
				continue
			}
			hi, lo = math.Max(hi, v), math.Min(lo, v)
		}
		switch {
		case lo > band[1]:
			out = append(out, fmt.Sprintf("%s: %s %g-%g, over its budget %g-%g in every run: a regression", key, m, lo, hi, band[0], band[1]))
		case hi < band[0]:
			out = append(out, fmt.Sprintf("%s: %s %g, below its budget %g-%g in every run: lower the budget with LVP_DRILLDOWN_BUDGETS_UPDATE=1 to keep the gain", key, m, hi, band[0], band[1]))
		}
	}
	return out
}

func ddReadBudgets(t *testing.T) ddBudgets {
	t.Helper()
	var b ddBudgets
	raw, err := os.ReadFile(ddBudgetsPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &b); err != nil {
		t.Fatal(err)
	}
	return b
}

// Gate: every request of the Drilldown pages, opened cold, repeated and
// refreshed at 1h and 24h, mid-hour and just after a UTC midnight, behind a
// VictoriaLogs that answers every call in 4 s, stays within its budget of
// VictoriaLogs calls, serial rounds and answer time, and every page within its
// budget of calls, time to first answer and time to complete
// (conformance/registry/drilldown-request-budgets.json). A change that adds a
// call or a round fails; one that removes them fails too until the budget is
// lowered (LVP_DRILLDOWN_BUDGETS_UPDATE=1 rewrites the file from
// LVP_DRILLDOWN_BUDGETS_RUNS runs, 60 by default, and never raises a budget).
//
// conformance: drilldown/page-request-budgets, loki_api_v1_labels, loki_api_v1_index_volume, loki_api_v1_detected_labels, loki_api_v1_detected_fields, loki_api_v1_query_range, loki_api_v1_patterns, loki_api_v1_drilldown_limits
func TestDrilldownRequestBudgets(t *testing.T) {
	ddBudgetConditions(t)
	d := ddLoadDefaults(t)
	update := os.Getenv("LVP_DRILLDOWN_BUDGETS_UPDATE") == "1"
	runs := 3
	if update {
		runs = 60
		if n, err := strconv.Atoi(os.Getenv("LVP_DRILLDOWN_BUDGETS_RUNS")); err == nil && n > 0 {
			runs = n
		}
	}
	samples := map[string][]map[string]float64{}
	for _, pos := range ddPositions {
		for _, rg := range ddRanges {
			for _, pg := range ddPages {
				for i := 0; i < runs; i++ {
					for key, metrics := range ddRunScenario(t, d, pos, rg, pg, nil) {
						samples[key] = append(samples[key], metrics)
					}
				}
			}
		}
	}
	if t.Failed() {
		return
	}
	keys := make([]string, 0, len(samples))
	for k := range samples {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if update {
		ddWriteBudgets(t, keys, samples, runs)
		return
	}
	b := ddReadBudgets(t)
	var breaches []string
	for _, k := range keys {
		for _, br := range ddCompare(k, b.Rows[k], samples[k]) {
			metric := strings.SplitN(strings.TrimPrefix(br, k+": "), " ", 2)[0]
			if why, ok := b.ReportOnly[k+"/"+metric]; ok {
				t.Logf("report only (%s): %s", why, br)
				continue
			}
			breaches = append(breaches, br)
		}
	}
	for k := range b.Rows {
		if samples[k] == nil {
			breaches = append(breaches, k+": in the budgets but no longer measured (remove it with LVP_DRILLDOWN_BUDGETS_UPDATE=1)")
		}
	}
	sort.Strings(breaches)
	for _, br := range breaches {
		t.Error(br)
	}
}

// ddWriteBudgets rewrites the budgets from the runs: each metric's band is the
// lowest and highest value seen. A budget is never raised: a band whose high
// end would rise keeps its old one and the run fails, for the owner to decide.
func ddWriteBudgets(t *testing.T, keys []string, samples map[string][]map[string]float64, runs int) {
	t.Helper()
	var old ddBudgets
	if raw, err := os.ReadFile(ddBudgetsPath); err == nil {
		_ = json.Unmarshal(raw, &old)
	}
	next := ddBudgets{
		About: "Budgets of the Drilldown request gates (internal/proxy/drilldown_budget_gates_test.go, registry drilldown/page-request-budgets): " +
			"per page request and per page, at each position of now, range and mode, the [lowest, highest] value seen over runs_per_update runs " +
			"behind a VictoriaLogs answering every call in latency_per_call_s. Lowered by LVP_DRILLDOWN_BUDGETS_UPDATE=1, never raised without the owner. " +
			"targets are the owner's goals the budgets move toward.",
		LatencyPerCallS: ddCallLatency.Seconds(),
		RunsPerUpdate:   runs,
		Targets:         map[string]float64{"first_paint_s": 1, "max_staleness_s": 300},
		Rows:            map[string]map[string][2]float64{},
	}
	if len(old.Targets) > 0 {
		next.Targets = old.Targets
	}
	next.ReportOnly = old.ReportOnly
	for _, k := range keys {
		row := map[string][2]float64{}
		for _, r := range samples[k] {
			for m, v := range r {
				band, ok := row[m]
				if !ok {
					band = [2]float64{v, v}
				}
				row[m] = [2]float64{math.Min(band[0], v), math.Max(band[1], v)}
			}
		}
		if prev := old.Rows[k]; prev != nil {
			for m, band := range row {
				if p, ok := prev[m]; ok && band[1] > p[1] {
					t.Errorf("%s: %s reached %g over its budget %g; the budget is not raised", k, m, band[1], p[1])
					row[m] = p
				}
			}
		}
		next.Rows[k] = row
	}
	raw, err := json.MarshalIndent(next, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ddBudgetsPath, append(raw, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

// Gate check: the budget gate can fail. The comparison reports a request that
// costs more than its budget and one that got cheaper in every run, and
// passes one inside its band; and a repeated service page with the response
// caches off (every answer read from VictoriaLogs again) breaks its budgets.
//
// conformance: drilldown/page-request-budgets
func TestDrilldownRequestBudgetsCanFail(t *testing.T) {
	budget := map[string][2]float64{"calls": {3, 3}, "rounds": {2, 3}}
	if got := ddCompare("k", budget, []map[string]float64{{"calls": 4, "rounds": 2}}); len(got) != 1 || !strings.Contains(got[0], "a regression") {
		t.Fatalf("one call over the budget: %q, want one regression", got)
	}
	if got := ddCompare("k", budget, []map[string]float64{{"calls": 2, "rounds": 1}, {"calls": 2, "rounds": 1}}); len(got) != 2 || !strings.Contains(got[0], "lower the budget") {
		t.Fatalf("cheaper in every run: %q, want both metrics to ask for a lower budget", got)
	}
	if got := ddCompare("k", budget, []map[string]float64{{"calls": 3, "rounds": 2}, {"calls": 3, "rounds": 3}, {"calls": 4, "rounds": 4}}); len(got) != 0 {
		t.Fatalf("inside the band or one run outside it: %q, want none", got)
	}
	if got := ddCompare("k", nil, []map[string]float64{{"calls": 3}}); len(got) != 1 {
		t.Fatalf("no budget: %q, want one breach", got)
	}

	ddBudgetConditions(t)
	d, b := ddLoadDefaults(t), ddReadBudgets(t)
	var logs ddPage
	for _, pg := range ddPages {
		if pg.name == "service_logs" {
			logs = pg
		}
	}
	got := ddRunScenario(t, d, ddPositions[0], ddRanges[1], logs, func(c *Config) {
		c.Cache = cache.NewDisabled()
		c.CompatCache = nil
	})
	var regressions []string
	for key, metrics := range got {
		for _, br := range ddCompare(key, b.Rows[key], []map[string]float64{metrics}) {
			if strings.Contains(br, "a regression") {
				regressions = append(regressions, br)
			}
		}
	}
	if len(regressions) == 0 {
		t.Fatal("with the response caches off the repeated service page stayed within every budget: the gate cannot fail")
	}
}
