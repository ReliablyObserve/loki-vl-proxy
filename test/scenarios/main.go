// Command scenarios renders the real-life scenario tables of the README and docs/real-life-scenarios.md from the
// measurement records in bench/scenarios/results.
//
//	go run ./test/scenarios          rewrite the generated blocks
//	go run ./test/scenarios -check   fail when a page differs from its records
//
// A block sits between the lines [//]: # (scenario:NAME:start) and [//]: # (scenario:NAME:end): link definitions,
// which GitHub and the docs site do not show. HTML comments are not used because the docs site build rejected them here. Every figure in a block comes from
// a record; the prose around the blocks states no measured figure.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const (
	resultsDir = "bench/scenarios/results"
	docsPage   = "docs/real-life-scenarios.md"
	readme     = "README.md"
)

// meta is the provenance of one record file.
type meta struct {
	PR     int    `json:"pr"`
	Date   string `json:"date"`
	Merged string `json:"merged"`
	Main   string `json:"main"`
	Build  string `json:"build"`
	Stack  string `json:"stack"`
	Data   string `json:"data"`
	// APIMain and APIBuild are the builds of the record's API rows when they were measured apart from its page rows
	// (Main and Build then name the page rows' builds).
	APIMain  string `json:"api_main,omitempty"`
	APIBuild string `json:"api_build,omitempty"`
}

// row holds the fields of every record kind; a file uses the ones it measured.
type row struct {
	Build, Cell, Ask, Page, Path, Query, Phase, Range, SHA string

	Sample, Round, Status, Items, Bytes int
	// Lines is the lines a patterns answer counts (the sum of its samples).
	Lines int `json:"lines"`

	Secs, MS          float64
	VLCalls           float64  `json:"vl_calls"`
	VLSeconds         float64  `json:"vl_seconds"`
	EqualRef          *bool    `json:"equal_ref"`
	ValuesRequestMS   *float64 `json:"values_request_ms"`
	ClickToVisibleMS  *float64 `json:"click_to_visible_ms"`
	FirstToLastMS     *float64 `json:"first_to_last_response_ms"`
	BackendRequests   int      `json:"backend_requests"`
	FirstRequestMS    float64  `json:"first_request_start_ms"`
	Not200            int      `json:"not_200"`
	Requests          int      `json:"requests"`
	MainVsPR          string   `json:"main_vs_pr"`
	PRVsLoki          string   `json:"pr_vs_loki"`
	Loki24h           int      `json:"loki_24h"`
	VL24h             int      `json:"vl_24h"`
	LokiMinusVL       int      `json:"loki_minus_vl"`
	VLMinusLoki       int      `json:"vl_minus_loki"`
	LokiWholeDataSet  int      `json:"loki_all"`
	VLWholeDataSet    int      `json:"vl_all"`
	VLSelectCalls     *float64 `json:"vl_select_calls"`
	RunHoursOK        *float64 `json:"run_hours_ok"`
	WindowStartSecond float64  `json:"start"`
	WindowEndSecond   float64  `json:"end"`
}

type record struct {
	Meta meta  `json:"meta"`
	Rows []row `json:"rows"`
}

type records map[string]record

var recordNames = []string{
	"label-values-warm-1875", "label-values-index-1880", "label-values-asks-1885", "pages-1885",
	"pages-compare-1885", "patterns-restart-1887", "patterns-load-1887", "patterns-stack-1887", "loki-pod-listing",
	"label-values-startup-warm-1898", "unpack-metrics-1770", "drilldown-answer-budget-1909", "drilldown-chart-partial-1922", "issues-1795-1821",
	"patterns-owner-forward", "drilldown-new-range-1821", "parsed-value-restriction-1964", "bounded-raw-rows-2040", "labels-late-rows-1988",
	"numeric-filter-errors", "patterns-history-24h", "labels-count-budget",
}

func load(root string) (records, error) {
	out := records{}
	for _, name := range recordNames {
		raw, err := os.ReadFile(filepath.Join(root, resultsDir, name+".json"))
		if err != nil {
			return nil, err
		}
		var r record
		if err := json.Unmarshal(raw, &r); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if r.Meta.Date == "" || r.Meta.Stack == "" || len(r.Rows) == 0 {
			return nil, fmt.Errorf("%s: a record states its date and stack and holds rows", name)
		}
		out[name] = r
	}
	return out, nil
}

// pick returns the rows that satisfy keep, in file order.
func (r record) pick(keep func(row) bool) []row {
	var out []row
	for _, x := range r.Rows {
		if keep(x) {
			out = append(out, x)
		}
	}
	return out
}

func values(rows []row, f func(row) float64) []float64 {
	out := make([]float64, len(rows))
	for i, x := range rows {
		out[i] = f(x)
	}
	return out
}

func secs(x row) float64  { return x.Secs }
func ms(x row) float64    { return x.MS }
func calls(x row) float64 { return x.VLCalls }

func median(v []float64) float64 {
	s := slices.Sorted(slices.Values(v))
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

// percentile is the sample at position floor(p*(n-1)) of the sorted values.
func percentile(v []float64, p float64) float64 {
	s := slices.Sorted(slices.Values(v))
	return s[int(p*float64(len(s)-1))]
}

func seconds(v float64) string {
	if v < 0.1 {
		return strconv.FormatFloat(v, 'f', 3, 64)
	}
	return strconv.FormatFloat(v, 'f', 2, 64)
}

// each lists every sample, so a table never hides the spread of a few runs.
func each(v []float64, format func(float64) string) string {
	if len(v) == 0 {
		return "-"
	}
	parts := make([]string, len(v))
	for i, x := range v {
		parts[i] = format(x)
	}
	return strings.Join(parts, " / ")
}

// span is the lowest and highest sample.
func span(v []float64, format func(float64) string) string {
	if len(v) == 0 {
		return "-"
	}
	lo, hi := format(slices.Min(v)), format(slices.Max(v))
	if lo == hi {
		return lo
	}
	return lo + "-" + hi
}

func count(v float64) string {
	s := strconv.FormatInt(int64(v), 10)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

func whole(v float64) string { return strconv.FormatFloat(v, 'f', 0, 64) }
func tenth(v float64) string { return strconv.FormatFloat(v, 'f', 1, 64) }

func items(rows []row) string {
	return span(values(rows, func(x row) float64 { return float64(x.Items) }), count)
}

func table(b *strings.Builder, header []string, rows [][]string) {
	line := func(cells []string) {
		b.WriteString("| " + strings.Join(cells, " | ") + " |\n")
	}
	line(header)
	sep := make([]string, len(header))
	for i := range sep {
		sep[i] = "---"
	}
	line(sep)
	for _, r := range rows {
		line(r)
	}
}

func provenance(m meta) string {
	s := "Measured " + m.Date
	if m.PR > 0 { // a record measured before its pull request had a number names none
		s += fmt.Sprintf(" for [#%d](https://github.com/ReliablyObserve/loki-vl-proxy/pull/%d)", m.PR, m.PR)
	}
	if m.Merged != "" {
		s += fmt.Sprintf(" (merged as `%s`)", m.Merged)
	}
	s += fmt.Sprintf(". Main `%s`", m.Main)
	if m.Build != "" {
		s += fmt.Sprintf(", change `%s`", m.Build)
	}
	if m.APIMain != "" {
		s += fmt.Sprintf(" (Grafana pages); API requests: main `%s`, change `%s`", m.APIMain, m.APIBuild)
	}
	s += ". Stack: " + m.Stack + "."
	if m.Data != "" {
		s += " Data: " + m.Data + "."
	}
	return s + "\n\n"
}

func cellName(s string) string { return "`" + s + "`" }

// proxyCell is the times of every sample of one build, with its VictoriaLogs cost.
func proxyCell(rows []row) string {
	if len(rows) == 0 {
		return "-"
	}
	return fmt.Sprintf("%s s; %s calls, %s VL s", each(values(rows, secs), seconds), span(values(rows, calls), whole),
		span(values(rows, func(x row) float64 { return x.VLSeconds }), seconds))
}

// answers counts the proxy samples that answered 200 with the reference answer.
func answers(rows []row) (equal, total int) {
	for _, x := range rows {
		if x.EqualRef == nil {
			continue
		}
		total++
		if *x.EqualRef && x.Status == 200 {
			equal++
		}
	}
	return equal, total
}

func valuesWarm(r records) string {
	rec := r["label-values-warm-1875"]
	var rows [][]string
	var seen []string
	for _, x := range rec.Rows {
		if !slices.Contains(seen, x.Cell) {
			seen = append(seen, x.Cell)
		}
	}
	var shown []row
	for _, cell := range seen {
		of := func(build string) []row {
			return rec.pick(func(x row) bool { return x.Cell == cell && x.Build == build })
		}
		main, pr, loki := of("main"), of("pr"), of("loki")
		shown = append(append(shown, main...), pr...)
		rows = append(rows, []string{cellName(strings.TrimPrefix(strings.TrimPrefix(cell, "values "), "scoped ")), proxyCell(main), proxyCell(pr),
			each(values(loki, secs), seconds) + " s", items(main) + " / " + items(pr) + " / " + items(loki)})
	}
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	table(&b, []string{"first values listing", "main", "change", "Loki", "values listed: main / change / Loki"}, rows)
	equal, total := answers(shown)
	fmt.Fprintf(&b, "\nProxy samples in this table that answered 200 with the same answer as a reference main proxy: %d of %d.\n", equal, total)
	return b.String()
}

var indexCells = []string{
	"pod 24h first ask", "pod 24h exact repeat", "pod 24h moved 60s", "pod 24h warmed", "pod 24h after restart",
	"pod 24h replica B", `pod {service_name="api-gateway"} 24h warmed`, `pod {service_name="api-gateway"} 24h replica B`,
}

// lokiCell names the Loki samples a proxy cell is compared with: Loki has no warm, restart or replica state here.
func lokiCell(cell string) string {
	for _, suffix := range []string{" first ask", " exact repeat", " moved 60s", " warmed", " after restart", " replica B"} {
		cell = strings.TrimSuffix(cell, suffix)
	}
	return cell
}

func valuesIndex(r records) string {
	rec := r["label-values-index-1880"]
	var rows [][]string
	var shown []row
	for _, cell := range indexCells {
		of := func(build string) []row {
			return rec.pick(func(x row) bool { return x.Cell == cell && x.Build == build })
		}
		main, pr := of("main"), of("pr")
		loki := rec.pick(func(x row) bool {
			return x.Build == "loki" && (x.Cell == lokiCell(cell)+" first" || x.Cell == lokiCell(cell)+" repeat")
		})
		shown = append(append(shown, main...), pr...)
		rows = append(rows, []string{cellName(cell), proxyCell(main), proxyCell(pr), span(values(loki, secs), seconds) + " s",
			items(main) + " / " + items(pr) + " / " + items(loki)})
	}
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	table(&b, []string{"pod values request", "main", "change", "Loki (first and repeat)", "values listed: main / change / Loki"}, rows)
	equal, total := answers(shown)
	fmt.Fprintf(&b, "\nProxy samples in this table that answered 200 with the same answer as a reference main proxy: %d of %d.\n", equal, total)
	return b.String()
}

func asks(r records) string {
	rec := r["label-values-asks-1885"]
	var rows [][]string
	var keys []string
	same, total := 0, 0
	for _, x := range rec.Rows {
		if k := x.Cell + "\x00" + x.Ask; !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
	for _, k := range keys {
		cell, ask, _ := strings.Cut(k, "\x00")
		by := map[string]row{}
		for _, x := range rec.pick(func(x row) bool { return x.Cell == cell && x.Ask == ask }) {
			by[x.Build] = x
		}
		main, pr, loki := by["main"], by["pr"], by["loki"]
		total++
		if main.SHA == pr.SHA {
			same++
		}
		rows = append(rows, []string{cellName(cell) + ", " + ask, seconds(main.Secs) + " s", seconds(pr.Secs) + " s", seconds(loki.Secs) + " s",
			count(float64(main.Items)) + " / " + count(float64(pr.Items)) + " / " + count(float64(loki.Items))})
	}
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	table(&b, []string{"pod values, one ask each", "main", "change", "Loki", "values listed: main / change / Loki"}, rows)
	fmt.Fprintf(&b, "\nRequests where main and the change returned the same body (SHA of the answer): %d of %d.\n", same, total)
	return b.String()
}

var pageNames = []struct{ id, name string }{
	{"label-browser-pod-24h", "Explore label browser, click `pod`, 24h: click to first value visible"},
	{"label-browser-service_name-24h", "Explore label browser, click `service_name`, 24h: click to first value visible"},
	{"drilldown-labels-24h", "Logs Drilldown, a service's labels, 24h: navigation to last backend response"},
	{"drilldown-pod-breakdown-1h", "Logs Drilldown, `pod` breakdown, 1h: navigation to last backend response"},
}

func pageTime(x row) float64 {
	if x.ClickToVisibleMS != nil {
		return *x.ClickToVisibleMS / 1000
	}
	if x.FirstToLastMS != nil {
		return *x.FirstToLastMS / 1000
	}
	return 0
}

func pageRows(rec record, page, build string, warm bool) []row {
	return rec.pick(func(x row) bool { return x.Page == page && x.Build == build && (x.Sample > 0) == warm })
}

func pages(r records) string {
	rec := r["pages-1885"]
	var rows, requests [][]string
	for _, p := range pageNames {
		for _, warm := range []bool{false, true} {
			state := "first load"
			if warm {
				state = "later loads"
			}
			cells := []string{p.name + ", " + state}
			for _, build := range []string{"main", "pr", "loki"} {
				s := pageRows(rec, p.id, build, warm)
				c := each(values(s, pageTime), seconds) + " s"
				if build != "loki" {
					c += "; " + span(values(s, calls), whole) + " VL calls"
				}
				cells = append(cells, c)
			}
			rows = append(rows, cells)
			if !strings.HasPrefix(p.id, "label-browser-pod") {
				continue
			}
			cells = []string{"`pod` values request inside the label browser, " + state}
			for _, build := range []string{"main", "pr", "loki"} {
				s := pageRows(rec, p.id, build, warm)
				cells = append(cells, each(values(s, func(x row) float64 {
					if x.ValuesRequestMS == nil {
						return 0
					}
					return *x.ValuesRequestMS / 1000
				}), seconds)+" s")
			}
			requests = append(requests, cells)
		}
	}
	total, bad := 0, 0
	for _, x := range rec.Rows {
		total += x.BackendRequests
		bad += x.Not200
	}
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	table(&b, []string{"page", "main", "change", "Loki"}, append(rows, requests...))
	fmt.Fprintf(&b, "\nBackend requests of these page loads that did not answer 200: %d of %d.\n\n", bad, total)
	later := rec.pick(func(x row) bool { return x.Sample > 0 })
	fmt.Fprintf(&b, "On later loads the first backend request starts %s s after navigation (Grafana's own start-up, part of the Logs Drilldown page times; the label browser is timed from its click).\n\n",
		span(values(later, func(x row) float64 { return x.FirstRequestMS / 1000 }), seconds))
	cmp := r["pages-compare-1885"]
	var diff [][]string
	for _, x := range cmp.Rows {
		diff = append(diff, []string{x.Page + " " + x.Range, x.Phase, x.MainVsPR, x.PRVsLoki})
	}
	b.WriteString("Answer comparison of the page captures (a separate run on the same kind of stack; `n/a` means the answers were not compared with Loki):\n\n")
	table(&b, []string{"page capture", "run", "main equals change, backend requests", "change against Loki"}, diff)
	return b.String()
}

func isPatterns(x row) bool { return strings.HasSuffix(x.Path, "/patterns") }

// isLogsPanel is the plain log query of the Drilldown logs page, sent with the patterns request.
func isLogsPanel(x row) bool {
	return x.Page == "dd-logs" && strings.HasSuffix(x.Path, "query_range") && !strings.Contains(x.Query, "|") && !strings.Contains(x.Query, "sum")
}

// phaseOf drops the round suffix of a phase name.
func phaseOf(x row) string {
	if i := strings.LastIndex(x.Phase, "-r"); i > 0 {
		if _, err := strconv.Atoi(x.Phase[i+2:]); err == nil {
			return x.Phase[:i]
		}
	}
	return x.Phase
}

var buildNames = []struct{ id, name string }{{"main", "main"}, {"pr", "change"}}

func sum(v []float64) (s float64) {
	for _, x := range v {
		s += x
	}
	return s
}

func patternsRestart(r records) string {
	rec := r["patterns-restart-1887"]
	var rows [][]string
	for _, phase := range []struct{ id, name string }{{"restart", "restart, warm page cache"}, {"restart-coldpc", "restart, cold page cache"}} {
		for _, b := range buildNames {
			of := func(keep func(row) bool) []row {
				return rec.pick(func(x row) bool { return x.Build == b.id && phaseOf(x) == phase.id && keep(x) })
			}
			p, logs := of(isPatterns), of(isLogsPanel)
			rows = append(rows, []string{phase.name, b.name, strconv.Itoa(len(p)), whole(median(values(p, ms))) + " ms",
				whole(slices.Max(values(p, ms))) + " ms", tenth(median(values(logs, ms))) + " ms", whole(sum(values(p, calls)))})
		}
	}
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	table(&b, []string{"state", "build", "patterns requests", "patterns median", "patterns slowest", "logs panel of the same page, median", "VL calls of the patterns requests"}, rows)
	ok := rec.pick(func(x row) bool { return x.Status == 200 })
	fmt.Fprintf(&b, "\nRequests answered 200: %d of %d. VictoriaLogs calls over all requests: main %s, change %s.\n", len(ok), len(rec.Rows),
		count(sum(values(rec.pick(func(x row) bool { return x.Build == "main" }), calls))),
		count(sum(values(rec.pick(func(x row) bool { return x.Build == "pr" }), calls))))
	return b.String()
}

func patternsLoad(r records) string {
	rec := r["patterns-load-1887"]
	var rows [][]string
	quantiles := func(v []float64, ps ...float64) string {
		out := make([]string, len(ps))
		for i, p := range ps {
			q := median(v)
			if p != 0.5 {
				q = percentile(v, p)
			}
			out[i] = whole(q)
			if q < 100 {
				out[i] = tenth(q)
			}
		}
		return strings.Join(out, " / ") + " ms"
	}
	for _, b := range buildNames {
		of := func(keep func(row) bool) []float64 {
			return values(rec.pick(func(x row) bool { return x.Build == b.id && keep(x) }), ms)
		}
		p := of(isPatterns)
		rows = append(rows, []string{b.name, strconv.Itoa(len(p)), quantiles(p, 0.5, 0.95) + ", slowest " + whole(slices.Max(p)) + " ms",
			quantiles(of(func(x row) bool { return x.Page == "dd-logs" && !isPatterns(x) }), 0.5, 0.95, 0.99),
			quantiles(of(func(x row) bool { return !isPatterns(x) }), 0.5, 0.95, 0.99)})
	}
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	table(&b, []string{"build", "patterns requests", "patterns p50 / p95", "other requests of the logs page, p50 / p95 / p99", "all other requests, p50 / p95 / p99"}, rows)
	return b.String()
}

func patternsStack(r records) string {
	rec := r["patterns-stack-1887"]
	var rows [][]string
	for _, phase := range []string{"after restart", "refresh"} {
		cells := []string{phase}
		for _, build := range []string{"main", "pr", "loki"} {
			s := rec.pick(func(x row) bool { return x.Phase == phase && x.Build == build })
			if len(s) == 0 {
				cells = append(cells, "-")
				continue
			}
			c := fmt.Sprintf("%s ms (%d requests)", tenth(median(values(s, ms))), len(s))
			if build != "loki" {
				c += "; " + span(values(s, calls), whole) + " VL calls"
			}
			cells = append(cells, c)
		}
		rows = append(rows, cells)
	}
	shas := func(build string) []string {
		var out []string
		for _, x := range rec.pick(func(x row) bool { return x.Build == build }) {
			out = append(out, fmt.Sprint(x.Round, x.Phase, x.SHA))
		}
		slices.Sort(out)
		return out
	}
	main, pr := shas("main"), shas("pr")
	same := 0
	for _, s := range main {
		if slices.Contains(pr, s) {
			same++
		}
	}
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	table(&b, []string{"24h patterns request, median", "main", "change", "Loki (shorter history)"}, rows)
	fmt.Fprintf(&b, "\nTimed requests where main and the change returned the same bytes: %d of %d.\n", same, len(main))
	return b.String()
}

func lokiPods(r records) string {
	rec := r["loki-pod-listing"]
	x := rec.Rows[0]
	asked := r["label-values-asks-1885"].pick(func(x row) bool { return x.Cell == "pod 6h" && x.Ask == "first" })
	by := map[string]int{}
	for _, a := range asked {
		by[a.Build] = a.Items
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Measured %s. Stack: %s. Data: %s.\n\n", rec.Meta.Date, rec.Meta.Stack, rec.Meta.Data)
	table(&b, []string{"`pod` values", "Loki", "VictoriaLogs"}, [][]string{
		{"24h window", count(float64(x.Loki24h)), count(float64(x.VL24h))},
		{"the whole data set", count(float64(x.LokiWholeDataSet)), count(float64(x.VLWholeDataSet))},
		{"listed for the 24h window by one side only", count(float64(x.LokiMinusVL)), count(float64(x.VLMinusLoki))},
	})
	fmt.Fprintf(&b, "\nOn the visual stack of %s, a 6h window: Loki listed %s values, the proxy %s.\n",
		r["label-values-asks-1885"].Meta.Date, count(float64(by["loki"])), count(float64(by["pr"])))
	return b.String()
}

func summary(r records) string {
	var rows [][]string
	add := func(what, source, main, pr, loki string) {
		rows = append(rows, []string{what, main, pr, loki, source})
	}
	cellSpan := func(rec record, build string, cells ...string) string {
		return span(values(rec.pick(func(x row) bool { return x.Build == build && slices.Contains(cells, x.Cell) }), secs), seconds) + " s"
	}
	src := func(name string) string { m := r[name].Meta; return fmt.Sprintf("#%d, %s", m.PR, m.Date) }
	idx := r["label-values-index-1880"]
	add("`pod` values over 24h, API, first listing after the warm", src("label-values-index-1880"),
		cellSpan(idx, "main", "pod 24h warmed"), cellSpan(idx, "pr", "pod 24h warmed"),
		cellSpan(idx, "loki", "pod 24h first", "pod 24h repeat")+" (lists more pods)")
	warm := r["label-values-warm-1875"]
	add("`namespace` values over 24h, API, first listing of a new window", src("label-values-warm-1875"),
		cellSpan(warm, "main", "values namespace 24h"), cellSpan(warm, "pr", "values namespace 24h"), cellSpan(warm, "loki", "values namespace 24h"))
	page := r["pages-1885"]
	click := func(build string) string {
		return span(values(pageRows(page, "label-browser-pod-24h", build, true), pageTime), seconds) + " s"
	}
	add("Explore label browser, `pod` over 24h, click to values, later loads", src("pages-1885"), click("main"), click("pr"), click("loki")+" (lists more pods)")
	sw := r["label-values-startup-warm-1898"]
	pick := func(build string) string {
		return span(values(sw.pick(func(x row) bool { return x.Page == "label-browser-pod-24h" && x.Build == build }), pageTime), seconds) + " s"
	}
	add("Explore label browser, `pod` over 24h, first pick after a proxy restart, never picked before", src("label-values-startup-warm-1898"),
		pick("main"), pick("pr"), pick("loki")+" (lists more pods)")
	pat := r["patterns-restart-1887"]
	med := func(build string) string {
		return whole(median(values(pat.pick(func(x row) bool { return x.Build == build && phaseOf(x) == "restart" && isPatterns(x) }), ms))) + " ms (median)"
	}
	add("Logs Drilldown patterns request over 24h after a proxy restart", src("patterns-restart-1887"), med("main"), med("pr"), "not measured on this data")
	var b strings.Builder
	table(&b, []string{"what the user does", "before", "after", "Loki", "change, date"}, rows)
	return b.String()
}

// startupWarmCells are the first asks of #1898's record: pod never asked before on that process.
var startupWarmCells = []string{
	"pod 24h first ask, tenant learned", "pod 24h first ask after restart", "pod 24h first ask on replica B",
	"env 24h first ask, tenant learned", "namespace 24h first ask, tenant learned", "container 24h first ask, tenant learned",
	"app {namespace=prod} 24h first ask, tenant learned",
}

func startupWarm(r records) string {
	rec := r["label-values-startup-warm-1898"]
	var rows [][]string
	var shown []row
	for _, cell := range startupWarmCells {
		of := func(build string) []row {
			return rec.pick(func(x row) bool { return x.Cell == cell && x.Build == build })
		}
		main, pr := of("main"), of("pr")
		base, _, _ := strings.Cut(cell, " first ask")
		loki := rec.pick(func(x row) bool { return x.Build == "loki" && (x.Cell == base+" first" || x.Cell == base+" repeat") })
		shown = append(append(shown, main...), pr...)
		rows = append(rows, []string{cellName(cell), proxyCell(main), proxyCell(pr), span(values(loki, secs), seconds) + " s",
			items(main) + " / " + items(pr) + " / " + items(loki)})
	}
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	table(&b, []string{"values request", "main", "change", "Loki (first and repeat)", "values listed: main / change / Loki"}, rows)
	equal, total := answers(shown)
	fmt.Fprintf(&b, "\nProxy samples in this table that answered 200 with the same answer as a reference main proxy: %d of %d.\n\n", equal, total)
	var cost [][]string
	for _, cell := range []string{"first warm after /labels", "startup warm after restart", "replica B startup warm"} {
		c := []string{cellName(cell)}
		for _, build := range []string{"main", "pr"} {
			x := rec.pick(func(x row) bool { return x.Cell == cell && x.Build == build })
			c = append(c, span(values(x, calls), whole)+" calls, "+span(values(x, func(x row) float64 { return x.VLSeconds }), seconds)+" VL s")
		}
		cost = append(cost, c)
	}
	table(&b, []string{"background warm (VictoriaLogs cost)", "main", "change"}, cost)
	var clicks [][]string
	c := []string{"Explore label browser, `pod` over 24h, first pick after a restart"}
	for _, build := range []string{"main", "pr", "loki"} {
		x := rec.pick(func(x row) bool { return x.Page == "label-browser-pod-24h" && x.Build == build })
		v := each(values(x, pageTime), seconds) + " s"
		if build != "loki" {
			v += "; " + span(values(x, calls), whole) + " VL calls"
		}
		c = append(c, v)
	}
	clicks = append(clicks, c)
	b.WriteString("\n")
	table(&b, []string{"in Grafana (click to first value visible)", "main", "change", "Loki"}, clicks)
	return b.String()
}

// unpackMetrics is a metric over `| unpack` asked cold through the API: per VictoriaLogs version, query and range the
// median of the cold samples of each build and of Loki, the VictoriaLogs calls and bytes of the last cold sample, and
// how many builds' answers equal Loki's (rows: Phase is the VictoriaLogs version, Cell the query, Bytes the
// VictoriaLogs body bytes the proxy read).
func unpackMetrics(r records) string {
	rec := r["unpack-metrics-1770"]
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	type key struct{ vl, cell, rng string }
	var order []key
	seen := map[key]bool{}
	for _, x := range rec.Rows {
		k := key{x.Phase, x.Cell, x.Range}
		if !seen[k] {
			seen[k] = true
			order = append(order, k)
		}
	}
	var rows [][]string
	for _, k := range order {
		cell := func(build string) []row {
			return rec.pick(func(x row) bool { return x.Phase == k.vl && x.Cell == k.cell && x.Range == k.rng && x.Build == build })
		}
		main, change, loki := cell("main"), cell("change"), cell("loki")
		last := func(rs []row) row {
			if len(rs) == 0 {
				return row{}
			}
			return rs[len(rs)-1]
		}
		equal := func(rs []row) string {
			if last(rs).EqualRef == nil {
				return "-"
			}
			if *last(rs).EqualRef {
				return "yes"
			}
			return "no"
		}
		rows = append(rows, []string{k.vl, cellName(strings.ReplaceAll(k.cell, "|", `\|`)), k.rng,
			whole(median(values(main, ms))) + " ms", whole(median(values(change, ms))) + " ms", whole(median(values(loki, ms))) + " ms",
			whole(last(main).VLCalls) + " / " + whole(last(change).VLCalls),
			count(float64(last(main).Bytes)) + " / " + count(float64(last(change).Bytes)),
			equal(main) + " / " + equal(change)})
	}
	table(&b, []string{"VictoriaLogs", "query", "range", "main (median cold)", "change (median cold)", "Loki (median)",
		"VL calls main / change", "VL bytes main / change", "same answer as Loki, main / change"}, rows)
	return b.String()
}

// numericFilterErrors is a numeric label filter after a parser asked cold through the API: per query and range the
// median of the cold samples of each build and of Loki with the status they answered, the VictoriaLogs calls of the
// last cold sample, and whether each build's answer equals Loki's (status, series and values).
func numericFilterErrors(r records) string {
	rec := r["numeric-filter-errors"]
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	type key struct{ cell, rng string }
	var order []key
	seen := map[key]bool{}
	for _, x := range rec.Rows {
		k := key{x.Cell, x.Range}
		if !seen[k] {
			seen[k] = true
			order = append(order, k)
		}
	}
	var rows [][]string
	for _, k := range order {
		cell := func(build string) []row {
			return rec.pick(func(x row) bool { return x.Cell == k.cell && x.Range == k.rng && x.Build == build })
		}
		main, change, loki := cell("main"), cell("change"), cell("loki")
		last := func(rs []row) row {
			if len(rs) == 0 {
				return row{}
			}
			return rs[len(rs)-1]
		}
		timed := func(rs []row) string {
			return whole(median(values(rs, ms))) + " ms (" + strconv.Itoa(last(rs).Status) + ")"
		}
		equal := func(rs []row) string {
			if last(rs).EqualRef == nil {
				return "-"
			}
			if *last(rs).EqualRef {
				return "yes"
			}
			return "no"
		}
		rows = append(rows, []string{cellName(strings.ReplaceAll(k.cell, "|", `\|`)), k.rng, timed(main), timed(change), timed(loki),
			whole(last(main).VLCalls) + " / " + whole(last(change).VLCalls), equal(main) + " / " + equal(change)})
	}
	table(&b, []string{"query", "range", "main (median cold, status)", "change (median cold, status)", "Loki (median, status)",
		"VL calls main / change", "same answer as Loki, main / change"}, rows)
	return b.String()
}

// drilldownBudgetCells are the Drilldown metadata requests of #1909's record.
var drilldownBudgetCells = []string{"volume", "labels", "values_pod", "detected_labels", "detected_fields", "index_stats"}

func drilldownBudget(r records) string {
	rec := r["drilldown-answer-budget-1909"]
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	names := map[string]string{"volume": "`index/volume` (service list)", "labels": "`labels?query=…`", "values_pod": "`label/pod/values?query=…`",
		"detected_labels": "`detected_labels`", "detected_fields": "`detected_fields`", "index_stats": "`index/stats`"}
	var rows [][]string
	for _, cell := range drilldownBudgetCells {
		of := func(build string, cold bool) []row {
			return rec.pick(func(x row) bool {
				return x.Cell == cell && x.Build == build && x.Page == "" && (x.Phase == "cold") == cold
			})
		}
		c := []string{names[cell]}
		for _, build := range []string{"main", "pr"} {
			x := of(build, true)
			c = append(c, span(values(x, secs), seconds)+" s, "+span(values(x, calls), whole)+" VL calls")
		}
		for _, build := range []string{"main", "pr"} {
			x := of(build, false)
			c = append(c, span(values(x, secs), seconds)+" s")
		}
		rows = append(rows, c)
	}
	table(&b, []string{"Drilldown request, 3h", "first ask: main", "first ask: change", "refreshed every 60 s: main", "refreshed every 60 s: change"}, rows)
	b.WriteString("\n")
	phases := []string{"cold", "second visit", "past 5 minutes"}
	var pages [][]string
	var differ []string
	for _, page := range []string{"landing", "service-logs", "service-labels", "service-fields", "service-patterns"} {
		c := []string{page}
		for _, phase := range phases {
			for _, build := range []string{"main", "pr"} {
				of := func(cell string) []row {
					return rec.pick(func(x row) bool { return x.Page == page && x.Phase == phase && x.Build == build && x.Cell == cell })
				}
				get := func(cell string) string {
					if x := of(cell); len(x) > 0 {
						return seconds(x[0].MS / 1000)
					}
					return "-"
				}
				c = append(c, get("first chart")+" / "+get("complete")+" s")
				for _, x := range of("answers") {
					if x.Items > 0 {
						differ = append(differ, fmt.Sprintf("%s, %s, %s: %d of %d (%s)", map[string]string{"main": "main", "pr": "change"}[build], phase, page, x.Items, x.Requests, x.Path))
					}
				}
			}
		}
		pages = append(pages, c)
	}
	table(&b, []string{"Logs Drilldown page in Grafana (first chart / complete)", "main, first visit", "change, first visit", "main, second visit", "change, second visit", "main, past 5 minutes", "change, past 5 minutes"}, pages)
	checked := rec.pick(func(x row) bool { return x.Cell == "answers" })
	total := 0
	for _, x := range checked {
		total += x.Requests
	}
	if len(differ) == 0 {
		fmt.Fprintf(&b, "\nEvery one of the %d requests Grafana sent got the exact answer for that request.\n", total)
	} else {
		fmt.Fprintf(&b, "\nAnswers differ from the exact answer for that request in %d places (requests of %d checked):\n\n", len(differ), total)
		for _, d := range differ {
			b.WriteString("- " + d + "\n")
		}
	}
	return b.String()
}

// drilldownNewRangeRequests are the request rows of the drilldown-new-range-1821 record, in table order.
var drilldownNewRangeRequests = []string{"labels", "labels {sel}", "label/pod/values", "detected_labels", "detected_fields"}

// drilldownNewRange renders the Drilldown list requests after a 15m to 3h range change: time per round and build,
// with the partial answers named, and the replica that never answered the shorter range.
func drilldownNewRange(r records) string {
	rec := r["drilldown-new-range-1821"]
	m := rec.Meta
	var b strings.Builder
	fmt.Fprintf(&b, "Measured %s for #1821 (item 3). Main `%s`, change `%s`. Stack: %s. Data: %s.\n\n", m.Date, m.Main, m.Build, m.Stack, m.Data)
	cell := func(build, phase, path string) string {
		x := rec.pick(func(x row) bool { return x.Build == build && x.Phase == phase && x.Path == path })
		if len(x) == 0 {
			return "-"
		}
		s := span(values(x, secs), seconds) + " s"
		partial := 0
		for _, y := range x {
			if y.Ask == "partial" {
				partial++
			}
		}
		if partial > 0 {
			s += fmt.Sprintf(" (partial in %d of %d)", partial, len(x))
		}
		return s
	}
	var rows [][]string
	for _, req := range drilldownNewRangeRequests {
		c := []string{"`" + strings.ReplaceAll(req, "|", "\\|") + "`"}
		for _, phase := range []string{"15m", "3h", "3h +40s"} {
			for _, build := range []string{"main", "pr"} {
				c = append(c, cell(build, phase, req))
			}
		}
		rows = append(rows, c)
	}
	table(&b, []string{"Drilldown request", "15m: main", "15m: change", "3h right after: main", "3h right after: change", "3h 40 s later: main", "3h 40 s later: change"}, rows)
	fmt.Fprintf(&b, "\nA second replica that never answered the 15m range, asked for `/labels` over 3h: main %s, change %s.\n",
		cell("main", "peer", "labels"), cell("pr", "peer", "labels"))
	return b.String()
}

// patternsOwnerForward is one /patterns request on a replica that does not hold the selector's pattern state, per
// scenario (Phase, its title in Query) and replication factor (Cell), main against the change: the request's time and
// the VictoriaLogs calls of the whole fleet for it.
func patternsOwnerForward(r records) string {
	rec := r["patterns-owner-forward"]
	var rows [][]string
	var phases []string
	titles := map[string]string{}
	for _, x := range rec.Rows {
		if _, ok := titles[x.Phase]; !ok {
			phases = append(phases, x.Phase)
			titles[x.Phase] = x.Query
		}
	}
	same, pairs := 0, 0
	for _, phase := range phases {
		for _, cell := range []string{"rf1", "rf2"} {
			cells := []string{titles[phase], strings.ToUpper(cell[:2]) + cell[2:]}
			var shas []string
			for _, b := range buildNames {
				s := rec.pick(func(x row) bool { return x.Phase == phase && x.Cell == cell && x.Build == b.id })
				if len(s) == 0 {
					cells = append(cells, "-")
					continue
				}
				took := span(values(s, ms), whole) + " ms"
				if slices.Max(values(s, ms)) >= 1000 {
					secs := make([]float64, len(s))
					for i, x := range s {
						secs[i] = x.MS / 1000
					}
					took = span(secs, tenth) + " s"
				}
				cells = append(cells, took+"; "+span(values(s, calls), whole)+" VL calls")
				shas = append(shas, s[0].SHA)
			}
			if len(shas) == 0 {
				continue // not measured at this replication factor
			}
			if len(shas) == 2 {
				pairs++
				if shas[0] == shas[1] {
					same++
				}
			}
			rows = append(rows, cells)
		}
	}
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	table(&b, []string{"scenario", "replication", "main", "change"}, rows)
	ok := rec.pick(func(x row) bool { return x.Status == 200 })
	fmt.Fprintf(&b, "\nRequests answered 200: %d of %d. Scenarios where main and the change answered the same patterns: %d of %d.\n", len(ok), len(rec.Rows), same, pairs)
	return b.String()
}

// patternsHistory24h is the 24h Logs Drilldown patterns request of an environment, per phase (Phase, its title in
// Query) for main, the change and Loki: the time (every sample), the VictoriaLogs calls, and the patterns and lines
// the answers counted.
func patternsHistory24h(r records) string {
	rec := r["patterns-history-24h"]
	var phases []string
	titles := map[string]string{}
	for _, x := range rec.Rows {
		if _, ok := titles[x.Phase]; !ok {
			phases = append(phases, x.Phase)
			titles[x.Phase] = x.Query
		}
	}
	var rows [][]string
	for _, phase := range phases {
		cells := []string{titles[phase]}
		for _, build := range []string{"main", "pr", "loki"} {
			s := rec.pick(func(x row) bool { return x.Phase == phase && x.Build == build })
			if len(s) == 0 {
				cells = append(cells, "-")
				continue
			}
			c := span(values(s, ms), whole) + " ms"
			if build != "loki" {
				c += "; " + span(values(s, calls), whole) + " VL calls"
			}
			patterns, lines := make([]float64, len(s)), make([]float64, len(s))
			for i, x := range s {
				patterns[i], lines[i] = float64(x.Items), float64(x.Lines)
			}
			c += "; " + span(patterns, whole) + " patterns, " + span(lines, count) + " lines"
			cells = append(cells, c)
		}
		rows = append(rows, cells)
	}
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	table(&b, []string{"24h patterns request", "main", "change", "Loki"}, rows)
	ok := rec.pick(func(x row) bool { return x.Status == 200 })
	fmt.Fprintf(&b, "\nRequests answered 200: %d of %d.\n", len(ok), len(rec.Rows))
	return b.String()
}

// issuesProvenance is the provenance line of a record measured for issues rather than for one pull request:
// every build is a released or merged one, named in Meta.Build.
func issuesProvenance(m meta) string {
	return fmt.Sprintf("Measured %s on main `%s`; earlier builds: %s. Stack: %s. Data: %s.\n\n", m.Date, m.Main, m.Build, m.Stack, m.Data)
}

// issuesRankedCells are the #1795 rows of the issues-1795-1821 record, in table order.
var issuesRankedCells = []struct{ cell, what string }{
	{"full", "the issue's query, 5,000 client addresses"},
	{"narrow", "the same, addresses 10.10-10.19 only (about 200)"},
	{"adaptive", "`sum by (peer_ip) (sum_over_time(… | regexp … | unwrap size [1h]))`"},
	{"floor", "the issue's query, `-range-metric-step-mode=floor -range-metric-min-step=1s`"},
}

// issuesCloseRanked renders the #1795 rows: status, time, the step answered and how many points equal Loki's.
func issuesCloseRanked(r records) string {
	rec := r["issues-1795-1821"]
	var b strings.Builder
	b.WriteString(issuesProvenance(rec.Meta))
	var rows [][]string
	for _, c := range issuesRankedCells {
		for _, x := range rec.pick(func(x row) bool { return x.Phase == "1795" && x.Cell == c.cell }) {
			answer := strconv.Itoa(x.Status)
			if x.Status == 200 {
				answer += fmt.Sprintf(", %d series", x.Sample)
			}
			if x.Path != "" {
				answer += ", step " + strings.Replace(x.Path, ";", " → ", 1)
			}
			if x.Ask != "" {
				answer += ": " + strings.ReplaceAll(x.Ask, "|", "\\|")
			}
			checked := "-"
			if x.Items > 0 {
				checked = fmt.Sprintf("%d of %d", x.Requests, x.Items)
			}
			rows = append(rows, []string{strings.ReplaceAll(c.what, "|", "\\|"), x.Range, x.Build, answer, seconds(x.Secs) + " s", whole(x.VLCalls), checked})
		}
	}
	table(&b, []string{"query (80 s fixed range)", "step sent", "build", "answer", "time", "VL calls", "points equal to Loki"}, rows)
	return b.String()
}

// issuesDrilldownRequests are the #1821 request rows of the issues-1795-1821 record, in table order.
var issuesDrilldownRequests = []string{"labels", "labels {sel}", "label/pod/values", "detected_labels", "detected_fields",
	"index/stats", "patterns", "instant json|logfmt count"}

// issuesCloseDrilldown renders the #1821 rows: each Drilldown request after the range change per build and delay,
// and the Grafana pages at the 4 s delay.
func issuesCloseDrilldown(r records) string {
	rec := r["issues-1795-1821"]
	var b strings.Builder
	b.WriteString(issuesProvenance(rec.Meta))
	builds := []string{"v2.366.0", "v2.396.0", "main"}
	for _, delay := range []string{"4s", "1.6s"} {
		var header = []string{"request, every VictoriaLogs call delayed " + strings.TrimSuffix(delay, "s") + " s"}
		var present []string
		for _, bl := range builds {
			if len(rec.pick(func(x row) bool { return x.Phase == "1821" && x.Range == delay && x.Build == bl })) > 0 {
				present = append(present, bl)
				header = append(header, bl+": 15m / 3h after it / 3h 40 s later")
			}
		}
		var rows [][]string
		for _, req := range issuesDrilldownRequests {
			c := []string{"`" + strings.ReplaceAll(req, "|", "\\|") + "`"}
			for _, bl := range present {
				var parts []string
				for _, ph := range []string{"15m", "3h", "3h +40s"} {
					x := rec.pick(func(x row) bool {
						return x.Phase == "1821" && x.Range == delay && x.Build == bl && x.Path == req && x.Ask == ph
					})
					v := "-"
					if len(x) > 0 {
						v = seconds(x[0].Secs)
						if x[0].Status != 200 {
							v += fmt.Sprintf(" (%d)", x[0].Status)
						}
					}
					parts = append(parts, v)
				}
				c = append(c, strings.Join(parts, " / ")+" s")
			}
			rows = append(rows, c)
		}
		table(&b, header, rows)
		b.WriteString("\n")
	}
	var pageRowsOut [][]string
	for _, page := range []string{"landing", "service-logs", "service-labels", "service-fields", "service-patterns"} {
		c := []string{page}
		for _, bl := range builds {
			for _, ph := range []string{"3h", "3h repeat"} {
				get := func(cell string) string {
					x := rec.pick(func(x row) bool {
						return x.Phase == "page" && x.Build == bl && x.Page == page && x.Ask == ph && x.Cell == cell
					})
					if len(x) == 0 || x[0].MS <= 0 {
						return "-"
					}
					return tenth(x[0].MS / 1000)
				}
				c = append(c, get("first chart")+" / "+get("complete")+" s")
			}
		}
		pageRowsOut = append(pageRowsOut, c)
	}
	table(&b, []string{"Logs Drilldown page, 4 s per call (first chart / complete)", "v2.366.0, 3h after 15m", "v2.366.0, 3h again",
		"v2.396.0, 3h after 15m", "v2.396.0, 3h again", "main, 3h after 15m", "main, 3h again"}, pageRowsOut)
	return b.String()
}

// drilldownChart renders #1922's record: real Grafana Logs Drilldown pages on main, the change and Loki (first
// visit, second visit), how far each chart's newest point lies before its request's end and before the exact
// answer's newest point, and which answers differ from the exact one.
func drilldownChart(r records) string {
	rec := r["drilldown-chart-partial-1922"]
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	builds := []string{"main", "pr", "loki"}
	names := map[string]string{"main": "main", "pr": "change", "loki": "Loki"}
	phases := []string{"cold", "second visit"}
	var pages [][]string
	for _, page := range []string{"landing", "service-logs", "service-labels", "service-fields", "service-patterns"} {
		c := []string{page}
		for _, phase := range phases {
			for _, build := range builds {
				get := func(cell string) string {
					if x := rec.pick(func(x row) bool { return x.Page == page && x.Phase == phase && x.Build == build && x.Cell == cell }); len(x) > 0 {
						return seconds(x[0].MS / 1000)
					}
					return "-"
				}
				c = append(c, get("first chart")+" / "+get("complete")+" s")
			}
		}
		pages = append(pages, c)
	}
	header := []string{"Logs Drilldown page in Grafana (first chart / complete)"}
	for _, phase := range []string{"first visit", "second visit"} {
		for _, build := range builds {
			header = append(header, names[build]+", "+phase)
		}
	}
	table(&b, header, pages)
	b.WriteString("\n")
	var lags [][]string
	for _, phase := range phases {
		for _, build := range builds {
			x := rec.pick(func(x row) bool {
				return x.Page == "landing" && x.Phase == phase && x.Build == build && x.Cell == "chart lag"
			})
			if len(x) == 0 {
				continue
			}
			behind := values(x, func(x row) float64 { return x.MS / 1000 })
			partial := 0
			for _, y := range x {
				partial += y.Items
			}
			lags = append(lags, []string{names[build] + ", " + map[string]string{"cold": "first visit", "second visit": "second visit"}[phase],
				strconv.Itoa(len(x)), strconv.Itoa(partial),
				seconds(median(values(x, secs))) + " / " + seconds(percentile(values(x, secs), 1)) + " s",
				seconds(median(behind)) + " / " + seconds(percentile(behind, 1)) + " s"})
		}
	}
	table(&b, []string{"Landing page charts", "charts", "answered partial", "newest point before the request's end (median / max)", "newest point before the reference answer's (median / max)"}, lags)
	var differ []string
	total := 0
	for _, x := range rec.pick(func(x row) bool { return x.Cell == "answers" }) {
		total += x.Requests
		if x.Items > 0 {
			differ = append(differ, fmt.Sprintf("%s, %s, %s: %d of %d (%s)", names[x.Build], x.Phase, x.Page, x.Items, x.Requests, x.Path))
		}
	}
	if len(differ) == 0 {
		fmt.Fprintf(&b, "\nApart from the partial charts, every one of the %d requests Grafana sent got the reference's answer for that request.\n", total)
	} else {
		fmt.Fprintf(&b, "\nApart from the partial charts, answers differ from the reference's answer for that request in %d places (requests of %d checked):\n\n", len(differ), total)
		for _, d := range differ {
			b.WriteString("- " + d + "\n")
		}
	}
	return b.String()
}

// parsedValueRestriction is the logs volume of a logfmt selector with an exact filter after the parser, on rows that
// send it to the raw-row evaluator: each ask at the default limits, then with a lower raw-row byte limit, then a load
// of distinct windows with VictoriaLogs' CPU.
func parsedValueRestriction(r records) string {
	rec := r["parsed-value-restriction-1964"]
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	one := func(phase, cell, ask, build string) row {
		rows := rec.pick(func(x row) bool { return x.Phase == phase && x.Cell == cell && x.Ask == ask && x.Build == build })
		if len(rows) == 0 {
			return row{}
		}
		return rows[len(rows)-1]
	}
	same := func(x row) string {
		switch {
		case x.EqualRef == nil:
			return "-"
		case *x.EqualRef:
			return "yes"
		}
		return "no (" + strconv.Itoa(x.Status) + ")"
	}
	var order [][2]string
	for _, x := range rec.Rows {
		k := [2]string{x.Cell, x.Ask}
		if x.Phase != "load" && !slices.Contains(order, k) {
			order = append(order, k)
		}
	}
	var rows [][]string
	for _, k := range order {
		main, change, loki := one("default limits", k[0], k[1], "main"), one("default limits", k[0], k[1], "change"), one("default limits", k[0], k[1], "loki")
		rows = append(rows, []string{k[0], k[1], seconds(main.Secs) + " s", seconds(change.Secs) + " s", seconds(loki.Secs) + " s",
			whole(main.VLCalls) + " / " + whole(change.VLCalls), same(main) + " / " + same(change)})
	}
	table(&b, []string{"query", "ask", "main", "change", "Loki", "VL calls main / change", "same answer as Loki, main / change"}, rows)
	const capped = "-ordered-json-metric-max-bytes=2097152"
	b.WriteString("\nWith `" + capped + "` on both builds:\n\n")
	rows = nil
	for _, k := range order {
		main, change := one(capped, k[0], k[1], "main"), one(capped, k[0], k[1], "change")
		rows = append(rows, []string{k[0], k[1], strconv.Itoa(main.Status), strconv.Itoa(change.Status), same(main) + " / " + same(change)})
	}
	table(&b, []string{"query", "ask", "main status", "change status", "same answer as Loki, main / change"}, rows)
	if again, ok := r["bounded-raw-rows-2040"]; ok {
		// The same asks after the raw-row evaluator reads a window past its read bounds in time chunks.
		b.WriteString("\nThe same asks with the raw-row evaluator that reads a window past its read bounds in time chunks. " + provenance(again.Meta))
		pick := func(phase, cell, ask, build string) row {
			rows := again.pick(func(x row) bool { return x.Phase == phase && x.Cell == cell && x.Ask == ask && x.Build == build })
			if len(rows) == 0 {
				return row{}
			}
			return rows[len(rows)-1]
		}
		rows = nil
		for _, phase := range []string{"default limits", capped} {
			for _, k := range order {
				main, change, loki := pick(phase, k[0], k[1], "main"), pick(phase, k[0], k[1], "change"), pick("default limits", k[0], k[1], "loki")
				rows = append(rows, []string{k[0], k[1], phase, strconv.Itoa(main.Status) + " / " + strconv.Itoa(change.Status),
					seconds(main.Secs) + " / " + seconds(change.Secs) + " / " + seconds(loki.Secs) + " s", whole(main.VLCalls) + " / " + whole(change.VLCalls),
					same(main) + " / " + same(change)})
			}
		}
		table(&b, []string{"query", "ask", "limits", "status main / change", "main / change / Loki", "VL calls main / change", "same answer as Loki, main / change"}, rows)
	}
	b.WriteString("\nLoad, query J over distinct windows (no cache reuse), one round per line:\n\n")
	rows = nil
	for _, main := range rec.pick(func(x row) bool { return x.Phase == "load" && x.Build == "main" }) {
		change := rec.pick(func(x row) bool { return x.Phase == "load" && x.Build == "change" && x.Round == main.Round })
		if len(change) == 0 {
			continue
		}
		c := change[0]
		rows = append(rows, []string{strconv.Itoa(main.Round), strconv.Itoa(main.Requests) + " / " + strconv.Itoa(c.Requests),
			seconds(main.Secs) + " / " + seconds(c.Secs) + " s", seconds(main.VLSeconds) + " / " + seconds(c.VLSeconds) + " s",
			whole(main.VLCalls) + " / " + whole(c.VLCalls), strconv.Itoa(main.Not200) + " / " + strconv.Itoa(c.Not200)})
	}
	table(&b, []string{"round", "requests main / change", "p50 main / change", "VictoriaLogs CPU main / change", "VL calls main / change", "not 200 main / change"}, rows)
	return b.String()
}

// labelsLateRows is the 24h label listing after rows were written late into some of the hours its cached buckets hold.
func labelsLateRows(r records) string {
	rec := r["labels-late-rows-1988"]
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	var phases, cells []string
	for _, x := range rec.Rows {
		if !slices.Contains(phases, x.Phase) {
			phases = append(phases, x.Phase)
		}
		if !slices.Contains(cells, x.Cell) {
			cells = append(cells, x.Cell)
		}
	}
	for _, phase := range phases {
		fmt.Fprintf(&b, "Proxy flags: %s.\n\n", phase)
		var rows [][]string
		for _, cell := range cells {
			of := func(build, ask string) []row {
				return rec.pick(func(x row) bool { return x.Phase == phase && x.Cell == cell && x.Build == build && x.Ask == ask })
			}
			const ask = "refresh after late rows"
			main, pr, loki := of("main", ask), of("pr", ask), of("loki", ask)
			if len(main) == 0 || len(pr) == 0 {
				continue
			}
			sel := func(rs []row) string {
				return span(values(rs, func(x row) float64 { return *x.VLSelectCalls }), whole)
			}
			same := func(rs []row) string {
				if len(rs) == 0 || rs[0].EqualRef == nil || !*rs[0].EqualRef {
					return "no"
				}
				return "yes"
			}
			hours := "-"
			if pr[0].RunHoursOK != nil {
				hours = whole(*pr[0].RunHoursOK)
			}
			rows = append(rows, []string{cellName(strings.TrimPrefix(cell, "late rows in ")),
				each(values(main, secs), seconds) + " s; " + whole(main[0].VLCalls) + " calls",
				each(values(pr, secs), seconds) + " s; " + whole(pr[0].VLCalls) + " calls",
				each(values(loki, secs), seconds) + " s",
				sel(main) + " / " + sel(pr), hours, same(main) + " / " + same(pr)})
		}
		table(&b, []string{"changed hours", "main: refresh, request's own VL calls", "change: refresh, request's own VL calls",
			"Loki", "VL select calls while it ran and settled, main / change", "counts by hour (change)", "same labels as Loki, main / change"}, rows)
		b.WriteString("\n")
	}
	var rows [][]string
	for _, cell := range cells {
		for _, ask := range []string{"cold", "repeat", "repeat after refresh"} {
			var parts []string
			for _, build := range []string{"main", "pr"} {
				rs := rec.pick(func(x row) bool { return x.Cell == cell && x.Build == build && x.Ask == ask })
				parts = append(parts, span(values(rs, calls), whole))
			}
			rows = append(rows, []string{cellName(strings.TrimPrefix(cell, "late rows in ")), ask, parts[0] + " / " + parts[1]})
		}
	}
	table(&b, []string{"changed hours", "ask", "request's own VL calls, main / change (both flag sets)"}, rows)
	return b.String()
}

// labelsCountBudget is the metadata endpoints of main and the change next to Loki, then the same endpoints with
// VictoriaLogs slow row counts, a slow VictoriaLogs and a front proxy that lost its backend.
func labelsCountBudget(r records) string {
	rec := r["labels-count-budget"]
	var b strings.Builder
	b.WriteString(provenance(rec.Meta))
	one := func(phase, cell, ask, build string) (row, bool) {
		rs := rec.pick(func(x row) bool { return x.Phase == phase && x.Cell == cell && x.Ask == ask && x.Build == build })
		if len(rs) == 0 {
			return row{}, false
		}
		return rs[0], true
	}
	cellOf := func(x row, ok bool) string {
		if !ok {
			return "-"
		}
		s := fmt.Sprintf("%s s; %s calls", seconds(x.Secs), whole(x.VLCalls))
		if x.Status != 200 {
			s = fmt.Sprintf("%d, %s s", x.Status, seconds(x.Secs))
		}
		return s
	}
	same := func(x row, ok bool) string {
		if !ok || x.EqualRef == nil {
			return "-"
		}
		if *x.EqualRef {
			return "yes"
		}
		return "no"
	}
	var cells, asks []string
	for _, x := range rec.Rows {
		if x.Phase != "normal" {
			continue
		}
		if !slices.Contains(cells, x.Cell) {
			cells = append(cells, x.Cell)
		}
		if !slices.Contains(asks, x.Ask) {
			asks = append(asks, x.Ask)
		}
	}
	var rows [][]string
	for _, cell := range cells {
		for _, ask := range asks {
			l, lok := one("normal", cell, ask, "loki")
			m, mok := one("normal", cell, ask, "main")
			c, cok := one("normal", cell, ask, "pr")
			loki := "-"
			if lok {
				loki = seconds(l.Secs) + " s"
			}
			rows = append(rows, []string{cellName(cell), ask, loki, cellOf(m, mok), cellOf(c, cok), same(m, mok) + " / " + same(c, cok)})
		}
	}
	b.WriteString("VictoriaLogs healthy.\n\n")
	table(&b, []string{"endpoint", "ask", "Loki", "main", "change", "same answer as Loki, main / change"}, rows)
	for _, phase := range []string{"slow counts", "slow VL", "502 front"} {
		var rows [][]string
		for _, x := range rec.Rows {
			if x.Phase != phase || x.Build != "main" {
				continue
			}
			c, cok := one(phase, x.Cell, x.Ask, "pr")
			rows = append(rows, []string{cellName(x.Cell), x.Ask, cellOf(x, true), cellOf(c, cok)})
		}
		if len(rows) == 0 {
			continue
		}
		fmt.Fprintf(&b, "\nVictoriaLogs: %s.\n\n", phase)
		table(&b, []string{"endpoint", "ask", "main", "change"}, rows)
	}
	return b.String()
}

// blocks lists the generated blocks of each page.
var blocks = map[string][]struct {
	name   string
	render func(records) string
}{
	readme: {{"summary", summary}},
	docsPage: {
		{"values-index", valuesIndex}, {"values-warm", valuesWarm}, {"values-asks", asks}, {"pages", pages},
		{"patterns-restart", patternsRestart}, {"patterns-load", patternsLoad}, {"patterns-stack", patternsStack},
		{"loki-pods", lokiPods}, {"values-startup-warm", startupWarm}, {"unpack-metrics", unpackMetrics},
		{"drilldown-answer-budget", drilldownBudget}, {"drilldown-chart-partial", drilldownChart}, {"drilldown-new-range", drilldownNewRange}, {"issues-1795-1821", issuesCloseRanked}, {"issues-1821", issuesCloseDrilldown},
		{"patterns-owner-forward", patternsOwnerForward}, {"parsed-value-restriction", parsedValueRestriction}, {"labels-late-rows", labelsLateRows},
		{"numeric-filter-errors", numericFilterErrors},
		{"patterns-history-24h", patternsHistory24h},
		{"labels-count-budget", labelsCountBudget},
	},
}

// replace puts body between the markers of block name.
func replace(page []byte, name, body string) ([]byte, error) {
	start, end := []byte("[//]: # (scenario:"+name+":start)\n"), []byte("[//]: # (scenario:"+name+":end)")
	i, j := bytes.Index(page, start), bytes.Index(page, end)
	if i < 0 || j < i || bytes.Count(page, start) != 1 || bytes.Count(page, end) != 1 {
		return nil, fmt.Errorf("block %q needs its start and end marker exactly once", name)
	}
	return slices.Concat(page[:i+len(start)], []byte("\n"+body+"\n"), page[j:]), nil
}

// run renders every page under root; with check it writes nothing and reports the pages that differ.
func run(root string, check bool) error {
	r, err := load(root)
	if err != nil {
		return err
	}
	// The pages are opened through an os.Root, so no path can leave the repository root.
	dir, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	var stale []string
	for _, path := range []string{readme, docsPage} {
		old, err := dir.ReadFile(path)
		if err != nil {
			return err
		}
		page := old
		for _, b := range blocks[path] {
			if page, err = replace(page, b.name, b.render(r)); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
		}
		switch {
		case bytes.Equal(old, page):
		case check:
			stale = append(stale, path)
		default:
			if err := dir.WriteFile(path, page, 0o644); err != nil {
				return err
			}
		}
	}
	if len(stale) > 0 {
		return fmt.Errorf("%s differ from %s: run go run ./test/scenarios", strings.Join(stale, ", "), resultsDir)
	}
	return nil
}

func main() {
	check := flag.Bool("check", false, "fail when a page differs from its records")
	flag.Parse()
	if err := run(".", *check); err != nil { // the repository root: both documented commands run there
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
