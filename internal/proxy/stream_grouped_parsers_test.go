package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// streamGroupedBackend answers the stats of a cut query with the series given, the stream label check (before the
// read) with labelled and the stored value check (after it) with stored, and records every request.
type streamGroupedBackend struct {
	mu   sync.Mutex
	sent []string
	// series are the metric labels of the stats answer, as JSON objects.
	series []string
	// labelled, stored and parsed answer the checks: "" no row, "row" one row, "fail" a 500.
	labelled, stored, parsed string
}

var guardedNonemptyStreamMatcher = func() string {
	rw, _ := logsql.ExactRegexp(".+", true)
	return "=~" + strconv.Quote(rw.Pattern) + "}"
}()

// The label-presence check keeps the same meaning after newline guarding.
func hasNonemptyStreamMatcher(query string) bool {
	return strings.Contains(query, `=~".+"}`) || strings.Contains(query, guardedNonemptyStreamMatcher)
}

func (b *streamGroupedBackend) serve(t *testing.T, ts int64) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		query := r.Form.Get("query")
		b.mu.Lock()
		b.sent = append(b.sent, r.URL.Path+" "+query)
		b.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		answerCheck := func(how string) {
			switch how {
			case "row":
				fmt.Fprintf(w, `{"_time":"%s"}`+"\n", time.Unix(ts, 0).UTC().Format(time.RFC3339Nano))
			case "fail":
				w.WriteHeader(http.StatusInternalServerError)
			}
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/stats_query_range"):
			parts := make([]string, len(b.series))
			for i, m := range b.series {
				parts[i] = fmt.Sprintf(`{"metric":%s,"values":[[%d,"2"],[%d,"3"]]}`, m, ts, ts+60)
			}
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[%s]}}`, strings.Join(parts, ","))
		case strings.HasSuffix(r.URL.Path, "/stats_query"):
			parts := make([]string, len(b.series))
			for i, m := range b.series {
				parts[i] = fmt.Sprintf(`{"metric":%s,"value":[%d,"2"]}`, m, ts)
			}
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[%s]}}`, strings.Join(parts, ","))
		case strings.Contains(query, `(?:[\\x00-\\x20=]|$)`):
			// The parsed key route's logfmt key count: a line, so the request goes on (TestParsedKeyParsersRoute
			// holds that route).
			answerCheck("row")
		case strings.HasSuffix(query, "| fields _time | limit 1") && hasNonemptyStreamMatcher(query):
			answerCheck(b.labelled)
		case strings.HasSuffix(query, "| fields _time | limit 1") && strings.Contains(query, "unpack_json fields (__vlp)"):
			answerCheck(b.parsed)
		case strings.HasSuffix(query, "| fields _time | limit 1"):
			answerCheck(b.stored)
		case strings.HasSuffix(r.URL.Path, "/select/logsql/query"):
			// A raw-row read of the evaluator: no line.
		default:
			_, _ = w.Write([]byte(`{"values":[]}`))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (b *streamGroupedBackend) requests() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.sent...)
}

func streamGroupedTestProxy(t *testing.T, url string, lowering bool, lokiProfile ...bool) *Proxy {
	t.Helper()
	cfg := Config{BackendURL: url, Cache: cache.New(time.Minute, 100), LogLevel: "error"}
	if len(lokiProfile) > 0 && lokiProfile[0] {
		cfg.LabelStyle, cfg.MetadataFieldMode = LabelStyleUnderscores, MetadataFieldModeTranslated
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	p.queryPlanLowering = lowering
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

// TestStreamGroupedParsersRoute holds the route of a sum grouped by a stream label over json and logfmt parsers
// (semantics/stream-grouped-sum-skips-parsers): a stream label check, the stats of the query with no parser and a
// stored value check, served when every check holds; every other outcome goes on to the ordered JSON evaluator,
// which reads raw rows, as before, and a grouping by a parsed key or by a label some stream lacks spends no stats
// read.
//
// conformance: semantics/stream-grouped-sum-skips-parsers
func TestStreamGroupedParsersRoute(t *testing.T) {
	now := time.Now().Truncate(time.Minute)
	ts := now.Add(-30 * time.Minute).Unix()
	const ps5 = `sum by (level) (count_over_time({app="api"} | json | logfmt | drop __error__, __error_details__ [1m]))`
	const labelled = `(app:="api") AND (NOT {level=~".+"}) | fields _time | limit 1`
	const stored = `(app:="api") AND (NOT (({level="error"} AND level:="error") OR ({level="info"} AND level:="info"))) | fields _time | limit 1`
	both := []string{`{"level":"info"}`, `{"level":"error"}`}
	const noDrop = `sum by (level) (count_over_time({app="api"} | json | logfmt [1m]))`
	const parsed = `app:="api" | replace_regexp (` + "`^\\{`" + `, "{\"__vlp\":1,") at _msg | unpack_json fields (__vlp) | filter NOT __vlp:* OR ` +
		`((_msg:"\\" _msg:~"\\\\(?s:.)(?:[^\"A-Za-z]*[A-Za-z]*)*\"\\s*:") or ((_msg:nan or _msg:Nan or _msg:nAn or _msg:NAn or _msg:naN or _msg:NaN or _msg:nAN or _msg:NAN or _msg:inf or _msg:Inf or _msg:iNf or _msg:INf or _msg:inF or _msg:InF or _msg:iNF or _msg:INF) _msg:~":\\s*(?i:nan|inf)") or (_msg:"+" _msg:~":\\s*\\+") or _msg:~":\\s*[.eE]") | fields _time | limit 1`
	for _, c := range []struct {
		name                     string
		query                    string
		series                   []string
		labelled, stored, parsed string
		lowering                 bool
		served                   bool
		// checks are the checks the route must send, in order; stats whether it reads the cut query.
		checks []string
		stats  bool
		// loki runs the proxy in the Loki-compatible profile, whose translation restores a plain name's stream value
		// (the default profile restores none).
		loki bool
		// listed: the tenant's stream label names (app, level, pod) are known to the proxy.
		listed bool
	}{
		{name: "served", query: ps5, series: both, lowering: true, served: true, checks: []string{labelled, stored}, stats: true},
		{name: "a stream lacks the label", query: ps5, series: both, labelled: "row", lowering: true, checks: []string{labelled}},
		{name: "the label check fails", query: ps5, series: both, labelled: "fail", lowering: true, checks: []string{labelled}},
		{name: "a stored field differs", query: ps5, series: both, stored: "row", lowering: true, checks: []string{labelled, stored}, stats: true},
		{name: "the stored check fails", query: ps5, series: both, stored: "fail", lowering: true, checks: []string{labelled, stored}, stats: true},
		{name: "a series without the label", query: ps5, series: []string{`{"level":"info"}`, `{}`}, lowering: true, checks: []string{labelled}, stats: true},
		{name: "a series with an empty label", query: ps5, series: []string{`{"level":""}`}, lowering: true, checks: []string{labelled}, stats: true},
		{name: "lowering off", query: ps5, series: both},
		{name: "a parsed key, the tenant's stream label names not known yet", lowering: true, labelled: "row",
			query:  `sum by (route) (count_over_time({app="api"} | json | logfmt | drop __error__ [1m]))`,
			series: []string{`{"route":"/a"}`},
			checks: []string{`(app:="api") AND (NOT {route=~".+"}) | fields _time | limit 1`}},
		{name: "a parsed key no stream of the tenant holds", lowering: true, listed: true,
			query:  `sum by (route) (count_over_time({app="api"} | json | logfmt | drop __error__ [1m]))`,
			series: []string{`{"route":"/a"}`}},
		{name: "a listed stream label", lowering: true, listed: true, served: true, stats: true, query: ps5, series: both, checks: []string{labelled, stored}},
		{name: "a pinned label the stream value restore reads", lowering: true, served: true, stats: true, loki: true,
			query:  `sum by (app) (count_over_time({app="api"} | logfmt | json | drop __error__ [1m]))`,
			series: []string{`{"app":"api"}`}},
		{name: "a pinned label outside the Loki-compatible profile", lowering: true, served: true, stats: true,
			query:  `sum by (app) (count_over_time({app="api"} | logfmt | json | drop __error__ [1m]))`,
			series: []string{`{"app":"api"}`},
			checks: []string{`(app:="api") AND (NOT (({app="api"} AND app:="api"))) | fields _time | limit 1`}},
		{name: "two labels, the Loki-compatible profile", lowering: true, served: true, stats: true, loki: true,
			query:  `sum by (level, pod) (count_over_time({app="api"} | json | logfmt | drop __error__ [1m]))`,
			series: []string{`{"level":"info","pod":"a"}`, `{"level":"info","pod":"b"}`},
			checks: []string{
				`(app:="api") AND (NOT {level=~".+"} OR NOT {pod=~".+"}) | fields _time | limit 1`,
				`(app:="api") AND (NOT (({level="info"} AND level:="info"))) | fields _time | limit 1`,
			}},
		{name: "two labels", lowering: true, served: true, stats: true,
			query:  `sum by (level, pod) (count_over_time({app="api"} | json | logfmt | drop __error__ [1m]))`,
			series: []string{`{"level":"info","pod":"a"}`, `{"level":"info","pod":"b"}`},
			checks: []string{
				`(app:="api") AND (NOT {level=~".+"} OR NOT {pod=~".+"}) | fields _time | limit 1`,
				`(app:="api") AND (NOT (({level="info"} AND level:="info")) OR NOT (({pod="a"} AND pod:="a") OR ({pod="b"} AND pod:="b"))) | fields _time | limit 1`,
			}},
		{name: "errors kept, every line one JSON object", query: noDrop, series: both, lowering: true, served: true, stats: true,
			checks: []string{labelled, stored, parsed}},
		{name: "errors kept, a line Loki's JSON parser may reject", query: noDrop, series: both, parsed: "row", lowering: true, stats: true,
			checks: []string{labelled, stored, parsed}},
		{name: "errors kept, the JSON check fails", query: noDrop, series: both, parsed: "fail", lowering: true, stats: true,
			checks: []string{labelled, stored, parsed}},
		{name: "ranked", query: `topk(1, ` + ps5 + `)`, series: both, lowering: true, served: true, checks: []string{labelled, stored}, stats: true},
	} {
		for _, isRange := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/range=%v", c.name, isRange), func(t *testing.T) {
				backend := &streamGroupedBackend{series: c.series, labelled: c.labelled, stored: c.stored, parsed: c.parsed}
				srv := backend.serve(t, ts)
				p := streamGroupedTestProxy(t, srv.URL, c.lowering, c.loki)
				if c.listed {
					p.streamLabelNames.mu.Lock()
					p.streamLabelNames.byKey = map[streamLabelNamesKey]*streamLabelNamesEntry{}
					for _, org := range []string{"", "0", "fake"} {
						p.streamLabelNames.byKey[streamLabelNamesKey{p.routingNamespace, org}] = &streamLabelNamesEntry{names: []string{"app", "level", "pod"}, fresh: time.Now()}
					}
					p.streamLabelNames.mu.Unlock()
				}
				form := url.Values{"query": {c.query}}
				path := "/loki/api/v1/query"
				if isRange {
					path = "/loki/api/v1/query_range"
					form.Set("start", fmt.Sprint(now.Add(-time.Hour).Unix()))
					form.Set("end", fmt.Sprint(now.Unix()))
					form.Set("step", "60")
				} else {
					form.Set("time", fmt.Sprint(now.Unix()))
				}
				got := doCompatProxyRequest(p, path+"?"+form.Encode(), nil)
				if got.Code != http.StatusOK {
					t.Fatalf("status %d: %s", got.Code, got.Body.String())
				}
				var checks []string
				raw, stats := 0, false
				for _, s := range backend.requests() {
					endpoint, query, _ := strings.Cut(s, " ")
					switch {
					case strings.Contains(query, `(?:[\\x00-\\x20=]|$)`):
						// The parsed key route's logfmt key count (parsed_key_parsers.go), which this backend answers
						// with lines: the request goes on, as before.
					case strings.HasSuffix(query, "| fields _time | limit 1"):
						checks = append(checks, query)
					case strings.HasSuffix(endpoint, "/select/logsql/query") && !strings.Contains(query, "| stats "):
						raw++
					case strings.Contains(endpoint, "stats_query") || strings.Contains(query, "| stats "):
						if strings.Contains(query, "unpack_") {
							t.Errorf("the cut query parses: %s", query)
						}
						stats = stats || strings.Contains(query, "stats by (")
					}
				}
				wantChecks := make([]string, len(c.checks))
				for i, check := range c.checks {
					wantChecks[i] = logsql.GuardRegexpExact(check)
				}
				if strings.Join(checks, "\n") != strings.Join(wantChecks, "\n") {
					t.Errorf("checks %q, want %q", checks, wantChecks)
				}
				if stats != c.stats {
					t.Errorf("read the cut query %v, want %v: %v", stats, c.stats, backend.requests())
				}
				if served := raw == 0; served != c.served {
					t.Errorf("served %v (%d raw reads), want %v: %v", served, raw, c.served, backend.requests())
				}
				// A ranking over a range reads its stats per step from the query endpoint, which this backend leaves empty.
				if c.served && (!isRange || !strings.HasPrefix(c.query, "topk")) && !strings.Contains(got.Body.String(), `"level":"info"`) && !strings.Contains(got.Body.String(), `"app":"api"`) {
					t.Errorf("answer %s", got.Body.String())
				}
			})
		}
	}
}

// TestStreamGroupedAnswerValues holds the answer check: every series holds every grouping label with a value.
//
// conformance: semantics/stream-grouped-sum-skips-parsers
func TestStreamGroupedAnswerValues(t *testing.T) {
	for _, c := range []struct {
		body     string
		complete bool
		values   string
	}{
		{`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"level":"b","pod":"x"},"values":[]},{"metric":{"level":"a","pod":"x"}}]}}`, true, "level=a,b pod=x"},
		{`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"level":"a","pod":"y"},"value":[1,"1"]}]}}`, true, "level=a pod=y"},
		{`{"status":"success","data":{"resultType":"matrix","result":[]}}`, true, "level= pod="},
		{`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"level":"a"}}]}}`, false, ""},
		{`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"level":"a","pod":""}}]}}`, false, ""},
		{`{"status":"success","data":{"resultType":"streams","result":[]}}`, false, ""},
		{`{"status":"error","data":{"resultType":"matrix","result":[]}}`, false, ""},
		{`not json`, false, ""},
	} {
		values, complete := streamGroupedAnswerValues([]byte(c.body), []string{"level", "pod"})
		if complete != c.complete {
			t.Errorf("%s: complete %v", c.body, complete)
			continue
		}
		if complete {
			if got := "level=" + strings.Join(values["level"], ",") + " pod=" + strings.Join(values["pod"], ","); got != c.values {
				t.Errorf("%s: %s, want %s", c.body, got, c.values)
			}
		}
	}
}

// TestStreamGroupedCutOf holds the cut query: no stage from the first parser on, the range, offset, grouping and a
// ranking kept, written in the canonical spelling.
//
// conformance: semantics/stream-grouped-sum-skips-parsers
func TestStreamGroupedCutOf(t *testing.T) {
	for _, c := range []struct {
		q, cut, ranked string
		at             int
		window, offset time.Duration
	}{
		{q: `sum by (level) (count_over_time({app="a"} |= "x" | json | logfmt | drop __error__ [5m] offset 1h))`, at: 1,
			cut: `sum by (level) (count_over_time({app="a"} |= "x"[5m] offset 1h))`, window: 5 * time.Minute, offset: time.Hour},
		{q: `topk(2, sum by (level, pod) (rate({app="a"} | logfmt | json | drop __error__ [1m])))`, at: 0,
			cut: `sum by (level, pod) (rate({app="a"}[1m]))`, ranked: `topk(2,sum by (level, pod) (rate({app="a"}[1m])))`, window: time.Minute},
	} {
		expr, err := logqlpkg.Parse(c.q)
		if err != nil {
			t.Fatal(err)
		}
		cut, ok := streamGroupedCutOf(expr, c.at)
		if !ok || cut.query != c.cut || cut.ranked != c.ranked || cut.window != c.window || cut.offset != c.offset || cut.selector.String() != `{app="a"}` {
			t.Errorf("%s: %+v %v", c.q, cut, ok)
		}
		// The cut keeps the request's own tree as it was.
		if again, _ := logqlpkg.Parse(c.q); expr.String() != again.String() {
			t.Errorf("%s: the cut changed the tree: %s", c.q, expr)
		}
	}
	if _, ok := streamGroupedCutOf(&logqlpkg.LogQuery{}, 0); ok {
		t.Error("a log query has a cut")
	}
}

// FuzzStreamGroupedCut holds the cut query of the stream grouped sum rule on any query the shape check takes: it
// parses, is a query of no parser the rule does not take again, keeps the selector, the line filters before the
// first parser, the range, the offset, the grouping and a ranking, and leaves the request's own tree unchanged.
//
// conformance: semantics/stream-grouped-sum-skips-parsers
func FuzzStreamGroupedCut(f *testing.F) {
	for _, q := range []string{
		`sum by (level) (count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ [5m]))`,
		`sum by (level, pod) (rate({app="a", env=~"p.*"} |= "x" != "y" | logfmt | json | drop __error__ [1m] offset 1h))`,
		`topk(2, sum by (level) (bytes_over_time({app="a"} | json | drop x | logfmt | drop __error__ [5m])))`,
		`sort_desc(sum(bytes_rate({app="a"} | json | logfmt | drop __error__ [5m])) by (level))`,
		`sum by (level) (count_over_time({app="a"} | json | logfmt [5m]))`,
	} {
		f.Add(q)
	}
	f.Fuzz(func(t *testing.T, q string) {
		if len(q) > 2048 {
			return
		}
		expr, err := logqlpkg.Parse(q)
		if err != nil {
			return
		}
		plan, err := queryplan.Build(expr, queryplan.Inputs{})
		if err != nil {
			return
		}
		queryplan.Resolve(plan)
		at := lower.StreamGroupedParsersAt(plan)
		if at < 0 {
			return
		}
		before := expr.String()
		cut, ok := streamGroupedCutOf(expr, at)
		if !ok {
			t.Fatalf("%q: the shape check takes it, the cut does not", q)
		}
		if expr.String() != before {
			t.Fatalf("%q: the cut changed the request's tree", q)
		}
		for _, text := range []string{cut.query, cut.ranked} {
			if text == "" {
				continue
			}
			cutExpr, err := logqlpkg.Parse(text)
			if err != nil {
				t.Fatalf("%q: cut %q does not parse: %v", q, text, err)
			}
			cutPlan, err := queryplan.Build(cutExpr, queryplan.Inputs{})
			if err != nil {
				t.Fatalf("%q: cut %q: %v", q, text, err)
			}
			if lower.StreamGroupedParsersAt(cutPlan) >= 0 {
				t.Fatalf("%q: the cut %q is taken again", q, text)
			}
		}
		cutExpr, _ := logqlpkg.Parse(cut.query)
		va, ok := cutExpr.(*logqlpkg.VectorAggregation)
		if !ok {
			t.Fatalf("%q: cut %q is no sum", q, cut.query)
		}
		ra := va.Inner.(*logqlpkg.RangeAggregation)
		lq := ra.Inner.(*logqlpkg.LogQuery)
		orig := underRankings(expr).(*logqlpkg.VectorAggregation)
		oRange := orig.Inner.(*logqlpkg.RangeAggregation)
		oLog := oRange.Inner.(*logqlpkg.LogQuery)
		if va.Grouping.String() != orig.Grouping.String() || ra.Op != oRange.Op || ra.RangeDuration != oRange.RangeDuration ||
			ra.OffsetDuration != oRange.OffsetDuration || lq.Selector.String() != oLog.Selector.String() ||
			cut.window != oRange.RangeDuration || cut.offset != oRange.OffsetDuration {
			t.Fatalf("%q: cut %q moved the grouping, range, offset or selector", q, cut.query)
		}
		if len(lq.Pipeline) != at {
			t.Fatalf("%q: cut %q keeps %d stages, want %d", q, cut.query, len(lq.Pipeline), at)
		}
		for i := range lq.Pipeline {
			if lq.Pipeline[i].String() != oLog.Pipeline[i].String() {
				t.Fatalf("%q: cut %q changed stage %d", q, cut.query, i)
			}
		}
	})
}

// TestStreamGroupedCleanMemo holds the clean-window memo of the checks: a settled clean window covers a repeat of it
// whole, a refresh up to its end and a window moved back from its start; the parts outside it, the part newer than
// the settled edge, an expired entry and another key are read again.
//
// conformance: semantics/stream-grouped-sum-skips-parsers
func TestStreamGroupedCleanMemo(t *testing.T) {
	now := time.Unix(1800000000, 0)
	var m streamGroupedCleanMemo
	from, to := now.Add(-24*time.Hour), now.Add(-time.Hour)
	whole := [][2]time.Time{{from, to}}
	if got := m.uncovered("k", from, to, now); !slices.Equal(got, whole) {
		t.Fatalf("empty memo: %v", got)
	}
	m.remember("k", from, to, now, now)
	if got := m.uncovered("k", from, to, now); len(got) != 0 {
		t.Errorf("repeat reads %v", got)
	}
	if got := m.uncovered("k", from.Add(time.Hour), to.Add(-time.Hour), now); len(got) != 0 {
		t.Errorf("a window inside reads %v", got)
	}
	refreshTo := to.Add(5 * time.Minute)
	if got := m.uncovered("k", from.Add(5*time.Minute), refreshTo, now); !slices.Equal(got, [][2]time.Time{{to.Add(time.Nanosecond), refreshTo}}) {
		t.Errorf("refresh reads %v, want just past %v", got, to)
	}
	// A window moved back (a shifted repeat) reads only the minute before the remembered one.
	if got := m.uncovered("k", from.Add(-time.Minute), to.Add(-time.Minute), now); !slices.Equal(got, [][2]time.Time{{from.Add(-time.Minute), from.Add(-time.Nanosecond)}}) {
		t.Errorf("an earlier window reads %v", got)
	}
	wider := m.uncovered("k", from.Add(-time.Minute), refreshTo, now)
	if !slices.Equal(wider, [][2]time.Time{{from.Add(-time.Minute), from.Add(-time.Nanosecond)}, {to.Add(time.Nanosecond), refreshTo}}) {
		t.Errorf("a wider window reads %v", wider)
	}
	if got := m.uncovered("k", to.Add(time.Hour), now, now); !slices.Equal(got, [][2]time.Time{{to.Add(time.Hour), now}}) {
		t.Errorf("a disjoint window reads %v", got)
	}
	if got := m.uncovered("other", from, to, now); !slices.Equal(got, whole) {
		t.Errorf("another key reads %v", got)
	}
	if got := m.uncovered("k", from, to, now.Add(streamGroupedCleanTTL)); !slices.Equal(got, whole) {
		t.Errorf("an expired entry reads %v", got)
	}
	// Merged windows: a clean earlier window joins the remembered one.
	m.remember("k", from.Add(-time.Minute), to.Add(-time.Minute), now, now)
	if got := m.uncovered("k", from.Add(-time.Minute), to, now); len(got) != 0 {
		t.Errorf("after the merge the window reads %v", got)
	}
	// Only the settled part of a window reaching now is remembered, merged with the window it touches.
	settled := now.Add(-10 * time.Minute)
	m.remember("k", to, now, settled, now)
	if got := m.uncovered("k", from, now, now); !slices.Equal(got, [][2]time.Time{{settled.Add(time.Nanosecond), now}}) {
		t.Errorf("a window up to now reads %v, want from the settle edge", got)
	}
	// A merge never extends the entry: it expires with the check that first read it.
	var e streamGroupedCleanMemo
	e.remember("k", from, to, now, now)
	later := now.Add(streamGroupedCleanTTL - time.Second)
	e.remember("k", from.Add(time.Minute), to.Add(time.Minute), later, later)
	if got := e.uncovered("k", from, to, later); len(got) != 0 {
		t.Errorf("before the first check's expiry the window reads %v", got)
	}
	if got := e.uncovered("k", from, to, now.Add(streamGroupedCleanTTL)); !slices.Equal(got, whole) {
		t.Errorf("past the first check's expiry the window reads %v, want all of it", got)
	}
	// A cache flush forgets every window.
	m.purge()
	if got := m.uncovered("k", from, to, now); !slices.Equal(got, whole) {
		t.Errorf("after a purge the read covers %v", got)
	}
	// Bounded: entries past streamGroupedCleanMax evict.
	var b streamGroupedCleanMemo
	for i := 0; i < streamGroupedCleanMax+10; i++ {
		b.remember(fmt.Sprint(i), from, to, now, now)
	}
	if len(b.m) > streamGroupedCleanMax {
		t.Errorf("%d entries", len(b.m))
	}
}

// TestStreamGroupedRowsAbsentReadsOutsideTheMemo holds that a check repeated over a window moved back a minute (the
// shifted repeats of a dashboard or of the A/B's warm runs) reads only the minute before the window it found clean,
// and an exact repeat reads nothing.
//
// conformance: semantics/stream-grouped-sum-skips-parsers
func TestStreamGroupedRowsAbsentReadsOutsideTheMemo(t *testing.T) {
	var mu sync.Mutex
	var reads [][2]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		reads = append(reads, [2]string{r.Form.Get("start"), r.Form.Get("end")})
		mu.Unlock()
	}))
	defer srv.Close()
	p := streamGroupedTestProxy(t, srv.URL, true)
	expr, err := logqlpkg.Parse(`sum by (level) (count_over_time({app="api"} | json | logfmt | drop __error__ [5m]))`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		t.Fatal(err)
	}
	queryplan.Resolve(plan)
	cut, ok := streamGroupedCutOf(expr, lower.StreamGroupedParsersAt(plan))
	if !ok {
		t.Fatal("no cut")
	}
	filter := p.streamGroupedUnlabelled(p.labelTranslator, cut)
	from, to := time.Now().Add(-25*time.Hour).Truncate(time.Minute), time.Now().Add(-time.Hour).Truncate(time.Minute)
	stamp := func(at time.Time) string { return at.UTC().Format(time.RFC3339Nano) }
	for _, c := range []struct {
		name     string
		from, to time.Time
		want     [][2]string
	}{
		{"cold", from, to, [][2]string{{stamp(from), stamp(to.Add(time.Nanosecond))}}},
		{"exact repeat", from, to, nil},
		{"moved back a minute", from.Add(-time.Minute), to.Add(-time.Minute), [][2]string{{stamp(from.Add(-time.Minute)), stamp(from)}}},
		{"moved back again", from.Add(-2 * time.Minute), to.Add(-2 * time.Minute), [][2]string{{stamp(from.Add(-2 * time.Minute)), stamp(from.Add(-time.Minute))}}},
	} {
		mu.Lock()
		reads = nil
		mu.Unlock()
		if !p.streamGroupedRowsAbsent(context.Background(), cut, filter, nil, c.from, c.to, nil) {
			t.Fatalf("%s: not clean", c.name)
		}
		mu.Lock()
		if !slices.Equal(reads, c.want) {
			t.Errorf("%s: reads %v, want %v", c.name, reads, c.want)
		}
		mu.Unlock()
	}
}

// TestStreamGroupedChecksReadTheFreshnessWindowAgain holds that a check's memo keeps no part of a window newer than
// -query-range-freshness (at least streamGroupedSettleMin): the cut query's answer reads every newer bucket again, so a
// line written late into that part (TestCompat_StreamGroupedChecksSeeLateLines: a line Loki's JSON parser rejects,
// three minutes old) reaches the checks as it reaches the answer. A repeat of a window ending now reads the checks
// over that part again; one that ends before it reads nothing.
//
// conformance: semantics/stream-grouped-sum-skips-parsers
func TestStreamGroupedChecksReadTheFreshnessWindowAgain(t *testing.T) {
	var mu sync.Mutex
	var reads [][2]time.Time
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		start, _ := time.Parse(time.RFC3339Nano, r.Form.Get("start"))
		end, _ := time.Parse(time.RFC3339Nano, r.Form.Get("end"))
		mu.Lock()
		reads = append(reads, [2]time.Time{start, end})
		mu.Unlock()
	}))
	defer srv.Close()
	p := streamGroupedTestProxy(t, srv.URL, true)
	if got, want := p.queryRangeFreshness, 10*time.Minute; got != want {
		t.Fatalf("default -query-range-freshness %s, want %s", got, want)
	}
	expr, err := logqlpkg.Parse(`sum by (level) (count_over_time({app="api"} | json | logfmt [5m]))`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		t.Fatal(err)
	}
	queryplan.Resolve(plan)
	cut, ok := streamGroupedCutOf(expr, lower.StreamGroupedParsersAt(plan))
	if !ok {
		t.Fatal("no cut")
	}
	filter := p.streamGroupedUnlabelled(p.labelTranslator, cut)
	check := func(name string, from, to time.Time) [][2]time.Time {
		t.Helper()
		mu.Lock()
		reads = nil
		mu.Unlock()
		if !p.streamGroupedRowsAbsent(context.Background(), cut, filter, nil, from, to, nil) {
			t.Fatalf("%s: not clean", name)
		}
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(reads)
	}
	now := time.Now()
	from := now.Add(-time.Hour)
	check("cold", from, now)
	// The window again, moments later: the part newer than now minus the freshness is read again, the rest is not.
	got := check("repeat up to now", from, now)
	if len(got) != 1 || got[0][0].Before(now.Add(-10*time.Minute)) || got[0][0].After(now.Add(-10*time.Minute+time.Second)) {
		t.Errorf("a repeat up to now reads %v, want from about %v (now minus -query-range-freshness)", got, now.Add(-10*time.Minute))
	}
	// A window that ended before that boundary is remembered whole.
	old := now.Add(-15 * time.Minute)
	check("cold settled", from.Add(-time.Hour), old)
	if got := check("repeat settled", from.Add(-time.Hour), old); len(got) != 0 {
		t.Errorf("a settled repeat reads %v", got)
	}
	// A freshness shorter than streamGroupedSettleMin keeps the floor.
	p.queryRangeFreshness = time.Second
	if got := p.streamGroupedSettled(now); !got.Equal(now.Add(-streamGroupedSettleMin)) {
		t.Errorf("settled edge %v with a 1 s freshness, want %v", got, now.Add(-streamGroupedSettleMin))
	}
}

// TestStreamGroupedChecksReadWhatTheAnswerReadFresh holds that the checks are never older than the answer they vouch
// for: a repeat of a remembered settled window at another step reads the cut query's stats from VictoriaLogs again
// (the extent cache keys buckets by step), so its checks read that window again too, though the memo remembers it
// clean. A repeat the caches answer reads no check.
//
// conformance: semantics/stream-grouped-sum-skips-parsers
func TestStreamGroupedChecksReadWhatTheAnswerReadFresh(t *testing.T) {
	type read struct{ path, query, start, end string }
	var mu sync.Mutex
	var reads []read
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		reads = append(reads, read{r.URL.Path, r.Form.Get("query"), r.Form.Get("start"), r.Form.Get("end")})
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/stats_query_range") {
			start, _ := parseVLStatsTime(r.Form.Get("start"))
			ts := time.Unix(0, start).Truncate(time.Minute).Add(time.Minute).Unix()
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"level":"info"},"values":[[%d,"2"]]}]}}`, ts)
		}
	}))
	defer srv.Close()
	p := streamGroupedTestProxy(t, srv.URL, true)
	end := time.Now().Add(-2 * time.Hour).Truncate(time.Hour)
	ask := func(step int) (checks []read) {
		t.Helper()
		mu.Lock()
		reads = nil
		mu.Unlock()
		form := url.Values{"query": {`sum by (level) (count_over_time({app="api"} | json | logfmt | drop __error__ [5m]))`},
			"start": {fmt.Sprint(end.Add(-time.Hour).Unix())}, "end": {fmt.Sprint(end.Unix())}, "step": {fmt.Sprint(step)}}
		if got := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+form.Encode(), nil); got.Code != http.StatusOK {
			t.Fatalf("step %d: status %d: %s", step, got.Code, got.Body.String())
		}
		mu.Lock()
		defer mu.Unlock()
		for _, r := range reads {
			if strings.HasSuffix(r.query, "| fields _time | limit 1") && !hasNonemptyStreamMatcher(r.query) {
				checks = append(checks, r)
			}
		}
		return checks
	}
	if checks := ask(60); len(checks) == 0 {
		t.Fatal("the cold request read no stored value check")
	}
	// Another step: the answer reads the window's stats again, and so does the stored value check, over all of it.
	checks := ask(61)
	if len(checks) == 0 {
		t.Fatal("a repeat at another step read the answer fresh but no check: the memo vouched for it")
	}
	from := end.Add(-time.Hour - 5*time.Minute)
	if start, _ := parseVLStatsTime(checks[0].start); time.Unix(0, start).After(from.Add(time.Second)) {
		t.Errorf("the check read from %s, want the window's start %s", checks[0].start, from.UTC().Format(time.RFC3339))
	}
}
