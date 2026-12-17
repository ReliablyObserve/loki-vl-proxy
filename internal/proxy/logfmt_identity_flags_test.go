package proxy

import (
	"context"
	"fmt"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// The identity reads a query's logfmt flags from the plan of the query as sent (the handler text leaves them out):
// --strict and --keep-empty are the stage's, a leaf of a binary operation finds its own flags, an offset the handler
// moved into the request's time still finds its leaf, two leaves alike with other flags (which one is read cannot be
// told) or a sent query without the leaf decline, and a request without flags reads the bare stage. The response key
// of a flagged query is not the bare query's.
//
// conformance: semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityStageOfSentFlags(t *testing.T) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	for _, c := range []struct {
		name, leaf, sent  string
		ok, strict, empty bool
	}{
		{"strict", `count_over_time({app="a"} | logfmt [5m])`, `count_over_time({app="a"} | logfmt --strict [5m])`, true, true, false},
		{"keep-empty", `rate({app="a"} | logfmt [1m])`, `RATE({app="a"} | logfmt --keep-empty [1m]) # c`, true, false, true},
		{"both", `bytes_rate({app="a"} | logfmt [2m])`, `bytes_rate({app="a"} | logfmt --keep-empty --strict [2m])`, true, true, true},
		{"binary operand", `count_over_time({app="b"} | logfmt [5m])`, `count_over_time({app="a"} | logfmt [5m]) + count_over_time({app="b"} | logfmt --strict [5m])`, true, true, false},
		{"bare operand", `count_over_time({app="a"} | logfmt [5m])`, `count_over_time({app="a"} | logfmt [5m]) + count_over_time({app="b"} | logfmt --strict [5m])`, true, false, false},
		{"offset moved out", `count_over_time({app="a"} | logfmt [5m])`, `count_over_time({app="a"} | logfmt --strict [5m] offset 40m)`, true, true, false},
		{"two alike, other flags", `count_over_time({app="a"} | logfmt [5m])`, `count_over_time({app="a"} | logfmt --strict [5m]) / count_over_time({app="a"} | logfmt [5m])`, false, false, false},
		{"no such leaf", `count_over_time({app="c"} | logfmt [5m])`, `count_over_time({app="a"} | logfmt --strict [5m])`, false, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan := p.logfmtIdentityPlan(c.leaf)
			if plan == nil {
				t.Fatal("the route does not take the leaf")
			}
			r := httptest.NewRequest("GET", "/loki/api/v1/query_range?query="+url.QueryEscape(c.leaf), nil)
			r = withSentParserFlags(r, c.sent)
			if sentParserFlagsText(r.Context()) == "" {
				t.Fatal("the sent flags are not kept")
			}
			stage, ok := logfmtIdentityStageOf(r.Context(), plan)
			if ok != c.ok {
				t.Fatalf("ok %v, want %v", ok, c.ok)
			}
			if ok && (stage.Strict != c.strict || stage.KeepEmpty != c.empty || stage.Type != logqlpkg.ParserLogfmt) {
				t.Fatalf("stage %+v, want strict %v keep-empty %v", stage, c.strict, c.empty)
			}
			if ok && !c.strict && !c.empty && stage != logfmtIdentityStage {
				t.Fatal("an unflagged leaf reads another stage than the bare one")
			}
		})
	}
	bare := httptest.NewRequest("GET", "/?query="+url.QueryEscape(`count_over_time({app="a"} | logfmt [5m])`), nil)
	if stage, ok := logfmtIdentityStageOf(bare.Context(), p.logfmtIdentityPlan(`count_over_time({app="a"} | logfmt [5m])`)); !ok || stage != logfmtIdentityStage {
		t.Fatal("a request without flags does not read the bare stage")
	}
	if withSentParserFlags(bare, `count_over_time({app="a"} | logfmt [5m]) # -- no flag`) != bare {
		t.Fatal("a query without flags is kept in the context")
	}
	const handler = `count_over_time({app="a"} | logfmt [5m])`
	strict := withSentParserFlags(httptest.NewRequest("GET", "/?query="+url.QueryEscape(handler), nil), `count_over_time({app="a"} | logfmt --strict [5m])`)
	keep := withSentParserFlags(httptest.NewRequest("GET", "/?query="+url.QueryEscape(handler), nil), `count_over_time({app="a"} | logfmt --keep-empty [5m])`)
	plain := httptest.NewRequest("GET", "/?query="+url.QueryEscape(handler), nil)
	keys := map[string]bool{}
	for _, site := range []responseKeySite{responseKeyCompatQuery, responseKeyCompatQueryRange, responseKeyInnerQueryRange} {
		for _, req := range []struct {
			name string
			key  string
		}{
			{"strict", responseKeyFencesForMode(strict, handler, site, true)},
			{"keep-empty", responseKeyFencesForMode(keep, handler, site, true)},
			{"bare", responseKeyFencesForMode(plain, handler, site, true)},
		} {
			k := fmt.Sprint(site) + "|" + req.key
			if keys[k] {
				t.Fatalf("site %v: the %s query's response key is another's", site, req.name)
			}
			keys[k] = true
		}
	}
}

// Only the buckets some step reads count: with a step above the range, a group whose rows lie between two steps'
// windows names no series and answers no pipeline error (Loki never reads it); a group read by a step answers the
// error of the first step that reads one, that step's least series named.
//
// conformance: semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityLineSeriesReadsOnlyStepWindows(t *testing.T) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 500})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	ctx := context.Background()
	spec, ok := p.bareParserMetricSpec(p.labelsFor(ctx), `count_over_time({app="a"} | logfmt [1m])`)
	if !ok {
		t.Fatal("no spec")
	}
	// Steps every 10 minutes from fetchStart+1m, a one-minute range: the buckets of minutes 1..9 after a step lie
	// between windows.
	fetchStart := time.Unix(1_800_000_000, 0)
	grid := logfmtIdentityGrid{evalStart: fetchStart.Add(time.Minute).UnixNano(), evalEnd: fetchStart.Add(time.Hour).UnixNano(), step: int64(10 * time.Minute), rng: int64(time.Minute)}
	at := fetchStart.Unix()
	group := func(line string, minute int64) string {
		return fmt.Sprintf(`{"metric":{"_stream":"{app=\"a\"}","_msg":%q},"values":[[%d,"1"]]}`, line, at+60*minute)
	}
	strict := &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, Strict: true}
	read := func(groups ...string) (map[string]manualSeriesSamples, error) {
		v, err := fj.Parse("[" + strings.Join(groups, ",") + "]")
		if err != nil {
			t.Fatal(err)
		}
		namer := p.newRootNamer(ctx, nil, spec)
		defer namer.close()
		return logfmtIdentityLineSeries(ctx, namer, strict, p.newLogRowLevels(), v.GetArray(), grid, fetchStart, time.Minute, false, 500)
	}
	// A rejected line between windows (minute 5), a clean one read by the first step (minute 0) and one between windows.
	series, err := read(group(`k=v=w`, 5), group(`a=1`, 0), group(`b=1`, 3))
	if err != nil || len(series) != 1 {
		t.Fatalf("a line between windows counts: %v, %v", series, err)
	}
	// Rejected lines read by the second step (minute 10) and the first (minute 0): the first step's is named.
	_, err = read(group(`late=1 k=v=w`, 10), group(`early="x`, 0), group(`a=1`, 0))
	if err == nil || !holdsAll(err.Error(), "LogfmtParserErr", "pos 9 : unterminated quoted value") {
		t.Fatalf("error %v, want the first step's", err)
	}
	if _, err = read(group(`z=1 k=v=w`, 10), group(`a=1 k=v=w`, 10)); err == nil || !holdsAll(err.Error(), `a="1"`) {
		t.Fatalf("error %v, want the step's least series", err)
	}
}

// holdsAll reports s holding every one of subs.
func holdsAll(s string, subs ...string) bool {
	for _, sub := range subs {
		if !strings.Contains(s, sub) {
			return false
		}
	}
	return true
}

// A query written with logfmt flags is answered by the line read alone: past the bound or with a bound that fails the
// route declines the window (the screened read reads the line without the flags), and the
// line read names the groups with the flags.
//
// conformance: semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityFlaggedLineReadOnly(t *testing.T) {
	keep := &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, KeepEmpty: true}
	for _, c := range []struct {
		name   string
		n      int
		limit  int
		served bool
		want   map[string]int
	}{
		{"within the limit", 2, 500, true, map[string]int{"listing": 1, "bound": 1, "line": 1}},
		{"past the limit", 501, 500, false, map[string]int{"listing": 1, "bound": 1}},
		{"bound fails", -1, 500, false, map[string]int{"listing": 1, "bound": 1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, calls := logfmtIdentityGateBackend(t, c.n, "")
			defer srv.Close()
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: c.limit})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			const q = `count_over_time({app="a"} | logfmt [1m])`
			ctx := context.Background()
			plan := p.logfmtIdentityPlan(q)
			spec, _ := p.bareParserMetricSpec(p.labelsFor(ctx), q)
			end := time.Unix(1_800_000_000, 0)
			spec, _ = resolveBareParserMetricRangeWindow(spec, fmt.Sprint(end.Add(-time.Hour).Unix()), fmt.Sprint(end.Unix()), "60")
			series, served, err := p.fetchLogfmtIdentityBuckets(ctx, plan, keep, spec, end.Add(-time.Hour).UnixNano(), end.UnixNano(), int64(time.Minute))
			if err != nil || served != c.served {
				t.Fatalf("served %v, err %v", served, err)
			}
			if got := calls(); fmt.Sprint(got) != fmt.Sprint(c.want) {
				t.Fatalf("calls %v, want %v", got, c.want)
			}
			if c.served {
				// Two lines of one key set, `b=2  a=1` and `a=1 b=2`: one series either way.
				if len(series) != 1 {
					t.Fatalf("series %v", series)
				}
			}
		})
	}
}
