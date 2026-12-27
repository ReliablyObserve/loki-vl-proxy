package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// nestedLimitRows are the lines of six pods over the last hour, each of two instances on line rates of their own (so a
// pod's deviation is not 0), pod i from minute 5*i on: one new pod at a time, so no step's cut has a tie.
func nestedLimitRows() []vlemu.Row {
	var rows []vlemu.Row
	end := drilldownSeriesLimitEnd * 1e9
	for pod := 0; pod < 6; pod++ {
		for inst := 0; inst < 2; inst++ {
			stream := fmt.Sprintf(`{app="nest",inst="i%d",pod="p%02d"}`, inst, pod)
			every := int64(time.Duration(5+3*pod+7*inst) * time.Second)
			for at := end - int64(time.Hour) + int64(pod)*int64(5*time.Minute) + 3e8; at < end; at += every {
				rows = append(rows, vlemu.Row{TS: at, Stream: stream, Value: 1, Msg: "nested limit line"})
			}
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].TS < rows[j].TS })
	return rows
}

func newNestedLimitProxy(t *testing.T, version string, extent bool) *Proxy {
	t.Helper()
	emu := &vlemu.Emulator{T: t, Rows: nestedLimitRows(), Field: "amount", Version: version}
	backend := httptest.NewServer(emu.Handler())
	t.Cleanup(backend.Close)
	c := cache.New(time.Minute, 1000)
	t.Cleanup(c.Close)
	p, err := New(Config{BackendURL: backend.URL, Cache: c, LogLevel: "error", BackendMinVersion: "v1.40.0",
		BackendVersionCheckTimeout: time.Second, MaxStatsQuerySeries: drilldownSeriesLimit,
		QueryRangeExtentCache: extent, QueryRangeExtentCacheTTL: time.Hour, StoresOnRequestPath: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
		t.Fatal(err)
	}
	return p
}

func nestedLimitAsk(p *Proxy, query string, instant, drilldown bool) *httptest.ResponseRecorder {
	path := "/loki/api/v1/query_range?"
	if instant {
		path = "/loki/api/v1/query?"
	}
	header := map[string]string{"X-Scope-OrgID": "0"}
	if drilldown {
		header["X-Query-Tags"] = drilldownSeriesLimitTags
	}
	return doCompatProxyRequest(p, path+drilldownSeriesLimitCase{query: query, instant: instant}.form().Encode(), header)
}

// Loki gives Grafana Logs Drilldown a partial answer with a warning where a plain client gets the series limit error,
// by the series of the final answer alone: a nest whose lower levels hold more series than the limit answers whole and
// without a warning, one whose final answer does is cut at the step Loki cuts it at (Loki 3.7.10's engine, recorded).
//
// conformance: semantics/stddev-stdvar-nested-or-binary, limits/drilldown-partial-with-warning
// conformance: limits/drilldown-series-limit-range-cut-at-trip-step, loki_api_v1_query_range, loki_api_v1_query
func TestNestedEvaluatedDrilldownSeriesLimitMatchesLoki(t *testing.T) {
	queries := []struct {
		id, query string
		cut       bool
	}{
		{"deepest", `sum(stddev by (pod) (count_over_time({app="nest"}[1m])))`, false},
		{"between", `count(max by (pod) (stddev by (pod, app) (count_over_time({app="nest"}[1m]))))`, false},
		{"final", `sum by (pod) (stddev by (pod, app) (count_over_time({app="nest"}[1m])))`, true},
		{"binary", `sum by (pod) (stddev by (pod, app) (count_over_time({app="nest"}[1m]))) * 2`, true},
	}
	set := oraclerun.EngineDataSet{MaxSeries: drilldownSeriesLimit, Streams: engineStreams(nestedLimitRows(), func(row vlemu.Row) (string, map[string]string) { return row.Msg, nil })}
	for _, q := range queries {
		for _, instant := range []bool{false, true} {
			set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: fmt.Sprintf("%s-%v", q.id, instant), Instant: instant, Unaligned: !instant,
				QueryTags: drilldownSeriesLimitTags, Form: drilldownSeriesLimitCase{query: q.query, instant: instant}.form().Encode()})
		}
	}
	loki := lokiEngineAnswers(t, "nested_evaluated_drilldown_series_limit", []oraclerun.EngineDataSet{set})
	for _, version := range []string{"v1.49.0", "v1.56.0"} {
		p := newNestedLimitProxy(t, version, false)
		for _, q := range queries {
			for _, instant := range []bool{false, true} {
				name := fmt.Sprintf("%s %s instant=%v", version, q.id, instant)
				a := loki[fmt.Sprintf("%s-%v", q.id, instant)]
				if a.Status != http.StatusOK {
					t.Fatalf("%s: Loki answered %d %s", name, a.Status, a.Error)
				}
				want := decodeDrilldownSeriesLimitAnswer(t, "Loki", a.Body)
				if cut := len(want.warnings) == 1; cut != q.cut {
					t.Fatalf("%s: Loki's warnings %v, want a cut answer %v", name, want.warnings, q.cut)
				}
				rec := nestedLimitAsk(p, q.query, instant, true)
				if rec.Code != http.StatusOK {
					t.Errorf("%s: proxy answered %d %s", name, rec.Code, rec.Body.String())
					continue
				}
				got := decodeDrilldownSeriesLimitAnswer(t, "proxy", rec.Body.Bytes())
				if strings.Join(got.warnings, "\n") != strings.Join(want.warnings, "\n") || len(got.series.Points) != len(want.series.Points) {
					t.Errorf("%s: proxy %d series warnings %v, Loki %d series warnings %v", name, len(got.series.Points), got.warnings, len(want.series.Points), want.warnings)
					continue
				}
				for key, wp := range want.series.Points {
					gp, ok := got.series.Points[key]
					if !ok && instant && q.cut {
						continue // Loki keeps an arbitrary set of an instant answer over the limit, the proxy the busiest
					}
					if fmt.Sprint(gp) != fmt.Sprint(wp) {
						t.Errorf("%s: %s proxy %v, Loki %v", name, key, gp, wp)
					}
				}
			}
		}
	}
}

// An operand read past the tenant's series limit for the query that reduces it never answers the operand's own query
// from a cache: asked alone, before or after, that query is Loki's series limit error. The other way round, Logs
// Drilldown's cut answer of the operand's query is not read as the operand. Held for a nest and for a comparison under
// an aggregation, with the settled steps cache on and off.
//
// conformance: limits/series-limit-error, semantics/stddev-stdvar-nested-or-binary, quality/query-range-extent-cache
func TestSeriesLimit_OperandAnswersStayOutOfThePlainQuerysCache(t *testing.T) {
	const refusal = "maximum number of series (3) reached for a single query; consider reducing query cardinality"
	for _, pair := range []struct{ whole, operand string }{
		{`sum(stddev by (pod) (count_over_time({app="nest"}[5m])))`, `stddev by (pod) (count_over_time({app="nest"}[5m]))`},
		{`sum(stddev by (pod) (count_over_time({app="nest"}[1m])))`, `stddev by (pod) (count_over_time({app="nest"}[1m]))`},
		{`count(sum by (pod) (count_over_time({app="nest"}[5m])) >= 1)`, `sum by (pod) (count_over_time({app="nest"}[5m]))`},
		{`count(sum by (pod) (count_over_time({app="nest"}[1m])) >= 1)`, `sum by (pod) (count_over_time({app="nest"}[1m]))`},
	} {
		for _, extent := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s extent=%v", pair.whole, extent), func(t *testing.T) {
				p := newNestedLimitProxy(t, "v1.56.0", extent)
				first := nestedLimitAsk(p, pair.whole, false, false)
				if first.Code != http.StatusOK {
					t.Fatalf("the whole query: %d %s", first.Code, first.Body.String())
				}
				for i := 0; i < 2; i++ {
					if rec := nestedLimitAsk(p, pair.operand, false, false); rec.Code != http.StatusBadRequest || !strings.HasPrefix(rec.Body.String(), refusal) {
						t.Fatalf("the operand's query after it: %d %.200s, want Loki's series limit error", rec.Code, rec.Body.String())
					}
				}
				if again := nestedLimitAsk(p, pair.whole, false, false); again.Code != http.StatusOK || answerData(again) != answerData(first) {
					t.Fatalf("the whole query again: %d %.200s", again.Code, again.Body.String())
				}
				drilldown := newNestedLimitProxy(t, "v1.56.0", extent)
				if rec := nestedLimitAsk(drilldown, pair.operand, false, true); rec.Code != http.StatusOK || !strings.HasPrefix(rec.Body.String(), `{"warnings":`) {
					t.Fatalf("Logs Drilldown's operand query: %d %.200s, want a partial answer", rec.Code, rec.Body.String())
				}
				if rec := nestedLimitAsk(drilldown, pair.whole, false, true); rec.Code != http.StatusOK || answerData(rec) != answerData(first) || strings.HasPrefix(rec.Body.String(), `{"warnings":`) {
					t.Fatalf("Logs Drilldown's whole query after its operand's: %d %.300s, want %.300s", rec.Code, rec.Body.String(), first.Body.String())
				}
			})
		}
	}
}
