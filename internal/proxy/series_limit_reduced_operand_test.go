package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// reducedOperandBase is the first instant of the reduced-operand fixture (ns).
const reducedOperandBase = int64(1_800_000_000) * 1e9

// reducedOperandRows is the fixture of the reduced-operand checks: lines of
// one app whose text names an id (one of ids) and a reason (one of three), id
// i written i+1 times in the first minute after base, so the inner `sum by
// (id)` holds ids series and the comparison `>= 3` keeps those from the third
// id on.
func reducedOperandRows(ids int) []vlemu.Row {
	var rows []vlemu.Row
	for i := 0; i < ids; i++ {
		stream := fmt.Sprintf(`{app="a",pod="p%d"}`, i%2)
		for j := 0; j <= i; j++ {
			rows = append(rows, vlemu.Row{TS: reducedOperandBase + int64(j+1)*10e9, Stream: stream,
				Msg: fmt.Sprintf("x id: %x reason: r%d", 0xa0+i, i%3)})
		}
	}
	return rows
}

// reducedOperandInner is the grouped inner vector of the checks: one series per
// id the regexp stage extracts, as a parsed label of many values is grouped.
const reducedOperandInner = `sum by (id) (count_over_time({app="a"} |= "x" | regexp "id: (?P<id>[0-9a-f-]+)" [5m]))`

// reducedOperandJoin is a join under an aggregation: the left side's id and
// reason series (one id, one reason each) take the id's total from the right
// side; the count by reason holds three series.
const reducedOperandJoin = `count by (reason) (sum by (id, reason) (count_over_time({app="a"} |= "x" | regexp "id: (?P<id>[0-9a-f-]+) reason: (?P<reason>r[0-9])" [5m])) * on (id) group_left () ` + reducedOperandInner + `)`

// serveReducedOperandQuery sends query at an instant or over one step to a
// proxy of the fixture with the series limit set, through the real handlers.
func serveReducedOperandQuery(t *testing.T, query string, instant bool, limit int, configure func(*Proxy)) *httptest.ResponseRecorder {
	t.Helper()
	emu := &vlemu.Emulator{T: t, Rows: reducedOperandRows(6)}
	p, closeBackend := newVectorAggProxy(t, emu)
	defer closeBackend()
	p.maxStatsQuerySeries = limit
	if configure != nil {
		configure(p)
	}
	params := url.Values{"query": {query}}
	target := "/loki/api/v1/query_range?"
	if instant {
		target = "/loki/api/v1/query?"
		params.Set("time", strconv.FormatInt(reducedOperandBase/1e9+120, 10))
	} else {
		// One step of the window's length: the window (base, base+5m] holds every line.
		params.Set("start", strconv.FormatInt(reducedOperandBase/1e9+300, 10))
		params.Set("end", strconv.FormatInt(reducedOperandBase/1e9+300, 10))
		params.Set("step", "300")
	}
	return doCompatProxyRequest(p, target+params.Encode(), map[string]string{"X-Scope-OrgID": "0"})
}

// reducedOperandValues reads the series of a vector or matrix answer as label
// set -> value of the first sample.
func reducedOperandValues(t *testing.T, rec *httptest.ResponseRecorder) map[string]float64 {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("%d %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  []any             `json:"value"`
				Values [][]any           `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode %s: %v", rec.Body.String(), err)
	}
	out := map[string]float64{}
	for _, s := range resp.Data.Result {
		point := s.Value
		if len(s.Values) > 0 {
			point = s.Values[0]
		}
		if len(point) < 2 {
			t.Fatalf("series %v without a sample: %s", s.Metric, rec.Body.String())
		}
		v, err := strconv.ParseFloat(fmt.Sprint(point[1]), 64)
		if err != nil {
			t.Fatalf("value %v: %v", point[1], err)
		}
		key, _ := json.Marshal(s.Metric)
		out[string(key)] = v
	}
	return out
}

// Loki applies max_query_series to the answer of the whole query, so the
// operands of a binary operation under an aggregation are never counted: a
// comparison with a number inside a count or a sum (without `bool` the series
// that fail are dropped, with it every series stays valued 0 or 1), a join under
// a count by, a set operation. The proxy reads them under the raw-row budget
// and applies the tenant's limit to the folded answer: within it the answer is
// Loki's whatever the number of groups of the operands; over it Loki's error
// (`sum by (id) (... >= 1)` keeps the groups); past the row budget the
// proxy's own limit.
//
// conformance: limits/series-limit-error, loki_api_v1_query, loki_api_v1_query_range
func TestSeriesLimit_BinaryUnderAggregationCountsTheFoldedAnswer(t *testing.T) {
	left := `sum by (id, reason) (count_over_time({app="a"} |= "x" | regexp "id: (?P<id>[0-9a-f-]+) reason: (?P<reason>r[0-9])" [5m]))`
	byReason := map[string]float64{`{"reason":"r0"}`: 2, `{"reason":"r1"}`: 2, `{"reason":"r2"}`: 2}
	for _, tc := range []struct {
		name, query string
		want        map[string]float64 // nil: Loki's series limit error
	}{
		// Six ids, written 1 to 6 times: four of them at least 3 times.
		{"comparison inside count", `count(` + reducedOperandInner + ` >= 3)`, map[string]float64{`{}`: 4}},
		{"comparison inside count keeps every group", `count(` + reducedOperandInner + ` > 0)`, map[string]float64{`{}`: 6}},
		{"comparison inside sum drops the series that fail", `sum(` + reducedOperandInner + ` >= 3)`, map[string]float64{`{}`: 18}},
		{"bool comparison inside sum counts the series that pass", `sum(` + reducedOperandInner + ` >= bool 3)`, map[string]float64{`{}`: 4}},
		{"bool comparison inside count keeps every series", `count(` + reducedOperandInner + ` >= bool 3)`, map[string]float64{`{}`: 6}},
		{"join under count by", reducedOperandJoin, byReason},
		{"group_right join under count by", `count by (reason) (` + reducedOperandInner + ` * on (id) group_right () ` + left + `)`, byReason},
		{"unless under count", `count(` + reducedOperandInner + ` unless ` + reducedOperandInner + ` >= 3)`, map[string]float64{`{}`: 2}},
		{"or under count", `count(` + reducedOperandInner + ` or ` + reducedOperandInner + `)`, map[string]float64{`{}`: 6}},
		{"the folded answer over the limit", `sum by (id) (` + reducedOperandInner + ` >= 1)`, nil},
	} {
		for _, instant := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/instant=%v", tc.name, instant), func(t *testing.T) {
				rec := serveReducedOperandQuery(t, tc.query, instant, 3, nil)
				if tc.want != nil {
					if got := reducedOperandValues(t, rec); fmt.Sprint(got) != fmt.Sprint(tc.want) {
						t.Fatalf("got %v, want %v", got, tc.want)
					}
				} else {
					assertLokiSeriesLimitError(t, rec, 3)
				}
				// The operands are read under the raw-row budget: a budget below the groups of the inner vector (and not
				// below the tenant's limit) answers the proxy's own limit, however small the folded answer.
				rec = serveReducedOperandQuery(t, tc.query, instant, 3, func(p *Proxy) { p.rangeMetricRowLimit = 4 })
				assertOwnLimitAnswer(t, rec, http.StatusBadRequest)
			})
		}
	}
}

// assertLokiSeriesLimitError checks Loki's series limit answer: 400, Loki's text, no own-limit header.
func assertLokiSeriesLimitError(t *testing.T, rec *httptest.ResponseRecorder, limit int) {
	t.Helper()
	if rec.Code != http.StatusBadRequest || rec.Header().Get(OwnLimitHeader) != "" {
		t.Fatalf("status %d %s=%q, want Loki's 400 without the header: %s", rec.Code, OwnLimitHeader, rec.Header().Get(OwnLimitHeader), rec.Body.String())
	}
	if body := readErrorRec(t, rec); body.Error != lokierr.SeriesLimit(limit).Error() {
		t.Fatalf("body %q, want Loki's series limit text", rec.Body.String())
	}
}

// assertOwnLimitAnswer checks the answer of a limit only the proxy has: status, the header and the class's text.
func assertOwnLimitAnswer(t *testing.T, rec *httptest.ResponseRecorder, status int) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status %d, want %d: %s", rec.Code, status, rec.Body.String())
	}
	if got := rec.Header().Get(OwnLimitHeader); got != "true" {
		t.Fatalf("%s: %q, want %q", OwnLimitHeader, got, "true")
	}
	if body := readErrorRec(t, rec); body.Error != rowLimitErrorText {
		t.Fatalf("body %q, want %q", rec.Body.String(), rowLimitErrorText)
	}
}

// A vector an outer construct still reduces that the proxy still reads under
// the tenant's series limit (the operand of a topk or bottomk at the root) is
// one Loki never counts, so a series limit the proxy meets on it is the
// proxy's own: the answer carries X-Loki-VL-Own-Limit: true, the text of the
// proxy's query limits and the status of -own-limit-status, so a gateway can
// have Loki answer the query. The answer of the whole query keeps Loki's
// limit, status and text.
//
// conformance: limits/series-limit-error, semantics/error-layer-proxy-limit-status
// conformance: loki_api_v1_query, loki_api_v1_query_range
func TestSeriesLimit_ReducedOperandAnswersTheProxysOwnLimit(t *testing.T) {
	reduced := []struct {
		name, query string
		instant     []bool
	}{
		{"topk at the root", `topk(2, ` + reducedOperandInner + `)`, []bool{true}},
	}
	for _, tc := range reduced {
		for _, instant := range tc.instant {
			for _, status := range []int{0, http.StatusInternalServerError} {
				t.Run(fmt.Sprintf("%s/instant=%v/own-limit-status=%d", tc.name, instant, status), func(t *testing.T) {
					rec := serveReducedOperandQuery(t, tc.query, instant, 3, func(p *Proxy) { p.execLimits.OwnLimitStatus = status })
					want := http.StatusBadRequest
					if status != 0 {
						want = status
					}
					assertOwnLimitAnswer(t, rec, want)
				})
			}
		}
	}
	// The answer of the whole query: within the limit it is whole, over it Loki's error without the header.
	for _, tc := range []struct {
		name, query string
		want        map[string]float64 // nil: Loki's series limit error
	}{
		{"the folded chain", `count(` + reducedOperandInner + `)`, map[string]float64{`{}`: 6}},
		{"a comparison after the aggregation", `count(` + reducedOperandInner + `) >= 3`, map[string]float64{`{}`: 6}},
		{"a comparison at the root keeps the groups", reducedOperandInner + ` >= 1`, nil},
	} {
		for _, instant := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/instant=%v", tc.name, instant), func(t *testing.T) {
				rec := serveReducedOperandQuery(t, tc.query, instant, 3, nil)
				if tc.want != nil {
					if got := reducedOperandValues(t, rec); fmt.Sprint(got) != fmt.Sprint(tc.want) {
						t.Fatalf("got %v, want %v", got, tc.want)
					}
					return
				}
				assertLokiSeriesLimitError(t, rec, 3)
			})
		}
	}
}

// newSeriesLimitError tells the series limit met on the answer of the whole
// query (Loki's error) from one met on a vector the query still reduces (the
// proxy's own limit under the series limit's flag, with the series limit's
// cause for the routes that degrade on it), from the raw-row budget of a fold;
// finalSeriesLimitContext is the answer's context whatever the operand's was.
//
// conformance: limits/series-limit-error, semantics/error-layer-proxy-limit-status
func TestNewSeriesLimitError_ReducedOperand(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://127.0.0.1:1"})
	p.rangeMetricRowLimit = 1000
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
	req, _ = p.withSeriesLimitScope(req)
	plain := req.Context()
	reduced := withReducedOperand(req).Context()
	outer := withFoldedSeries(req).Context()
	budget := p.withWithoutFold(withReducedOperand(req)).Context()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		own  bool
		flag string
	}{
		{"the answer of the whole query", plain, false, flagMaxStatsQuerySeries},
		{"a reduced operand", reduced, true, flagMaxStatsQuerySeries},
		{"the operand of the layers around a ranking", outer, true, flagMaxStatsQuerySeries},
		{"a reduced operand read under the raw-row budget", budget, true, flagManualRangeMetricRowLimit},
		{"the final answer of a request whose operand was reduced", finalSeriesLimitContext(budget), false, flagMaxStatsQuerySeries},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := newSeriesLimitError(tc.ctx, 3)
			var typed *lokierr.Error
			if !errors.As(err, &typed) {
				t.Fatalf("%T %v, want a typed error", err, err)
			}
			if typed.OwnLimit() != tc.own {
				t.Fatalf("OwnLimit %v, want %v (%v)", typed.OwnLimit(), tc.own, err)
			}
			if flag, _, ok := typed.Limit(); !ok || flag != tc.flag {
				t.Fatalf("flag %q (%v), want %q", flag, ok, tc.flag)
			}
			var cause *seriesLimitError
			if !errors.As(err, &cause) {
				t.Fatalf("%v: the series limit's cause must stay for the routes that degrade on it", err)
			}
			if !tc.own && err.Error() != lokierr.SeriesLimit(3).Error() {
				t.Fatalf("text %q, want Loki's", err.Error())
			}
			if tc.own && err.Error() != rowLimitErrorText {
				t.Fatalf("text %q, want %q", err.Error(), rowLimitErrorText)
			}
		})
	}
}
