package proxy

import (
	"context"
	"net/url"
	"reflect"
	"strconv"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Loki's answers to the queries that reach the bounds of a binary metric expression and of a proxy-evaluated window,
// recorded with Loki's engine (test/oracle/loki engine; LVP_RUN_ORACLES=1 records them again). Loki has none of these
// bounds: it answers every one 200. The proxy answers the same queries alike at its default bounds and with Loki's
// limit text only while an operator-set bound is below what the query needs (registry case
// semantics/limits-group-d-known-difference).

const groupDAnswers = "group_d_bounds"

const groupDTime = int64(1700000000)

func groupDDataSet() oraclerun.EngineDataSet {
	set := oraclerun.EngineDataSet{}
	for _, s := range []struct {
		app, pod string
		lines    []int64 // seconds after groupDTime
	}{
		{"api", "a", []int64{-30, 30, 90}},
		{"api", "b", []int64{-30}},
		{"web", "a", []int64{-30}},
	} {
		stream := oraclerun.EngineStream{Labels: map[string]string{"app": s.app, "pod": s.pod}}
		for _, at := range s.lines {
			stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: (groupDTime + at) * 1e9, Line: "n=1"})
		}
		set.Streams = append(set.Streams, stream)
	}
	// The operands of the default-bound cases (groupDDefaultCases), each its own selector.
	for i := 0; i <= 513; i++ {
		set.Streams = append(set.Streams, oraclerun.EngineStream{
			Labels:  map[string]string{"app": "a" + strconv.Itoa(i), "pod": "a"},
			Entries: []oraclerun.EngineEntry{{TS: (groupDTime - 30) * 1e9, Line: "n=1"}},
		})
	}
	add := func(id, query string) {
		set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: id, Unaligned: true, Form: url.Values{
			"query": {query}, "start": {strconv.FormatInt(groupDTime, 10)}, "end": {strconv.FormatInt(groupDTime+120, 10)}, "step": {"60"},
		}.Encode()})
	}
	for _, c := range groupDCases {
		add(c.name, c.query)
	}
	for _, c := range groupDDefaultCases {
		add("default/"+c.name, c.query)
	}
	add("operand/api", limitAggAPI)
	add("operand/web", limitAggWeb)
	add("join/api-web", limitAggAPI+` / `+limitAggWeb)
	return set
}

// TestGroupDBoundsLokiAnswers: Loki answers every query that reaches a group D bound 200 with series, at the tight
// bounds of groupDCases and at the defaults (groupDDefaultCases: 65 nested binary operators, 514 operands). The binary
// evaluator, fed Loki's own operand answers, gives Loki's join at the default bounds and the limit answer under a
// tight operand or output bound (the route reads a matched-only operand first:
// TestLimitResolver_OperandSamplesReadAgainThroughTheJoinKeys).
// conformance: semantics/limits-group-d-known-difference, limits-group-d-resolver, loki_api_v1_query_range
func TestGroupDBoundsLokiAnswers(t *testing.T) {
	answers := lokiEngineAnswers(t, groupDAnswers, []oraclerun.EngineDataSet{groupDDataSet()})
	ids := []string{}
	for _, c := range groupDCases {
		ids = append(ids, c.name)
	}
	for _, c := range groupDDefaultCases {
		ids = append(ids, "default/"+c.name)
	}
	for _, id := range ids {
		a := answers[id]
		if a.Status != 200 || len(decodeMatchResult(t, a.Body)) == 0 {
			t.Fatalf("%s: Loki %d %s %.300s, want 200 with series", id, a.Status, a.Error, a.Body)
		}
	}
	api, web, join := answers["operand/api"].Body, answers["operand/web"].Body, answers["join/api-web"].Body
	run := func(set func(*executionLimits), left, right []byte) ([]byte, error) {
		limits := defaultExecutionLimits()
		set(&limits)
		ctx := binaryEvaluationContext(withExecutionLimits(context.Background(), limits))
		return matchBinaryMetricResultsContext(ctx, left, right, "/", "matrix", nil, false)
	}
	got, err := run(func(*executionLimits) {}, api, web)
	if err != nil || !reflect.DeepEqual(decodeMatchResult(t, got), decodeMatchResult(t, join)) {
		t.Fatalf("default bounds: %s %v\nLoki %s", got, err, join)
	}
	apiSamples, _ := operandSampleCount(api)
	if _, err := run(func(l *executionLimits) { l.BinaryOperandSamples = int(apiSamples - 1) }, api, web); !boundIs(err, limitspec.BinaryOperandSamples) {
		t.Fatalf("join over the operand bound: %v", err)
	}
	if _, err := run(func(l *executionLimits) { l.BinaryOutputSamples = 1 }, api, api); !boundIs(err, limitspec.BinaryOutputSamples) {
		t.Fatalf("join over the output bound: %v", err)
	}
}
