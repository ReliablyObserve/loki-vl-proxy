package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// joinPerStep is the join written per evaluation, as LogQL describes it: every key and label set is built anew at every
// step, and nothing is carried between steps. binaryJoin must answer as it does.
func joinPerStep(left, right []byte, op, resultType string, vm *physical.Matching, returnBool bool) (string, error) {
	type sample struct {
		labels map[string]string
		value  float64
	}
	read := func(body []byte) map[float64][]sample {
		var answer struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
					Values [][]any           `json:"values"`
					Value  []any             `json:"value"`
				} `json:"result"`
			} `json:"data"`
		}
		_ = json.Unmarshal(body, &answer)
		out := map[float64][]sample{}
		for _, s := range answer.Data.Result {
			points := s.Values
			if resultType == "vector" {
				points = [][]any{s.Value}
			}
			for _, p := range points {
				out[p[0].(float64)] = append(out[p[0].(float64)], sample{s.Metric, parsePointValue(p[1])})
			}
		}
		return out
	}
	lhs, rhs := read(left), read(right)
	var axis []float64
	for ts := range lhs {
		axis = append(axis, ts)
	}
	for ts := range rhs {
		if _, both := lhs[ts]; !both {
			axis = append(axis, ts)
		}
	}
	sort.Float64s(axis)
	set := op == "and" || op == "or" || op == "unless"
	groupLeft := vm != nil && vm.GroupSide == "group_left"
	groupRight := vm != nil && vm.GroupSide == "group_right"
	const ambiguous = vectorMatchError("multiple matches for labels: grouping labels must ensure unique matches")
	key := func(s sample) string { return binaryLabelKey(binaryMatchingLabels(s.labels, vm)) }
	answer := map[string]*binaryMatchedSeries{}
	for _, ts := range axis {
		l, r := lhs[ts], rhs[ts]
		emit := func(labels map[string]string, value float64) error {
			k := binaryLabelKey(labels)
			s := answer[k]
			if s == nil {
				s = &binaryMatchedSeries{labels: labels}
				answer[k] = s
			}
			if n := len(s.points); n > 0 && s.points[n-1].ts == ts {
				return ambiguous
			}
			s.points = append(s.points, metricPoint{ts: ts, v: value})
			return nil
		}
		held := func(side []sample) map[string]int {
			out := map[string]int{}
			for _, s := range side {
				out[key(s)]++
			}
			return out
		}
		inLeft, inRight := held(l), held(r)
		if set {
			for _, s := range l {
				if op == "or" || (inRight[key(s)] > 0) == (op == "and") {
					if err := emit(s.labels, s.value); err != nil {
						return "", err
					}
				}
			}
			for _, s := range r {
				if op == "or" && inLeft[key(s)] == 0 {
					if err := emit(s.labels, s.value); err != nil {
						return "", err
					}
				}
			}
			continue
		}
		oneSide, side := inRight, "right"
		if groupRight {
			oneSide, side = inLeft, "left"
		}
		for _, n := range oneSide {
			if n > 1 {
				return "", vectorMatchError(fmt.Sprintf("found duplicate series on the %s hand-side;many-to-many matching not allowed: matching labels must be unique on one side", side))
			}
		}
		if !groupLeft && !groupRight {
			for k, n := range inLeft {
				if n > 1 && inRight[k] > 0 {
					return "", vectorMatchError("multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)")
				}
			}
		}
		many, one := l, r
		if groupRight {
			many, one = r, l
		}
		made := map[string]bool{}
		for _, m := range many {
			for _, o := range one {
				if key(m) != key(o) {
					continue
				}
				labels := binaryResultLabels(m.labels, o.labels, vm)
				if made[binaryLabelKey(labels)] {
					return "", ambiguous
				}
				made[binaryLabelKey(labels)] = true
				a, b := m.value, o.value
				if groupRight {
					a, b = b, a
				}
				if v, keep := binarySampleValue(a, b, op, returnBool); keep {
					if err := emit(labels, v); err != nil {
						return "", err
					}
				}
			}
		}
	}
	body, err := encodeBinarySeriesContext(binaryEvaluationContext(context.Background()), answer, resultType, 64<<20)
	return string(body), err
}

// The join finds a series' match key and output labels once per request; over random operands (gaps, shared match keys,
// empty labels, every operator and matching clause) its bytes, its order and its errors are those of the join that finds
// them at every step (#2177).
//
// conformance: quality/offset-pair-side-cache
func TestBinaryJoinAnswersAsPerStep(t *testing.T) {
	rng := rand.New(rand.NewSource(2177))
	operand := func(resultType string) []byte {
		type series struct {
			Metric map[string]string `json:"metric"`
			Values [][]any           `json:"values,omitempty"`
			Value  []any             `json:"value,omitempty"`
		}
		var out []series
		seen := map[string]bool{}
		for range rng.Intn(6) {
			m := map[string]string{}
			for _, name := range []string{"app", "zone", "tier"} {
				if v := []string{"a", "b", "", "-"}[rng.Intn(4)]; v != "-" {
					m[name] = v
				}
			}
			if seen[binaryLabelKey(m)] {
				continue
			}
			seen[binaryLabelKey(m)] = true
			s := series{Metric: m}
			if resultType == "vector" {
				s.Value = []any{1700000000, fmt.Sprint(rng.Intn(3))}
			}
			for step := range 8 {
				if resultType == "matrix" && rng.Intn(4) > 0 {
					s.Values = append(s.Values, []any{1700000000 + 60*step, fmt.Sprint(rng.Intn(3))})
				}
			}
			out = append(out, s)
		}
		body, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": resultType, "result": out}})
		return body
	}
	matchings := []*physical.Matching{
		nil,
		{MatchOn: true, On: []string{"app"}},
		{MatchOn: true},
		{Ignoring: []string{"zone"}},
		{MatchOn: true, On: []string{"app"}, GroupSide: "group_left", GroupLeft: []string{"tier"}},
		{MatchOn: true, On: []string{"app"}, GroupSide: "group_right", GroupRight: []string{"tier"}},
		{Ignoring: []string{"zone", "tier"}, GroupSide: "group_left"},
	}
	ops := []string{"+", "-", "*", "/", "%", "^", "==", "!=", ">", "<", ">=", "<=", "and", "or", "unless"}
	outcomes := map[string]int{}
	for i := range 20000 {
		resultType := []string{"matrix", "matrix", "vector"}[i%3]
		left, right, vm, op := operand(resultType), operand(resultType), matchings[rng.Intn(len(matchings))], ops[rng.Intn(len(ops))]
		if vm != nil && vm.GroupSide != "" && (op == "and" || op == "or" || op == "unless") {
			continue // not LogQL
		}
		returnBool := rng.Intn(2) == 0 && strings.ContainsAny(op, "=<>")
		want, wantErr := joinPerStep(left, right, op, resultType, vm, returnBool)
		got, gotErr := matchBinaryMetricResults(left, right, op, resultType, vm, returnBool)
		if fmt.Sprint(gotErr) != fmt.Sprint(wantErr) || (wantErr == nil && string(got) != want) {
			t.Fatalf("case %d: %s %+v bool=%v\nleft  %s\nright %s\ngot  %s %v\nwant %s %v", i, op, vm, returnBool, left, right, got, gotErr, want, wantErr)
		}
		outcomes[fmt.Sprint(wantErr)]++
	}
	if len(outcomes) < 5 {
		t.Errorf("the operands did not reach every cardinality error: %v", outcomes)
	}
}

// A sample reads as the generic decoder reads it, whatever its form.
//
// conformance: quality/offset-pair-side-cache
func FuzzBinaryPointsReadAsGeneric(f *testing.F) {
	for _, seed := range []string{`[]`, `null`, `[[1700000000,"1"],[1700000060.5,"NaN"]]`, `[ [1, "2"] , [3,"4"]]`, `[[1,"+Inf"],[2,"x"],[3,""]]`, `[[1,2],[3,"4"]]`,
		`[["1","2"]]`, `[[1,"2","3"]]`, `[[1]]`, `[[]]`, `[null]`, `[[1,"2\u0031"]]`, `[[1,"a,b]"],[2,"3"]]`, `[[1e3,"1e400"]]`, `[[1,"0x10"]]`, `[[1,"2"],]`, `[,[1,"2"]]`, `{}`} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, text string) {
		var generic [][]any
		wantErr := json.Unmarshal([]byte(text), &generic)
		var got binaryPoints
		err := json.Unmarshal([]byte(text), &got)
		if (err != nil) != (wantErr != nil) {
			t.Fatalf("%q: error %v, want %v", text, err, wantErr)
		}
		if err != nil {
			return
		}
		if len(got) != len(generic) {
			t.Fatalf("%q: %d points, want %d", text, len(got), len(generic))
		}
		for i, point := range generic {
			if want := binaryPointOf(point); got[i].fault != want.fault || math.Float64bits(got[i].ts) != math.Float64bits(want.ts) || math.Float64bits(got[i].v) != math.Float64bits(want.v) {
				t.Fatalf("%q point %d: %+v, want %+v", text, i, got[i], want)
			}
		}
	})
}

// BenchmarkBinaryJoinSeries joins two operands of 360 steps, by series count.
func BenchmarkBinaryJoinSeries(b *testing.B) {
	for _, series := range []int{1, 10, 50, 500} {
		body := limitBenchOperand(series, 360)
		b.Run(fmt.Sprintf("series=%d", series), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				ctx := binaryEvaluationContext(withExecutionLimits(context.Background(), defaultExecutionLimits()))
				if _, err := matchBinaryMetricResultsContext(ctx, body, body, "/", "matrix", nil, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// The labels of a series are matched once per request, not once per step: a join of 50 series over 360 steps stays far
// below one allocation per sample pair (it made 945,000 when every step matched its samples' labels again), and twice
// the steps add no matching.
//
// conformance: quality/offset-pair-side-cache, loki_api_v1_query_range
func TestBinaryJoinMatchesLabelsOncePerSeries(t *testing.T) {
	join := func(steps int) float64 {
		body := limitBenchOperand(50, steps)
		return testing.AllocsPerRun(3, func() {
			ctx := binaryEvaluationContext(withExecutionLimits(context.Background(), defaultExecutionLimits()))
			if _, err := matchBinaryMetricResultsContext(ctx, body, body, "/", "matrix", nil, false); err != nil {
				t.Fatal(err)
			}
		})
	}
	one, two := join(360), join(720)
	t.Logf("allocations: %.0f over 360 steps, %.0f over 720", one, two)
	if one > 18000 { // 18,000 sample pairs
		t.Errorf("a join of 50 series over 360 steps made %.0f allocations, want fewer than one per sample pair", one)
	}
	if two > one*2.2 {
		t.Errorf("twice the steps made %.0f allocations against %.0f: the join matches labels per step", two, one)
	}
}
