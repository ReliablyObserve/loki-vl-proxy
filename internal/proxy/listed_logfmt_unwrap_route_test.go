package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// TestOrderedJSONAppendPointMatchesTheWriter holds the range points the row evaluator writes itself to the bytes the
// response writer writes for the same point: the float and integer spellings, the nonfinite values, negative zero,
// timestamps with and without milliseconds and a time the writer spells with an exponent.
func TestOrderedJSONAppendPointMatchesTheWriter(t *testing.T) {
	stamps := []int64{0, 1700000400_000000000, 1700000400_123000000, 1700000400_123456789, 5e5, -1_500000000}
	values := []float64{0, math.Copysign(0, -1), 1, -1, 42, 0.5, -12.25, 1e-7, 3.141592653589793, 1 << 53, 1e15 + 0.5, 1e20, 9.5e20,
		math.NaN(), math.Inf(1), math.Inf(-1), math.MaxFloat64 / 1e290, math.SmallestNonzeroFloat64}
	for _, ts := range stamps {
		var points [][]interface{}
		var got []byte
		for i, v := range values {
			points = append(points, []interface{}{lokiSampleSeconds(ts), formatMetricSampleValue(v)})
			got = orderedJSONAppendPoint(got, i, ts, v)
		}
		got = append(got, ']')
		want := marshalManualMetricResponse("matrix", []map[string]interface{}{{"metric": map[string]string{"a": "b"}, "values": points}})
		have := marshalManualMetricResponse("matrix", []map[string]interface{}{{"metric": map[string]string{"a": "b"}, "values": json.RawMessage(got)}})
		if string(have) != string(want) {
			t.Fatalf("ts %d:\n got %s\nwant %s", ts, have, want)
		}
	}
}

// TestListedLogfmtStepsMatchTheWholeWindow: the listed logfmt reads (an alias the list writes and unwraps, a list that
// leaves the unwrapped label out, which reads no entry here) keep their settled steps; every moved, widened and
// re-stepped window answers byte for byte as the proxy without the steps, a window with no series (all its pieces
// empty) and Loki's 400 for a value the conversion rejects in the fresh part included.
//
// conformance: semantics/unwrap-extraction-list-route-open, quality/query-range-settled-steps
func TestListedLogfmtStepsMatchTheWholeWindow(t *testing.T) {
	s0 := time.Unix(1_700_001_000, 0).UTC()
	end := s0.Add(3 * time.Hour)
	queries := []string{
		`max_over_time({app="pay", level="info"} | logfmt a="amount" | unwrap a [5m])`,
		`avg_over_time({app="pay", level="info"} | logfmt a="amount" | unwrap a [2m])`,
		// Under a vector aggregation, with two keys, under label_replace (asked alone through the handlers), and a
		// ranking with an offset.
		`sum by (app) (max_over_time({app="pay", level="info"} | logfmt a="amount" | unwrap a [5m]))`,
		`max_over_time({app="pay", level="info"} | logfmt a="amount", msg | unwrap a [5m])`,
		`label_replace(max by (app) (max_over_time({app="pay", level="info"} | logfmt a="amount" | unwrap a [5m])), "x", "$1", "app", "(.*)")`,
		`topk(1, max_over_time({app="pay", level="info"} | logfmt a="amount" | unwrap a [5m] offset 10m))`,
	}
	for _, tc := range []struct {
		name    string
		raw     func(at time.Duration, app string) string
		queries []string
		want400 bool
	}{
		{"alias", nil, queries, false},
		{"rejected value only in the fresh part", func(at time.Duration, app string) string {
			if app == "pay" && at >= 181*time.Minute && at < 182*time.Minute {
				return "x7"
			}
			return ""
		}, queries[:1], true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outcomes, withData, _, rejected := runQueryStepsDifferential(t, listedStepsRows(s0, tc.raw), tc.queries, queryStepsWindows(end))
			t.Logf("outcomes %v; %d answers with data, %d with Loki's 400", outcomes, withData, rejected)
			if withData < len(tc.queries)*5 || tc.want400 != (rejected > 0) {
				t.Fatalf("%d answers with data, %d with Loki's 400: the run proves little", withData, rejected)
			}
			if outcomes["hit"]+outcomes["partial"] < 5 || outcomes["unreadable"] != 0 {
				t.Fatalf("the moved windows must be answered from settled steps: %v", outcomes)
			}
		})
	}
	t.Run("no series", func(t *testing.T) {
		// The stored label the list leaves out is held by no entry: every window and every piece is empty.
		query := `max_over_time({app="pay", level="info"} | logfmt msg | unwrap latency [5m])`
		outcomes, withData, _, _ := runQueryStepsDifferential(t, listedStepsRows(s0, nil), []string{query}, queryStepsWindows(end))
		t.Logf("outcomes %v", outcomes)
		if withData != 0 || outcomes["hit"]+outcomes["partial"] < 5 || outcomes["unreadable"] != 0 {
			t.Fatalf("empty windows must merge from settled steps: %d with data, %v", withData, outcomes)
		}
	})
}

// listedStepsRows are the rows of queryStepsRows over four streams, one per app and level (the emulator answers a
// raw read with every row, whatever its selector); a raw value is kept in the info stream only, so no two series
// hold a rejected value at one time (Loki names either: quality/pipeline-error-series-chosen-at-random).
func listedStepsRows(s0 time.Time, raw func(at time.Duration, app string) string) []vlemu.Row {
	rows := queryStepsRows(s0, 4*time.Hour, raw)
	for i := range rows {
		app, level := "pay", "info"
		if strings.Contains(rows[i].Stream, `app="auth"`) {
			app = "auth"
		}
		if strings.Contains(rows[i].Stream, `level="error"`) {
			level, rows[i].Raw = "error", ""
		}
		rows[i].Stream = fmt.Sprintf(`{app=%q,env="production",level=%q}`, app, level)
	}
	return rows
}

var listedOutputSampleQueries = []string{
	`max_over_time({app="pay"} | logfmt a="amount" | unwrap a [5m])`,
	`avg_over_time({app="pay"} | logfmt a="amount" | unwrap duration(a) [5m])`,
	`sum_over_time({app="pay"} | logfmt a="amount" | unwrap bytes(a) [5m])`,
	`max_over_time({app="pay"} | logfmt amount="a" | unwrap amount [5m])`,
	`sum by (app) (max_over_time({app="pay"} | logfmt a="amount" | unwrap a [5m]))`,
	`max_over_time({app="pay"} | logfmt a="amount" | unwrap a [5m] offset 1m)`,
	// Under parser hints: the source key is read only when the hints name it, the first pair wins when the label
	// is all they require.
	`max_over_time({app="pay"} | logfmt a="amount" | unwrap a [5m]) by (app)`,
	`max_over_time({app="pay"} | logfmt a="amount" | unwrap a [5m]) by ()`,
	`max_over_time({app="pay"} | logfmt a="amount" | unwrap a [5m]) by (amount)`,
	`sum by (app) (sum_over_time({app="pay"} | logfmt a="amount" | unwrap a [5m]))`,
	`sum(rate({app="pay"} | logfmt a="amount" | unwrap a [5m]))`,
	`avg_over_time({app="pay"} | logfmt amount | unwrap amount [5m]) by ()`,
}

var listedOutputSampleBases = []map[string]string{
	{"app": "pay"},
	{"app": "pay", "a": "stored"},
	{"app": "pay", "amount": "8"},
	{"app": "pay", "a_extracted": "s"},
	{"app": "pay", errorLabel: "x"},
}

// checkListedOutputSample compares the listed output sample of one line with the general parse and sample of the
// same plan; it reports whether the sample read the line.
func checkListedOutputSample(t *testing.T, query, line string, base map[string]string) bool {
	t.Helper()
	plan := listedLogfmtUnwrapPlan(query)
	if plan == nil || plan.listedOutput == "" {
		t.Fatalf("%s: no listed output", query)
	}
	builder := &orderedJSONMetricPlan{function: string(plan.rangeOp), window: plan.window}
	value, keep, read := listedOutputSample(plan, line, cloneStringMap(base))
	if !read {
		return false
	}
	run, err := newTemplatePlanRun(t.Context(), plan)
	if err != nil {
		t.Fatal(err)
	}
	e := &templatePipelineEntry{line: line, labels: map[string]templateLabel{}}
	for name, v := range base {
		e.labels[name] = templateLabel{value: v}
	}
	labels, want, wantKeep, err := templateUnwrapSample(run, plan, builder, e)
	if err != nil || keep != wantKeep || keep && (value != want && !(math.IsNaN(value) && math.IsNaN(want)) || !maps.Equal(labels, base)) {
		t.Errorf("%s over %q with %v: %v %t, general %v %v %t %v", query, line, base, value, keep, labels, want, wantKeep, err)
	}
	return true
}

// TestListedOutputSampleMatchesTheGeneralSample: the sample a listed logfmt read takes straight from the line is the
// general sample's (templateUnwrapSample over the entry's label maps) for every line and stored label set where it
// answers, and it leaves to the general sample a stored label of the listed name, a stored error label and a value
// the conversion rejects.
//
// conformance: semantics/unwrap-extraction-list-alias-and-unnamed-label, semantics/unwrap-extraction-list-conversion-error
func TestListedOutputSampleMatchesTheGeneralSample(t *testing.T) {
	lines := []string{
		`amount=12.5`, `a=3 amount=4`, `amount=4 a=3`, `amount=4 a=`, `a= amount=4`, `amount=x7`, `amount="1 2"`,
		`amount="7"`, `amount=1e3`, `amount=-0`, `msg="amount=9" amount=2`, `amount`, `amount=`, `level=info`, ``,
		`amount=5 amount=6`, `a=1 a=2`, `amount="é"`, "amount=\xff", `amount=12ms`, `amount=3KB`, `amount=NaN`,
		`amount=+Inf`, `amountx=5`, `Amount=5`, `amount=0x10`, `x="unterminated amount=5`, `a=1 amount=2 a=3`,
		`amount=1 a=2 amount=3`, `a=1 a=2 amount=3`, `a-=4`, `1a=4`, "a=\uFFFD", `a="é" amount=2`,
	}
	answered := 0
	for _, query := range listedOutputSampleQueries {
		for _, line := range lines {
			for _, base := range listedOutputSampleBases {
				if checkListedOutputSample(t, query, line, base) {
					answered++
				}
			}
		}
	}
	if answered < len(listedOutputSampleQueries)*len(lines) {
		t.Fatalf("the sample answered %d entries: the run proves little", answered)
	}
}

// FuzzListedOutputSampleMatchesTheGeneralSample: over any line, the listed output sample (the alias read from the
// line's pairs, under Loki's parser hints or without them) answers as the general parse and sample of the same plan.
//
// conformance: semantics/unwrap-extraction-list-range-grouping-hints
func FuzzListedOutputSampleMatchesTheGeneralSample(f *testing.F) {
	for _, line := range []string{`a=3 amount=4`, `amount=4 a=3`, `amount=1 a=2 amount=3`, "a=\uFFFD", `x="unterminated amount=5`} {
		f.Add(line, uint8(7), uint8(0))
	}
	f.Fuzz(func(t *testing.T, line string, query, base uint8) {
		if len(line) > 256 {
			return
		}
		q := listedOutputSampleQueries[int(query)%len(listedOutputSampleQueries)]
		checkListedOutputSample(t, q, line, listedOutputSampleBases[int(base)%len(listedOutputSampleBases)])
	})
}

// TestListedLogfmtUnwrapRouteNarrowsTheRead: a list that leaves the unwrapped label out reads only the entries that
// store it (the label filter in the prefix); a label VictoriaLogs may store under another name, the level, or one the
// list writes keep the whole read.
//
// conformance: semantics/unwrap-extraction-list-route-open
func TestListedLogfmtUnwrapRouteNarrowsTheRead(t *testing.T) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.NewDisabled(), LogLevel: "error"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	for _, tc := range []struct{ query, prefix string }{
		{`max_over_time({app="pay"} | logfmt msg | unwrap amount [5m])`, `{app="pay"} | amount!=""`},
		{`max_over_time({app="pay"} |= "x" | logfmt d="duration" | unwrap amount [5m])`, `{app="pay"} |= "x" | amount!=""`},
		{`max_over_time({app="pay"} | logfmt msg | unwrap level [5m])`, `{app="pay"}`},
		{`max_over_time({app="pay"} | logfmt msg | unwrap service_name [5m])`, `{app="pay"}`},
		{`max_over_time({app="pay"} | logfmt msg | unwrap msg_extracted [5m])`, `{app="pay"}`},
		{`max_over_time({app="pay"} | logfmt a="amount" | unwrap a [5m])`, `{app="pay"}`},
		{`sum by (app) (max_over_time({app="pay"} | logfmt msg | unwrap amount [5m]))`, `{app="pay"} | amount!=""`},
		{`max_over_time({app="pay"} | logfmt msg, route | unwrap amount [5m] offset 1h)`, `{app="pay"} | amount!=""`},
		{`max_over_time({app="pay"} | logfmt msg, a="amount" | unwrap a [5m])`, `{app="pay"}`},
	} {
		plan := p.listedLogfmtUnwrapRoute(t.Context(), tc.query)
		if plan == nil {
			t.Fatalf("%s: not routed", tc.query)
		}
		if got := strings.ReplaceAll(plan.prefix, " != ", "!="); got != tc.prefix {
			t.Errorf("%s: prefix %q, want %q", tc.query, plan.prefix, tc.prefix)
		}
	}
}
