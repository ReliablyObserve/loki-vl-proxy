package proxy

import (
	"context"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// A filter on detected_level after a stage is served from the plan, written ahead of the stages, in a log query and
// in a metric query whose route derives detected_level anyway; a metric query that would gain a VictoriaLogs request
// stays with the string translator, as every query does with the lowering off.
//
// conformance: semantics/level-filter-after-stage
func TestLevelAfterStageServedFromPlan(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	ctx := context.Background()
	on := newLoweringProfileProxy(t, "underscores", func(c *Config) { c.LabelStyle = LabelStyleUnderscores }, "")
	off := newLoweringProfileProxy(t, "underscores", func(c *Config) { c.LabelStyle = LabelStyleUnderscores; c.DisableQueryPlanLowering = true }, "")
	for _, c := range []struct {
		q      string
		served bool
	}{
		{`{app="a"} | json | detected_level="error"`, true},
		{`{app="a"} | logfmt | detected_level!="info"`, true},
		{`{app="a"} | drop level | decolorize | detected_level="error"`, true},
		{`{app="a"} | keep app | detected_level="error"`, true},
		{`{app="a"} | json | detected_level=""`, true},
		// A metric query grouped by detected_level derives the label anyway: the plan filters the derived value, as
		// Loki does; one that would add a level probe stays with the translator.
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | detected_level="error" [1m]))`, true},
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | detected_level!="info" [1m]))`, true},
		{`count_over_time({app="a"} | logfmt | detected_level="error" [1m])`, false},
		{`sum by (app) (rate({app="a"} | logfmt | detected_level="error" [1m]))`, false},
		{`{app="a"} | label_format detected_level="x" | detected_level="x"`, false},
		// A drop or keep matcher on the label, and a json or logfmt parser after a removal: the plan filters the value
		// Loki holds there; a second parser after a removal stays with the translator.
		{`{app="a"} | drop detected_level | json | detected_level="x"`, true},
		{`{app="a"} | drop detected_level="error" | json | detected_level="error"`, true},
		{`{app="a"} | keep detected_level!="info" | detected_level=~"error|warn"`, true},
		{`{app="a"} | json | keep a, detected_level=~"err.*" | logfmt | detected_level!="info"`, true},
		{`{app="a"} | drop detected_level | json | logfmt | detected_level="x"`, false},
	} {
		t.Run(c.q, func(t *testing.T) {
			got, err := on.translateLogResponseQuery(ctx, c.q)
			if err != nil {
				t.Fatal(err)
			}
			legacy, err := off.translateLogResponseQuery(ctx, c.q)
			if err != nil {
				t.Fatal(err)
			}
			if (got != legacy) != c.served {
				t.Errorf("served from the plan %v, want %v\n plan %s\n text %s", got != legacy, c.served, got, legacy)
			}
			if c.served && (strings.Contains(got, "unpack_logfmt | filter level") || strings.Contains(got, "unpack_json | filter level")) {
				t.Errorf("served a filter on the parsed level: %s", got)
			}
		})
	}
}

// A line key called detected_level never hides the label from a filter, which Loki attaches at ingest, nor behind a
// drop or keep matcher on it or a json or logfmt parser after a removal, where the plan filters the value Loki holds;
// behind a stage the plan does not follow (a second parser after a removal) the response check stays.
//
// conformance: semantics/level-filter-after-stage
func TestDetectedLevelFilterIsNoLineFieldFilter(t *testing.T) {
	for q, want := range map[string]bool{
		`{a="b"} | detected_level="x"`:                                       false,
		`{a="b"} | detected_level!="x" | level="y"`:                          false,
		`{a="b"} | json | detected_level="x"`:                                false,
		`{a="b"} | keep detected_level | detected_level="x"`:                 false,
		`{a="b"} | drop detected_level | json | logfmt | detected_level="x"`: true,
		`{a="b"} | drop detected_level | json | detected_level="x"`:          false,
		`{a="b"} | keep a | logfmt | detected_level="x"`:                     false,
		`{a="b"} | drop detected_level="y" | detected_level="x"`:             false,
		`{a="b"} | keep detected_level="y" | json | detected_level="x"`:      false,
	} {
		lq, err := parsedLogQuery(q)
		if err != nil {
			t.Fatal(err)
		}
		exposure := pipelineAddsLabels(lq.Pipeline)
		got := slices.ContainsFunc(exposure.filters, func(f lineFieldFilter) bool { return f.name == detectedLevelLabel })
		if got != want {
			t.Errorf("%s: a line field filter on detected_level %v, want %v", q, got, want)
		}
	}
}

// The fence of a filter on detected_level after a stage fires on every query whose plan writes one, whatever the
// spelling: its text screen never turns one away.
//
// conformance: semantics/level-filter-after-stage, cache-response-key-versions
func FuzzLevelAfterStageFence(f *testing.F) {
	for _, q := range []string{
		`{app="x"} | json | detected_level="error"`, `{app="x"} | JSON | detected_level!~"e.*"`,
		`{app="x"} | Drop level | detected_level="x"`, "{app=\"x\"} |#c\n decolorize | detected_level=`x`",
		`sum by (detected_level) (count_over_time({app="x"} | LOGFMT | detected_level="e" [5m]))`,
		`{app="x"} | keep app | detected_level=""`, `{app="x"} | line_format "x" | detected_level="x"`,
	} {
		f.Add(q)
	}
	f.Fuzz(func(t *testing.T, q string) {
		if len(q) > 512 {
			return
		}
		r := httptest.NewRequest("GET", "/", nil)
		plan := resolvedPlan(fenceVariablesResolved(dynamicQuery(q)))
		if plan == nil || !lower.WritesLevelAfterStage(plan) {
			return
		}
		for _, site := range []responseKeySite{responseKeyLogWindowShape, responseKeyCompatQuery, responseKeyCompatQueryRange, responseKeyInnerQueryRange} {
			if !strings.Contains(responseKeyFences(r, q, site), levelAfterStageResponseVersion) {
				t.Fatalf("%q: the plan writes a level filter after a stage, the fence does not fire at site %d", q, site)
			}
		}
	})
}
