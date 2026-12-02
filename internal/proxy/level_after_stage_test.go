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

// A line key called detected_level never hides the label from a filter, which Loki attaches at ingest. Behind a drop
// or keep matcher on it or a json or logfmt parser after a removal the response check stays only where the string
// translator writes the query: the plan filters the value Loki holds there. It goes with the lowering on; it stays
// with the lowering off, and, for a value a matcher decided from the ingest level, with -detected-level-body-scan=false
// (the plan leaves that query to the translator). Behind a stage the plan does not follow (a second parser after a
// removal) it always stays.
//
// conformance: semantics/level-filter-after-stage
func TestDetectedLevelFilterIsNoLineFieldFilter(t *testing.T) {
	loki := func(more func(*Config)) func(*Config) {
		return func(c *Config) {
			c.LabelStyle, c.MetadataFieldMode = LabelStyleUnderscores, MetadataFieldModeTranslated
			more(c)
		}
	}
	on := newLoweringProfileProxy(t, "loki", loki(func(*Config) {}), "")
	off := newLoweringProfileProxy(t, "loki", loki(func(c *Config) { c.DisableQueryPlanLowering = true }), "")
	stored := newLoweringProfileProxy(t, "loki", loki(func(c *Config) { c.DisableDetectedLevelBodyScan = true }), "")
	for _, c := range []struct {
		q                     string
		pure, on, off, stored bool
	}{
		{`{a="b"} | detected_level="x"`, false, false, false, false},
		{`{a="b"} | detected_level!="x" | level="y"`, false, false, false, false},
		{`{a="b"} | json | detected_level="x"`, false, false, false, false},
		{`{a="b"} | keep detected_level | detected_level="x"`, false, false, false, false},
		{`{a="b"} | drop detected_level | json | logfmt | detected_level="x"`, true, true, true, true},
		{`{a="b"} | drop detected_level | json | detected_level="x"`, true, false, true, false},
		{`{a="b"} | keep a | logfmt | detected_level="x"`, true, false, true, false},
		{`{a="b"} | drop detected_level="y" | detected_level="x"`, true, false, true, true},
		{`{a="b"} | keep detected_level="y" | json | detected_level="x"`, true, false, true, true},
	} {
		lq, err := parsedLogQuery(c.q)
		if err != nil {
			t.Fatal(err)
		}
		exposure := pipelineAddsLabels(lq.Pipeline)
		has := func(e *lineFieldExposure) bool {
			return slices.ContainsFunc(e.filters, func(f lineFieldFilter) bool { return f.name == detectedLevelLabel })
		}
		if got := has(&exposure); got != c.pure {
			t.Errorf("%s: a line field filter on detected_level %v, want %v", c.q, got, c.pure)
		}
		for _, p := range []struct {
			name string
			p    *Proxy
			want bool
		}{{"lowering on", on, c.on}, {"lowering off", off, c.off}, {"no body scan", stored, c.stored}} {
			if got := has(p.p.lineFieldExposure(c.q)); got != p.want {
				t.Errorf("%s (%s): a line field filter on detected_level %v, want %v", c.q, p.name, got, p.want)
			}
			shape := p.p.newLogQueryShape(c.q)
			if got := has(&shape.exposure); got != p.want {
				t.Errorf("%s (%s): the window shape's line field filter on detected_level %v, want %v", c.q, p.name, got, p.want)
			}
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

// A log query the plan serves with a filter on detected_level behind a json or logfmt parser after a removal keeps
// both its parsers: the parser probe (preferWorkingParser) leaves neither out, since that parser writes the value
// Loki filters. With the lowering off, or a value read from the ingest level under -detected-level-body-scan=false,
// the string translator writes the query and the probe runs as before; so does it for a query the plan does not
// hold (a second parser after the removal, no removal, a metric query).
//
// conformance: semantics/level-filter-after-stage
func TestParsesHeldLevelKeepsBothParsers(t *testing.T) {
	loki := func(more func(*Config)) func(*Config) {
		return func(c *Config) {
			c.LabelStyle, c.MetadataFieldMode = LabelStyleUnderscores, MetadataFieldModeTranslated
			more(c)
		}
	}
	on := newLoweringProfileProxy(t, "loki", loki(func(*Config) {}), "")
	off := newLoweringProfileProxy(t, "loki", loki(func(c *Config) { c.DisableQueryPlanLowering = true }), "")
	stored := newLoweringProfileProxy(t, "loki", loki(func(c *Config) { c.DisableDetectedLevelBodyScan = true }), "")
	for _, c := range []struct {
		q               string
		on, off, stored bool
	}{
		{`{a="b"} | json | drop detected_level="info" | logfmt | detected_level="error"`, true, false, false},
		{`{a="b"} | json | keep a | logfmt | detected_level!="info"`, true, false, true},
		{`{a="b"} | keep a | json | logfmt | detected_level="error"`, false, false, false},
		{`{a="b"} | json | logfmt | detected_level="error"`, false, false, false},
		{`{a="b"} | json | drop detected_level="info" | logfmt`, false, false, false},
		{`count_over_time({a="b"} | json | keep a | logfmt | detected_level="error" [1m])`, false, false, false},
	} {
		for _, p := range []struct {
			name string
			p    *Proxy
			want bool
		}{{"lowering on", on, c.on}, {"lowering off", off, c.off}, {"no body scan", stored, c.stored}} {
			if got := p.p.parsesHeldLevel(c.q); got != p.want {
				t.Errorf("%s (%s): keeps both parsers %v, want %v", c.q, p.name, got, p.want)
			}
		}
	}
}
