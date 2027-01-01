package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// logfmtFilterDrilldownTags is the X-Query-Tags of a Logs Drilldown request.
const logfmtFilterDrilldownTags = "Source=grafana-lokiexplore-app"

// The fence of the Drilldown class route fires on every Logs Drilldown range request whose compiled plan has the
// logfmt filter class's shape, whatever the spelling, and the guards fence on every other range request of that shape.
// Each fires on the range sites only and on its own clients only: an instant site keeps its key.
//
// conformance: semantics/logfmt-filter-native-guards, cache-response-key-versions
func FuzzLogfmtFilterDrilldownFence(f *testing.F) {
	for _, q := range []string{
		`sum by (detected_level) (count_over_time({app="x"} | logfmt | caller!="" [1m]))`,
		`sum by (detected_level) (count_over_time({app="x"} | LOGFMT | caller="a.go:1" [$__auto]))`,
		"sum by(detected_level)(rate({app=\"x\"}|logfmt|caller=~`a.*`[1m]))",
		`sum by (detected_level) (bytes_over_time({app="x"} |logfmt| caller!="" [1m])) / 2`,
		`label_replace(sum by (detected_level) (bytes_rate({app="x"} | logfmt | k="v" [1m])), "a", "$1", "detected_level", "(.*)")`,
		`topk(3, sum by (detected_level) (count_over_time({app="x"} | logfmt | k!="" [1m])))`,
		`sum by (detected_level) (count_over_time({app="x"} | json | k!="" [1m]))`,
		`sum by (level) (count_over_time({app="x"} | logfmt | k!="" [1m]))`,
	} {
		f.Add(q)
	}
	f.Fuzz(func(t *testing.T, q string) {
		if len(q) > 512 {
			return
		}
		tagged := httptest.NewRequest("GET", "/", nil)
		tagged.Header.Set("X-Query-Tags", logfmtFilterDrilldownTags)
		plain := httptest.NewRequest("GET", "/", nil)
		for _, site := range []responseKeySite{responseKeyLogWindowShape, responseKeyCompatQuery} {
			for _, r := range []*http.Request{tagged, plain} {
				if got := responseKeyFences(r, q, site); strings.Contains(got, logfmtFilterDrilldownResponseVersion) || strings.Contains(got, logfmtFilterGuardsResponseVersion) {
					t.Fatalf("%q: a logfmt filter class fence fires at the instant site %d", q, site)
				}
			}
		}
		for _, site := range []responseKeySite{responseKeyCompatQueryRange, responseKeyInnerQueryRange} {
			if strings.Contains(responseKeyFences(plain, q, site), logfmtFilterDrilldownResponseVersion) {
				t.Fatalf("%q: the Drilldown fence fires on a request without the Drilldown tag at site %d", q, site)
			}
			if strings.Contains(responseKeyFences(tagged, q, site), logfmtFilterGuardsResponseVersion) {
				t.Fatalf("%q: the guards fence fires on a Drilldown request at site %d", q, site)
			}
		}
		plan, ok := compileOrderedMetric(fenceVariablesResolved(q), true)
		if !ok || !plan.logfmtFilterPlanShape() {
			return
		}
		for _, site := range []responseKeySite{responseKeyCompatQueryRange, responseKeyInnerQueryRange} {
			if !strings.Contains(responseKeyFences(tagged, q, site), logfmtFilterDrilldownResponseVersion) {
				t.Fatalf("%q: the plan has the class's shape, the Drilldown fence does not fire at site %d", q, site)
			}
			if !strings.Contains(responseKeyFences(plain, q, site), logfmtFilterGuardsResponseVersion) {
				t.Fatalf("%q: the plan has the class's shape, the guards fence does not fire at site %d", q, site)
			}
		}
	})
}

// The logfmt filter class admits a Logs Drilldown request of its shape, as it admits Explore's (the class's answer
// meets the series limit in the request's limit mode), and refuses what it refuses for every client; a plan outside
// the shape is not sent to the class's route.
//
// conformance: semantics/logfmt-filter-native-guards
func TestLogfmtFilterClassAdmitsDrilldown(t *testing.T) {
	p := newTestProxy(t, "http://127.0.0.1:1")
	drilldown := context.WithValue(context.Background(), seriesLimitScopeKey{}, &seriesLimitScope{drilldown: true})
	for _, c := range []struct {
		q            string
		shape, class bool
	}{
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt | caller!="" [1m]))`, true, true},
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt | caller="a.go:1" [1m]))`, true, true},
		{`sum by (detected_level) (rate({app="x"} | logfmt | caller=~"a.*" [1m]))`, true, true},
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt | caller=~"a.go:1| x" [1m]))`, true, false},
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt [1m]))`, false, false},
		{`sum by (caller) (count_over_time({app="x"} | logfmt | caller!="" [1m]))`, false, false},
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt | caller!="" | k="v" [1m]))`, false, false},
	} {
		plan, ok := compileOrderedMetric(c.q, true)
		shape := ok && plan.logfmtFilterPlanShape()
		if shape != c.shape {
			t.Errorf("%s: class shape %t, want %t", c.q, shape, c.shape)
			continue
		}
		if !shape {
			continue
		}
		if _, class := p.logfmtFilterClassFor(drilldown, plan, false); class != c.class {
			t.Errorf("%s: the class admits the Drilldown request %t, want %t", c.q, class, c.class)
		}
		if _, class := p.logfmtFilterClassFor(context.Background(), plan, false); class != c.class {
			t.Errorf("%s: the class admits the Explore request %t, want %t", c.q, class, c.class)
		}
	}
}
