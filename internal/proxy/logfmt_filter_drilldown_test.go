package proxy

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
)

// logfmtFilterDrilldownTags is the X-Query-Tags of a Logs Drilldown request.
const logfmtFilterDrilldownTags = "Source=grafana-lokiexplore-app"

// The fence of the Drilldown class route fires on every Logs Drilldown range request whose compiled plan has the
// logfmt filter class's shape, whatever the spelling, and on the range sites only: a request without the Drilldown
// tag, and an instant site, keep their key.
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
			if strings.Contains(responseKeyFences(tagged, q, site), logfmtFilterDrilldownResponseVersion) {
				t.Fatalf("%q: the Drilldown fence fires at the instant site %d", q, site)
			}
		}
		for _, site := range []responseKeySite{responseKeyCompatQueryRange, responseKeyInnerQueryRange} {
			if strings.Contains(responseKeyFences(plain, q, site), logfmtFilterDrilldownResponseVersion) {
				t.Fatalf("%q: the Drilldown fence fires on a request without the Drilldown tag at site %d", q, site)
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
		}
	})
}

// A Logs Drilldown range request whose plan the logfmt filter class admits is sent to the class, as Explore's is; a
// Drilldown request of another logfmt plan, and any request with the body scan off, keeps Drilldown's native count.
//
// conformance: semantics/logfmt-filter-native-guards
func TestLogfmtFilterClassAdmitsDrilldown(t *testing.T) {
	p := newTestProxy(t, "http://127.0.0.1:1")
	drilldown := context.WithValue(context.Background(), seriesLimitScopeKey{}, &seriesLimitScope{drilldown: true})
	for _, c := range []struct {
		q    string
		want bool
	}{
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt | caller!="" [1m]))`, true},
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt | caller="a.go:1" [1m]))`, true},
		{`sum by (detected_level) (rate({app="x"} | logfmt | caller=~"a.*" [1m]))`, true},
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt [1m]))`, false},
		{`sum by (caller) (count_over_time({app="x"} | logfmt | caller!="" [1m]))`, false},
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt | caller!="" | k="v" [1m]))`, false},
	} {
		plan, ok := compileOrderedMetric(c.q, true)
		if got := ok && p.logfmtFilterClassAdmits(drilldown, plan); got != c.want {
			t.Errorf("%s: admitted %t, want %t", c.q, got, c.want)
		}
	}
	p.detectedLevelBodyScan = false
	plan, _ := compileOrderedMetric(`sum by (detected_level) (count_over_time({app="x"} | logfmt | caller!="" [1m]))`, true)
	if p.logfmtFilterClassAdmits(drilldown, plan) {
		t.Error("admitted with the body scan off")
	}
}
