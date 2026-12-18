package querycorpus_test

import (
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

const slowProbeLogfmtQuery = `sum by (detected_level) (count_over_time({app="logfmt-filter-guards"} | logfmt | caller!="" [1m]))`

func delayLogfmtProbe(_ *http.Request, key string) {
	u, err := url.Parse(key)
	if err == nil && u.Query().Get("timeout") == "150ms" {
		time.Sleep(200 * time.Millisecond)
	}
}

// A bounded probe can identify a row needing exact evaluation before the handler sends
// its stats request. Delay only those probes in the in-memory clock to force
// the other ordering, even on a runner that normally never sees it (#2163).
//
// conformance: semantics/logfmt-filter-native-guards, architecture-syntax-package-layering, parser-logfmt, loki_api_v1_query_range
func TestLogfmtFilterSlowProbeMatchesLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	rec := readMetricAnswers(t)[slowProbeLogfmtQuery]
	for _, mq := range metricDiffQueries(t).queries {
		if mq.q != slowProbeLogfmtQuery {
			continue
		}
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatal("missing or stale logfmt filter recording")
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				front := &metricFront{version: prof.version, answers: rec.VL[prof.version]}
				front.beforeReply = delayLogfmtProbe
				run := runMetricHandler(t, prof, mr, front)
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Errorf("%s %s missing %s", prof.version, mr.kind, missing[0])
					continue
				}
				if !mr.instant && !slices.ContainsFunc(run.sent, func(key string) bool { return strings.HasPrefix(key, "/select/logsql/stats_query_range?") }) {
					t.Errorf("%s %s did not exercise the delayed probe stats read", prof.version, mr.kind)
				}
				want, ok := rec.Loki[mr.kind]
				if !ok || want.Status != http.StatusOK {
					t.Fatalf("missing successful Loki reference for %s", mr.kind)
				}
				if diff := compareMetric(want, run); len(diff.classes) != 0 || diff.float {
					t.Errorf("%s %s differs from Loki: %v", prof.version, mr.kind, diff)
				}
			}
		}
		return
	}
	t.Fatal("logfmt filter query absent from metric corpus")
}
