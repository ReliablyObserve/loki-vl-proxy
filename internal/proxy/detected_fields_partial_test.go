package proxy

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// detectedFieldsPartialStack is a proxy over the emulated VictoriaLogs whose answers can be held past the scan
// budget (200 ms).
func detectedFieldsPartialStack(t *testing.T, opts ...testProxyOption) (*Proxy, *atomic.Bool) {
	t.Helper()
	emu := &vlemu.Tenants{Rows: tenantLeakRows()}
	var slow atomic.Bool
	h := emu.Handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if slow.Load() && slowerThanTheScanBudget(w, r) {
			return
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	opts = append([]testProxyOption{func(c *Config) { c.DrilldownScanTimeout = 200 * time.Millisecond }}, opts...)
	return settledTTLProxy(t, srv.URL, nil, nil, opts...), &slow
}

func detectedFieldsLabels(t *testing.T, body string) []string {
	t.Helper()
	var resp struct {
		Fields []struct {
			Label string `json:"label"`
		} `json:"fields"`
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("detected_fields answer %.200q: %v", body, err)
	}
	labels := make([]string, 0, len(resp.Fields))
	for _, f := range resp.Fields {
		labels = append(labels, f.Label)
	}
	return labels
}

// TestDetectedFieldsScanBudgetNeverAnswersASilentEmptyList: when the scan budget (-drilldown-scan-timeout) runs out,
// /detected_fields answers
//   - the complete answer of the same window read before, served stale (X-Proxy-Stale-Response), when one is kept;
//   - else what the scan found with Loki's warnings field ("still loading, refresh to see more"), marked stale;
//
// never a complete-looking empty list, and no cache keeps the partial answer: the next request, once VictoriaLogs
// answers in time, reads the whole answer, without the warning.
//
// conformance: semantics/detected-fields-scan-budget-answer, semantics/error-layer-silent-success
func TestDetectedFieldsScanBudgetNeverAnswersASilentEmptyList(t *testing.T) {
	q := url.QueryEscape(`{app=~".+"}`)
	target := "/loki/api/v1/detected_fields?query=" + q + "&start=1762000000&end=1762007200"

	t.Run("no earlier answer: partial with the warning, kept nowhere", func(t *testing.T) {
		p, slow := detectedFieldsPartialStack(t)
		slow.Store(true)
		rec := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "team-a"})
		if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Body.String(), `{"warnings":["`+drilldownPartialWarning+`"]`) || rec.Header().Get(staleResponseHeader) != "true" {
			t.Fatalf("partial answer: %d %v %.200q", rec.Code, rec.Header(), rec.Body.String())
		}
		slow.Store(false)
		s := settledGet(t, p, target, "team-a")
		if s.code != http.StatusOK || s.calls == 0 || strings.Contains(s.body, "warnings") || len(detectedFieldsLabels(t, s.body)) == 0 {
			t.Fatalf("the next request served the partial answer from a cache: %+v", s)
		}
	})

	t.Run("an expired complete answer of the window is served stale", func(t *testing.T) {
		p, slow := detectedFieldsPartialStack(t)
		complete := settledGet(t, p, target, "team-a")
		if complete.code != http.StatusOK || len(detectedFieldsLabels(t, complete.body)) == 0 {
			t.Fatalf("complete answer: %+v", complete)
		}
		restore := cache.AdvanceClockForTesting(10 * time.Minute)
		defer restore()
		slow.Store(true)
		rec := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "team-a"})
		if rec.Code != http.StatusOK || !jsonEqualStrings(rec.Body.String(), complete.body) || rec.Header().Get(staleResponseHeader) != "true" {
			t.Fatalf("want the expired complete answer, stale: %d %v %.200q", rec.Code, rec.Header(), rec.Body.String())
		}
	})
}

// TestDetectedFieldsScanBudgetKeepsTheLastDrilldownAnswer: a Logs Drilldown request whose window moved, with a usable
// last answer of the view, is answered with that last answer when its read is cut by the scan budget, never with
// the cut read; the cut read is not stored as the next last answer.
//
// conformance: semantics/detected-fields-scan-budget-answer
func TestDetectedFieldsScanBudgetKeepsTheLastDrilldownAnswer(t *testing.T) {
	p, slow := detectedFieldsPartialStack(t, func(c *Config) {
		c.DrilldownMaxStaleness = 10 * time.Minute
		c.DrilldownAnswerBudget = 2 * time.Second
	})
	now := time.Now()
	ask := func(end time.Time) *httptest.ResponseRecorder {
		v := url.Values{"query": {`{app=~".+"}`}, "start": {strconv.FormatInt(end.Add(-time.Hour).Unix(), 10)}, "end": {strconv.FormatInt(end.Unix(), 10)}}
		return doCompatProxyRequest(p, "/loki/api/v1/detected_fields?"+v.Encode(), map[string]string{
			"X-Scope-OrgID": "team-a", "X-Query-Tags": "Source=grafana-lokiexplore-app", "User-Agent": "Grafana/13.2.1",
		})
	}
	first := ask(now.Add(-2 * time.Minute))
	if first.Code != http.StatusOK || strings.Contains(first.Body.String(), "warnings") {
		t.Fatalf("first: %d %.200q", first.Code, first.Body.String())
	}
	slow.Store(true)
	moved := ask(now.Add(3 * time.Minute))
	if moved.Code != http.StatusOK || !jsonEqualStrings(moved.Body.String(), first.Body.String()) || moved.Header().Get(staleResponseHeader) != "true" {
		t.Fatalf("moved window with a cut read: %d %v %.200q, want the last answer %.200q", moved.Code, moved.Header(), moved.Body.String(), first.Body.String())
	}
}

func jsonEqualStrings(a, b string) bool {
	var x, y any
	if json.Unmarshal([]byte(a), &x) != nil || json.Unmarshal([]byte(b), &y) != nil {
		return false
	}
	xa, _ := json.Marshal(x)
	ya, _ := json.Marshal(y)
	return string(xa) == string(ya)
}
