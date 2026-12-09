package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// limitHitsByOutcome sums loki_vl_proxy_limit_hits_total of p by outcome, over every bound.
func limitHitsByOutcome(t *testing.T, p *Proxy) map[string]int {
	t.Helper()
	rec := httptest.NewRecorder()
	p.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := map[string]int{}
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if !strings.HasPrefix(line, "loki_vl_proxy_limit_hits_total{") {
			continue
		}
		_, outcome, _ := strings.Cut(line, `outcome="`)
		outcome, _, _ = strings.Cut(outcome, `"`)
		n, _ := strconv.Atoi(line[strings.LastIndexByte(line, ' ')+1:])
		out[outcome] += n
	}
	return out
}

// isLimitAnswer reports a client answer that is a limit's: Loki's message-size text, or its query limit text.
func isLimitAnswer(o errLayerOutcome) bool {
	text := strings.TrimSpace(errLayerText(o))
	return errLayerMessageSizeRE.MatchString(text) || strings.Contains(text, "limit reached while evaluating the query")
}

// TestLimitHitsCountedOnEveryRoute drives every route of the error-layer gate over the bytes the proxy buffers from
// one VictoriaLogs response (each VictoriaLogs answer is valid and larger than -backend-max-buffered-response-bytes)
// and holds loki_vl_proxy_limit_hits_total to what the client got: a request answered with a limit's text counts
// exactly one answered hit, whichever layer wrote the answer (the error layer, or the step layer answering a failure
// it held); a request served after all counts no answered hit. Each cell is also counted once as a client request. The cells whose limit answer is not counted are listed
// in conformance/registry/limit-sites.json (unrecorded_limit_answers), a list that may only shrink: an unlisted cell
// that does not count its answer fails, and so does a listed cell that now counts it.
//
// conformance: limits-group-d-resolver, operator-configurable-limits, semantics/error-layer-proxy-limit-status
func TestLimitHitsCountedOnEveryRoute(t *testing.T) {
	var file limitSitesFile
	raw, err := os.ReadFile(limitSitesPath)
	if err == nil {
		err = json.Unmarshal(raw, &file)
	}
	if err != nil {
		t.Fatalf("read %s: %v", limitSitesPath, err)
	}
	now := time.Now().Truncate(time.Minute)
	start, end := fmt.Sprint(now.Add(-6*time.Hour).Unix()), fmt.Sprint(now.Unix())
	routes := append(errLayerRoutes(now),
		// A binary expression evaluates each operand as a request of its own: the operand's limit answer and the
		// expression's are one client answer.
		errLayerRoute{name: "query_range_binary", path: "/loki/api/v1/query_range", params: url.Values{
			"query": {`sum(count_over_time({app="api"}[1m])) / sum(count_over_time({app="web"}[1m]))`},
			"start": {start}, "end": {end}, "step": {"60"}}},
		errLayerRoute{name: "query_instant_binary", path: "/loki/api/v1/query", params: url.Values{
			"query": {`sum(count_over_time({app="api"}[5m])) / sum(count_over_time({app="web"}[5m]))`}, "time": {end}}},
	)
	limitAnswers := 0
	for _, rt := range routes {
		switch rt.name {
		case "tail", "rules", "alerts":
			continue // no buffered read: a stream, and the ruler's own answers
		}
		t.Run(rt.name, func(t *testing.T) {
			backend := &errLayerBackend{mode: "oversize"}
			outcome, _ := runErrLayerBackendCell(t, rt, backend)
			hits := limitHitsByOutcome(t, backend.proxy)
			// The client request is counted once downstream, whatever requests the proxy made to itself (a binary
			// expression's operands, the step layer's attempts).
			clientRequests := 0
			for _, n := range outcomeCounts(t, backend.proxy, "downstream") {
				clientRequests += n
			}
			if clientRequests != 1 {
				t.Errorf("one client request counted %d times in loki_vl_proxy_request_outcomes_total", clientRequests)
			}
			listed := slices.Contains(file.UnrecordedLimitAnswers, rt.name)
			t.Logf("status %d, limit answer %v, limit hits %v", outcome.status, isLimitAnswer(outcome), hits)
			if !isLimitAnswer(outcome) {
				if hits["answered"] != 0 {
					t.Fatalf("status %d %.200q is no limit answer, yet %d answered limit hits were counted", outcome.status, outcome.body, hits["answered"])
				}
				if listed {
					t.Fatalf("%s is listed in %s as an unrecorded limit answer, but it answers no limit (status %d); remove it", rt.name, limitSitesPath, outcome.status)
				}
				return
			}
			limitAnswers++
			switch {
			case hits["answered"] == 1 && listed:
				t.Fatalf("%s now counts its limit answer: remove it from unrecorded_limit_answers in %s", rt.name, limitSitesPath)
			case hits["answered"] == 1:
			case listed && hits["answered"] == 0:
				t.Skipf("known unrecorded limit answer (status %d)", outcome.status)
			default:
				t.Fatalf("one request answered with a limit (status %d, %.160q) counted %d answered limit hits, want 1", outcome.status, errLayerText(outcome), hits["answered"])
			}
		})
	}
	if limitAnswers == 0 {
		t.Fatal("no route answered a limit: the gate proves nothing")
	}
}

// The step layer counts the bound behind the failure it held once per request: answered when no coarser step fits
// and the layer answers the held failure after all, a fallback when a coarser step served the request. A floor raise
// reads past no bound for the request and counts nothing.
//
// conformance: limits/range-metric-step-adapt, limits-group-d-resolver
func TestStepLayer_LimitHitsCountedOnce(t *testing.T) {
	const flag = "backend-max-buffered-response-bytes"
	for _, tc := range []struct {
		name               string
		mutate             func(*Config)
		fits               time.Duration
		code               int
		answered, fallback string
	}{
		{"held failure answered", func(c *Config) { c.RangeMetricMaxStep = 300 * time.Millisecond }, time.Hour, http.StatusInternalServerError, "1", "0"},
		{"coarser step served", nil, 400 * time.Millisecond, http.StatusOK, "0", "1"},
		{"floor raise", func(c *Config) {
			c.RangeMetricStepMode = RangeMetricStepModeFloor
			c.RangeMetricMinStep = time.Second
		}, time.Millisecond, http.StatusOK, "0", "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := stepTestProxy(t, tc.mutate)
			stub := &stepStub{p: p, fits: tc.fits}
			rec := httptest.NewRecorder()
			p.rangeStepLayer(stub.serve, stub.serve)(rec, stepRequestFor(stepTestQuery, 50*time.Millisecond, "t"))
			if rec.Code != tc.code {
				t.Fatalf("%d %s", rec.Code, rec.Body.String())
			}
			if got := limitHits(t, p, flag, "answered"); got != tc.answered {
				t.Errorf("answered limit hits %s, want %s", got, tc.answered)
			}
			if got := limitHits(t, p, flag, "fallback"); got != tc.fallback {
				t.Errorf("fallback limit hits %s, want %s", got, tc.fallback)
			}
		})
	}
}
