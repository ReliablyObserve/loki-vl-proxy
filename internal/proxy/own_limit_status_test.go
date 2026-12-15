package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// -own-limit-status moves the status of a limit only the proxy has, and of
// nothing else: Loki's own limits keep Loki's status, and the text of every
// answer is unchanged.
func TestOwnLimitStatus_FailureStatus(t *testing.T) {
	limits := []struct {
		name string
		err  *lokierr.Error
		loki int
		own  bool
	}{
		{"row limit", lokierr.LimitReached(flagManualRangeMetricRowLimit, 3, nil), 400, true},
		{"binary budget", lokierr.LimitReached(flagBinaryMetricMaxArrays, 0, nil), 400, true},
		{"planning budget", lokierr.PlanTimeExceeded(flagMaxQueryPlanTime, 1, nil), 400, true},
		{"query size", lokierr.QueryTooComplex(true, 1, "-max-query-nesting-depth", nil), 400, true},
		{"Loki's series limit", lokierr.SeriesLimit(500), 400, false},
		{"Loki's query length", lokierr.QueryLength(time.Hour, time.Minute), 400, false},
		{"message size", lokierr.ResponseTooLarge(flagBackendMaxBufferedResponseBytes, 2, 1, nil), 500, false},
	}
	for _, cfg := range []struct {
		name   string
		status int
	}{{"unset", 0}, {"500", 500}, {"422", 422}} {
		p := newGuardTestProxy(t, Config{BackendURL: "http://127.0.0.1:1", ExecutionLimits: ExecutionLimitsConfig{OwnLimitStatus: cfg.status}})
		for _, l := range limits {
			want := l.loki
			if l.own && cfg.status != 0 {
				want = cfg.status
			}
			if got := p.failureStatus(l.err); got != want {
				t.Errorf("-own-limit-status=%d, %s: status %d want %d", cfg.status, l.name, got, want)
			}
		}
	}
}

// Through the error layer on both query routes: the raw-row limit answers the
// operator's status with the class's text, so a gateway that retries a server
// error on Loki does so, and a client reads nothing new.
func TestOwnLimitStatus_RowLimitAnswersConfiguredStatus(t *testing.T) {
	for _, endpoint := range []string{"query_range", "query"} {
		t.Run(endpoint, func(t *testing.T) {
			srv := rowLimitBackend(t, 50, nil)
			p := newFilterPushdownProxy(t, srv.URL)
			p.rangeMetricRowLimit = 3
			p.execLimits.OwnLimitStatus = http.StatusInternalServerError
			rec := rowLimitRequest(p, endpoint, `count_over_time({env="production"} | logfmt [5m])`)
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("status %d, want 500: %s", rec.Code, rec.Body.String())
			}
			if body := readErrorRec(t, rec); body.Error != rowLimitErrorText {
				t.Fatalf("body %q, want %q alone", rec.Body.String(), rowLimitErrorText)
			}
			if got := rec.Header().Get(OwnLimitHeader); got != "true" {
				t.Fatalf("%s: %q, want %q", OwnLimitHeader, got, "true")
			}
		})
	}
}

// Every answer refused by a limit only the proxy has carries
// X-Loki-VL-Own-Limit: true, whatever -own-limit-status is, so a gateway can
// recognise it with the status left as Loki's; the value never names the flag;
// an answer refused by one of Loki's limits or by an ordinary failure carries
// none.
func TestOwnLimitStatus_HeaderIsTrue(t *testing.T) {
	for _, cfg := range []struct {
		name   string
		status int
	}{{"unset", 0}, {"500", 500}} {
		p := newGuardTestProxy(t, Config{BackendURL: "http://127.0.0.1:1", ExecutionLimits: ExecutionLimitsConfig{OwnLimitStatus: cfg.status}})
		for _, tc := range []struct {
			name string
			err  *lokierr.Error
			want string
		}{
			{"row limit", lokierr.LimitReached(flagManualRangeMetricRowLimit, 3, nil), "true"},
			{"binary budget", lokierr.LimitReached(flagBinaryMetricMaxArrays, 0, nil), "true"},
			{"multi-tenant fan-out", lokierr.LimitReached(flagMultiTenantMaxFanout, 64, nil), "true"},
			{"planning budget", lokierr.PlanTimeExceeded(flagMaxQueryPlanTime, 1, nil), "true"},
			{"query size", lokierr.QueryTooComplex(false, 1, "-max-query-ast-nodes", nil), "true"},
			{"Loki's series limit", lokierr.SeriesLimit(500), ""},
			{"Loki's query length", lokierr.QueryLength(time.Hour, time.Minute), ""},
			{"Loki's lookback", lokierr.Lookback(time.Hour), ""},
			{"message size", lokierr.ResponseTooLarge(flagBackendMaxBufferedResponseBytes, 2, 1, nil), ""},
			{"a failed backend call", lokierr.BackendFailed(nil), ""},
			{"a parameter error", lokierr.StepNotPositive(), ""},
		} {
			rec := httptest.NewRecorder()
			p.fail(rec, requestOnRoute("query_range", "/loki/api/v1/query_range", context.Background()), tc.err)
			if got := rec.Header().Get(OwnLimitHeader); got != tc.want {
				t.Errorf("-own-limit-status=%d, %s: %s=%q want %q (status %d)", cfg.status, tc.name, OwnLimitHeader, got, tc.want, rec.Code)
			}
		}
	}
}

// Through the adaptive step layer: a range metric request the row limit refuses
// at every step it tries is answered with the operator's status and the header,
// as the error layer answered the first attempt (the held failure is flushed
// with its headers).
func TestOwnLimitStatus_StepLayerAnswersTheHeldFailureWithStatusAndHeader(t *testing.T) {
	for _, cfg := range []struct {
		name   string
		status int
		want   int
	}{{"unset", 0, http.StatusBadRequest}, {"500", 500, http.StatusInternalServerError}} {
		t.Run(cfg.name, func(t *testing.T) {
			p := stepTestProxy(t, func(c *Config) { c.ExecutionLimits.OwnLimitStatus = cfg.status })
			rowLimit := func(int) error { return lokierr.LimitReached(flagManualRangeMetricRowLimit, 3, nil) }
			stub := &stepStub{p: p, fits: 24 * time.Hour, failWith: rowLimit}
			effective := &stepStub{p: p, fits: 24 * time.Hour, failWith: rowLimit}
			h := p.rangeStepLayer(stub.serve, effective.serve)
			rec := httptest.NewRecorder()
			h(rec, stepRequestFor(stepTestQuery, 50*time.Millisecond, "t"))
			if rec.Code != cfg.want {
				t.Fatalf("status %d, want %d: %s", rec.Code, cfg.want, rec.Body.String())
			}
			if got := rec.Header().Get(OwnLimitHeader); got != "true" {
				t.Fatalf("%s=%q, want %q", OwnLimitHeader, got, "true")
			}
			if body := readErrorRec(t, rec); body.Error != rowLimitErrorText {
				t.Fatalf("body %q, want %q", rec.Body.String(), rowLimitErrorText)
			}
			if len(effective.seen()) == 0 {
				t.Fatalf("no coarser step was tried: %v", stub.seen())
			}
		})
	}
}
