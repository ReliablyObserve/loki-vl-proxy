package querycorpus_test

import (
	"net/http"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// pipelineErrorFor is Loki's pipeline error text naming series (of the JSON parser's error type).
func pipelineErrorFor(series string) string {
	return "pipeline error: 'JSONParserErr' for series: '" + series + "'.\n" +
		"Use a label filter to intentionally skip this error. (e.g | __error__!=\"JSONParserErr\").\n" +
		"To skip all potential errors you can match empty errors.(e.g __error__=\"\")\n"
}

// TestDifferentialsHoldPipelineErrorsToTheFirstStep holds the comparison every recorded differential makes
// (compareMetric) to the proof of a pipeline error: the series the proxy names is a series of Loki's recorded first
// failing step, and the proxy's complete answer (status, Content-Type, every body byte) is Loki's recorded answer
// naming that series. Loki picks the series at random among those, so the primary's series alone proves nothing: a
// record without its first step holds no pipeline error, a series outside it fails, and so does one changed byte.
//
// conformance: quality/pipeline-error-series-chosen-at-random
func TestDifferentialsHoldPipelineErrorsToTheFirstStep(t *testing.T) {
	const ct = "text/plain; charset=utf-8"
	a := `{__error__="JSONParserErr", __error_details__="Value looks like object, but can't find closing '}' symbol", app="web", method="GET"}`
	b := `{__error__="JSONParserErr", __error_details__="Value looks like object, but can't find closing '}' symbol", app="web"}`
	c := `{__error__="JSONParserErr", __error_details__="Value looks like object, but can't find closing '}' symbol", app="other"}`
	wire := func(series string) *oraclerun.EngineHTTPAnswer {
		return &oraclerun.EngineHTTPAnswer{Status: http.StatusBadRequest, ContentType: ct, Body: pipelineErrorFor(series)}
	}
	run := func(series, body string) metricHandlerRun {
		h := http.Header{}
		h.Set("Content-Type", ct)
		if body == "" {
			body = pipelineErrorFor(series)
		}
		return metricHandlerRun{status: http.StatusBadRequest, body: body, header: h}
	}
	recorded := metricLokiAnswer{
		Status:    http.StatusBadRequest,
		Error:     pipelineErrorFor(a),
		HTTP:      wire(a),
		FirstStep: &metricFirstStep{Step: "1767225600", Series: []string{a, b}, Draws: 128},
		Choices:   []metricLokiChoice{{Kind: choiceErrorSeries, Status: http.StatusBadRequest, Error: pipelineErrorFor(b), HTTP: wire(b)}},
	}
	unproven := recorded
	unproven.FirstStep, unproven.Choices = nil, nil
	for _, tc := range []struct {
		name string
		loki metricLokiAnswer
		run  metricHandlerRun
		want bool
	}{
		{"the primary's series, every byte Loki's", recorded, run(a, ""), true},
		{"another series of the first step, with Loki's answer naming it", recorded, run(b, ""), true},
		{"a series of no first-step sample", recorded, run(c, ""), false},
		{"a first-step series with one byte more", recorded, run(b, pipelineErrorFor(b)+"\n"), false},
		{"the primary's series, recorded without its first step", unproven, run(a, ""), false},
	} {
		d := compareMetric(tc.loki, tc.run)
		if got := len(d.classes) == 0; got != tc.want {
			t.Errorf("%s: accepted %v, want %v (classes %v)", tc.name, got, tc.want, d.classes)
		}
	}
}
