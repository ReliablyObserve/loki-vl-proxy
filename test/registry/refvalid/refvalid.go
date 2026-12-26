// Package refvalid decides whether a Loki read of the A/B harness counts as an answer or as an unavailable
// reference (bench/ab/perf_matrix.py, bench/ab/report.py reference_failure). A reference that is unavailable is
// replaced by the stitched answer: the same window asked in pieces.
//
// A whole request that failed (status 0: its request timed out, or the server closed it without an answer) is
// unavailable, as the Python function decided. One more form is unavailable here: a query_range read that was
// answered with status 200 after running for at least Loki's query timeout. Loki cancels the querier work of such a
// read at its deadline and still answers 200, with holes and wrong sums, so the answer is not Loki's.
package refvalid

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
)

const (
	// Timeout is the failure reason of a timed-out whole request, or of a slow 200 read.
	Timeout = "loki_timeout"
	// Disconnected is the failure reason of a request the server closed without an answer.
	Disconnected = "loki_disconnected"

	disconnectedSignature = "ERR Remote end closed connection without response"
	// QueryRange names the read the slow-answer rule applies to.
	QueryRange = "query_range"
)

// Failure is the reason the row of a Loki request makes the reference unavailable, or "" for none. row is a decoded
// JSON value (json.Number for numbers). endpoint names the request ("query_range" or another), and queryTimeout is
// Loki's query timeout in seconds, 0 or less to leave the slow-answer rule off (the rule of the Python function).
func Failure(row any, endpoint string, queryTimeout float64) string {
	m, ok := row.(map[string]any)
	if !ok {
		return ""
	}
	status, haveStatus := m["status"]
	if haveStatus && equalsNumber(status, 200) {
		if endpoint == QueryRange && queryTimeout > 0 {
			if seconds, ok := number(m["seconds"]); ok && seconds >= queryTimeout {
				return Timeout
			}
		}
		return ""
	}
	if !haveStatus || !equalsNumber(status, 0) {
		return ""
	}
	signature := pyStr(m["signature"])
	if strings.Contains(signature, "timed out") {
		return Timeout
	}
	if signature == disconnectedSignature {
		return Disconnected
	}
	return ""
}

// number reads a JSON number (not a bool, as Python's isinstance check below the rule does not count one).
func number(v any) (float64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := n.Float64()
	if err != nil || math.IsNaN(f) {
		return 0, false
	}
	return f, true
}

// equalsNumber is Python's `v == want` for a JSON value: numbers by value, and a bool as 0 or 1.
func equalsNumber(v any, want float64) bool {
	switch x := v.(type) {
	case json.Number:
		f, ok := number(x)
		return ok && f == want
	case bool:
		if x {
			return want == 1
		}
		return want == 0
	}
	return false
}

// pyStr is Python's str(v or ""): a falsy value is "", a string is itself, a number its Python spelling.
func pyStr(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case bool:
		if x {
			return "True"
		}
		return ""
	case json.Number:
		if f, ok := number(x); ok && f == 0 {
			return ""
		}
		if _, err := strconv.ParseInt(string(x), 10, 64); err == nil {
			return string(x)
		}
	}
	return "\x00unsupported"
}
