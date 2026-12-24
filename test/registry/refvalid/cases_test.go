package refvalid

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"strconv"
)

// Case is one row of a Loki request, decided as the script's reference_failure decided it and as the Go form does.
type Case struct {
	Name     string          `json:"name"`
	Row      json.RawMessage `json:"row"`
	Endpoint string          `json:"endpoint"`
	// Timeout is the Loki query timeout the case runs the new rule with (0: off, the script's rule).
	Timeout float64 `json:"timeout"`
	// Want is set for the one intended difference: what the Go form answers where the script answered "".
	Want string `json:"want,omitempty"`
}

func raw(s string) json.RawMessage { return json.RawMessage(s) }

func handCases() []Case {
	var out []Case
	add := func(name, row string, timeout float64) {
		out = append(out, Case{Name: name, Row: raw(row), Endpoint: QueryRange, Timeout: timeout})
	}
	// Behaviour that does not change: a whole request that failed, and answers faster than the timeout.
	add("timed-out", `{"status": 0, "seconds": 180.0, "signature": "ERR timed out"}`, 60)
	add("timed-out-inside-text", `{"status": 0, "signature": "ERR The read operation timed out"}`, 60)
	add("disconnected", `{"status": 0, "seconds": 3.1, "signature": "ERR Remote end closed connection without response"}`, 60)
	add("disconnected-suffix", `{"status": 0, "signature": "ERR Remote end closed connection without response."}`, 60)
	add("refused", `{"status": 0, "signature": "ERR Connection refused"}`, 60)
	add("status-zero-no-signature", `{"status": 0}`, 60)
	add("status-zero-null-signature", `{"status": 0, "signature": null}`, 60)
	add("status-float-zero", `{"status": 0.0, "signature": "ERR timed out"}`, 60)
	add("status-false", `{"status": false, "signature": "ERR timed out"}`, 60)
	add("status-string-zero", `{"status": "0", "signature": "ERR timed out"}`, 60)
	add("status-null", `{"status": null, "signature": "ERR timed out"}`, 60)
	add("no-status", `{"signature": "ERR timed out"}`, 60)
	add("fast-200", `{"status": 200, "seconds": 12.5, "signature": "series=4 points=100"}`, 60)
	add("200-just-under", `{"status": 200, "seconds": 59.999, "signature": "series=4 points=100"}`, 60)
	add("400-slow", `{"status": 400, "seconds": 90.0, "signature": "ERR bad"}`, 60)
	add("500-slow", `{"status": 500, "seconds": 90.0, "signature": "ERR bad"}`, 60)
	add("502", `{"status": 502, "seconds": 90.0}`, 60)
	add("200-string", `{"status": "200", "seconds": 90.0}`, 60)
	add("200-no-seconds", `{"status": 200}`, 60)
	add("200-null-seconds", `{"status": 200, "seconds": null}`, 60)
	add("200-string-seconds", `{"status": 200, "seconds": "90"}`, 60)
	add("200-bool-seconds", `{"status": 200, "seconds": true}`, 60)
	add("not-a-dict-null", `null`, 60)
	add("not-a-dict-list", `[0]`, 60)
	add("not-a-dict-string", `"timed out"`, 60)
	add("not-a-dict-number", `0`, 60)
	// A slow 200 with the rule off is what the script answered.
	add("slow-200-rule-off", `{"status": 200, "seconds": 79.0, "signature": "series=36 points=19678"}`, 0)
	// A read that is not a query_range read keeps its answer, slow or not.
	out = append(out, Case{Name: "slow-200-instant", Row: raw(`{"status": 200, "seconds": 79.0}`), Endpoint: "query", Timeout: 60})
	out = append(out, Case{Name: "slow-200-no-endpoint", Row: raw(`{"status": 200, "seconds": 79.0}`), Timeout: 60})
	out = append(out, Case{Name: "timed-out-instant", Row: raw(`{"status": 0, "signature": "ERR timed out"}`), Endpoint: "query", Timeout: 60})
	// The one intended difference: a query_range read answered after the query timeout is no reference.
	for _, c := range []struct {
		name, row string
		timeout   float64
	}{
		{"ci-artifact-f1-loki-79s", `{"status": 200, "seconds": 79.0, "signature": "series=36 points=19678"}`, 60},
		{"exactly-the-timeout", `{"status": 200, "seconds": 60.0, "signature": "series=4 points=100"}`, 60},
		{"integer-seconds", `{"status": 200, "seconds": 61}`, 60},
		{"longer-configured-timeout", `{"status": 200, "seconds": 301.2}`, 300},
		{"shorter-configured-timeout", `{"status": 200, "seconds": 31.0}`, 30},
		{"float-status", `{"status": 200.0, "seconds": 80}`, 60},
	} {
		out = append(out, Case{Name: c.name, Row: raw(c.row), Endpoint: QueryRange, Timeout: c.timeout, Want: Timeout})
	}
	// Slower than the timeout and a 200, but the configured timeout is longer: unchanged.
	add("slow-200-longer-timeout", `{"status": 200, "seconds": 79.0}`, 300)
	return out
}

// randomCases are generated rows: the status, signature and seconds fields take the values rows and hostile rows
// take, so the two forms are compared where hand cases do not reach.
func randomCases(n int) []Case {
	rng := rand.New(rand.NewSource(20261224))
	statuses := []string{`0`, `0`, `0`, `0.0`, `false`, `"0"`, `null`, `200`, `200`, `200`, `200.0`, `400`, `422`, `500`, `502`, `true`, `1`}
	signatures := []string{`"ERR timed out"`, `"ERR The read operation timed out"`, `"ERR Remote end closed connection without response"`,
		`"ERR Remote end closed connection without response "`, `"ERR Connection refused"`, `""`, `null`, `0`, `7`, `true`, `false`,
		`"series=4 points=100"`, `"TIMED OUT"`, `"timed"`}
	seconds := []string{`0.4`, `12.0`, `59.9`, `60`, `60.0`, `60.001`, `79.0`, `180`, `null`, `"90"`, `false`, `true`, `299.99`, `300`}
	endpoints := []string{QueryRange, QueryRange, QueryRange, "query", ""}
	timeouts := []float64{60, 60, 60, 300, 30, 0}
	pick := func(xs []string) string { return xs[rng.Intn(len(xs))] }
	var out []Case
	for i := range n {
		row := "{"
		sep := ""
		picked := map[string]string{}
		for _, f := range []struct {
			key  string
			vals []string
		}{{"status", statuses}, {"signature", signatures}, {"seconds", seconds}} {
			if rng.Intn(12) == 0 {
				continue
			}
			picked[f.key] = pick(f.vals)
			row += sep + fmt.Sprintf("%q: %s", f.key, picked[f.key])
			sep = ", "
		}
		row += "}"
		c := Case{Name: fmt.Sprintf("random-%03d", i), Row: raw(row), Endpoint: endpoints[rng.Intn(len(endpoints))],
			Timeout: timeouts[rng.Intn(len(timeouts))]}
		// The intended difference, stated from the picked values: a 200 whose seconds are a number at or over the timeout.
		secs, err := strconv.ParseFloat(picked["seconds"], 64)
		if (picked["status"] == "200" || picked["status"] == "200.0") && err == nil && c.Endpoint == QueryRange && c.Timeout > 0 && secs >= c.Timeout {
			c.Want = Timeout
		}
		out = append(out, c)
	}
	return out
}
