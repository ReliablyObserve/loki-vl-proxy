package main

import (
	"bytes"
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/bench/ab/gate"
)

// The request the Python adapter sends for the LI6 24h row of the owner's report (base 24 ms, PR 72 ms, Loki 5 ms).
const li6 = `{"summary":{"set":"logfmt-identity","profile":"loki-defaults","baseline":"base","candidate":"pr","reference":"loki",
"rows":[{"shape":"LI6 sum by a parsed key, logfmt --strict","range":"24h","cold":{"base":0.024,"pr":0.072,"loki":0.005},
"p50":{"base":0.024,"pr":0.072,"loki":0.005},"status":{"base":"200","pr":"200","loki":"200"}}]},
"others":[],"baseline":[],"bounds":null,"first_ask":{},"noise":0.3,"min_delta":0.1,"over_base":"B"}`

// conformance: quality/perf-gate-over-base-go, ab-over-base-gate
func TestRunFailsTheLI6Row(t *testing.T) {
	kinds := func(req string) []string {
		var out bytes.Buffer
		if err := run(strings.NewReader(req), &out); err != nil {
			t.Fatal(err)
		}
		var got []gate.Finding
		if err := json.Unmarshal(out.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		var ks []string
		for _, f := range got {
			ks = append(ks, f.Mode+":"+f.Kind)
		}
		return ks
	}
	// The first measurement only asks for the re-measure.
	if got := strings.Join(kinds(li6), " "); got != "cold:over_base_pending warm:over_base_pending" {
		t.Fatalf("first measurement: %s", got)
	}
	// After the confirm pass (warm) and the flushed cold samples (cold) it fails.
	settled := strings.Replace(li6, `"range":"24h",`, `"range":"24h","confirmed":true,"cold_samples":{"base":[0.024,0.03]},`, 1)
	if got := strings.Join(kinds(settled), " "); got != "cold:worsened warm:worsened" {
		t.Fatalf("settled: %s", got)
	}
	// The legacy gate called the row known (24 -> 72 ms is under its 100 ms floor).
	off := strings.Replace(settled, `"over_base":"B"`, `"over_base":""`, 1)
	if got := strings.Join(kinds(off), " "); got != "cold:known warm:known" {
		t.Fatalf("rule off: %s", got)
	}
}

func TestRunRejectsBadInput(t *testing.T) {
	if err := run(strings.NewReader("{"), &bytes.Buffer{}); err == nil {
		t.Fatal("malformed JSON accepted")
	}
}

// The Python adapter's default variant is the Go one.
func TestAdapterDefaultVariantMatches(t *testing.T) {
	src, err := os.ReadFile("../../ab/over2x.py")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^OVER_BASE_VARIANT = "(\w+)"`).FindSubmatch(src)
	if m == nil || string(m[1]) != gate.OverBaseVariant {
		t.Fatalf("over2x.py OVER_BASE_VARIANT = %q, gate.OverBaseVariant = %q", m, gate.OverBaseVariant)
	}
}

// TestServeAnswersOneLinePerRequest pins the process the adapter keeps open for a run: one answer line per input
// line, a bad line answered with an error line and the loop going on, the same findings as a single run.
// conformance: quality/perf-gate-over-base-go, ab-over-base-gate
func TestServeAnswersOneLinePerRequest(t *testing.T) {
	good := `{"summary":{"set":"s","baseline":"base","candidate":"pr","reference":"loki","rows":[]},"baseline":[],"noise":0.3,"min_delta":0.1}`
	var out bytes.Buffer
	if err := serve(strings.NewReader(good+"\nnot json\n"+good+"\n"), &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 || !strings.Contains(lines[1], `"error"`) || lines[0] != lines[2] {
		t.Fatalf("lines %q", lines)
	}
	var single bytes.Buffer
	if err := run(strings.NewReader(good), &single); err != nil || strings.TrimSpace(single.String()) != lines[0] {
		t.Fatalf("single %q vs serve %q (%v)", single.String(), lines[0], err)
	}
}
