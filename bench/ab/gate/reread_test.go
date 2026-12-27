package gate

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

// controlRecord is the retained evidence of the row that failed run 52132281673 (shard 7): Loki's first read of the
// control's detected_level volume 24h window processed 4,893,067 lines and answered 4,124 points, its second read
// 6,886,505 lines and 5,764 points, equal to both builds at every point where the first was lower.
type controlRecord struct {
	FirstDigest string         `json:"first_digest"`
	Evidence    *Reread        `json:"evidence"`
	Builds      map[string]any `json:"builds"`
	Source      string         `json:"source"`
}

func loadControl(t *testing.T) *controlRecord {
	t.Helper()
	raw, err := os.ReadFile("testdata/reread-control-24h.json")
	if err != nil {
		t.Fatal(err)
	}
	var rec controlRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatal(err)
	}
	return &rec
}

// conformance: quality/perf-smoke-loki-reference-oldest-buckets
func TestReadAgainReplacesTheShard7Row(t *testing.T) {
	rec := loadControl(t)
	got := ReadAgainReplaces(rec.FirstDigest, rec.Evidence)
	if !got.Replace {
		t.Fatalf("the recorded row is not replaced: %s", got.Reason)
	}
	for _, want := range []string{"4893067", "6886505"} {
		if !strings.Contains(got.Reason, want) {
			t.Errorf("reason %q lacks %s", got.Reason, want)
		}
	}
}

// A second read is never used unless every condition holds: each variant of the recorded row changes one thing.
// conformance: quality/perf-smoke-loki-reference-oldest-buckets
func TestReadAgainFailsClosed(t *testing.T) {
	no, one := false, 1
	status500 := 500
	lines := func(n string) json.RawMessage {
		return json.RawMessage(`{"summary":{"totalLinesProcessed":` + n + `}}`)
	}
	cases := []struct {
		name   string
		change func(*Reread, *string)
	}{
		// The proxy is really wrong: the second read, equal to the first on the lines, differs from the builds.
		{"the builds differ from the second read at the lower points", func(e *Reread, _ *string) { e.EqualsBuilds = &no }},
		{"the builds' equality is not reported", func(e *Reread, _ *string) { e.EqualsBuilds = nil }},
		{"the second read is still lower than the builds", func(e *Reread, _ *string) { e.LowerPoints = &one }},
		{"the lower points are not reported", func(e *Reread, _ *string) { e.LowerPoints = nil }},
		{"both reads processed the same lines", func(e *Reread, _ *string) { e.RereadStats = lines("4893067") }},
		{"the first read processed more lines", func(e *Reread, _ *string) { e.RereadStats = lines("1") }},
		{"no statistics on the first read", func(e *Reread, _ *string) { e.FirstStats = nil }},
		{"statistics without a line count", func(e *Reread, _ *string) { e.FirstStats = json.RawMessage(`{"summary":{}}`) }},
		{"a line count that is not a whole number", func(e *Reread, _ *string) { e.RereadStats = lines(`"6886505"`) }},
		{"a negative line count", func(e *Reread, _ *string) { e.FirstStats = lines("-1") }},
		{"a fractional line count", func(e *Reread, _ *string) { e.RereadStats = lines("6886505.5") }},
		{"no statistics on the second read", func(e *Reread, _ *string) { e.RereadStats = nil }},
		{"the second read failed", func(e *Reread, _ *string) { e.Second.Status = &status500 }},
		{"the second read has no status", func(e *Reread, _ *string) { e.Second.Status = nil }},
		{"the second read is incomplete", func(e *Reread, _ *string) { e.Second.Complete = &no }},
		{"the second read says nothing of completeness", func(e *Reread, _ *string) { e.Second.Complete = nil }},
		{"the second read has no digest", func(e *Reread, _ *string) { e.Second.BodySHA256 = "" }},
		{"the second read is the first one", func(e *Reread, first *string) { *first = e.Second.BodySHA256 }},
		{"the first read left no lower point", func(e *Reread, _ *string) { e.Points = 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := loadControl(t)
			first := rec.FirstDigest
			tc.change(rec.Evidence, &first)
			if got := ReadAgainReplaces(first, rec.Evidence); got.Replace || got.Reason == "" {
				t.Fatalf("replaced (%+v), want the first read kept with a reason", got)
			}
		})
	}
	if got := ReadAgainReplaces("x", nil); got.Replace {
		t.Fatal("replaced without evidence")
	}
}

// reread_verdict is the port of perf_matrix.reread_verdict: the golden holds the Python function's answer, as the
// compact JSON the Python adapter reads, for every combination of a missing, equal and different digest with a
// missing, empty, one-kind and two-kind facet list on both sides (144 cases). The Go answer is the same bytes.
// conformance: quality/perf-smoke-loki-reference-oldest-buckets
func TestRereadVerdictIsTheSameBytesAsPython(t *testing.T) {
	raw, err := os.ReadFile("testdata/reread-verdict-golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		In  json.RawMessage `json:"in"`
		Out string          `json:"out"`
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) != 144 {
		t.Fatalf("%d cases, want 144", len(cases))
	}
	for i, c := range cases {
		got, err := Handle(c.In)
		if err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		if string(got) != c.Out {
			t.Fatalf("case %d (%s): got %s, want %s", i, c.In, got, c.Out)
		}
	}
}

// The op "reread_replaces" answers the same as the function.
func TestHandleReadAgainReplaces(t *testing.T) {
	rec := loadControl(t)
	line, err := json.Marshal(map[string]any{"op": "reread_replaces", "first_digest": rec.FirstDigest, "evidence": rec.Evidence})
	if err != nil {
		t.Fatal(err)
	}
	out, err := Handle(line)
	if err != nil {
		t.Fatal(err)
	}
	var got Replacement
	if err := json.Unmarshal(out, &got); err != nil || !got.Replace {
		t.Fatalf("answer %s (%v)", out, err)
	}
}
