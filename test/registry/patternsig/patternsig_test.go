package patternsig

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The fingerprints the harness's Python took of recorded /patterns answers, byte for byte: the port answers the
// same text for every one of them.
func TestFingerprintEqualsThePythonOfRecordedAnswers(t *testing.T) {
	raw, err := os.ReadFile("testdata/python_signatures.json")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if len(want) == 0 {
		t.Fatal("no recorded answer")
	}
	for name, sig := range want {
		f, err := os.Open(filepath.Join("testdata", name))
		if err != nil {
			t.Fatal(err)
		}
		zr, err := gzip.NewReader(f)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(zr)
		f.Close()
		var env struct {
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(body, &env); err != nil {
			t.Fatal(err)
		}
		got, err := Fingerprint(env.Data, 0)
		if err != nil || got != sig {
			t.Fatalf("%s: Go %q (%v), Python %q", name, got, err, sig)
		}
	}
}

func TestEdgeCutLeavesOutTheStartOfTheRetention(t *testing.T) {
	end := int64(1_800_000_000)
	cut := EdgeCut(end, LokiRetainFor, LokiMaxChunkAge, 86)
	if want := end - 3*3600 + 3600 + 86; cut != want {
		t.Fatalf("cut %d, want %d", cut, want)
	}
	data := []byte(`[{"pattern":"a","samples":[[` + itoa(cut-1) + `,5],[` + itoa(cut) + `,20],[` + itoa(cut+86) + `,"30"]]}]`)
	if got, _ := Fingerprint(data, cut); got != "patterns lines=50 steps=2" {
		t.Fatalf("fingerprint %q: samples before the edge must not count", got)
	}
	if got, _ := Fingerprint(data, 0); got != "patterns lines=55 steps=3" {
		t.Fatalf("uncut fingerprint %q", got)
	}
	// A pattern with fewer than MinLines lines after the edge may be in Loki's answer or not (the lines before the
	// edge decide it): it is left out when the edge is cut, and kept without a cut.
	few := []byte(`[{"pattern":"b","samples":[[` + itoa(cut-1) + `,25],[` + itoa(cut) + `,4]]}]`)
	if got, _ := Fingerprint(few, cut); got != "patterns lines=0 steps=0" {
		t.Fatalf("a pattern under %d lines after the edge counted: %q", MinLines, got)
	}
	if got, _ := Fingerprint(few, 0); got != "patterns lines=29 steps=2" {
		t.Fatalf("uncut fingerprint %q", got)
	}
}

// The edge follows the retention and the chunk age it is given, not fixed numbers.
func TestEdgeCutFollowsTheModel(t *testing.T) {
	end := int64(1_800_000_000)
	if a, b := EdgeCut(end, 3*time.Hour, time.Hour, 10), EdgeCut(end, 48*time.Hour, 2*time.Hour, 10); a == b || b != end-48*3600+7200+10 {
		t.Fatalf("edge %d and %d", a, b)
	}
}

func itoa(v int64) string { b, _ := json.Marshal(v); return string(b) }
