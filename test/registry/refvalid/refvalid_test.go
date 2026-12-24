package refvalid

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const referencePath = "testdata/reference.json.gz"

// The script's answers are committed (testdata/reference.json.gz): for every case, what report.reference_failure
// answered. Python runs only when recording:
//
//	LVP_REFVALID_REFERENCE=<directory holding the old bench/ab> go test ./test/registry/refvalid -run '^TestRecord$'
//
// The directory must hold report.py as it was before the slow-answer rule (the commit before this package).
var recording = os.Getenv("LVP_REFVALID_REFERENCE")

const driver = `
import json, sys
sys.path.insert(0, sys.argv[1])
import report
cases = json.load(open(sys.argv[2]))
json.dump([report.reference_failure(c["row"]) or "" for c in cases], sys.stdout)
`

type reference struct {
	Cases   []Case   `json:"cases"`
	Answers []string `json:"answers"`
}

func allCases() []Case { return append(handCases(), randomCases(400)...) }

func TestRecord(t *testing.T) {
	if recording == "" {
		t.Skip("records the script's answers; set LVP_REFVALID_REFERENCE to the directory holding the old bench/ab")
	}
	cases := allCases()
	dir := t.TempDir()
	in := filepath.Join(dir, "cases.json")
	rows := make([]map[string]json.RawMessage, len(cases))
	for i, c := range cases {
		rows[i] = map[string]json.RawMessage{"row": c.Row}
	}
	data, _ := json.Marshal(rows)
	if err := os.WriteFile(in, data, 0o644); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "driver.py")
	if err := os.WriteFile(script, []byte(driver), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("python3", "-I", script, recording, in)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		t.Fatalf("%v\n%s", err, errb.String())
	}
	var answers []string
	if err := json.Unmarshal(out.Bytes(), &answers); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	enc := json.NewEncoder(zw)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(reference{Cases: cases, Answers: answers})
	_ = zw.Close()
	if err := os.MkdirAll(filepath.Dir(referencePath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(referencePath, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func readReference(t *testing.T) reference {
	t.Helper()
	f, err := os.Open(referencePath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var ref reference
	if err := json.NewDecoder(zr).Decode(&ref); err != nil {
		t.Fatal(err)
	}
	return ref
}

func decode(t *testing.T, row json.RawMessage) any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(row))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

// The Go form with the new rule off answers what the script answered on every recorded case, and with it on
// answers the same everywhere but the one intended difference, which every case that has it names.
// conformance: quality/ab-reference-slow-read-go, ab-reference-slow-read
func TestMatchesTheScriptsRecordedAnswers(t *testing.T) {
	ref := readReference(t)
	if len(ref.Cases) < 400 || len(ref.Cases) != len(ref.Answers) {
		t.Fatalf("reference holds %d cases and %d answers", len(ref.Cases), len(ref.Answers))
	}
	counts := map[string]int{}
	for i, c := range ref.Cases {
		row := decode(t, c.Row)
		old := ref.Answers[i]
		if got := Failure(row, c.Endpoint, 0); got != old {
			t.Errorf("%s: rule off: got %q, the script answered %q", c.Name, got, old)
		}
		got := Failure(row, c.Endpoint, c.Timeout)
		switch {
		case c.Want != "":
			if old != "" || got != c.Want {
				t.Errorf("%s: intended difference: got %q (script %q), want %q after \"\"", c.Name, got, old, c.Want)
			}
			counts["intended"]++
		case got != old:
			t.Errorf("%s: got %q, the script answered %q: an unintended difference", c.Name, got, old)
		default:
			counts["equal:"+old]++
		}
		if c.Want == "" && c.Timeout > 0 && got != old {
			t.Errorf("%s: differs without being named", c.Name)
		}
	}
	if counts["equal:loki_timeout"] == 0 || counts["equal:loki_disconnected"] == 0 || counts["equal:"] == 0 || counts["intended"] < 20 {
		t.Fatalf("the cases do not cover every outcome: %v", counts)
	}
	t.Logf("%d cases: %v", len(ref.Cases), counts)
}

// A random case that meets the new rule must be named as an intended difference by the generator's own expectation,
// so a rule that grew would not pass as equal.
func TestTheRuleFiresOnlyOnASlowQueryRange200(t *testing.T) {
	ref := readReference(t)
	for _, c := range ref.Cases {
		row, _ := decode(t, c.Row).(map[string]any)
		fires := Failure(decode(t, c.Row), c.Endpoint, c.Timeout) != Failure(decode(t, c.Row), c.Endpoint, 0)
		status, _ := row["status"].(json.Number)
		seconds, ok := row["seconds"].(json.Number)
		secs, _ := seconds.Float64()
		want := ok && (status.String() == "200" || status.String() == "200.0") && c.Endpoint == QueryRange && c.Timeout > 0 && secs >= c.Timeout
		if fires != want {
			t.Errorf("%s: rule fires %v, a slow query_range 200 is %v", c.Name, fires, want)
		}
	}
}

func TestCommandAnswersOverJSON(t *testing.T) {
	in := `{"timeout": 60, "rows": [
	  {"row": {"status": 200, "seconds": 79.0}, "endpoint": "query_range"},
	  {"row": {"status": 200, "seconds": 12.0}, "endpoint": "query_range"},
	  {"row": {"status": 0, "signature": "ERR timed out"}, "endpoint": "query_range"},
	  {"row": {"status": 0, "signature": "ERR Remote end closed connection without response"}, "endpoint": "query_range"},
	  {"row": {"status": 200, "seconds": 79.0}, "endpoint": "query"}]}`
	var out bytes.Buffer
	if rc := Run(strings.NewReader(in), &out); rc != 0 {
		t.Fatalf("exit %d: %s", rc, out.String())
	}
	var got struct {
		OK       bool     `json:"ok"`
		Failures []string `json:"failures"`
	}
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if want := []string{"loki_timeout", "", "loki_timeout", "loki_disconnected", ""}; !got.OK || strings.Join(got.Failures, ",") != strings.Join(want, ",") {
		t.Fatalf("got %s, want %v", out.String(), want)
	}
	out.Reset()
	if rc := Run(strings.NewReader("{"), &out); rc != 2 {
		t.Fatalf("a bad request exits %d, want 2", rc)
	}
}

func BenchmarkFailure(b *testing.B) {
	row := decode(&testing.T{}, raw(`{"status": 200, "seconds": 79.0, "signature": "series=36 points=19678"}`))
	for range b.N {
		_ = Failure(row, QueryRange, 60)
	}
}
