package lower

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// durationFailureAnswers are the rows VictoriaLogs v1.49.0 and v1.54.0 select with durationConversionFailure and with
// the plain classification it replaces (a present value outside durationSyntax), over every duration spelling of the
// guard sweep and the spellings VictoriaLogs reads in its own ways. LVP_RUN_ORACLES=1 records them again.
const durationFailureAnswers = "testdata/duration-conversion-failure.jsonl.gz"

// durationFailureSpellings are the sweep's duration spellings and the values whose reading by VictoriaLogs the
// cheap form relies on: numbers, sizes, timestamps and IPv4 addresses VictoriaLogs reads as numbers, units it reads
// and Loki does not (d, w, y, digit separators), spellings Loki reads and VictoriaLogs does not (a plus sign, us, μs,
// a leading zero or dot), zeros, blanks, non-ASCII digits and the end of the range.
func durationFailureSpellings() []string {
	extra := []string{
		"0", "+0", "-0", "00", "0.0", "-0s", "05s", "1.s", ".5s", "5us", "5µs", "5μs", "5ns", "1_0s", "1_000ms", "1d", "1d2h",
		"1w", "1y", "1y5m", "2h1d", "inf", "Inf", "+Inf", "infs", "infinity", "NaN", "nan", "5 ms", " 5s", "5s ", "5s\n",
		"2024-01-01T00:00:00Z", "2024-01-01T00:00:00.5Z", "10.0.0.1", "1KB", "5MB", "1KiB", "1Ki", "5B", "400", "1e3", "0x10",
		"0b101", "1h-1m", "--1h", "-+1h", "1hh", "h", "ms", "s", "1.5.5s", "99999999999999999999h", "1h30m", "1.5h", "5S",
		"5Ms", "5mss", "1e3s", "٥s", "５s", "1h1m1s1ms1us1ns", "-1.5h", "5_s", "5m_", "m5", "s5", "abc", "true", "{}", "[]",
		"9223372036854775807ns", "9223372036854775808ns", "2562047h47m16.854775807s", "2562048h", "-2562048h", "1e19",
		"18446744073709551616", "5.5.5", "1,5s", "1h 1m", "ﬀs",
	}
	return dedupe(append(numericSweepDurations(), extra...))
}

// durationFailureTexts are the two filters on the field d after unpack_json, for VictoriaLogs.
func durationFailureTexts() (cheap, plain string) {
	head := `app:="dc" | unpack_json | filter `
	cheap = head + durationConversionFailure("d").String()
	plain = head + logsql.AllOf{
		logsql.Exclude{Expr: fieldFilter("d", logsql.FieldOpExact, "")},
		logsql.Exclude{Expr: fieldFilter("d", logsql.FieldOpRegexp, durationSyntax)},
	}.String()
	return cheap, plain
}

type durationFailureAnswer struct {
	Version string   `json:"version"`
	Cheap   string   `json:"cheap"`
	Plain   string   `json:"plain"`
	Values  []string `json:"values"`
	// CheapRows and PlainRows are the indexes into Values of the rows each filter selects.
	CheapRows []int `json:"cheap_rows"`
	PlainRows []int `json:"plain_rows"`
}

// durationConversionFailure selects on VictoriaLogs exactly the rows the plain classification selects (a present value
// outside Loki's duration syntax), on every recorded spelling and both VictoriaLogs versions. The equivalence rests on
// how VictoriaLogs reads numbers (the units it reads in a duration, digit separators, no plus sign), so a VictoriaLogs
// release that reads them otherwise fails here and in TestVLCapability_DurationNumberReading (vl/capabilities/vl-duration-number-reading).
//
// conformance: semantics/label-filter-numeric-error-label, vl-duration-number-reading
func TestDurationConversionFailureOnVictoriaLogs(t *testing.T) {
	values := durationFailureSpellings()
	cheap, plain := durationFailureTexts()
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordDurationFailureAnswers(t, values, cheap, plain)
	}
	answers := readDurationFailureAnswers(t)
	if len(answers) != 2 {
		t.Fatalf("%d recorded answers, want one per VictoriaLogs version: LVP_RUN_ORACLES=1 records them again", len(answers))
	}
	for _, a := range answers {
		if a.Cheap != cheap || a.Plain != plain || !slices.Equal(a.Values, values) {
			t.Fatalf("%s: the recorded texts or spellings are not the current ones: LVP_RUN_ORACLES=1 records them again", a.Version)
		}
		if !slices.Equal(a.CheapRows, a.PlainRows) {
			for _, idx := range symmetricDifference(a.CheapRows, a.PlainRows) {
				t.Errorf("%s: %q: the cheap form selects it %v, the plain classification %v", a.Version, values[idx], slices.Contains(a.CheapRows, idx), slices.Contains(a.PlainRows, idx))
			}
		}
		// The plain classification is Loki's syntax: each selected value is one Go's duration parser refuses, and
		// each other present value one it reads, the end of the range aside (a recorded remaining difference).
		syntax := regexp.MustCompile(durationSyntax)
		for idx, v := range values {
			if v == "" {
				continue
			}
			if got, want := slices.Contains(a.PlainRows, idx), !syntax.MatchString(v); got != want {
				t.Errorf("%s: %q: VictoriaLogs selects it %v, durationSyntax says %v", a.Version, v, got, want)
			}
		}
		t.Logf("%s: %d spellings, %d values Loki fails to convert, selected alike by both forms", a.Version, len(values), len(a.PlainRows))
	}
}

func symmetricDifference(a, b []int) []int {
	var out []int
	for _, x := range a {
		if !slices.Contains(b, x) {
			out = append(out, x)
		}
	}
	for _, x := range b {
		if !slices.Contains(a, x) {
			out = append(out, x)
		}
	}
	return out
}

func durationFailureLine(v string) string {
	b, _ := json.Marshal(map[string]string{"d": v})
	return string(b)
}

func recordDurationFailureAnswers(t *testing.T, values []string, cheap, plain string) {
	t.Helper()
	root := filepath.Join("..", "..", "..")
	rows := make([]oraclerun.StoreRow, 0, len(values)+1)
	rowOf := map[string]int{}
	for idx, v := range values {
		line := durationFailureLine(v)
		rows = append(rows, oraclerun.StoreRow{Stream: [][2]string{{"app", "dc"}}, Fields: [][2]string{{"_msg", line}}})
		rowOf[line] = idx
	}
	// A line without the key: never a conversion failure.
	rows = append(rows, oraclerun.StoreRow{Stream: [][2]string{{"app", "dc"}}, Fields: [][2]string{{"_msg", `{"other":"x"}`}}})
	var b strings.Builder
	for _, v := range []string{"v1.49.0", "v1.54.0"} {
		modfile := ""
		if v == "v1.49.0" {
			modfile = "go.v1.49.0.mod"
		}
		got, err := oraclerun.VLStore(filepath.Join(root, "test", "oracle", "vl"), modfile, rows, []string{cheap, plain})
		if err != nil {
			t.Fatal(err)
		}
		a := durationFailureAnswer{Version: v, Cheap: cheap, Plain: plain, Values: values, CheapRows: []int{}, PlainRows: []int{}}
		for j, out := range []*[]int{&a.CheapRows, &a.PlainRows} {
			if got[j].Error != "" {
				t.Fatalf("%s: VictoriaLogs rejects %s: %s", v, []string{cheap, plain}[j], got[j].Error)
			}
			for _, r := range got[j].Rows {
				for _, f := range r {
					if line, ok := strings.CutPrefix(f, "_msg="); ok {
						idx, known := rowOf[line]
						if !known {
							t.Fatalf("%s: VictoriaLogs selects the line without the key: %s", v, line)
						}
						*out = append(*out, idx)
					}
				}
			}
			slices.Sort(*out)
		}
		line, err := json.Marshal(a)
		if err != nil {
			t.Fatal(err)
		}
		b.Write(line)
		b.WriteByte('\n')
	}
	var z bytes.Buffer
	w := gzip.NewWriter(&z)
	_, _ = w.Write([]byte(b.String()))
	_ = w.Close()
	if err := os.WriteFile(durationFailureAnswers, z.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func readDurationFailureAnswers(t *testing.T) []durationFailureAnswer {
	t.Helper()
	f, err := os.Open(durationFailureAnswers)
	if err != nil {
		t.Fatalf("%v: LVP_RUN_ORACLES=1 records the answers", err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	var out []durationFailureAnswer
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var a durationFailureAnswer
		if err := json.Unmarshal([]byte(line), &a); err != nil {
			t.Fatal(err)
		}
		out = append(out, a)
	}
	return out
}

// The duration guard is the conversion failure itself and has no classify pipe; the filter keeps an unflagged row by
// VictoriaLogs' comparison and every flagged row, for each operator.
//
// conformance: semantics/label-filter-numeric-error-label
func TestDurationGuardedTexts(t *testing.T) {
	for _, tc := range []struct{ cmp, want string }{
		{">", `((d:>5000000000) __f:="" OR __f:="2")`},
		{">=", `((d:>=5000000000) __f:="" OR __f:="2")`},
		{"<", `((d:<5000000000) __f:="" OR __f:="2")`},
		{"<=", `((d:<=5000000000) __f:="" OR __f:="2")`},
		{"==", `(((d:>=5000000000 d:<=5000000000) OR d:~"^5s$") __f:="" OR __f:="2")`},
		{"!=", `((d:* -((d:>=5000000000 d:<=5000000000) OR d:~"^5s$")) __f:="" OR __f:="2")`},
	} {
		spellings := ""
		if tc.cmp == "==" || tc.cmp == "!=" {
			spellings = "^5s$"
		}
		guard, filter, failure := durationGuardedTrees("d", "__f", "5000000000", spellings, tc.cmp)
		if got := filter.String(); got != tc.want {
			t.Errorf("%s: filter %s, want %s", tc.cmp, got, tc.want)
		}
		if got, want := guard.String(), durationConversionFailure("d").String(); got != want {
			t.Errorf("%s: guard %s, want %s", tc.cmp, got, want)
		}
		if got := failure.String(); got != `__f:="2"` {
			t.Errorf("%s: failure %s", tc.cmp, got)
		}
	}
	if got, want := DurationConversionFailureFilter(`"a.b"`), durationConversionFailure(`"a.b"`).String(); got != want || DurationSyntax != durationSyntax {
		t.Errorf("the exported text %s, want %s", got, want)
	}
	e := &logql.LabelFilterExpr{Name: "d", Cmp: ">=", Value: "1s", Kind: logql.LabelFilterValueDuration}
	guard, classify, filter, failure := numericGuardedFilters("d", "__f", e)
	if classify.Template != "" {
		t.Errorf("a duration has no classify pipe: %s", classify.String())
	}
	if got, want := guard.String(), `| format if (`+durationConversionFailure("d").String()+`) "2" as __f`; got != want {
		t.Errorf("guard pipe %s, want %s", got, want)
	}
	if got, want := filter.String(), `((d:>=`+strconv.Itoa(1e9)+`) __f:="" OR __f:="2")`; got != want {
		t.Errorf("filter %s, want %s", got, want)
	}
	if got := failure.String(); got != `__f:="2"` {
		t.Errorf("failure %s", got)
	}
}
