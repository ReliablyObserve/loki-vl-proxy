package querycorpus_test

import (
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// nfProbeValues are label values written in every spelling a numeric comparison may meet.
var nfProbeValues = []string{
	"500", "499", "501", "500.0", "5e2", "5E2", "+500", "-500", ".5e3", "500.", "0500", "5_00", "5_0_0",
	"0x1F4p0", "0x1.f4p8", "0x1F4", "0X1F4P0", "1KB", "1kb", "1Ki", "1h", "500ms", "5s", "1d", "1w", "1y",
	"inf", "+Inf", "-inf", "Infinity", "-Infinity", "nan", "NaN", " 500", "500 ", "\t500", "1,000", "1e309",
	"-1e309", "-0", "0", "１２３", "500abc", "abc", "0b1", "0o7", "1e", "e5", "--5", "5-", "1.5.5", "600",
	"1e3", "1E+3", "9999999999999999999999", "0.0000001", "1_000.5", "_500", "500_", "0x_1F4p0", "+.5e3",
}

// TestNumericRangeSyntaxProbe prints, for every value of nfProbeValues, what Go's float parsing (Loki's conversion)
// reads and what VictoriaLogs' range filters keep, alone and guarded by Loki's syntax. LVP_NUMERIC_PROBE=1 runs it.
func TestNumericRangeSyntaxProbe(t *testing.T) {
	if os.Getenv("LVP_NUMERIC_PROBE") != "1" {
		t.Skip("a probe: LVP_NUMERIC_PROBE=1 runs it")
	}
	rows := make([]oraclerun.StoreRow, 0, len(nfProbeValues)+1)
	for i, v := range nfProbeValues {
		rows = append(rows, oraclerun.StoreRow{Stream: [][2]string{{"app", "p"}}, Fields: [][2]string{{"id", strconv.Itoa(i)}, {"x", v}, {"_msg", "m"}}})
	}
	rows = append(rows, oraclerun.StoreRow{Stream: [][2]string{{"app", "p"}}, Fields: [][2]string{{"id", "missing"}, {"_msg", "m"}}})
	queries := []string{
		`app:="p" x:>=500`,
		`app:="p" x:<500`,
		`app:="p" x:>=500 x:~` + strconv.Quote(nfSyntax),
		`app:="p" x:<500 x:~` + strconv.Quote(nfSyntax),
		`app:="p" x:* -x:~` + strconv.Quote(nfErrorFree),
		`app:="p" x:range(-inf, inf)`,
	}
	for _, prof := range diffProfiles() {
		answers, err := oraclerun.VLStore(filepath.Join("..", "..", "test", "oracle", "vl"), prof.modfile, rows, queries)
		if err != nil {
			t.Fatal(err)
		}
		kept := make([]map[string]bool, len(queries))
		for qi, a := range answers {
			if a.Error != "" {
				t.Logf("%s %s: %s", prof.version, queries[qi], a.Error)
			}
			kept[qi] = map[string]bool{}
			for _, r := range a.Rows {
				for _, f := range r {
					if strings.HasPrefix(f, "id=") {
						kept[qi][strings.TrimPrefix(f, "id=")] = true
					}
				}
			}
		}
		var diffs []string
		for i, v := range nfProbeValues {
			id := strconv.Itoa(i)
			f, perr := strconv.ParseFloat(v, 64)
			goOK := perr == nil
			// Loki keeps a row a numeric filter cannot read (with __error__); it keeps a read value that passes.
			wantGE, wantLT := goOK && f >= 500, goOK && f < 500
			if goOK && math.IsNaN(f) {
				wantGE, wantLT = false, false
			}
			line := []string{"%q go=" + strconv.FormatBool(goOK)}
			mark := func(name string, got, want bool) {
				s := name + "=" + strconv.FormatBool(got)
				if got != want {
					s += "(want " + strconv.FormatBool(want) + ")"
					diffs = append(diffs, prof.version+" "+strconv.Quote(v)+" "+name)
				}
				line = append(line, s)
			}
			line = append(line, "vl>=:"+strconv.FormatBool(kept[0][id]), "vl<:"+strconv.FormatBool(kept[1][id]), "vlnum:"+strconv.FormatBool(kept[5][id]))
			mark("guarded>=", kept[2][id], wantGE)
			mark("guarded<", kept[3][id], wantLT)
			mark("error", kept[4][id], !goOK)
			t.Logf("%s "+strings.Join(line, " "), prof.version, v)
		}
		t.Logf("%s: %d differences of the guarded forms from Go's reading: %v", prof.version, len(diffs), diffs)
	}
}
