package querycorpus_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// TestNumericEncodingProbe prints how VictoriaLogs' filters a numeric comparison would use answer on each way it
// stores a field: an all-integer block, a float block, a low-cardinality block, a mixed string block and a stream
// label. LVP_NUMERIC_PROBE=1 runs it.
func TestNumericEncodingProbe(t *testing.T) {
	if os.Getenv("LVP_NUMERIC_PROBE") != "1" {
		t.Skip("a probe: LVP_NUMERIC_PROBE=1 runs it")
	}
	var rows []oraclerun.StoreRow
	add := func(stream string, values ...string) {
		for _, v := range values {
			rows = append(rows, oraclerun.StoreRow{Stream: [][2]string{{"app", stream}}, Fields: [][2]string{{"x", v}, {"_msg", "m"}}})
		}
	}
	var ints, floats []string
	for i := 0; i < 200; i++ {
		ints = append(ints, strconv.Itoa(200+i*2))
		floats = append(floats, strconv.FormatFloat(float64(i)*2.5+0.25, 'f', -1, 64))
	}
	add("ints", ints...)
	add("floats", floats...)
	var dict []string
	for i := 0; i < 200; i++ {
		dict = append(dict, []string{"200", "500", "503"}[i%3])
	}
	add("dict", dict...)
	add("mixed", append(append([]string{}, ints[:100]...), "1KB", "abc", "0x1F4")...)
	for _, v := range []string{"500", "200", "1KB"} {
		rows = append(rows, oraclerun.StoreRow{Stream: [][2]string{{"app", "label"}, {"x", v}}, Fields: [][2]string{{"_msg", "m"}}})
	}
	syn, errFree := strconv.Quote(nfSyntax), strconv.Quote(nfErrorFree)
	filters := []string{
		`x:*`,
		`x:>=500`,
		`x:range(-inf, inf)`,
		`x:~` + syn,
		`-x:~` + errFree,
		`x:>=500 x:~` + syn,
		`(x:>=500 x:~` + syn + `) OR x:* -x:~` + errFree,
		`x:* -x:range(-inf, inf) -x:~` + errFree,
	}
	streams := []string{"ints", "floats", "dict", "mixed", "label"}
	var queries []string
	pipe := os.Getenv("LVP_NUMERIC_PROBE_PIPE") == "1"
	for _, s := range streams {
		for _, f := range filters {
			if pipe {
				// After a pipe: the filter reads the block's results, as a filter behind a parser or a format does.
				queries = append(queries, `app:="`+s+`" | format "1" as __y | filter (`+f+`) | stats count() as n`)
			} else {
				queries = append(queries, `app:="`+s+`" (`+f+`) | stats count() as n`)
			}
		}
	}
	for _, prof := range diffProfiles() {
		answers, err := oraclerun.VLStore(filepath.Join("..", "..", "test", "oracle", "vl"), prof.modfile, rows, queries)
		if err != nil {
			t.Fatal(err)
		}
		for si, s := range streams {
			var line []string
			for fi := range filters {
				a := answers[si*len(filters)+fi]
				n := "?"
				if a.Error != "" {
					n = "ERR(" + a.Error[:min(60, len(a.Error))] + ")"
				}
				for _, r := range a.Rows {
					for _, f := range r {
						if strings.HasPrefix(f, "n=") {
							n = strings.TrimPrefix(f, "n=")
						}
					}
				}
				line = append(line, "f"+strconv.Itoa(fi)+"="+n)
			}
			t.Logf("%s %-6s %s", prof.version, s, strings.Join(line, " "))
		}
	}
	for i, f := range filters {
		t.Logf("f%d: %.90s", i, f)
	}
}
