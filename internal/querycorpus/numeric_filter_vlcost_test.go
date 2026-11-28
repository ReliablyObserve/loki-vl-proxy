package querycorpus_test

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Loki's number syntax (lower.numberSyntax) and the error-free syntax (inf, nan too), as the lowering writes them.
const (
	nfDecimal   = `[0-9](?:_?[0-9])*`
	nfHex       = `[0-9a-fA-F](?:_?[0-9a-fA-F])*`
	nfSyntax    = `^[+-]?(?:(?:` + nfDecimal + `(?:\.(?:` + nfDecimal + `)?)?|\.` + nfDecimal + `)(?:[eE][+-]?` + nfDecimal + `)?|0[xX](?:_?` + nfHex + `(?:\.(?:` + nfHex + `)?)?|\.` + nfHex + `)[pP][+-]?` + nfDecimal + `)$`
	nfErrorFree = nfSyntax + `|^(?i:[+-]?inf(?:inity)?|nan)$`
)

// TestNumericFilterVictoriaLogsCost measures what Loki's conversion-error branch of a numeric label filter costs
// VictoriaLogs on clean numeric data (v1.54.0 and v1.49.0, its own query handlers through the serve oracle): the read
// main sends for `| json | status >= 500` against candidate forms that also mark and count the values Loki fails to
// convert. It records nothing; LVP_NUMERIC_VLCOST=1 runs it.
func TestNumericFilterVictoriaLogsCost(t *testing.T) {
	if os.Getenv("LVP_NUMERIC_VLCOST") != "1" {
		t.Skip("a measurement: LVP_NUMERIC_VLCOST=1 runs it")
	}
	n := 1_200_000
	if v, err := strconv.Atoi(os.Getenv("LVP_NUMERIC_VLCOST_ROWS")); err == nil && v > 0 {
		n = v
	}
	rows := nfCostRows(n)
	const tenant = 9
	start, end := metricEnd.Add(-24*time.Hour).Format(time.RFC3339), metricEnd.Format(time.RFC3339)
	q := func(s string) string { return strings.ReplaceAll(s, "SYN", strconv.Quote(nfSyntax)) }
	e := func(s string) string { return strings.ReplaceAll(q(s), "ERR", strconv.Quote(nfErrorFree)) }
	type read struct{ name, query string }
	head := `app:="nf" | unpack_json`
	stats := ` | stats by (_stream) count() as c`
	statsErr := ` | stats by (_stream) count() as c, count() if (__error__:="LabelFilterErr") as __lvp_err`
	reads := []read{
		{"main: range only", head + ` | filter status:>=500` + stats},
		{"A: equality form generalised (syntax guard + error branch)", e(head + ` | format if (status:* -status:~ERR) "LabelFilterErr" as __error__ | filter ((status:>=500 status:~SYN) OR status:* -status:~ERR)` + statsErr)},
		{"B: range first, guard on the kept rows only", e(head + ` | format if (status:* -status:~ERR) "LabelFilterErr" as __error__ | filter (status:>=500 status:~SYN) OR __error__:="LabelFilterErr"` + statsErr)},
		{"C: error branch only where VictoriaLogs reads no number", e(head + ` | format if (status:* -status:range(-inf, inf) -status:~ERR) "LabelFilterErr" as __error__ | filter status:>=500 OR __error__:="LabelFilterErr"` + statsErr)},
		{"D: guard by a letter class", e(head + ` | format if (status:* status:~"[^0-9.+-]" -status:~ERR) "LabelFilterErr" as __error__ | filter (status:>=500 -status:~"[^0-9.+-]") OR __error__:="LabelFilterErr"` + statsErr)},
		{"stored field: main", `app:="nf" code:>=500` + stats},
		{"stored field: A", e(`app:="nf" | format if (code:* -code:~ERR) "LabelFilterErr" as __error__ | filter ((code:>=500 code:~SYN) OR code:* -code:~ERR)` + statsErr)},
		{"stored field: D", e(`app:="nf" | format if (code:* code:~"[^0-9.+-]" -code:~ERR) "LabelFilterErr" as __error__ | filter (code:>=500 -code:~"[^0-9.+-]") OR __error__:="LabelFilterErr"` + statsErr)},
	}
	runs := 9
	for _, prof := range diffProfiles() {
		srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), prof.modfile, []oraclerun.ServeDataSet{{Tenant: tenant, Rows: rows}})
		if err != nil {
			t.Fatal(err)
		}
		time1 := func(r read) (time.Duration, string) {
			form := url.Values{"query": {r.query}, "start": {start}, "end": {end}, "step": {"300s"}}
			req, _ := http.NewRequest(http.MethodPost, srv.URL+"/select/logsql/stats_query_range", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set("AccountID", strconv.Itoa(tenant))
			req.Header.Set("ProjectID", "0")
			t0 := time.Now()
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("%s %s: %d %s", prof.version, r.name, resp.StatusCode, body)
			}
			return time.Since(t0), nfSum(string(body))
		}
		times := make([][]time.Duration, len(reads))
		sums := make([]string, len(reads))
		for i := range reads {
			_, sums[i] = time1(reads[i]) // warm the caches of the blocks, once per read
		}
		for run := 0; run < runs; run++ {
			for i := range reads { // interleaved, so drift on the host lands on every read
				d, _ := time1(reads[i])
				times[i] = append(times[i], d)
			}
		}
		var b strings.Builder
		for i, r := range reads {
			sort.Slice(times[i], func(a, c int) bool { return times[i][a] < times[i][c] })
			fmt.Fprintf(&b, "\n  %-60s median %8s  p90 %8s  %s", r.name, times[i][len(times[i])/2].Round(time.Microsecond), times[i][runs*9/10].Round(time.Microsecond), sums[i])
		}
		t.Logf("VictoriaLogs %s, %d rows over 24h, median of %d interleaved runs:%s", prof.version, len(rows), runs, b.String())
		srv.Stop()
	}
}

// nfSum is the total of the c and __lvp_err values of a stats_query_range answer, so the reads can be told apart.
func nfSum(body string) string {
	c := strings.Count(body, `"c"`)
	e := strings.Count(body, `"__lvp_err"`)
	return fmt.Sprintf("(%d bytes, %d c series, %d err series)", len(body), c, e)
}

// nfCostRows are n clean rows over 24h of six streams: a JSON line with an integer status and a float latency, and
// the same status stored as the field code.
func nfCostRows(n int) []oraclerun.ServeRow {
	first := metricEnd.Add(-24 * time.Hour)
	every := 24 * time.Hour / time.Duration(n)
	out := make([]oraclerun.ServeRow, 0, n)
	for i := 0; i < n; i++ {
		s := i % 6
		status := strconv.Itoa(200 + (i*7919)%400)
		latency := strconv.FormatFloat(float64((i*104729)%100000)/100, 'f', -1, 64)
		out = append(out, oraclerun.ServeRow{
			TS:     first.Add(time.Duration(i) * every).UnixNano(),
			Stream: [][2]string{{"app", "nf"}, {"pod", string(rune('a' + s))}},
			Fields: [][2]string{{"code", status}, {"_msg", `{"status":` + status + `,"latency_ms":` + latency + `,"msg":"request done"}`}},
		})
	}
	return out
}
