package querycorpus_test

import (
	"encoding/json"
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

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Loki's number syntax (lower.numberSyntax) and the error-free syntax (inf, nan too), as the lowering writes them.
const (
	nfDecimal   = `[0-9](?:_?[0-9])*`
	nfHex       = `[0-9a-fA-F](?:_?[0-9a-fA-F])*`
	nfSyntax    = `^[+-]?(?:(?:` + nfDecimal + `(?:\.(?:` + nfDecimal + `)?)?|\.` + nfDecimal + `)(?:[eE][+-]?` + nfDecimal + `)?|0[xX](?:_?` + nfHex + `(?:\.(?:` + nfHex + `)?)?|\.` + nfHex + `)[pP][+-]?` + nfDecimal + `)$`
	nfErrorFree = nfSyntax + `|^(?i:[+-]?inf(?:inity)?|nan)$`
	// nfDurationSyntax is Go's duration syntax (lower.durationSyntax).
	nfDurationSyntax = `^[-+]?(?:0|(?:(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:ns|us|µs|μs|ms|s|m|h))+)$`
)

// TestNumericFilterVictoriaLogsCost measures what Loki's conversion-error branch of a numeric label filter costs
// VictoriaLogs on clean numeric data (v1.54.0 and v1.49.0, its own query handlers through the serve oracle): the read
// main sends for `| json | status >= 500` against candidate forms that also mark and count the values Loki fails to
// convert: the two-step candidate counts, the exact per-row regexp form, and the guarded exact form (a cheap candidate
// flag first, Loki's reading only on flagged rows). Each read's answer is summed by value name, so a form that drops
// or misplaces rows is seen; LVP_NUMERIC_VLCOST_ERRORS plants failures. It records nothing; LVP_NUMERIC_VLCOST=1 runs
// it.
func TestNumericFilterVictoriaLogsCost(t *testing.T) {
	if os.Getenv("LVP_NUMERIC_VLCOST") != "1" {
		t.Skip("a measurement: LVP_NUMERIC_VLCOST=1 runs it")
	}
	n := 1_200_000
	if v, err := strconv.Atoi(os.Getenv("LVP_NUMERIC_VLCOST_ROWS")); err == nil && v > 0 {
		n = v
	}
	rows := nfCostRows(n)
	if every, err := strconv.Atoi(os.Getenv("LVP_NUMERIC_VLCOST_ERRORS")); err == nil && every > 0 {
		// One row in every rows carries a value Loki fails to convert, in the JSON line and the stored field.
		bad := []string{"1KB", "abc", "0x1F4", "Infinity"}
		for i := 0; i < len(rows); i += every {
			v := bad[(i/every)%len(bad)]
			rows[i].Fields = [][2]string{{"code", v}, {"_msg", `{"status":"` + v + `","latency":"1ms","size":"1KB","msg":"request done"}`}}
		}
	}
	const tenant = 9
	start, end := metricEnd.Add(-24*time.Hour).Format(time.RFC3339), metricEnd.Format(time.RFC3339)
	q := func(s string) string { return strings.ReplaceAll(s, "SYN", strconv.Quote(nfSyntax)) }
	e := func(s string) string { return strings.ReplaceAll(q(s), "ERR", strconv.Quote(nfErrorFree)) }
	type read struct{ name, query string }
	head := `app:="nf" | unpack_json`
	stats := ` | stats by (_stream) count() as c`
	statsErr := ` | stats by (_stream) count() as c, count() if (__error__:="LabelFilterErr") as __lvp_err`
	cand := func(x, class string) string {
		// A superset of Loki's conversion failures: a present value VictoriaLogs reads as no number, or one holding
		// a character no plain decimal has.
		return `count() if (-` + x + `:="" (-` + x + `:range(-inf, inf) OR ` + x + `:~"` + class + `")) as __lvp_cand`
	}
	// The guarded exact form: the comparison where no candidate is, Loki's reading where one is (its syntax, the
	// infinity spellings VictoriaLogs does not read, the values Loki fails to convert), the failures marked; then the
	// flag the proxy counts them by.
	guard := func(x string) string {
		// A value outside the plain decimal alphabet, written as the anchored run of that alphabet negated: a negated
		// class covering most of Unicode costs VictoriaLogs about 4 ms per query parse.
		return `-` + x + `:="" (-` + x + `:range(-inf, inf) OR -` + x + `:~"^[-+.0-9eE]*$")`
	}
	errorish := func(x string) string {
		return `(-` + x + `:~` + strconv.Quote(nfErrorFree) + ` OR (-` + x + `:range(-inf, inf) -` + x + `:~"^(?i:[+-]?infinity|nan)$"))`
	}
	flaggedKeep := func(x string) string {
		return `((` + x + `:>=500 -__lvp_c:="1") OR (__lvp_c:="1" ((` + x + `:>=500 ` + x + `:~` + strconv.Quote(nfSyntax+`|^(?i:[+-]?inf)$`) + `) OR ` + x + `:~"^\\+?(?i:infinity)$" OR ` + errorish(x) + `)))`
	}
	counted := ` | format "0" as __lvp_bad | format if (__error__:* -__preserve_error__:="true") "1" as __lvp_bad | stats by (_stream, __lvp_bad) count() as c`
	reads := []read{
		{"json main: range only", head + ` | filter status:>=500` + stats},
		{"json two-step S_letters", head + ` | filter status:>=500 OR (-status:="" (-status:range(-inf, inf) OR status:~"[a-zA-Z_]"))` + ` | stats by (_stream) count() if (status:>=500) as c, ` + cand("status", "[a-zA-Z_]")},
		{"json two-step S_notdigit", head + ` | filter status:>=500 OR (-status:="" (-status:range(-inf, inf) OR status:~"[^0-9.+-]"))` + ` | stats by (_stream) count() if (status:>=500) as c, ` + cand("status", "[^0-9.+-]")},
		{"json two-step: count candidates beside", head + ` | stats by (_stream) count() if (status:>=500) as c, ` + cand("status", "[a-zA-Z_]")},
		{"json exact A", e(head + ` | format if (status:* -status:~ERR) "LabelFilterErr" as __error__ | filter ((status:>=500 status:~SYN) OR status:* -status:~ERR)` + statsErr)},
		{"json confirm read (candidates only)", head + ` | filter -status:="" (-status:range(-inf, inf) OR status:~"[a-zA-Z_]") | stats count() as c`},
		{"stored main", `app:="nf" code:>=500` + stats},
		{"stored two-step: count candidates beside", `app:="nf" | stats by (_stream) count() if (code:>=500) as c, ` + cand("code", "[a-zA-Z_]")},
		{"stored two-step, query-level candidates", `app:="nf" (code:>=500 OR (-code:="" (-code:range(-inf, inf) OR code:~"[a-zA-Z_]"))) | stats by (_stream) count() if (code:>=500) as c, ` + cand("code", "[a-zA-Z_]")},
		{"stored confirm read", `app:="nf" -code:="" (-code:range(-inf, inf) OR code:~"[a-zA-Z_]") | stats count() as c`},
		{"label main", `app:="nf" pod:>=500` + stats},
		{"label two-step: count candidates beside", `app:="nf" | stats by (_stream) count() if (pod:>=500) as c, ` + cand("pod", "[a-zA-Z_]")},
		{"json guarded exact, flag first", head + ` | format if (` + guard("status") + `) "1" as __lvp_c | filter ` + flaggedKeep("status") + ` | format if (__lvp_c:="1" ` + errorish("status") + `) "LabelFilterErr" as __error__` + counted},
		{"stored guarded exact, prefilter+flag", `app:="nf" (code:>=500 OR (` + guard("code") + `)) | format if (` + guard("code") + `) "1" as __lvp_c | filter ` + flaggedKeep("code") + ` | format if (__lvp_c:="1" ` + errorish("code") + `) "LabelFilterErr" as __error__` + counted},
		{"stored guarded exact, flag first", `app:="nf" | format if (` + guard("code") + `) "1" as __lvp_c | filter ` + flaggedKeep("code") + ` | format if (__lvp_c:="1" ` + errorish("code") + `) "LabelFilterErr" as __error__` + counted},
		{"numeric label main", `app:="nf" shard:>=103` + stats},
		{"numeric label guarded exact, prefilter+flag", `app:="nf" (shard:>=103 OR (` + guard("shard") + `)) | format if (` + guard("shard") + `) "1" as __lvp_c | filter ` + strings.ReplaceAll(flaggedKeep("shard"), ">=500", ">=103") + ` | format if (__lvp_c:="1" ` + errorish("shard") + `) "LabelFilterErr" as __error__` + counted},
		{"text label guarded exact, prefilter+flag", `app:="nf" (pod:>=500 OR (` + guard("pod") + `)) | format if (` + guard("pod") + `) "1" as __lvp_c | filter ` + flaggedKeep("pod") + ` | format if (__lvp_c:="1" ` + errorish("pod") + `) "LabelFilterErr" as __error__` + counted},
		{"empty: json guarded exact (parse cost)", `app:="none" | unpack_json | format if (` + guard("status") + `) "1" as __lvp_c | filter ` + flaggedKeep("status") + ` | format if (__lvp_c:="1" ` + errorish("status") + `) "LabelFilterErr" as __error__` + counted},
		{"empty: json main (parse cost)", `app:="none" | unpack_json | filter status:>=500` + stats},
		{"json main's text (the translator's)", nfTranslated(t, `{app="nf"} | json | status >= 500`) + stats},
		{"json main's text (the translator's), duration", nfTranslated(t, `{app="nf"} | json | latency > 5s`) + stats},
		{"json main's text (the translator's), size", nfTranslated(t, `{app="nf"} | json | size > 2MB`) + stats},
		{"json the lowering's guarded form, size", nfLowered(t, `{app="nf"} | json | size > 2MB`) + counted},
		{"json the lowering's guarded form", nfLowered(t, `{app="nf"} | json | status >= 500`) + counted},
		{"json the lowering's guarded form, ==", nfLowered(t, `{app="nf"} | json | status == 500`) + counted},
		{"json the lowering's guarded form, duration", nfLowered(t, `{app="nf"} | json | latency > 5s`) + counted},
		{"json main's text (the translator's), underscore name", nfTranslated(t, `{app="nf"} | json | status_code >= 500`) + stats},
		{"json the lowering's guarded form, underscore name", nfLowered(t, `{app="nf"} | json | status_code >= 500`) + counted},
		{"json main's text (the translator's), underscore duration", nfTranslated(t, `{app="nf"} | json | resp_latency > 5s`) + stats},
		{"json the lowering's guarded form, underscore duration", nfLowered(t, `{app="nf"} | json | resp_latency > 5s`) + counted},
		{"json main's text (the translator's), error dropped", nfTranslated(t, `{app="nf"} | json | status >= 500 | __error__=""`) + stats},
		{"json the lowering's form, error dropped", nfLowered(t, `{app="nf"} | json | status >= 500 | __error__=""`) + stats},
		{"empty: json the lowering's guarded form (parse cost)", nfLowered(t, `{app="none"} | json | status >= 500`) + counted},
		// A duration: main's text, the guarded form before durations had their own (the number's structure with the
		// duration's plain form and syntax), and the duration's own form (lower.durationGuardedTrees).
		{"json duration main's text, >", nfTranslated(t, `{app="nf"} | json | latency > 5s`) + stats},
		{"json duration the earlier guarded form, >", `app:="nf" | unpack_json | format if (-latency:="" (-latency:range(-inf, inf) OR -latency:~"^-?(?:[0-9]+(?:\\.[0-9]+)?(?:ns|µs|ms|s|m|h))+$" OR latency:>=9.223372036854775e18 OR latency:<=-9.223372036854775e18)) "1" as __lvp_nc1 | format if (__lvp_nc1:="1" (-latency:~` + strconv.Quote(nfDurationSyntax) + ` OR latency:>9.223372036854776e18 OR latency:<-9.223372036854776e18)) "2" as __lvp_nc1 | format if (__lvp_nc1:="2") "LabelFilterErr" as __error__ | filter ((latency:>5000000000) __lvp_nc1:="" OR __lvp_nc1:="1" (latency:>5000000000) OR __lvp_nc1:="2") | delete __lvp_nc1` + counted},
		{"json duration the lowering's form, >", nfLowered(t, `{app="nf"} | json | latency > 5s`) + counted},
		{"json duration the lowering's form, > (unpack of latency only)", strings.Replace(nfLowered(t, `{app="nf"} | json | latency > 5s`), "| unpack_json |", "| unpack_json fields (latency) |", 1) + counted},
		{"json duration main's text, <=", nfTranslated(t, `{app="nf"} | json | latency <= 5s`) + stats},
		{"json duration the lowering's form, <=", nfLowered(t, `{app="nf"} | json | latency <= 5s`) + counted},
		{"json duration main's text, ==", nfTranslated(t, `{app="nf"} | json | latency == 5s`) + stats},
		{"json duration main's lowering, ==", `app:="nf" | unpack_json | format if (latency:* -latency:~` + strconv.Quote(nfDurationSyntax) + `) "LabelFilterErr" as __error__ | filter ((latency:>=5000000000 latency:<=5000000000 latency:~` + strconv.Quote(nfDurationSyntax) + `) OR latency:* -latency:~` + strconv.Quote(nfDurationSyntax) + `)` + counted},
		{"json duration the lowering's form, ==", nfLowered(t, `{app="nf"} | json | latency == 5s`) + counted},
		{"json underscore duration main's text, >", nfTranslated(t, `{app="nf"} | json | resp_latency > 5s`) + stats},
		{"json underscore duration the lowering's form, >", nfLowered(t, `{app="nf"} | json | resp_latency > 5s`) + counted},
		{"empty: json duration main's text (parse cost)", nfTranslated(t, `{app="none"} | json | latency > 5s`) + stats},
		{"empty: json duration the lowering's form (parse cost)", nfLowered(t, `{app="none"} | json | latency > 5s`) + counted},
	}
	if pick := os.Getenv("LVP_NUMERIC_VLCOST_READS"); pick != "" {
		// Only the reads whose name holds the text, so one comparison runs on its own.
		kept := reads[:0]
		for _, r := range reads {
			if strings.Contains(r.name, pick) {
				kept = append(kept, r)
			}
		}
		reads = kept
	}
	runs := 9
	if v, err := strconv.Atoi(os.Getenv("LVP_NUMERIC_VLCOST_RUNS")); err == nil && v > 0 {
		runs = v
	}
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

// nfLowered is the text the lowering writes for the log query q.
func nfLowered(t *testing.T, q string) string {
	t.Helper()
	expr, err := logql.Parse(q)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		t.Fatal(err)
	}
	queryplan.Resolve(plan)
	op, err := lower.PlanQuery(q, plan, lower.Profile{})
	if err != nil {
		t.Fatal(err)
	}
	return op.(physical.VLQuery).Text
}

// nfTranslated is the frozen string translator's text of q: what main sends for an ordering after a parser.
func nfTranslated(t *testing.T, q string) string {
	t.Helper()
	text, err := translator.TranslateLogQLWithLabels(q, nil)
	if err != nil {
		t.Fatal(err)
	}
	return text
}

// nfSum is the total of the values of a stats_query_range answer by their name (c, __lvp_err, __lvp_cand, and c of
// the flagged groups as bad), so the reads can be told apart.
func nfSum(body string) string {
	var resp struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Values [][2]any          `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		return "(" + err.Error() + ")"
	}
	sums := map[string]float64{}
	for _, r := range resp.Data.Result {
		name := r.Metric["__name__"]
		if r.Metric["__lvp_bad"] == "1" {
			name += "(bad)"
		}
		for _, v := range r.Values {
			s, _ := v[1].(string)
			f, _ := strconv.ParseFloat(s, 64)
			sums[name] += f
		}
	}
	keys := make([]string, 0, len(sums))
	for k := range sums {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, " %s=%g", k, sums[k])
	}
	return "(" + strings.TrimSpace(b.String()) + ")"
}

// nfCostRows are n clean rows over 24h of six streams: a JSON line with an integer status, a latency (a duration
// string in milliseconds) and a size (a size string in KB), the status and latency again under inner-underscore names
// (status_code, resp_latency), and the same status stored as the field code.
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
			Stream: [][2]string{{"app", "nf"}, {"pod", string(rune('a' + s))}, {"shard", strconv.Itoa(100 + s)}},
			Fields: [][2]string{{"code", status}, {"_msg", `{"status":` + status + `,"status_code":` + status + `,"latency":"` + latency + `ms","resp_latency":"` + latency + `ms","size":"` + strconv.Itoa(i%4096) + `KB","msg":"request done"}`}},
		})
	}
	return out
}

// TestNumericFirstSliceVictoriaLogsCost measures, on clean numeric data, what the proxy's first-slice probe adds to
// a number filter's metric (v1.54.0 and v1.49.0 through the serve oracle): main's read, the guarded counting read
// alone, and the counting read with the probe (at most 3 marked rows of the newest slice: a sixteenth of the range,
// one to five minutes) sent beside it, whose wall time is the later of the two, as the proxy waits for both. It
// records nothing; LVP_NUMERIC_VLCOST=1 runs it.
func TestNumericFirstSliceVictoriaLogsCost(t *testing.T) {
	if os.Getenv("LVP_NUMERIC_VLCOST") != "1" {
		t.Skip("a measurement: LVP_NUMERIC_VLCOST=1 runs it")
	}
	n := 600_000
	if v, err := strconv.Atoi(os.Getenv("LVP_NUMERIC_VLCOST_ROWS")); err == nil && v > 0 {
		n = v
	}
	const tenant = 9
	rows := nfCostRows(n)
	const q = `{app="nf"} | json | status >= 500`
	counted := ` | format "0" as __lvp_bad | format if (__error__:* -__preserve_error__:="true") "1" as __lvp_bad | stats by (_stream, __lvp_bad) count() as c`
	mainRead := nfTranslated(t, q) + ` | stats by (_stream) count() as c`
	guarded := nfLowered(t, q)
	probe := guarded + ` | filter __error__:* -__preserve_error__:="true" | limit 3`
	runs := 15
	for _, prof := range diffProfiles() {
		srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), prof.modfile, []oraclerun.ServeDataSet{{Tenant: tenant, Rows: rows}})
		if err != nil {
			t.Fatal(err)
		}
		do := func(path, query string, from, to time.Time) time.Duration {
			form := url.Values{"query": {query}, "start": {from.Format(time.RFC3339Nano)}, "end": {to.Format(time.RFC3339Nano)}, "step": {"60s"}}
			req, _ := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set("AccountID", strconv.Itoa(tenant))
			req.Header.Set("ProjectID", "0")
			t0 := time.Now()
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Error(err)
				return 0
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("%s %s: %d %s", prof.version, path, resp.StatusCode, body)
			}
			return time.Since(t0)
		}
		median := func(d []time.Duration) time.Duration {
			sort.Slice(d, func(a, b int) bool { return d[a] < d[b] })
			return d[len(d)/2]
		}
		var b strings.Builder
		for _, span := range []time.Duration{time.Hour, 3 * time.Hour, 6 * time.Hour, 24 * time.Hour} {
			from, to := metricEnd.Add(-span), metricEnd
			slice := min(max(span/16, time.Minute), 5*time.Minute)
			var mains, alone, both, probes []time.Duration
			for run := -1; run < runs; run++ { // run -1 warms the blocks
				m := do("/select/logsql/stats_query_range", mainRead, from, to)
				a := do("/select/logsql/stats_query_range", guarded+counted, from, to)
				var p time.Duration
				done := make(chan struct{})
				t0 := time.Now()
				go func() { p = do("/select/logsql/query", probe, to.Add(-slice), to); close(done) }()
				do("/select/logsql/stats_query_range", guarded+counted, from, to)
				<-done
				w := time.Since(t0)
				if run >= 0 {
					mains, alone, both, probes = append(mains, m), append(alone, a), append(both, w), append(probes, p)
				}
			}
			mm, aa, bb, pp := median(mains), median(alone), median(both), median(probes)
			fmt.Fprintf(&b, "\n  %4s slice %4s  main %8s  counting %8s  counting+probe %8s  probe %8s  probe/counting %.2f  with-probe/main %.2f  counting/main %.2f",
				span, slice, mm.Round(time.Microsecond), aa.Round(time.Microsecond), bb.Round(time.Microsecond), pp.Round(time.Microsecond),
				float64(bb)/float64(aa), float64(bb)/float64(mm), float64(aa)/float64(mm))
		}
		t.Logf("VictoriaLogs %s, %d clean rows over 24h, median of %d interleaved runs:%s", prof.version, len(rows), runs, b.String())
		srv.Stop()
	}
}
