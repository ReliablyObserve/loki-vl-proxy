package querycorpus_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The stats read of a root listed logfmt extremum (proxy listedStatsReadOf): clean lines answered from one
// stats_query_range, and a table of lines VictoriaLogs' unpack_logfmt and Loki's list may read differently, each in a
// stream of its own, which the read's witnesses send to the raw-row read. Every answer is recorded from Loki's engine
// and from real VictoriaLogs.

const extractionListStatsAnswersPath = "testdata/unwrap-extraction-list-stats-loki-diff.jsonl.gz"

// extractionListStatsHostile are the lines of the hostile table: a key or value cut otherwise by the two parsers
// (quotes, escapes, control bytes, Unicode spaces, '=' inside values, empty keys), the alias's own key, repeated keys,
// values the conversion rejects and Loki's special numbers.
var extractionListStatsHostile = []string{
	`level=info msg="pay"x amount=12.5`,
	`x="v"y msg=hello amount=3`,
	`="zz amount=1" amount=2 msg=m`,
	`="a amount=5 b" msg=x`,
	`0==" 0=" amount=5 msg=x`,
	`0=a=" 0=" msg=x amount=5`,
	`=" amount=7" msg=a amount=8`,
	"msg='hi there' amount=4",
	"msg=`hi there` amount=4",
	"amount='4' msg=x",
	"msg=a\tb amount=5",
	"msg=a\tamount=5",
	`msg="a\"b" amount=6`,
	`msg=a\b amount=6`,
	"msg =x amount=1",
	"amount =9 msg=x",
	"msg=� amount=1",
	"msg=ok amount=1�",
	`amount=1 msg=x amount=2`,
	`msg=x msg=y amount=1`,
	`msg=x amount=1 msg`,
	`a=9 amount=1 msg=x`,
	`amount=1 msg=x a=9`,
	`amount=1 msg=x a=`,
	`amount=1 a msg=x`,
	`a="5" amount=1 msg=x`,
	`msg=a=b amount=1`,
	`amount=1=2 msg=x`,
	`amount==1 msg=x`,
	`amount=1 msg=x"y`,
	`ms"g=x amount=1`,
	`x"y=1 amount=2 msg=z`,
	`msg="abc amount=1`,
	`amount=1 msg="abc`,
	`amount= msg=`,
	`amount="" msg=""`,
	`amount msg=x`,
	`amount=1  msg=x`,
	` amount=1 msg=x `,
	`amount="1.5" msg=x`,
	`amount="1 5" msg=x`,
	`Amount=1 amount=2 msg=x`,
	`amount=1e3 msg=x`,
	`amount=0x10 msg=x`,
	`amount=1_000 msg=x`,
	`amount=inf msg=x`,
	`amount=-Infinity msg=x`,
	`amount=NaN msg=x`,
	`amount=0x1p4 msg=x`,
	`amount=+.5 msg=x`,
	`my-key=1 amount=2 msg=x`,
	`==1 amount=2 msg=x`,
	"msg=a\nb amount=1",
	`msg=zażółć amount=1`,
	`= amount=1 msg=x`,
	`msg= amount=1`,
	`msg="" amount=1`,
	`msg="x" amount=1 y="unterminated`,
	`y="unterm amount=1 msg=x`,
	`amount=1 msg=x y="a"b`,
	`amount=1 msg=x =`,
	`amount=1 msg=x ="q"`,
	`amount=1 msg="a"="b"`,
	"amount=1 msg=x　y",
	"amount=1 msg=x\u0085y",
	"amount=1\x7f msg=x",
	"amount=1 msg=x\x01",
	"amount=1 msg=\"x\ty\"",
	`"amount"=1 msg=x`,
	`amount=1 "msg"=x`,
	`amount =1 msg=x`,
	`amount= 1 msg=x`,
	`amount=1 msg=x=`,
	`amount=1 msg==x`,
	`amount=1 msg="x" z=1 amount="2"`,
	`amount=1 msg='a b'`,
	`amount=1 msg=x 'q=1`,
	"amount=1 msg=`a",
	"amount=1 msg=`a b` c=1",
	"k=`v` amount=1 msg=x",
	`k='v' amount=1 msg=x`,
}

// extractionListStatsStored are the hostile cases of a stored field: structured metadata of a listed name or key, of
// a name that starts with an underscore or with VictoriaLogs' own _time, which the pack of every field names, of a
// name the proxy's own fields use (__lvp_), of a valid name with double, leading or trailing underscores (Loki keeps
// every such name as stored), and of Loki's error labels and __name__.
var extractionListStatsStored = []map[string]string{
	{"amount": "99"}, {"msg": "zz"}, {"a": "7"}, {"_odd": "x"}, {"_timex": "q"},
	{"__lvp_bad": "x"}, {"__lvp_p_amount": "5"}, {"__lvp_md": "m"}, {"__lvp_zzz": "t"}, {"__lvp_window_phase": "t"},
	{"__other": "x"}, {"a__b": "y"}, {"a_": "t"}, {"a___b": "t"}, {"_": "t"}, {"__": "t"},
	{"__error__": "t"}, {"__error_details__": "t"}, {"__name__": "t"},
}

// extractionListStatsQuery is the query of the stats read over the streams of sel.
func extractionListStatsQuery(fn, sel string) string {
	return fn + `(` + sel + ` | logfmt a="amount", msg | unwrap a [5m])`
}

// extractionListStatsRows are the rows of the table: the clean streams under max and min, a clean stream with a
// metadata set per line, then each hostile line and stored field in a stream of its own.
func extractionListStatsRows(t *testing.T) []metricQuery {
	t.Helper()
	cleanMsgs := []string{`msg="payment processed"`, `msg="payment failed"`, `msg=ok`, ``}
	cleanAmounts := []string{"1509.33", "8268.68", "12", "-3.5", "0", "1e3", "99.99", "4400.01", "+Inf", "7"}
	clean := metricFixture{Streams: []map[string]string{
		{"app": "ledger", "env": "prod", "service_name": "ledger"}, {"app": "ledger", "env": "dev", "service_name": "ledger"},
		{"app": "ledger", "env": "qa", "service_name": "ledger"},
	}}
	levels := []string{"info", "error", "warn"}
	start := metricEnd.Add(-metricWindow - 6*time.Minute)
	n := 0
	for ts := start; !ts.After(metricEnd); ts = ts.Add(37 * time.Second) {
		s := n % len(clean.Streams)
		line := fmt.Sprintf("level=%s %s tx=tx_%04d amount=%s user=u%d", levels[s], cleanMsgs[n%len(cleanMsgs)], n, cleanAmounts[n%len(cleanAmounts)], n%7)
		if n%11 == 5 {
			line = fmt.Sprintf("level=%s %s tx=tx_%04d", levels[s], cleanMsgs[n%len(cleanMsgs)], n) // no amount: no sample
		}
		md := map[string]string{"detected_level": levels[s]}
		if s == 2 {
			md["trace"] = fmt.Sprintf("t%d", n%3)
		}
		clean.Entries = append(clean.Entries, metricEntry{Stream: s, TS: ts.UnixNano(), Line: line, Metadata: md})
		n++
	}
	var out []metricQuery
	// addLimited adds the row of q over fix; with seriesLimit, Loki's max_query_series and the proxy's series limit
	// are both seriesLimit, and with rowLimit each request is asked again of a proxy with that raw-row bound.
	addLimited := func(q string, fix metricFixture, seriesLimit, rowLimit int) {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, firstRangeOf(p.Root))
		for i := range reqs {
			reqs[i].seriesLimit = seriesLimit
		}
		if rowLimit > 0 {
			for _, r := range reqs[:len(reqs):len(reqs)] {
				r.kind += fmt.Sprintf(" rows=%d", rowLimit)
				r.rowLimit = rowLimit
				reqs = append(reqs, r)
			}
		}
		for _, r := range reqs[:len(reqs):len(reqs)] {
			r.kind += " lowering off"
			r.loweringOff = true
			reqs = append(reqs, r)
		}
		fix.Selected = len(fix.Entries)
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true, maxSeries: seriesLimit})
	}
	add := func(q string, fix metricFixture) { addLimited(q, fix, 0, 0) }
	addLimited(extractionListStatsQuery("max_over_time", `{app="ledger"}`), clean, 0, extractionListStatsRowLimit)
	add(extractionListStatsQuery("min_over_time", `{app="ledger"}`), clean)
	add(extractionListStatsQuery("max_over_time", `{app="ledger", env="qa"}`), clean)
	hostile := func(c int, line string, md map[string]string) {
		fix := metricFixture{Streams: []map[string]string{{"app": "ledger", "case": fmt.Sprintf("c%02d", c), "service_name": "ledger"}}}
		for i, ts := 0, start.Add(time.Duration(c)*time.Second); !ts.After(metricEnd); i, ts = i+1, ts.Add(7*time.Minute) {
			m := map[string]string{"detected_level": "info"}
			l := fmt.Sprintf("msg=fine amount=%d", 10+i%5)
			if i%2 == 1 {
				// The hostile line beside clean ones: its witness sends the whole read to the raw rows.
				l = line
				for k, v := range md {
					m[k] = v
				}
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: 0, TS: ts.UnixNano(), Line: l, Metadata: m})
		}
		add(extractionListStatsQuery("max_over_time", fmt.Sprintf(`{case="c%02d"}`, c)), fix)
	}
	for i, line := range extractionListStatsHostile {
		hostile(i, line, nil)
	}
	for i, md := range extractionListStatsStored {
		hostile(len(extractionListStatsHostile)+i, "msg=x amount=1", md)
	}
	// The series limit at its boundary: series as many as the limit, and one more, all at the same steps, read by the
	// stats query and (a hostile line beside them) by the raw rows; and one more than the limit spread over the window
	// so that no step holds more than the limit.
	limited := func(name string, series int, line string, spread bool) {
		fix := metricFixture{Streams: []map[string]string{{"app": "ledger", "case": name, "service_name": "ledger"}}}
		for i := 0; i < series; i++ {
			at := metricEnd.Add(-2*time.Minute + time.Duration(i)*time.Second)
			if spread && i < series/2 {
				at = at.Add(-40 * time.Minute)
			}
			l := fmt.Sprintf("msg=m%d amount=%d", i, 10+i)
			if i == 0 && line != "" {
				l = line
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: 0, TS: at.UnixNano(), Line: l, Metadata: map[string]string{"detected_level": "info"}})
		}
		addLimited(extractionListStatsQuery("max_over_time", fmt.Sprintf(`{case=%q}`, name)), fix, extractionListStatsSeriesLimit, 0)
	}
	lim := extractionListStatsSeriesLimit
	limited("limit-at", lim, "", false)
	limited("limit-over", lim+1, "", false)
	limited("limit-at-raw", lim, `msg="m0"x amount=10`, false)
	limited("limit-over-raw", lim+1, `msg="m0"x amount=10`, false)
	limited("limit-over-spread", lim+1, "", true)
	limited("limit-over-spread-raw", lim+1, `msg="m0"x amount=10`, true)
	return out
}

// extractionListStatsSeriesLimit is the series limit of the boundary rows, Loki's and the proxy's alike;
// extractionListStatsRowLimit the raw-row bound the first clean row is also asked under, below its rows.
const (
	extractionListStatsSeriesLimit = 4
	extractionListStatsRowLimit    = 10
)

// TestUnwrapExtractionListStatsMatchesLoki replays the recorded answers through the handlers: every request, with
// the lowering on and off, answers as Loki does, an error to the last byte of its body.
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide, semantics/stored-label-names-as-loki
func TestUnwrapExtractionListStatsMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := extractionListStatsRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, extractionListStatsAnswersPath, queries)
	}
	// The clean rows are served by the one stats read, never the raw rows; the table's rows by either.
	answers := readMetricAnswersFrom(t, extractionListStatsAnswersPath)
	prof := diffProfiles()[0]
	served := map[string]int{}
	for i, mq := range queries {
		for _, mr := range mq.reqs {
			if mr.loweringOff {
				continue
			}
			run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: answers[mq.q].VL[prof.version]})
			stats, raw := 0, 0
			for _, key := range run.sent {
				switch {
				case strings.HasPrefix(key, "/select/logsql/stats_query_range?"):
					stats++
				case strings.HasPrefix(key, "/select/logsql/query?"):
					raw++
				}
			}
			switch {
			case raw > 0:
				served["raw"]++
			case stats == 1:
				served["stats"]++
			}
			if i < 3 && (stats != 1 || raw != 0) {
				t.Errorf("%s %s: %d stats reads and %d raw reads, want the one stats read", mr.kind, mq.q, stats, raw)
			}
		}
	}
	t.Logf("requests served by the stats read and by the raw rows: %v", served)
	if served["stats"] == 0 || served["raw"] == 0 {
		t.Fatalf("served %v: the table must reach both reads", served)
	}
	errors, values := checkErrorDifferential(t, extractionListStatsAnswersPath, queries, nil)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if errors == 0 || values == 0 {
		t.Fatalf("%d error answers and %d answers with values compared, want both", errors, values)
	}
}
