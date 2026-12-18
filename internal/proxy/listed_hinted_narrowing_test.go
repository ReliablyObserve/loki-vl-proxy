package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// listedHintedQueries are listed reads under Loki's parser hints whose unwrapped alias the hints read only from a key
// of its own name.
var listedHintedQueries = []string{
	`max_over_time({app="pay"} | logfmt a="amount", msg | unwrap a [5m]) by (msg)`,
	`max_over_time({app="pay"} | logfmt d="duration_ms" | unwrap d [5m]) by (app)`,
	`sum by (app) (sum_over_time({app="pay"} |= "x" | logfmt Lat2="latency.ms" | unwrap Lat2 [5m]))`,
	`avg_over_time({app="pay"} | logfmt a="amount", msg | unwrap a | msg != "" [5m]) by ()`,
}

// listedHintedLineRegexp is the line part of the narrowing of query as Go compiles it (VictoriaLogs' regexps are Go's).
func listedHintedLineRegexp(t testing.TB, query string) (*regexp.Regexp, string) {
	t.Helper()
	plan := listedLogfmtUnwrapPlan(query)
	if plan == nil {
		t.Fatalf("%s: no listed plan", query)
	}
	g, ok := listedHintedNarrowing(plan, nil).(logsql.Group)
	if !ok {
		t.Fatalf("%s: no narrowing", query)
	}
	or := g.Expr.(logsql.OrExpr)
	line, stored := or.Left.(logsql.FieldFilter), or.Right.(logsql.FieldFilter)
	if line.Field != "_msg" || line.Op != logsql.FieldOpRegexp || stored.Field != plan.unwrap.Label || stored.Op != logsql.FieldOpAny {
		t.Fatalf("%s: narrowing %v", query, g)
	}
	return regexp.MustCompile(line.Value), plan.unwrap.Label
}

// listedHintedSampled is whether the listed read of query writes its unwrapped label non-empty from line, for an
// entry that does not store it.
func listedHintedSampled(query, line string) bool {
	plan := listedLogfmtUnwrapPlan(query)
	labels, parsed := map[string]string{"app": "pay"}, map[string]bool{}
	plan.listedParse.parse(line, labels, parsed)
	return labels[plan.unwrap.Label] != ""
}

var listedHintedLines = []string{
	"a=1", "amount=3 msg=x", "msg=x a=2", "a =1", "a =4", "a　 =5", "xa=1", "A=1", "a.=1", "_a=1",
	`a="7" amount=2`, "a", "a= msg=y", "msg=a=3", `msg="a=3"`, "d=2 duration_ms=5", "duration_ms=5", "d\u0085=9",
	"latency.ms=4", "Lat2=3", "Lat2 =8", "lat2=1", "\tLat2=6", "x Lat2=7 latency.ms=1", "a\xff=1", "\xc3a=2",
	"\ta=1", "\u00a0a=2 msg=z", "\td=3", "\u2028d=4",
}

// TestListedHintedNarrowingKeepsTheSampledRows: under Loki's parser hints a listed alias that the hints do not read
// from its source key is written only by a key of its own name, so every line whose read writes it matches the
// narrowing's line filter (a row that stores the label is kept by the narrowing's other half), and the filter
// drops lines that only hold the source key. Mutations: without the trailing white space class, or matched as a
// whole word, the filter drops a sampled line.
//
// conformance: semantics/unwrap-extraction-list-range-grouping-hints
func TestListedHintedNarrowingKeepsTheSampledRows(t *testing.T) {
	dropped := 0
	for _, q := range listedHintedQueries {
		re, label := listedHintedLineRegexp(t, q)
		for _, line := range listedHintedLines {
			sampled := listedHintedSampled(q, line)
			if sampled && !re.MatchString(line) {
				t.Errorf("%s: %q is sampled and dropped", q, line)
			}
			if !re.MatchString(line) {
				dropped++
			}
		}
		weak := regexp.MustCompile(regexp.QuoteMeta(label) + "=")
		word := regexp.MustCompile(`(^| )` + regexp.QuoteMeta(label) + listedKeyTrailingSpace + "=")
		for name, m := range map[string]*regexp.Regexp{"no white space": weak, "whole word": word} {
			missed := false
			for _, line := range listedHintedLines {
				missed = missed || listedHintedSampled(q, line) && !m.MatchString(line)
			}
			if !missed {
				t.Errorf("%s: the %s mutation drops no sampled line: the lines do not hold the filter", q, name)
			}
		}
	}
	if dropped < 20 {
		t.Fatalf("%d lines dropped: the narrowing proves little", dropped)
	}
	for _, q := range []string{
		`max_over_time({app="pay"} | logfmt a="amount", msg | unwrap a [5m])`,          // no hints: the source key is read
		`max_over_time({app="pay"} | logfmt a="amount" | unwrap a [5m]) by (amount)`,   // the hints name the source key
		`max_over_time({app="pay"} | logfmt amount | unwrap amount [5m]) by (app)`,     // a plain key
		`max_over_time({app="pay"} | logfmt l_a="amount" | unwrap l_a [5m]) by (app)`,  // a name the filter does not take
		`max_over_time({app="pay"} | logfmt level="lvl" | unwrap level [5m]) by (app)`, // the stored level
		`max_over_time({app="pay"} | logfmt msg | unwrap amount [5m]) by (app)`,        // an omitted label
	} {
		if plan := listedLogfmtUnwrapPlan(q); plan != nil && listedHintedNarrowing(plan, nil) != nil {
			t.Errorf("%s: narrowed", q)
		}
	}
}

// FuzzListedHintedNarrowingKeepsTheSampledRows: no line the listed read samples under the hints is dropped by the
// narrowing.
func FuzzListedHintedNarrowingKeepsTheSampledRows(f *testing.F) {
	for _, line := range listedHintedLines {
		f.Add(line, uint8(0))
	}
	f.Fuzz(func(t *testing.T, line string, query uint8) {
		if len(line) > 256 {
			return
		}
		q := listedHintedQueries[int(query)%len(listedHintedQueries)]
		re, _ := listedHintedLineRegexp(t, q)
		if listedHintedSampled(q, line) && !re.MatchString(line) {
			t.Fatalf("%s: %q is sampled and dropped", q, line)
		}
	})
}

// TestListedHintedNarrowingReachesTheRead: the raw read of a hinted alias sends the narrowing after the prefix, and
// a read without hints sends none.
//
// conformance: semantics/unwrap-extraction-list-range-grouping-hints
func TestListedHintedNarrowingReachesTheRead(t *testing.T) {
	// The raw read's narrowing: the stats read of the unhinted shape (listedStatsReadOf) is off.
	listedStatsOff.Store(true)
	t.Cleanup(func() { listedStatsOff.Store(false) })
	var mu sync.Mutex
	var reads []string
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		reads = append(reads, r.URL.Path+" "+r.Form.Get("query"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/stream+json")
		fmt.Fprintln(w, `{"_time":"2026-01-01T00:00:30Z","_stream":"{app=\"pay\"}","_msg":"a=3 msg=x","app":"pay"}`)
	}))
	defer vl.Close()
	p, err := New(Config{BackendURL: vl.URL, Cache: cache.NewDisabled(), LogLevel: "error"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	for q, want := range map[string]string{
		listedHintedQueries[0]: "app:=\"pay\" | filter (_msg:~`a" + listedKeyTrailingSpace + "=` OR a:*) | limit ",
		`max_over_time({app="pay"} | logfmt a="amount", msg | unwrap a [5m])`: "app:=\"pay\" | limit ",
	} {
		mu.Lock()
		reads = nil
		mu.Unlock()
		v := url.Values{"query": {q}, "start": {"1767225600"}, "end": {"1767229200"}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", q, rec.Code, rec.Body)
		}
		mu.Lock()
		if len(reads) != 1 || !strings.HasPrefix(reads[0], "/select/logsql/query "+want) {
			t.Errorf("%s: reads %q, want one starting %q", q, reads, want)
		}
		mu.Unlock()
	}
}

// TestListedHintedNarrowingSkipsASharedKey: when the alias's source key is also listed plain, the parser reads that
// key for the plain name under the hints and gives it to the alias when the alias is listed first, so no line filter
// on the alias's own name may drop a row; a list whose source key is not listed keeps its narrowing.
//
// conformance: semantics/logfmt-shared-key-name-nondeterministic
func TestListedHintedNarrowingSkipsASharedKey(t *testing.T) {
	for q, narrowed := range map[string]bool{
		`max_over_time({app="pay"} | logfmt a="amount", msg | unwrap a [5m]) by (msg)`:               true,
		`max_over_time({app="pay"} | logfmt a="amount", amount, msg | unwrap a [5m]) by (msg)`:       false,
		`max_over_time({app="pay"} | logfmt amount, a="amount", msg | unwrap a [5m]) by (msg)`:       false,
		`sum by (msg) (max_over_time({app="pay"} | logfmt a="amount", amount, msg | unwrap a [5m]))`: false,
	} {
		plan := listedLogfmtUnwrapPlan(q)
		if plan == nil {
			t.Fatalf("%s: no listed plan", q)
		}
		if got := listedHintedNarrowing(plan, nil) != nil; got != narrowed {
			t.Errorf("%s: narrowed %t, want %t", q, got, narrowed)
		}
	}
}
