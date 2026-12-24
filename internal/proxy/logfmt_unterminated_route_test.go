package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// TestLogfmtUnterminatedScreenCosts holds the cost of the unterminated-quote screen of a sum by over a bare logfmt
// range function: a window without such a line is the handlers' answer plus one count asked beside it; the settled
// hours the count found clean are kept (the flag screen's verdicts), so a window inside them reads no count, a window
// moved past them counts only the new part; a window with such a line keeps no verdict; with the history TTL off
// nothing is kept, so the cost the verdicts remove comes back (the control).
//
// conformance: semantics/logfmt-unterminated-quote-ends-line
func TestLogfmtUnterminatedScreenCosts(t *testing.T) {
	const q = `sum by (method) (count_over_time({app="a"} | logfmt [1m]))`
	re := regexp.MustCompile(lower.LogfmtUnterminatedQuoteCandidates().(logsql.FieldFilter).Value)
	now := time.Now()
	h := now.Truncate(time.Hour).Add(-6 * time.Hour)
	b := &flagScreenBackend{first: h.Add(-time.Hour), last: now.Add(time.Hour), unterminated: re}
	srv := b.server(t)
	ask := func(p *Proxy, start, end time.Time) (screens, stats int, got int) {
		t.Helper()
		b.reset()
		rec := askFlagScreen(p, q, start, end)
		calls, _, _ := b.snapshot()
		return calls["screen"], calls["stats"], rec.Code
	}
	p := flagScreenProxy(t, srv.URL, time.Hour)
	start, end := h.Add(10*time.Minute), h.Add(3*time.Hour+20*time.Minute) // settled: ends hours before now
	if screens, stats, code := ask(p, start, end); code != http.StatusOK || screens != 1 || stats == 0 {
		t.Fatalf("cold: %d screen reads, %d stats reads, status %d, want one count beside the handlers' reads", screens, stats, code)
	}
	if screens, _, code := ask(p, start.Add(5*time.Minute), end.Add(-5*time.Minute)); code != http.StatusOK || screens != 0 {
		t.Fatalf("inside the covered hours: %d screen reads, status %d, want none", screens, code)
	}
	if screens, _, code := ask(p, start.Add(20*time.Minute), end.Add(20*time.Minute)); code != http.StatusOK || screens != 1 {
		t.Fatalf("moved past them: %d screen reads, status %d, want one over the new part", screens, code)
	}
	if screens, _, _ := ask(p, start.Add(20*time.Minute), end.Add(20*time.Minute)); screens != 0 {
		t.Fatalf("the moved window again: %d screen reads, want none", screens)
	}

	// A window that ends near now: the hours that have not settled keep no verdict (rows still arrive), so the
	// count is asked again on an exact repeat, over those hours alone; the handlers' answer comes from the response
	// cache (no stats read). The same bound the flag screen holds for its near-now reads.
	near := flagScreenProxy(t, srv.URL, time.Hour)
	nowStart, nowEnd := now.Add(-40*time.Minute), now
	if first, _, _ := ask(near, nowStart, nowEnd); first != 1 {
		t.Fatalf("near now, cold: %d screen reads, want 1", first)
	}
	if repeat, repeatStats, _ := ask(near, nowStart, nowEnd); repeat != 1 || repeatStats != 0 {
		t.Fatalf("the exact repeat near now: %d screen reads and %d stats reads, want one count and the response cache's answer", repeat, repeatStats)
	}

	// A window with a line whose quote never closes keeps no verdict: each request counts again. The first request
	// past the line ceiling also asks whether a line writes the grouping key twice (the alike-key split), a count
	// whose clean verdict is kept per settled hour. The first request keeps the time of the newest such line (the dirty
	// index): a window that holds it is known to hold a line the exact routes read, so the second request counts nothing.
	b.bad = h.Add(2*time.Hour + 30*time.Minute)
	bad := flagScreenProxy(t, srv.URL, time.Hour)
	for i, want := range []int{2, 0} {
		if screens, _, _ := ask(bad, start, end); screens != want {
			t.Fatalf("request %d with an unterminated line: %d screen reads, want %d", i, screens, want)
		}
	}
	b.bad = time.Time{}

	// The control: without the history TTL no verdict is kept, so every request counts its whole window.
	off := flagScreenProxy(t, srv.URL, 0)
	for i := 0; i < 2; i++ {
		if screens, _, _ := ask(off, start, end); screens != 1 {
			t.Fatalf("history TTL off, request %d: %d screen reads, want 1", i, screens)
		}
	}
}

// TestLogfmtFirstWinsReadsInOneStatsRead holds the shape of the one-read answer of a sum by over a bare logfmt range
// function: a window the screen finds clean (no line that writes the grouping key twice and is not plain logfmt, no
// unterminated quote) is the handlers' one stats read with the first-wins pipes (the label read again from the line's
// text on a line that writes its key twice) beside the one count; a window with such a line is not read with them.
//
// conformance: semantics/logfmt-duplicate-key-first-wins
func TestLogfmtFirstWinsReadsInOneStatsRead(t *testing.T) {
	const q = `sum by (http_method) (count_over_time({app="a"} | logfmt [1m]))`
	re := regexp.MustCompile(lower.LogfmtUnterminatedQuoteCandidates().(logsql.FieldFilter).Value)
	now := time.Now()
	h := now.Truncate(time.Hour).Add(-6 * time.Hour)
	b := &flagScreenBackend{first: h.Add(-time.Hour), last: now.Add(time.Hour), unterminated: re}
	srv := b.server(t)
	p := flagScreenProxy(t, srv.URL, time.Hour)
	b.reset()
	if rec := askFlagScreen(p, q, h.Add(10*time.Minute), h.Add(3*time.Hour)); rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	b.mu.Lock()
	texts := append([]string(nil), b.statsTexts...)
	b.mu.Unlock()
	if len(texts) != 1 {
		t.Fatalf("%d stats reads, want one", len(texts))
	}
	if !strings.Contains(texts[0], "extract_regexp") || !strings.Contains(texts[0], "(?P<http_method>") {
		t.Fatalf("the stats read has no first-wins pipe: %s", texts[0])
	}
}

// TestLogfmtLinesNeutralKeepsSettledHours holds the cost of the flagged-neutrality read (the distinct lines of a window,
// each read with and without --strict): a settled hour whose lines were all neutral is kept as a verdict (the screen's
// store), so a repeated window lists nothing and a window moved forward lists only the part no verdict covers; a line
// that is not neutral keeps no verdict.
//
// conformance: semantics/logfmt-duplicate-key-first-wins
func TestLogfmtLinesNeutralKeepsSettledHours(t *testing.T) {
	reads, bad := 0, false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if strings.Contains(r.Form.Get("query"), "stats by (_msg)") {
			reads++
			fmt.Fprintln(w, `{"_msg":"a=1 b=2"}`)
			if bad {
				fmt.Fprintln(w, `{"_msg":"a=\"1 b=2"}`)
			}
		}
	}))
	defer srv.Close()
	p := flagScreenProxy(t, srv.URL, time.Hour)
	stage := &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, Strict: true}
	selector := logsql.FieldFilter{Field: "app", Op: logsql.FieldOpExact, Value: "a"}
	h := time.Now().Truncate(time.Hour).Add(-6 * time.Hour)
	from, to := h.Add(10*time.Minute), h.Add(3*time.Hour+20*time.Minute)
	if !p.logfmtLinesNeutral(context.Background(), selector, from, to, stage, 100) || reads != 1 {
		t.Fatalf("cold: %d reads, want one", reads)
	}
	if !p.logfmtLinesNeutral(context.Background(), selector, from.Add(5*time.Minute), to.Add(-5*time.Minute), stage, 100) || reads != 1 {
		t.Fatalf("inside the covered hours: %d reads, want none more", reads)
	}
	if !p.logfmtLinesNeutral(context.Background(), selector, from.Add(30*time.Minute), to.Add(30*time.Minute), stage, 100) || reads != 2 {
		t.Fatalf("moved past them: %d reads, want one over the new part", reads)
	}
	bad = true
	other := logsql.FieldFilter{Field: "app", Op: logsql.FieldOpExact, Value: "b"}
	for i := 0; i < 2; i++ {
		if p.logfmtLinesNeutral(context.Background(), other, from, to, stage, 100) {
			t.Fatal("a line the strict reader rejects was read as neutral")
		}
	}
	if reads != 4 {
		t.Fatalf("a window with a line that is not neutral: %d reads in all, want it listed each time", reads)
	}
}

// TestLineBoundByHoursKeepsSettledHourCounts holds the line bound's per-hour rule: a window whose settled hours' kept
// counts sum within the budget is within it with no count of the window; one hour past the budget alone is past it;
// a sum past the budget with no hour past it leaves the window open (counted whole by the caller). A repeated or moved
// window reads only the hours no kept count covers.
//
// conformance: semantics/logfmt-duplicate-key-first-wins
func TestLineBoundByHoursKeepsSettledHourCounts(t *testing.T) {
	per := map[int64]int{}
	byHourReads := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if !strings.Contains(r.Form.Get("query"), "by (_time:1h)") {
			return
		}
		byHourReads++
		a, _ := strconv.ParseInt(r.Form.Get("start"), 10, 64)
		b, _ := strconv.ParseInt(r.Form.Get("end"), 10, 64)
		from, to := time.Unix(0, a), time.Unix(0, b)
		for h := from.Truncate(time.Hour); h.Before(to); h = h.Add(time.Hour) {
			fmt.Fprintf(w, `{"_time":%q,"n":"%d"}`+"\n", h.UTC().Format(time.RFC3339Nano), per[h.Unix()])
		}
	}))
	defer srv.Close()
	p := flagScreenProxy(t, srv.URL, time.Hour)
	h0 := time.Now().Truncate(time.Hour).Add(-8 * time.Hour)
	for i := 0; i < 6; i++ {
		per[h0.Add(time.Duration(i)*time.Hour).Unix()] = 10
	}
	text := func(budget int) string {
		return fmt.Sprintf(`{app="a"} stats count_uniq(_stream, level, detected_level, _msg) limit %d as n`, budget+1)
	}
	ask := func(from, to time.Time, budget int) (bool, bool) {
		return p.lineBoundByHours(context.Background(), text(budget), strings.Replace(text(budget), " stats count_uniq(", " stats by (_time:1h) count_uniq(", 1), from, to, budget)
	}
	from, to := h0, h0.Add(3*time.Hour-time.Nanosecond)
	if within, decided := ask(from, to, 40); !within || !decided || byHourReads != 1 {
		t.Fatalf("cold: within %v decided %v reads %d, want within, decided, one read", within, decided, byHourReads)
	}
	if within, decided := ask(from, to, 40); !within || !decided || byHourReads != 1 {
		t.Fatalf("repeat: within %v decided %v reads %d, want none more", within, decided, byHourReads)
	}
	if within, decided := ask(from, h0.Add(5*time.Hour-time.Nanosecond), 60); !within || !decided || byHourReads != 2 {
		t.Fatalf("moved: within %v decided %v reads %d, want one read of the new hours", within, decided, byHourReads)
	}
	reads := byHourReads
	if within, decided := ask(from.Add(20*time.Minute), h0.Add(5*time.Hour-time.Nanosecond), 60); !within || !decided || byHourReads != reads {
		t.Fatalf("a window starting inside a kept hour: within %v decided %v, %d more reads, want none", within, decided, byHourReads-reads)
	}
	if _, decided := ask(from, h0.Add(5*time.Hour-time.Nanosecond), 25); decided {
		t.Fatal("a sum past the budget with no hour past it must stay open")
	}
	if within, decided := ask(from, to, 5); within || !decided {
		t.Fatalf("an hour past the budget: within %v decided %v, want past it, decided", within, decided)
	}
}

// TestLineBoundByHoursMemoAnswersAWindowInside holds the request's memo of the by-hour rule: a second bound read of a
// window inside the first (the line read's span after the wrapped screen's wider one) is a lookup, whatever its budget
// within what the first counted.
//
// conformance: semantics/logfmt-duplicate-key-first-wins
func TestLineBoundByHoursMemoAnswersAWindowInside(t *testing.T) {
	reads := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		reads++
		a, _ := strconv.ParseInt(r.Form.Get("start"), 10, 64)
		b, _ := strconv.ParseInt(r.Form.Get("end"), 10, 64)
		for h := time.Unix(0, a).Truncate(time.Hour); h.Before(time.Unix(0, b)); h = h.Add(time.Hour) {
			fmt.Fprintf(w, `{"_time":%q,"n":"10"}`+"\n", h.UTC().Format(time.RFC3339Nano))
		}
	}))
	defer srv.Close()
	p := flagScreenProxy(t, srv.URL, time.Hour)
	ctx := withLineBoundCounts(context.Background())
	h0 := time.Now().Truncate(time.Hour).Add(-8 * time.Hour)
	text := func(budget int) string {
		return fmt.Sprintf(`{app="a"} stats count_uniq(_stream, level, detected_level, _msg) limit %d as n`, budget+1)
	}
	if within, decided := p.lineBoundByHours(ctx, text(100), byHourOf(text(100)), h0.Add(-time.Minute), h0.Add(3*time.Hour), 100); !within || !decided || reads != 1 {
		t.Fatalf("first: within %v decided %v reads %d", within, decided, reads)
	}
	if within, decided := p.lineBoundByHours(ctx, text(100), byHourOf(text(100)), h0, h0.Add(3*time.Hour-time.Nanosecond), 100); !within || !decided || reads != 1 {
		t.Fatalf("inside: within %v decided %v reads %d, want a lookup", within, decided, reads)
	}
	if _, decided := p.lineBoundByHours(ctx, text(15), byHourOf(text(15)), h0, h0.Add(3*time.Hour-time.Nanosecond), 15); decided {
		t.Fatal("a sum past the budget with no hour past it must stay open")
	}
	if within, decided := p.lineBoundByHours(ctx, text(5), byHourOf(text(5)), h0, h0.Add(3*time.Hour-time.Nanosecond), 5); !decided || within {
		t.Fatalf("an hour past the budget: within %v decided %v, want past it", within, decided)
	}
}

func byHourOf(text string) string {
	return strings.Replace(text, " stats count_uniq(", " stats by (_time:1h) count_uniq(", 1)
}
