package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"unicode"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// A numeric, duration or bytes equality in a label filter after a json or logfmt parser is served from the plan, in
// a log query and under a metric: the value is compared as a number (a range pair, its negation for !=), where the
// string translator writes the literal's exact text (semantics/label-filter-numeric-equality; the answers are held to
// Loki by TestNumericEqualityAfterParserMatchesLoki in internal/queryplan/lower). With -query-plan-lowering off the
// translator's text is sent, and so is it for a comparison with a signed number, which the plan does not serve yet.
//
// conformance: semantics/label-filter-numeric-equality
func TestNumericEqualityServedFromPlan(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	ctx := context.Background()
	on := newLoweringProfileProxy(t, "underscores", func(c *Config) { c.LabelStyle = LabelStyleUnderscores }, "")
	off := newLoweringProfileProxy(t, "underscores", func(c *Config) { c.LabelStyle = LabelStyleUnderscores; c.DisableQueryPlanLowering = true }, "")
	for _, c := range []struct{ q, served string }{
		{`{app="a"} | json | status == 500`, `(status:>=500 status:<=500) __lvp_nc1:=""`},
		{`{app="a"} | logfmt | status = 500`, `(status:>=500 status:<=500) __lvp_nc1:=""`},
		{`{app="a"} | json | status >= 500`, `(status:>=500) __lvp_nc1:=""`},
		{`sum(count_over_time({app="a"} | json | size > 1KB [5m]))`, `(size:>1000) __lvp_nc1:=""`},
		{`{app="a"} | json | status != 200 | status != 404`, `status:>=200 status:<=200`},
		{`sum(count_over_time({app="a"} | json | status == 500 [5m]))`, `status:>=500 status:<=500`},
		{`sum by (app) (rate({app="a"} | logfmt | d = 5s [1m]))`, `d:>=5000000000 d:<=5000000000`},
	} {
		t.Run(c.q, func(t *testing.T) {
			got, err := on.translateLogResponseQuery(ctx, c.q)
			if err != nil || !strings.Contains(got, c.served) {
				t.Errorf("served %q %v, want the plan's numeric comparison %q", got, err, c.served)
			}
			legacy, err := off.translateLogResponseQuery(ctx, c.q)
			if err != nil || legacy == got || strings.Contains(legacy, c.served) {
				t.Errorf("with the lowering off %q %v, want the translator's text", legacy, err)
			}
		})
	}
	// A signed number is a class of its own (semantics/translator-writes-signed-number-with-blank): not served here.
	q := `{app="a"} | json | status == 500 | v = -5`
	got, _ := on.translateLogResponseQuery(ctx, q)
	legacy, _ := off.translateLogResponseQuery(ctx, q)
	if got != legacy {
		t.Errorf("%q: served %q, want the translator's %q", q, got, legacy)
	}
}

// The numeric equality fence fires on every query whose plan writes a numeric equality after a parser, whatever the
// spelling: its text screen (equalityBeforeNumber, a json or logfmt word) never turns one away. The plan is the one of
// the text the handlers read (RequestQueryText) for a query the validation accepts: a query it rejects is answered
// Loki's 400 before any response cache holds an answer for it, whatever its key. strings.TrimSpace (dynamicQuery) also
// strips characters the LogQL lexer does not skip (\v, \f, U+0085, U+00A0 and the other Unicode spaces), so the plan
// of the trimmed text is no plan of the query as sent when one of them is at either end.
//
// conformance: semantics/label-filter-numeric-equality
func FuzzNumericEqualityFence(f *testing.F) {
	for _, q := range []string{
		`{app="x"} | json | status = 200`, `{app="x"} | JSON | status == 2e2`, `{app="x"} | logfmt | d != 5s`,
		`sum(count_over_time({app="x"} | logfmt | size = 1KB [5m]))`, "{app=\"x\"} |#c\n json | status=\t.5",
		`{app="x"} | json | status >= 200`, `{app="x"} | json | a="=5" | b = -3`, `{app="x"} | logfmt | n==+1`,
		"{app=\"x\"} | json | status >#c\n 500", `sum(rate({app="x"} | LOGFMT | d<=1.5s [5m]))`, `{app="x"} | json | size < .5KB`,
	} {
		f.Add(q)
	}
	f.Fuzz(func(t *testing.T, q string) {
		if len(q) > 512 {
			return
		}
		text := RequestQueryText(q)
		if validateLogQLSyntax(text) != "" {
			return
		}
		plan := resolvedPlan(fenceVariablesResolved(dynamicQuery(text)))
		if plan == nil || !lower.WritesNumericEquality(plan) {
			return
		}
		if numericEqualityResponseKeyVersion(q) == "" || numericEqualityResponseKeyVersion(text) == "" {
			t.Fatalf("%q: the plan writes a numeric equality, the fence does not fire", q)
		}
	})
}

// numericEqualityBlankClassBases are numeric equalities after a parser, a log query and a metric one, split into
// their tokens: TestNumericEqualityFenceBlankClass joins the tokens with each blank in turn.
var numericEqualityBlankClassBases = [][]string{
	{`{app="x"}`, "|", "logfmt", "|", "status", "=", "200"},
	{"sum", "(", "count_over_time", "(", `{app="x"}`, "|", "json", "|", "status", "==", "2e2", "[5m]", ")", ")"},
	{`{app="x"}`, "|", "json", "|", "status", ">=", "500"},
	{"sum", "(", "rate", "(", `{app="x"}`, "|", "logfmt", "|", "b", "<", "1.5KB", "[5m]", ")", ")"},
}

// Every character Go calls white space, and every character that starts no token (a control character, one of $&;?\~,
// a non-ASCII character that is no letter), at either end of a numeric equality after a parser and between any two of
// its tokens, gives a spelling that is either rejected with the validation's error (Loki's lexer skips only a space, a
// tab, a line feed and a carriage return, and a `#` comment) before any VictoriaLogs call or cached answer, or one
// whose response keys carry the numeric equality fence when its plan writes one. The lexer's own blanks and comments
// keep the equality. FuzzNumericEqualityFence found `{}|logfmt|A=0\f`: the trailing form feed is no blank to the
// lexer, and the query is Loki's 400.
//
// conformance: semantics/label-filter-numeric-equality
func TestNumericEqualityFenceBlankClass(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	blanks := []string{" ", "\t", "\n", "\r", "#c\n", " # =\v0\n"}
	var nonLexer []string
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if unicode.IsSpace(r) && !isLokiLexerBlankRune(r) {
			nonLexer = append(nonLexer, string(r))
		}
	}
	if all := strings.Join(nonLexer, ""); len(nonLexer) < 20 || !strings.HasPrefix(all, "\v\f\u0085\u00a0") || !strings.HasSuffix(all, "\u3000") {
		t.Fatalf("white space outside the lexer's blanks: %+q", nonLexer)
	}
	noToken := []string{"\x7f", "$", "&", ";", "?", "\\", "~", "\u00b2", "\u20ac", "\u200b", "\ufeff"}
	for c := byte(0); c < ' '; c++ {
		if !isLokiLexerBlankRune(rune(c)) && !unicode.IsSpace(rune(c)) {
			noToken = append(noToken, string(c))
		}
	}
	var calls atomic.Int64
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1) }))
	defer vl.Close()
	p := newTestProxy(t, vl.URL)
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	serve := func(route, query string) *httptest.ResponseRecorder {
		v := url.Values{"query": {query}, "start": {"1700000000"}, "end": {"1700003600"}, "step": {"60"}}
		req := httptest.NewRequest(http.MethodGet, route+"?"+v.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", "0")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		return w
	}
	fenced, rejected, other := 0, 0, 0
	check := func(q string, holds bool) {
		t.Helper()
		text := RequestQueryText(q)
		if msg := validateLogQLSyntax(text); msg != "" {
			rejected++
			for _, route := range []string{"/loki/api/v1/query_range", "/loki/api/v1/query"} {
				calls.Store(0)
				w := serve(route, q)
				entries, _ := p.cache.Size()
				if w.Code != http.StatusBadRequest || calls.Load() != 0 || entries != 0 {
					t.Fatalf("%+q on %s: %d after %d VictoriaLogs calls with %d cached entries, want the validation's 400 (%s) before any",
						q, route, w.Code, calls.Load(), entries, msg)
				}
			}
			return
		}
		plan := resolvedPlan(fenceVariablesResolved(dynamicQuery(text)))
		if plan == nil || !lower.WritesNumericEquality(plan) {
			if holds {
				t.Fatalf("%+q: accepted, and its plan writes no numeric equality", q)
			}
			other++
			return
		}
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+url.Values{"query": {text}, "step": {"60"}}.Encode(), nil)
		version := numericEqualityResponseVersion
		if lower.SummedNumericFilter(plan) || lower.WritesKeptUnpack(plan) {
			version = numericSumStatsResponseVersion // a sum whose instant request VictoriaLogs' stats answer
		}
		for _, site := range []responseKeySite{responseKeyCompatQuery, responseKeyCompatQueryRange, responseKeyInnerQueryRange} {
			if !strings.Contains(responseKeyFences(r, text, site), version) {
				t.Fatalf("%+q: accepted, its plan writes a numeric equality, and key site %d carries no fence", q, site)
			}
		}
		fenced++
	}
	for _, tokens := range numericEqualityBlankClassBases {
		plain := strings.Join(tokens, " ")
		for k, b := range append(append(blanks, nonLexer...), noToken...) {
			holds := k < len(blanks)
			check(b+plain, holds)
			check(plain+b, holds)
			for i := 1; i < len(tokens); i++ {
				check(strings.Join(tokens[:i], " ")+b+strings.Join(tokens[i:], " "), holds)
			}
		}
	}
	if fenced == 0 || rejected == 0 {
		t.Fatalf("%d spellings fenced, %d rejected (%d accepted without the equality): the table no longer reaches both",
			fenced, rejected, other)
	}
	// The spellings the fuzz target found, rejected with Loki's text (test/oracle/loki check, Loki v3.7).
	for q, loki := range map[string]string{
		"{}|logfmt|A=0\f":              "parse error at line 1, col 15: syntax error: unexpected $end",
		"{app=\"x\"}|logfmt|A=0\u00a0": "parse error at line 1, col 22: syntax error: unexpected $end",
		"\f{app=\"x\"}|logfmt|A=0":     "parse error at line 1, col 1: syntax error: unexpected IDENTIFIER",
	} {
		if got := validateLogQLSyntax(RequestQueryText(q)); got != loki {
			t.Errorf("%+q: validation answers %q, Loki %q", q, got, loki)
		}
	}
}

// isLokiLexerBlankRune reports a character the LogQL lexer skips between tokens.
func isLokiLexerBlankRune(r rune) bool { return r == ' ' || r == '\t' || r == '\n' || r == '\r' }
