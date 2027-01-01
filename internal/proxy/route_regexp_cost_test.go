package proxy

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp/syntax"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// routeRegexp is one regexp of a LogsQL query and where it stands: "filter" (field:~"re", ~"re", re(), also inside an
// if condition), "stream" (name=~"re" inside {}), "replace_regexp" or "extract_regexp". VictoriaLogs simplifies, and
// prints, the first two on every query parse; it compiles the two pipes' as written.
type routeRegexp struct{ kind, pattern string }

// logsqlRegexps are the regexps of a LogsQL query, by VictoriaLogs' tokens. It fails on a construct it cannot read,
// so that no regexp is left out unseen.
func logsqlRegexps(query string) ([]routeRegexp, error) {
	var toks []logsql.Token
	s := logsql.NewScanner(query)
	for tk := s.Next(); tk.Typ != logsql.TokEOF; tk = s.Next() {
		// The scanner has no token for the math pipe's operators (% and ^); it moves past one character. A string that
		// does not lex is another error.
		if tk.Typ == logsql.TokError && !strings.HasPrefix(tk.Val, "unexpected character: ") {
			return nil, fmt.Errorf("%s in %s", tk.Val, query)
		}
		toks = append(toks, tk)
	}
	quoted := func(i int) bool {
		return i < len(toks) && (toks[i].Typ == logsql.TokString || toks[i].Typ == logsql.TokRawString)
	}
	var out []routeRegexp
	braces := 0
	for i, tk := range toks {
		kind, j := "", i+1
		switch tk.Typ {
		case logsql.TokLBrace:
			braces++
		case logsql.TokRBrace:
			braces--
		case logsql.TokTilde, logsql.TokColonTilde:
			kind = "filter"
		case logsql.TokReMatch, logsql.TokReNotMatch:
			if kind = "filter"; braces > 0 {
				kind = "stream"
			}
		case logsql.TokIdent:
			switch tk.Val {
			case "re":
				if j < len(toks) && toks[j].Typ == logsql.TokLParen {
					kind, j = "filter", j+1
				}
			case "replace_regexp", "extract_regexp":
				kind = tk.Val
				if j < len(toks) && toks[j].Val == "if" { // the pipe's condition: its regexps are filters
					for depth := 0; j < len(toks); j++ {
						if toks[j].Typ == logsql.TokLParen {
							depth++
						} else if toks[j].Typ == logsql.TokRParen {
							if depth--; depth == 0 {
								j++
								break
							}
						}
					}
				}
				if j < len(toks) && toks[j].Typ == logsql.TokLParen {
					j++
				}
			}
		}
		if kind == "" {
			continue
		}
		if !quoted(j) {
			return nil, fmt.Errorf("no quoted regexp after %q in %s", tk.Val, query)
		}
		out = append(out, routeRegexp{kind, toks[j].Val})
	}
	return out, nil
}

func TestLogsqlRegexps(t *testing.T) {
	got, err := logsqlRegexps(`{a=~"s",b!~"n"} ~"msg" f:~"f1" -f:~"f2" x:re("f3") | math (_time % 10) as p ` +
		`| replace_regexp if (d:~"c1" or e:~"c2") ("r","${1}") at d | extract_regexp "(?P<x>e)" from f ` +
		`| stats count() if (g:~"s1") c`)
	if err != nil {
		t.Fatal(err)
	}
	want := []routeRegexp{{"stream", "s"}, {"stream", "n"}, {"filter", "msg"}, {"filter", "f1"}, {"filter", "f2"}, {"filter", "f3"},
		{"replace_regexp", "r"}, {"filter", "c1"}, {"filter", "c2"}, {"extract_regexp", "(?P<x>e)"}, {"filter", "s1"}}
	if !slices.Equal(got, want) {
		t.Errorf("regexps %q, want %q", got, want)
	}
}

// routeRegexps are the regexps of every LogsQL query the route-parity run sends (TestPlanRouteParity: the plan corpus,
// every request profile, both stub answers), each with one LogQL query that sends it.
var routeRegexps = struct {
	once sync.Once
	seen map[routeRegexp]string
	err  error
}{}

func collectRouteRegexps(t *testing.T) map[routeRegexp]string {
	t.Helper()
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every plan corpus row on a fresh proxy; run without -short")
	}
	routeRegexps.once.Do(func() {
		defer querycorpus.PauseRecording()()
		seen := map[routeRegexp]string{}
		read := map[string]bool{}
		for _, row := range routeRows(t, filepath.Join("..", ".."), 0) {
			for _, rp := range routeRowProfiles(row, routeProfiles()) {
				for _, data := range []bool{true, false} {
					for _, call := range runRoute(t, row.q, row.rangeDur, rp, data).Calls {
						_, raw, _ := strings.Cut(call, "?")
						form, err := url.ParseQuery(raw)
						if err != nil {
							routeRegexps.err = err
							return
						}
						q := form.Get("query")
						if read[q] {
							continue
						}
						read[q] = true
						res, err := logsqlRegexps(q)
						if err != nil {
							routeRegexps.err = err
							return
						}
						for _, re := range res {
							if old, ok := seen[re]; !ok || len(row.q) < len(old) {
								seen[re] = row.q
							}
						}
					}
				}
			}
		}
		routeRegexps.seen = seen
	})
	if routeRegexps.err != nil {
		t.Fatal(routeRegexps.err)
	}
	// The run must have reached the regexps known to be in it, or a change of the harness hides them all.
	for _, re := range []routeRegexp{{"filter", translate.UnwrapLeadingZeroRegexp}, {"filter", translate.UnwrapNotANumberRegexp}} {
		if _, ok := routeRegexps.seen[re]; !ok {
			t.Fatalf("the route-parity run sent no %q", re)
		}
	}
	return routeRegexps.seen
}

func sortedRouteRegexps(seen map[routeRegexp]string) []routeRegexp {
	return slices.SortedFunc(maps.Keys(seen), func(a, b routeRegexp) int {
		return strings.Compare(a.kind+"\x00"+a.pattern, b.kind+"\x00"+b.pattern)
	})
}

// regexpPrintBound is the most one print of a filter regexp may take. A class closed under case folding that holds
// the ASCII letters takes about a millisecond (logsql.FoldBreak); the regexps the proxy sends take microseconds.
const regexpPrintBound = 200 * time.Microsecond

// regexpPrintCost is the fastest of three prints of the parsed regexp: the step VictoriaLogs repeats while it
// simplifies a filter regexp.
func regexpPrintCost(pattern string) (time.Duration, error) {
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return 0, err
	}
	best := time.Duration(1<<63 - 1)
	for range 3 {
		start := time.Now()
		_ = re.String()
		if d := time.Since(start); d < best {
			best = d
		}
	}
	return best, nil
}

// No filter regexp of the LogsQL the route-parity run sends costs VictoriaLogs milliseconds to parse. The check times
// Go's regexp/syntax print, which is where VictoriaLogs spends that time; TestRouteRegexpParseCostOnVictoriaLogs
// measures VictoriaLogs itself.
//
// conformance: quality/unwrap-gate-regexp-parse-cost
func TestRouteRegexpsParseCheaply(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("timing under the race detector")
	}
	slow := `[^0-9.]`
	if d, err := regexpPrintCost(slow); err != nil || d <= regexpPrintBound {
		t.Fatalf("%s prints in %v (%v): the bound %v no longer tells a slow spelling apart", slow, d, err, regexpPrintBound)
	}
	seen := collectRouteRegexps(t)
	checked := 0
	for _, re := range sortedRouteRegexps(seen) {
		if re.kind != "filter" && re.kind != "stream" {
			continue
		}
		checked++
		d, err := regexpPrintCost(re.pattern)
		if err != nil {
			t.Errorf("%s %q: %v (sent for %s)", re.kind, re.pattern, err, seen[re])
		} else if d > regexpPrintBound {
			t.Errorf("%s regexp %q takes %v to print, so VictoriaLogs pays milliseconds to parse it on every query (logsql.NotInAtEdge, vlNotInRun); sent for %s",
				re.kind, re.pattern, d, seen[re])
		}
	}
	t.Logf("%d filter and stream regexps of %d", checked, len(seen))
}

const (
	// vlRegexpParseBound is the most a regexp may add to a VictoriaLogs query over no data.
	vlRegexpParseBound = 2 * time.Millisecond
	// A regexp whose program is longer than this costs by its own size, which is the query's (a line filter of
	// thousands of characters), not by how the proxy spells it.
	vlRegexpOwnSizeInsts = 4000
)

// VictoriaLogs itself (test/oracle/vl serve, v1.49.0 and v1.56.0, no data) parses every regexp of the route-parity
// run's LogsQL within vlRegexpParseBound, in the place each regexp stands.
//
// conformance: quality/unwrap-gate-regexp-parse-cost
func TestRouteRegexpParseCostOnVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs VictoriaLogs' own storage and query code: LVP_RUN_ORACLES=1")
	}
	seen := collectRouteRegexps(t)
	query := func(re routeRegexp) string {
		q := strconv.Quote(re.pattern)
		switch re.kind {
		case "stream":
			return `{app=~` + q + `} | stats count() c`
		case "replace_regexp":
			return `* | replace_regexp (` + q + `, "x") at _msg | stats count() c`
		case "extract_regexp":
			return `* | extract_regexp ` + q + ` from _msg | stats count() c`
		}
		return `_msg:~` + q + ` | stats count() c`
	}
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}} {
		vl, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{{}})
		if err != nil {
			t.Fatal(err)
		}
		defer vl.Stop()
		once := func(q string) time.Duration {
			start := time.Now()
			resp, err := http.PostForm(vl.URL+"/select/logsql/query", url.Values{"query": {q}, "limit": {"1"}})
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil || resp.StatusCode != http.StatusOK {
				t.Fatalf("%s: %.200s: %d %.200s %v", v.version, q, resp.StatusCode, body, err)
			}
			if !json.Valid(body) && len(body) > 0 {
				t.Fatalf("%s: %.200s: %.200s", v.version, q, body)
			}
			return time.Since(start)
		}
		fastest := func(q string, n int) time.Duration {
			best := once(q)
			for range n - 1 {
				if d := once(q); d < best {
					best = d
				}
			}
			return best
		}
		base := fastest(query(routeRegexp{"filter", "ab.c"}), 30)
		for _, p := range [][2]string{{`(^|[^0-9.])0[0-9]`, translate.UnwrapLeadingZeroRegexp}, {`[^0-9.]`, translate.UnwrapNotANumberRegexp}} {
			t.Logf("%s: %q adds %v, its spelling %q adds %v", v.version, p[0], fastest(query(routeRegexp{"filter", p[0]}), 20)-base, p[1], fastest(query(routeRegexp{"filter", p[1]}), 20)-base)
		}
		worst, over := time.Duration(0), 0
		for _, re := range sortedRouteRegexps(seen) {
			parsed, err := syntax.Parse(re.pattern, syntax.Perl)
			if err != nil {
				t.Fatalf("%q: %v", re.pattern, err)
			}
			prog, err := syntax.Compile(parsed.Simplify())
			if err != nil {
				t.Fatalf("%q: %v", re.pattern, err)
			}
			d := fastest(query(re), 3) - base
			if d > vlRegexpParseBound {
				d = fastest(query(re), 20) - base
			}
			if len(prog.Inst) > vlRegexpOwnSizeInsts {
				over++
				t.Logf("%s: %s regexp of %d characters, %d instructions: %v (its own size)", v.version, re.kind, len(re.pattern), len(prog.Inst), d)
				continue
			}
			if d > worst {
				worst = d
			}
			if d > vlRegexpParseBound {
				t.Errorf("%s: %s regexp %q adds %v to a query over no data; sent for %s", v.version, re.kind, re.pattern, d, seen[re])
			}
		}
		t.Logf("%s: %d regexps, %d costing by their own size, the slowest of the rest %v (a trivial query %v)", v.version, len(seen), over, worst, base)
	}
}
