package proxy

import (
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// TestLogfmtFlagCandidatesHoldEveryLine holds the flag screen's plain shape (lower.LogfmtFlagCandidates) to Loki's
// readers as the proxy models them (templateLogfmtStrictPairs, lokiLogfmtPairs, both held to Loki's engine): a line
// the screen leaves out is read by the flags as without them (logfmtLineNeutral), over generated lines of the bytes
// the readers split on. Real VictoriaLogs reading the regexps over Loki's own answers is
// TestLogfmtIdentityScreenMatchesLoki's.
func TestLogfmtFlagCandidatesHoldEveryLine(t *testing.T) {
	plain := func(keepEmpty bool) *regexp.Regexp {
		f, ok := lower.LogfmtFlagCandidates(keepEmpty).(logsql.FieldFilter)
		if !ok || !f.Negate || f.Op != logsql.FieldOpRegexp || f.Field != "_msg" {
			t.Fatalf("the screen is %v, not a negated _msg regexp", lower.LogfmtFlagCandidates(keepEmpty))
		}
		return regexp.MustCompile(f.Value)
	}
	strictPlain, keepPlain := plain(false), plain(true)
	stages := []struct {
		stage *logqlpkg.ParserStage
		re    *regexp.Regexp
	}{
		{&logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, Strict: true}, strictPlain},
		{&logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, KeepEmpty: true}, keepPlain},
		{&logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, Strict: true, KeepEmpty: true}, keepPlain},
	}
	alphabet := []string{"a", "b", "k", "Z", "0", "=", "=", "=", `"`, `"`, `"`, `\`, `\`, " ", " ", "\t", "\x01", "\x7f",
		"é", "�", "\xff", "K", ".", ":", "/", "-", "{", "'", "n", "u"}
	// --keep-empty under a sum by a label (lower.LogfmtKeepEmptyGroupCandidates): a line the group filter leaves out
	// has the label, and the error label, the bare reader gives it, with Loki's parser hints and without them.
	keepEmpty, bare := &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, KeepEmpty: true}, &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt}
	type groupScreen struct {
		group string
		re    *regexp.Regexp
	}
	var groups []groupScreen
	for _, g := range []string{"a", "level", "k", "Z"} {
		f, ok := lower.LogfmtKeepEmptyGroupCandidates([]string{g})
		any, isAny := f.(logsql.AnyOf)
		if !ok || !isAny || len(any) != 1 {
			t.Fatalf("group %s: screen %v", g, f)
		}
		groups = append(groups, groupScreen{g, regexp.MustCompile(any[0].(logsql.FieldFilter).Value)})
	}
	for _, g := range []string{"", "x_y", "_a", "0a", "a.b"} {
		if _, ok := lower.LogfmtKeepEmptyGroupCandidates([]string{g}); ok {
			t.Errorf("group %q screened: another key may be written as it", g)
		}
	}
	check := func(line string) {
		for _, s := range stages {
			if s.re.MatchString(line) && !logfmtLineNeutral(line, s.stage) {
				t.Fatalf("%q: left out by the screen (strict %v, keep-empty %v), read otherwise by the flags", line, s.stage.Strict, s.stage.KeepEmpty)
			}
		}
		for _, g := range groups {
			if g.re.MatchString(line) {
				continue
			}
			for _, hints := range [][]string{nil, {g.group}} {
				flagged, plain := map[string]string{}, map[string]string{}
				templateExpressionParse(keepEmpty, line, flagged, map[string]bool{}, hints)
				templateExpressionParse(bare, line, plain, map[string]bool{}, hints)
				for _, name := range []string{g.group, errorLabel} {
					f, fok := flagged[name]
					b, bok := plain[name]
					if f != b || fok != bok {
						t.Fatalf("%q: left out by the %s group screen (hints %v), %s %q/%v with --keep-empty, %q/%v without", line, g.group, hints, name, f, fok, b, bok)
					}
				}
			}
		}
	}
	for _, line := range logfmtIdentityHazards {
		check(line)
	}
	r := rand.New(rand.NewSource(11))
	plainLines, total := 0, 400000
	if raceDetectorEnabled {
		// The check shares nothing between goroutines: under the race detector a tenth of the lines keeps the
		// race shard's time without losing what the detector could find.
		total /= 10
	}
	for n := 0; n < total; n++ {
		var b strings.Builder
		for k, size := 0, 1+r.Intn(16); k < size; k++ {
			b.WriteString(alphabet[r.Intn(len(alphabet))])
		}
		check(b.String())
		// Lines of pairs, most of them plain: the screen must leave plain lines out, or it clears no window.
		var p strings.Builder
		for k, pairs := 0, 1+r.Intn(4); k < pairs; k++ {
			if k > 0 {
				p.WriteString(strings.Repeat(" ", 1+r.Intn(2)))
			}
			p.WriteString([]string{"a", "level", "k_1", "x.y", "ab", "Z", "k"}[r.Intn(7)])
			switch r.Intn(6) {
			case 0:
			case 1:
				p.WriteString("=")
			case 2:
				p.WriteString(`=""`)
			case 3:
				p.WriteString(`="` + alphabet[r.Intn(len(alphabet))] + ` v"`)
			default:
				p.WriteString("=" + alphabet[r.Intn(len(alphabet))] + "v")
			}
		}
		line := p.String()
		check(line)
		if strictPlain.MatchString(line) {
			plainLines++
		}
	}
	for line, want := range map[string]bool{
		`ts=1 level=info caller=handler.go:42 msg="request done" method=GET path=/x status=200 duration=5ms trace_id=00ff`: true,
		`level=info msg="GET /x?a=1&b=2" status=200`: true, `a= b`: true, `a=1  b=2 `: true, ``: true,
		`a=b=c`: false, `a="x`: false, `=a`: false, `a="x""`: false, `a="x\"y"`: false, `a=x"y`: false, `"k"=1`: false,
		"a=\xff": false, "é=1": false, "a=1\x01=2": false, `a="x"=y`: false,
	} {
		if got := strictPlain.MatchString(line); got != want {
			t.Errorf("%q: plain %v, want %v", line, got, want)
		}
	}
	if plainLines < total/10 {
		t.Fatalf("%d of %d generated pair lines are plain: the screen clears too few", plainLines, total)
	}
	t.Logf("%d of %d generated pair lines plain under --strict", plainLines, total)
}

// A wrapped --strict query whose window holds more distinct lines than the series limit (a key on every line) is
// answered by the flag screen (serveFlagsByCandidates) in a bounded number of reads, whatever the window's lines: a
// window of plain lines alone is the query without the flag, asked through the handlers, and no entry is read; a
// window with a line --strict rejects is Loki's pipeline error at the first step reading it, read from that step's
// window alone, to the byte the entry read of the whole range writes (the screen turned off).
//
// conformance: semantics/logfmt-strict-parser-error-not-raised, semantics/logfmt-flags-bare-metric-identity
func TestLogfmtFlagScreenPastTheLimit(t *testing.T) {
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Hour)
	start := end.Add(-30 * time.Minute)
	const every = 50 * time.Millisecond
	first := start.Add(-time.Minute)
	plain := regexp.MustCompile(lower.LogfmtFlagCandidates(false).(logsql.FieldFilter).Value)
	for _, c := range []struct {
		q                   string
		bad, paged, refused bool
		badLine             string
	}{
		{q: `sum by (method) (bytes_rate({app="a"} | logfmt --strict [1m]))`},
		{q: `sort_desc(sum by (method) (count_over_time({app="a"} | logfmt --strict [1m])))`, refused: true},
		{q: `topk(1, sum by (method) (count_over_time({app="a"} | logfmt --strict [1m])))`, refused: true},
		// Under --keep-empty alone, a sum by a label no line writes without a value.
		{q: `sum by (method) (count_over_time({app="a"} | logfmt --keep-empty [1m]))`},
		{q: `sum by (method) (count_over_time({app="a"} | logfmt --strict [1m]))`, bad: true},
		// Under Loki's parser hints (a sum by the grouping) the reader stops at its hinted key: a line broken after
		// it is not rejected.
		{q: `sum by (method) (count_over_time({app="a"} | logfmt --strict [1m]))`, badLine: `method=GET k="unterminated`},
		// More candidate groups than the limit (escaped quotes, read alike), all after the rejected row: the page of
		// the first candidate rows finds it.
		{q: `sum by (method) (count_over_time({app="a"} | logfmt --strict [1m]))`, bad: true, paged: true},
		// An aggregation whose operand series are the whole parsed label sets: not screened.
		{q: `avg by (method) (count_over_time({app="a"} | logfmt --strict [1m]))`, refused: true},
	} {
		t.Run(c.q, func(t *testing.T) {
			failing := start.Add(20 * time.Minute)
			line := func(at time.Time) string {
				switch {
				case at.Equal(failing) && c.badLine != "":
					return c.badLine
				case c.bad && at.Equal(failing):
					return `k="unterminated method=GET`
				case c.paged && at.After(failing) && at.UnixMilli()%9 == 0:
					return fmt.Sprintf(`method=GET k%d="a \"b\""`, at.UnixMilli()) // a candidate --strict reads
				case at.UnixMilli()%7 == 0:
					return fmt.Sprintf(`method=GET k%d="a b"`, at.UnixMilli()) // a quoted value: plain
				}
				return fmt.Sprintf("method=GET k%d=1", at.UnixMilli())
			}
			var mu sync.Mutex
			screen := true
			askAfter := false // FlagScreenAskAfter: the requests a request sends do not depend on scheduling
			calls := map[string]int{}
			var widest time.Duration
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				query := r.Form.Get("query")
				stamp := func(v string) time.Time {
					if ns, err := strconv.ParseInt(v, 10, 64); err == nil {
						return time.Unix(0, ns)
					}
					at, _ := time.Parse(time.RFC3339Nano, v)
					return at
				}
				from, to := stamp(r.Form.Get("start")), stamp(r.Form.Get("end"))
				lines := func(fn func(at time.Time)) {
					for at := first; !at.After(end); at = at.Add(every) {
						if !at.Before(from) && !at.After(to) {
							fn(at)
						}
					}
				}
				candidates := func() map[string]time.Time {
					out := map[string]time.Time{}
					lines(func(at time.Time) {
						if l := line(at); !plain.MatchString(l) {
							if seen, ok := out[l]; !ok || at.Before(seen) {
								out[l] = at
							}
						}
					})
					return out
				}
				mu.Lock()
				defer mu.Unlock()
				switch r.URL.Path {
				case "/select/logsql/field_names":
					_, _ = w.Write([]byte(`{"values":[{"value":"_msg","hits":100},{"value":"app","hits":100}]}`))
				case "/select/logsql/stream_field_names":
					_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
				case "/select/logsql/stats_query_range":
					calls["stats"]++
					if !strings.HasSuffix(query, "| stats count() as c") {
						_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
						return
					}
					step, _ := time.ParseDuration(r.Form.Get("step"))
					counts := map[int64]int{}
					lines(func(at time.Time) { counts[from.Add(at.Sub(from).Truncate(step)).Unix()]++ })
					var values []string
					for at := from; at.Before(to); at = at.Add(step) {
						if n := counts[at.Unix()]; n > 0 {
							values = append(values, fmt.Sprintf(`[%d,"%d"]`, at.Unix(), n))
						}
					}
					_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[` + strings.Join(values, ",") + `]}]}}`))
				case "/select/logsql/query":
					switch {
					case strings.Contains(query, `_msg:~"method`) && strings.Contains(query, "count_uniq("):
						calls["candidates"]++ // --keep-empty under a sum by method: no line writes method without a value
						_, _ = w.Write([]byte(`{"n":"0"}` + "\n"))
					case strings.Contains(query, `method\"?=.*`) && !strings.Contains(query, `[!#-<>-~]+`) && !strings.Contains(query, `=\"(?:[^`) && strings.Contains(query, "count_uniq("):
						calls["alike"]++ // no line writes method twice
						_, _ = w.Write([]byte(`{"n":"0"}` + "\n"))
					case strings.Contains(query, "NOT _msg:~") && strings.Contains(query, "count_uniq("):
						calls["candidates"]++
						if !screen {
							http.Error(w, "screen off", http.StatusServiceUnavailable)
							return
						}
						fmt.Fprintf(w, `{"n":"%d"}`+"\n", len(candidates()))
					case strings.Contains(query, "NOT _msg:~") && strings.Contains(query, "min(_time)"):
						calls["list"]++
						for l, at := range candidates() {
							fmt.Fprintf(w, `{"_stream":"{app=\"a\"}","level":"","detected_level":"","_msg":%q,"n":%q}`+"\n", l, at.UTC().Format(time.RFC3339Nano))
						}
					case strings.Contains(query, "NOT _msg:~") && strings.Contains(query, "| sort by (_time) limit "):
						calls["page"]++
						n, _ := strconv.Atoi(query[strings.LastIndex(query, " limit ")+7 : strings.Index(query[strings.LastIndex(query, " limit "):], " |")+strings.LastIndex(query, " limit ")])
						lines(func(at time.Time) {
							if l := line(at); !plain.MatchString(l) && n > 0 {
								n--
								fmt.Fprintf(w, `{"_time":%q,"_stream":"{app=\"a\"}","level":"","detected_level":"","_msg":%q}`+"\n", at.UTC().Format(time.RFC3339Nano), l)
							}
						})
					case strings.Contains(query, "count_uniq("):
						calls["bound"]++
						_, _ = w.Write([]byte(`{"n":"1000000"}` + "\n"))
					case strings.Contains(query, "uniq by ("), strings.Contains(query, "| stats"):
						calls["other"]++
					default:
						calls["rows"]++
						widest = max(widest, to.Sub(from))
						lines(func(at time.Time) {
							fmt.Fprintf(w, `{"_time":%q,"_stream":"{app=\"a\"}","app":"a","_msg":%q}`+"\n", at.UTC().Format(time.RFC3339Nano), line(at))
						})
					}
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			ask := func(q string, screened bool) (*httptest.ResponseRecorder, map[string]int, time.Duration) {
				mu.Lock()
				screen, calls, widest = screened, map[string]int{}, 0
				mu.Unlock()
				p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
					LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 30,
					FlagScreenAskAfter: askAfter})
				if err != nil {
					t.Fatal(err)
				}
				defer closeTestProxy(p)
				params := url.Values{"query": {q}, "start": {fmt.Sprint(start.UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
				rec := httptest.NewRecorder()
				p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
				mu.Lock()
				defer mu.Unlock()
				return rec, calls, widest
			}
			got, reads, wide := ask(c.q, true)
			total := 0
			for _, n := range reads {
				total += n
			}
			if c.refused {
				if reads["candidates"] != 0 {
					t.Fatalf("reads %v: want no screen", reads)
				}
				return
			}
			// The screen reads the window's candidate rows first (a page of at most the series limit plus one): a window with
			// no more is answered by that read alone; one with more goes on to the count (and the page or the list).
			if reads["candidates"] > 1 || reads["candidates"]+reads["page"] < 1 || total > 12 {
				t.Fatalf("reads %v: want the screen once and a bounded answer", reads)
			}
			if !c.bad {
				want, _, _ := ask(logqlpkg.StripParserFlags(c.q), true)
				if got.Code != want.Code || got.Body.String() != want.Body.String() || reads["list"] != 0 && c.badLine == "" {
					t.Fatalf("screened %d %.300s (reads %v)\nunflagged %d %.300s", got.Code, got.Body.String(), reads, want.Code, want.Body.String())
				}
				return
			}
			whole, wholeReads, _ := ask(c.q, false)
			if got.Code != http.StatusBadRequest || got.Code != whole.Code || got.Body.String() != whole.Body.String() || !strings.Contains(got.Body.String(), "LogfmtParserErr") {
				t.Fatalf("screened %d %.300s (reads %v)\nwhole %d %.300s (reads %v)", got.Code, got.Body.String(), reads, whole.Code, whole.Body.String(), wholeReads)
			}
			// The failing step's window, and under the parser hints the first step's, read beside the screen
			// (screenFlagsOrFirstStep).
			wantPages := 1
			if c.paged {
				wantPages = 2
			}
			if reads["list"] != 0 || reads["page"] != wantPages || c.paged != (reads["candidates"] == 1) || reads["rows"] < 1 || reads["rows"] > 2 || wide > 2*time.Minute {
				t.Fatalf("reads %v, widest entry read %v: want the failing step's window alone", reads, wide)
			}
			// With FlagScreenAskAfter the first window is read before the screen, and the screen starts only when
			// that window decides nothing: the same reads every time, where the screen started beside the window and
			// canceled by its verdict reaches VictoriaLogs or not by scheduling alone (the replays of recorded
			// requests of TestPlanMatchesLokiOnMetricQueries flaked on it).
			askAfter = true
			steady, _, _ := ask(c.q, true)
			_, want, _ := ask(c.q, true)
			for i := 0; i < 25; i++ {
				if again, got, _ := ask(c.q, true); fmt.Sprint(got) != fmt.Sprint(want) || again.Body.String() != steady.Body.String() {
					t.Fatalf("run %d: reads %v, want %v (the same as the first)", i, got, want)
				}
			}
		})
	}
}
