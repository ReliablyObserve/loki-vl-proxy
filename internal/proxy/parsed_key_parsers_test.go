package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// TestParsedKeyCutOf holds the cut of a parsed key sum: the `| logfmt` stage goes, every other stage, the range, the offset, the grouping and a ranking stay; any other pipeline has no cut.
//
// conformance: semantics/parsed-key-sum-skips-logfmt
func TestParsedKeyCutOf(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{`sum by (method) (count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ [5m]))`,
			`sum by (method) (count_over_time({app="a"} | json | drop __error__, __error_details__ [5m]))`},
		{`sum by (method) (rate({app="a"} |= "x" | logfmt | json | drop __error__, trace_id [5m] offset 1h))`,
			`sum by (method) (rate({app="a"} |= "x" | json | drop __error__, trace_id [5m] offset 1h))`},
		{`topk(2, sum by (method) (count_over_time({app="a"} | json | logfmt [1m])))`,
			`topk(2, sum by (method) (count_over_time({app="a"} | json [1m])))`},
	} {
		expr, err := logqlpkg.Parse(c.in)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := parsedKeyCutOf(expr)
		if want := logqlpkg.CanonicalSpelling(mustParse(t, c.want).String()); !ok || got != want {
			t.Errorf("%s: %q, %v, want %q", c.in, got, ok, want)
		}
		if again, _ := parsedKeyCutOf(expr); again != got || expr.String() != mustParse(t, c.in).String() {
			t.Errorf("%s: the cut changed the request's tree", c.in)
		}
	}
	for _, in := range []string{
		`sum by (method) (count_over_time({app="a"} | json [5m]))`,
		`sum by (method) (count_over_time({app="a"} | json | logfmt | logfmt [5m]))`,
		`sum by (method) (count_over_time({app="a"} | json | json | logfmt [5m]))`,
		`count_over_time({app="a"} | json | logfmt [5m])`,
		`sort(sum by (method) (count_over_time({app="a"} | json | logfmt [5m])))`,
		`sort_desc(sum by (method) (count_over_time({app="a"} | json | logfmt [5m])))`,
	} {
		expr, err := logqlpkg.Parse(in)
		if err != nil {
			t.Fatal(err)
		}
		if got, ok := parsedKeyCutOf(expr); ok {
			t.Errorf("%s: cut %q", in, got)
		}
	}
}

func mustParse(t *testing.T, q string) logqlpkg.Expr {
	t.Helper()
	e, err := logqlpkg.Parse(q)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// TestParsedKeyHazardPattern holds the logfmt key superset: every line from which a logfmt key named method can be
// read matches, a JSON object naming method only as a key does not.
//
// conformance: semantics/parsed-key-sum-skips-logfmt
func TestParsedKeyHazardPattern(t *testing.T) {
	p := streamGroupedTestProxy(t, "http://127.0.0.1:1", true)
	hazard := p.parsedKeyHazard(p.labelTranslator, streamGroupedCut{selector: mustParse(t, `count_over_time({app="a"}[1m])`).(*logqlpkg.RangeAggregation).Inner.(*logqlpkg.LogQuery).Selector, labels: []string{"method"}})
	if hazard == nil {
		t.Fatal("no hazard filter")
	}
	text := hazard.String()
	i := strings.Index(text, `_msg:~"`)
	if i < 0 {
		t.Fatalf("no message regexp in %s", text)
	}
	re := regexp.MustCompile(`method(?:[\x00-\x20=]|$)`)
	if !strings.Contains(text, `method(?:[\\x00-\\x20=]|$)`) {
		t.Errorf("hazard filter %s", text)
	}
	for _, line := range []string{"method=GET", "x method=GET", "a\tmethod=T", `{"msg":"x method=P"}`, `"method=Q`, "x method", "method"} {
		if !re.MatchString(line) {
			t.Errorf("%q: not matched", line)
		}
	}
	for _, line := range []string{`{"method":"GET"}`, `{"method": "GET"}`, `{"methods":"x"}`, `method_x=1`} {
		if re.MatchString(line) {
			t.Errorf("%q: matched", line)
		}
	}
	if p.parsedKeyHazard(p.labelTranslator, streamGroupedCut{selector: mustParse(t, `count_over_time({app="a"}[1m])`).(*logqlpkg.RangeAggregation).Inner.(*logqlpkg.LogQuery).Selector, labels: []string{"a-b"}}) != nil {
		t.Error("a key that is not a plain name has a hazard filter")
	}
}

// parsedKeyBackend answers the parsed key route's reads: the stream label check with a row (no stream holds the key),
// the logfmt key count with hazard per bucket, the fresh logfmt key read with fresh, the cut query's stats with two
// methods, and every other read with nothing; it records each request's path, query and start.
type parsedKeyBackend struct {
	mu            sync.Mutex
	sent          [][3]string
	hazard, fresh bool
}

func (b *parsedKeyBackend) serve(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		q := r.Form.Get("query")
		b.mu.Lock()
		b.sent = append(b.sent, [3]string{r.URL.Path, q, r.Form.Get("start")})
		hazard, fresh := b.hazard, b.fresh
		b.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		start, _ := parseVLStatsTime(r.Form.Get("start"))
		ts := time.Unix(0, start).Truncate(time.Minute).Add(time.Minute).Unix()
		switch {
		case strings.Contains(q, `(?:[\\x00-\\x20=]|$)`) && strings.HasSuffix(r.URL.Path, "/stats_query_range"):
			n := "0"
			if hazard {
				n = "1"
			}
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[%d,"%s"]]}]}}`, ts, n)
		case strings.Contains(q, `(?:[\\x00-\\x20=]|$)`):
			if fresh {
				fmt.Fprintf(w, `{"_time":"%s"}`+"\n", time.Unix(ts, 0).UTC().Format(time.RFC3339Nano))
			}
		case strings.Contains(q, `=~".+"}`):
			fmt.Fprintf(w, `{"_time":"%s"}`+"\n", time.Unix(ts, 0).UTC().Format(time.RFC3339Nano))
		case strings.HasSuffix(r.URL.Path, "/stats_query_range"):
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"method":"GET"},"values":[[%d,"2"]]},{"metric":{"method":"POST"},"values":[[%d,"1"]]}]}}`, ts, ts)
		case strings.HasSuffix(r.URL.Path, "/stats_query"):
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"method":"GET"},"value":[%d,"2"]}]}}`, ts)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (b *parsedKeyBackend) take() [][3]string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.sent
	b.sent = nil
	return out
}

// TestParsedKeyParsersRoute holds the parsed key route: with no logfmt key of the grouping key in the window it serves
// the json query's stats, reading no raw row; a logfmt key counted in a bucket, or found where the answer read fresh,
// sends the request on to the ordered JSON evaluator, which reads raw rows. The logfmt key count goes through the
// stats extent cache: a repeat of the window moved by a step counts only the buckets the first left out, another
// tenant counts its own, and a cache flush forgets them.
//
// conformance: semantics/parsed-key-sum-skips-logfmt
func TestParsedKeyParsersRoute(t *testing.T) {
	const q = `sum by (method) (count_over_time({app="api"} | json | logfmt | drop __error__, __error_details__ [5m]))`
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Hour)
	ask := func(p *Proxy, b *parsedKeyBackend, shift time.Duration, tenant string) (code int, body string, sent [][3]string) {
		t.Helper()
		form := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour + shift).Unix())}, "end": {fmt.Sprint(end.Add(shift).Unix())}, "step": {"60"}}
		got := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+form.Encode(), map[string]string{"X-Scope-OrgID": tenant})
		return got.Code, got.Body.String(), b.take()
	}
	raw := func(sent [][3]string) int {
		n := 0
		for _, s := range sent {
			if s[0] == "/select/logsql/query" && !strings.Contains(s[1], "| stats ") && !strings.HasSuffix(s[1], "| limit 1") {
				n++
			}
		}
		return n
	}
	hazardStarts := func(sent [][3]string) []string {
		var out []string
		for _, s := range sent {
			if strings.HasSuffix(s[0], "/stats_query_range") && strings.Contains(s[1], `(?:[\\x00-\\x20=]|$)`) {
				out = append(out, s[2])
			}
		}
		return out
	}
	for _, c := range []struct {
		name          string
		hazard, fresh bool
		served        bool
	}{
		{"no logfmt key", false, false, true},
		{"a logfmt key counted", true, false, false},
		// Cold, the count reads every bucket fresh after the answer's read: no second read (the fresh knob is never
		// asked).
		{"the count read fresh itself", false, true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := &parsedKeyBackend{hazard: c.hazard, fresh: c.fresh}
			p := streamGroupedTestProxy(t, b.serve(t).URL, true)
			code, body, sent := ask(p, b, 0, "fake")
			if code != http.StatusOK {
				t.Fatalf("status %d: %s", code, body)
			}
			if served := raw(sent) == 0; served != c.served {
				t.Errorf("served %v, want %v: %v", served, c.served, sent)
			}
			if c.served && !strings.Contains(body, `"method":"GET"`) {
				t.Errorf("answer %s", body)
			}
			if len(hazardStarts(sent)) != 1 {
				t.Errorf("logfmt key counts %v, want one", hazardStarts(sent))
			}
			for _, s := range sent {
				if strings.Contains(s[1], `(?:[\\x00-\\x20=]|$)`) && strings.HasSuffix(s[1], "| limit 1") {
					t.Errorf("a second logfmt key read over ranges the count read fresh: %v", s)
				}
			}
		})
	}
	t.Run("extent cache", func(t *testing.T) {
		b := &parsedKeyBackend{}
		p, err := New(Config{BackendURL: b.serve(t).URL, Cache: cache.New(time.Minute, 100), LogLevel: "error",
			TenantMap: map[string]TenantMapping{"team-a": {AccountID: "1"}, "team-b": {AccountID: "2"}}})
		if err != nil {
			t.Fatal(err)
		}
		p.queryPlanLowering = true
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		_, _, first := ask(p, b, 0, "team-a")
		_, _, moved := ask(p, b, time.Minute, "team-a")
		_, _, other := ask(p, b, time.Minute, "team-b")
		f, m, o := hazardStarts(first), hazardStarts(moved), hazardStarts(other)
		if len(f) != 1 || len(o) != 1 || f[0] != o[0] && o[0] < f[0] {
			t.Fatalf("first %v, other tenant %v", f, o)
		}
		for _, s := range m {
			if s <= f[0] {
				t.Errorf("the moved window counted from %s again (first from %s): %v", s, f[0], m)
			}
		}
		// A cache flush forgets the counts: the window is counted again.
		p.purgeLocalCaches()
		if _, _, again := ask(p, b, time.Minute, "team-a"); len(hazardStarts(again)) != 1 || hazardStarts(again)[0] > f[0] && hazardStarts(again)[0] != o[0] {
			t.Errorf("after a flush the logfmt key counts %v, want the whole window from %s", hazardStarts(again), o[0])
		}
	})
}

// TestSubtractTimeRanges holds the ranges the parsed key route reads again: the answer's fresh ranges the count did not
// read fresh itself.
//
// conformance: semantics/parsed-key-sum-skips-logfmt
func TestSubtractTimeRanges(t *testing.T) {
	at := func(m int) time.Time { return time.Unix(0, 0).Add(time.Duration(m) * time.Minute) }
	r := func(a, b int) [2]time.Time { return [2]time.Time{at(a), at(b)} }
	for _, c := range []struct {
		a, b, want [][2]time.Time
	}{
		{[][2]time.Time{r(0, 10)}, nil, [][2]time.Time{r(0, 10)}},
		{[][2]time.Time{r(0, 10)}, [][2]time.Time{r(0, 10)}, nil},
		{[][2]time.Time{r(0, 10)}, [][2]time.Time{r(-5, 20)}, nil},
		{[][2]time.Time{r(0, 10)}, [][2]time.Time{r(3, 5)}, [][2]time.Time{{at(0), at(3).Add(-time.Nanosecond)}, {at(5).Add(time.Nanosecond), at(10)}}},
		{[][2]time.Time{r(0, 10), r(20, 30)}, [][2]time.Time{r(8, 22)}, [][2]time.Time{{at(0), at(8).Add(-time.Nanosecond)}, {at(22).Add(time.Nanosecond), at(30)}}},
		{[][2]time.Time{r(0, 10)}, [][2]time.Time{r(11, 12)}, [][2]time.Time{r(0, 10)}},
	} {
		if got := subtractTimeRanges(c.a, c.b); !slices.Equal(got, c.want) {
			t.Errorf("%v minus %v: %v, want %v", c.a, c.b, got, c.want)
		}
	}
}
