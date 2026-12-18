package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

const listedStatsShape = `max_over_time({app="pay"} | logfmt a="amount", msg | unwrap a [5m])`

// TestListedStatsReadScope: the stats read takes a root max or min over a plain alias the list writes beside plain
// keys, and leaves every other listed read to the raw rows.
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide
func TestListedStatsReadScope(t *testing.T) {
	p := newTestProxy(t, "http://127.0.0.1:1")
	for q, want := range map[string]bool{
		listedStatsShape: true,
		`min_over_time({app="pay"} | logfmt a="amount", msg | unwrap a [5m])`:              true,
		`max_over_time({app="pay"} |= "x" | logfmt msg, a="amount", user | unwrap a [1m])`: true,
		`max_over_time({app="pay"} | logfmt a="amount" | unwrap a [5m])`:                   false, // one label: listedOutput
		`sum_over_time({app="pay"} | logfmt a="amount", msg | unwrap a [5m])`:              false,
		`max_over_time({app="pay"} | logfmt a="amount", msg | unwrap a [5m] offset 1m)`:    false,
		`max_over_time({app="pay"} | logfmt a="amount", msg | unwrap a [5m]) by (msg)`:     false,
		`sum(max_over_time({app="pay"} | logfmt a="amount", msg | unwrap a [5m]))`:         false,
		`max_over_time({app="pay"} | logfmt a="amount", msg | unwrap a | msg="x" [5m])`:    false,
		`max_over_time({app="pay"} | logfmt --strict a="amount", msg | unwrap a [5m])`:     false,
		`max_over_time({app="pay"} | logfmt --keep-empty a="amount", msg | unwrap a [5m])`: false,
		`max_over_time({app="pay"} | logfmt a="amount", msg | unwrap bytes(a) [5m])`:       false,
		`max_over_time({app="pay"} | logfmt a="duration_ms", msg | unwrap a [5m])`:         false,
		`max_over_time({app="pay"} | logfmt a="amount", level | unwrap a [5m])`:            false,
		`max_over_time({app="pay"} | logfmt a="amount", b="msg" | unwrap a [5m])`:          false,
		`max_over_time({app="pay"} | logfmt msg, amount | unwrap amount [5m])`:             false,
		`max_over_time({app="pay"} | logfmt a="amount", amount | unwrap a [5m])`:           false,
		`max_over_time({app="pay"} | logfmt a="amount", msg, b, c, d | unwrap a [5m])`:     true,
	} {
		plan := p.listedLogfmtUnwrapRoute(context.Background(), q)
		if got := plan != nil && plan.listedStats != nil; got != want {
			t.Errorf("%s: stats read %v, want %v", q, got, want)
		}
	}
}

// listedStatsEval runs the witness pipes of r over a row (its line and stored fields) as VictoriaLogs runs them, with
// Go's regexp (VictoriaLogs' engine), and returns the flag they set.
func listedStatsEval(t testing.TB, pipes []logsql.Pipe, line string, stored map[string]string) string {
	row := map[string]string{"_msg": line}
	for k, v := range stored {
		row[k] = v
	}
	var match func(e logsql.FilterExpr) bool
	match = func(e logsql.FilterExpr) bool {
		switch f := e.(type) {
		case logsql.OrExpr:
			return match(f.Left) || match(f.Right)
		case logsql.AndExpr:
			return match(f.Left) && match(f.Right)
		case logsql.FieldFilter:
			v := row[f.Field]
			var ok bool
			switch f.Op {
			case logsql.FieldOpAny:
				ok = v != ""
			case logsql.FieldOpExact:
				ok = v == f.Value
			case logsql.FieldOpRegexp:
				ok = regexp.MustCompile(f.Value).MatchString(v)
			case logsql.FieldOpPhrase:
				// A word: a run of letters, digits and underscores.
				ok = slices.Contains(strings.FieldsFunc(v, func(r rune) bool {
					return r != '_' && (r < '0' || r > '9') && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && r < utf8.RuneSelf
				}), f.Value)
			default:
				t.Fatalf("op %v", f.Op)
			}
			return ok != f.Negate
		}
		t.Fatalf("filter %T", e)
		return false
	}
	for _, pipe := range pipes {
		switch pp := pipe.(type) {
		case logsql.PipeFormat:
			if pp.If == nil || match(pp.If) {
				row[pp.ResultField] = strings.ReplaceAll(pp.Template, "<_msg>", row["_msg"])
			}
		case logsql.PipeReplaceRegexp:
			row[pp.Field] = regexp.MustCompile(pp.Regex).ReplaceAllString(row[pp.Field], pp.Replacement)
		default:
			t.Fatalf("pipe %T", pipe)
		}
	}
	return row[listedStatsHazard]
}

// vlLogfmtModel is VictoriaLogs' unpack_logfmt of a line (v1.49 to v1.56), as its source reads: a key ends at '=' or
// a space and is trimmed of spaces; a value starting with '"' or '`' is read as a Go quoted string, with "'" as a
// single-quoted one, and the line ends unless a space follows it; a value that is not one reads to the next space.
// The last pair of a key wins. TestVLLogfmtModelMatchesVictoriaLogs holds it to real VictoriaLogs.
func vlLogfmtModel(s string) map[string]string {
	out := map[string]string{}
	add := func(k, v string) {
		if k = strings.TrimSpace(k); k != "" || v != "" {
			out[k] = v
		}
	}
	for {
		n := strings.IndexAny(s, "= ")
		if n < 0 {
			add(s, "")
			return out
		}
		key, sep := s[:n], s[n]
		s = s[n+1:]
		if sep == ' ' || s == "" {
			add(key, "")
			if s == "" {
				return out
			}
			continue
		}
		if v, rest, ok := vlQuoted(s); ok {
			add(key, v)
			if rest == "" || rest[0] != ' ' {
				return out
			}
			s = rest[1:]
			continue
		}
		n = strings.IndexByte(s, ' ')
		if n < 0 {
			add(key, s)
			return out
		}
		add(key, s[:n])
		s = s[n+1:]
	}
}

// vlQuoted reads the quoted value at the start of s.
func vlQuoted(s string) (value, rest string, ok bool) {
	switch s[0] {
	case '"', '`':
		q, err := strconv.QuotedPrefix(s)
		if err != nil {
			return "", s, false
		}
		v, err := strconv.Unquote(q)
		if err != nil {
			return "", s, false
		}
		return v, s[len(q):], true
	case '\'':
		var b []byte
		t := s[1:]
		for !strings.HasPrefix(t, "'") {
			ch, _, tail, err := strconv.UnquoteChar(t, '\'')
			if err != nil {
				return "", s, false
			}
			b = utf8.AppendRune(b, ch)
			t = tail
		}
		return string(b), t[1:], true
	}
	return "", s, false
}

// TestVLLogfmtModelMatchesVictoriaLogs: the model reads every line of the hostile table as VictoriaLogs v1.49 and
// v1.56 read it (`unpack_logfmt fields (amount, msg, a)`, recorded from both, which answer alike).
func TestVLLogfmtModelMatchesVictoriaLogs(t *testing.T) {
	for _, row := range vlLogfmtRecorded {
		got := vlLogfmtModel(row[0])
		if got["amount"] != row[1] || got["msg"] != row[2] || got["a"] != row[3] {
			t.Errorf("%q: model amount=%q msg=%q a=%q, VictoriaLogs %q %q %q", row[0], got["amount"], got["msg"], got["a"], row[1], row[2], row[3])
		}
	}
}

// lokiListed is what the raw read writes for `| logfmt a="amount", msg`: the last pair of a or amount, and of msg,
// a value with an invalid byte or U+FFFD written empty.
func lokiListed(line string) (a, msg string) {
	lokiLogfmtPairs(line, func(key, v string) {
		switch orderedJSONLabelName(key, true) {
		case "a", "amount":
			a = v
		case "msg":
			msg = v
		}
	})
	clean := func(v string) string {
		if !utf8.ValidString(v) || strings.ContainsRune(v, utf8.RuneError) {
			return ""
		}
		return v
	}
	return clean(a), clean(msg)
}

// listedStatsGatePasses is the conversion gate's clean classes for a value (unwrapCountedGateText: a number or an
// infinity; NaN and every other value send the read to the raw rows).
func listedStatsGatePasses(v string) bool {
	return listedStatsNumber.MatchString(v) || listedStatsInfinity.MatchString(v)
}

var (
	listedStatsNumber   = regexp.MustCompile(translate.UnwrapPatternWithoutInfinity(""))
	listedStatsInfinity = regexp.MustCompile(translate.UnwrapInfinityPattern)
)

// listedStatsAgrees reports whether the stats read of an unflagged line answers as the raw read: the same msg, and
// the same value of a where either the gate passes VictoriaLogs' value (else the read goes to the raw rows).
func listedStatsAgrees(line string) bool {
	a, msg := lokiListed(line)
	vl := vlLogfmtModel(line)
	if vl["msg"] != msg {
		return false
	}
	if vl["amount"] == "" {
		return a == ""
	}
	return !listedStatsGatePasses(vl["amount"]) || vl["amount"] == a
}

// TestListedStatsWitnessesAreLoadBearing is the mutation test of the witnesses: for each, a line the two parsers read
// differently (lokiListed against the model of VictoriaLogs) that the set flags and the set without that witness does
// not, so dropping any one of them answers a line otherwise than Loki.
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide
func TestListedStatsWitnessesAreLoadBearing(t *testing.T) {
	p := newTestProxy(t, "http://127.0.0.1:1")
	r := &listedStatsRead{label: "a", source: "amount", others: []string{"msg"}, extreme: "max"}
	all := p.listedStatsWitnesses(r)
	without := func(flag string) []logsql.Pipe {
		var out []logsql.Pipe
		for _, pipe := range all {
			if f, ok := pipe.(logsql.PipeFormat); ok && f.Template == flag && f.ResultField == listedStatsHazard {
				continue
			}
			if f, ok := pipe.(logsql.PipeFormat); ok && flag == listedStatsFlagQuote && f.ResultField == listedStatsQuote {
				continue
			}
			if f, ok := pipe.(logsql.PipeReplaceRegexp); ok && flag == listedStatsFlagQuote && f.Field == listedStatsQuote {
				continue
			}
			out = append(out, pipe)
		}
		if len(out) == len(all) {
			t.Fatalf("no witness flags %s", flag)
		}
		return out
	}
	for _, tc := range []struct {
		flag, line string
		stored     map[string]string
	}{
		{listedStatsFlagStored, "msg=x amount=1", map[string]string{"msg": "zz"}},
		{listedStatsFlagStored, "msg=x amount=1", map[string]string{unwrapBadField: "0"}},
		{listedStatsFlagStored, "msg=x amount=1", map[string]string{listedStatsPrefix + "amount": "9"}},
		{listedStatsFlagClass, "msg=a\x01b amount=5", nil},
		{listedStatsFlagEmptyKey, `="a amount=5 b" msg=x`, nil},
		{listedStatsFlagEmptyKey, "msg='hi there' amount=4", nil},
		{listedStatsFlagQuote, `x="v"y msg=hello amount=3`, nil},
		{listedStatsFlagEquals, `msg=a=b amount=1`, nil},
		{listedStatsFlagAliasKey, `amount=1 msg=x a=9`, nil},
		{listedStatsFlagNoLine, vlDefaultMsgValue, nil},
	} {
		if tc.stored == nil && tc.flag != listedStatsFlagNoLine && listedStatsAgrees(tc.line) {
			t.Errorf("%q: the parsers agree, the line proves nothing", tc.line)
		}
		if got := listedStatsEval(t, all, tc.line, tc.stored); got != tc.flag {
			t.Errorf("%q: the witnesses set %q, want %q", tc.line, got, tc.flag)
		}
		if got := listedStatsEval(t, without(tc.flag), tc.line, tc.stored); got != "" {
			t.Errorf("%q: without witness %s the set still flags it (%q)", tc.line, tc.flag, got)
		}
	}
	// The recorded table: every line the parsers read differently is flagged, or VictoriaLogs' value is one the gate
	// rejects.
	for _, row := range vlLogfmtRecorded {
		if listedStatsEval(t, all, row[0], nil) == "" && !listedStatsAgrees(row[0]) {
			t.Errorf("%q: read differently and not flagged", row[0])
		}
	}
}

// FuzzListedStatsWitnesses: a line the witnesses leave unflagged reads in VictoriaLogs (its model) as Loki reads it.
func FuzzListedStatsWitnesses(f *testing.F) {
	for _, row := range vlLogfmtRecorded {
		f.Add(row[0])
	}
	f.Add(`="a amount=5 b" msg=x`)
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.NewDisabled(), LogLevel: "error"})
	if err != nil {
		f.Fatal(err)
	}
	f.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	pipes := p.listedStatsWitnesses(&listedStatsRead{label: "a", source: "amount", others: []string{"msg"}, extreme: "max"})
	f.Fuzz(func(t *testing.T, line string) {
		if len(line) > 256 {
			return
		}
		if listedStatsEval(t, pipes, line, nil) == "" && !listedStatsAgrees(line) {
			a, msg := lokiListed(line)
			vl := vlLogfmtModel(line)
			t.Fatalf("%q unflagged: Loki a=%q msg=%q, VictoriaLogs amount=%q msg=%q", line, a, msg, vl["amount"], vl["msg"])
		}
	})
}

// listedStatsFake is a VictoriaLogs that answers the stats read with stats and the raw read with one row, and counts
// the reads by path.
func listedStatsFake(t *testing.T, stats string) (*httptest.Server, func() map[string]int) {
	var mu sync.Mutex
	calls := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		calls[r.URL.Path]++
		mu.Unlock()
		switch r.URL.Path {
		case "/select/logsql/stats_query_range":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, stats)
		default:
			w.Header().Set("Content-Type", "application/stream+json")
			fmt.Fprintln(w, `{"_time":"2026-01-01T00:02:30Z","_stream":"{app=\"pay\"}","_msg":"amount=3 msg=x","app":"pay","detected_level":"info"}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, func() map[string]int {
		mu.Lock()
		defer mu.Unlock()
		out := map[string]int{}
		for k, v := range calls {
			out[k] = v
		}
		return out
	}
}

// listedStatsAnswer is a stats answer of one group with hazard flag hz and one bucket of value v at ts.
func listedStatsAnswer(hz string, ts int64, v string) string {
	return listedStatsAnswerOf(listedStatsGroup(`{\"_time\":\"\",\"_stream\":\"{app=\\\"pay\\\"}\",\"app\":\"pay\",\"detected_level\":\"info\",\"__lvp_p_msg\":\"x\",\"__lvp_p_amount\":\"\"}`, hz, ts, v))
}

// listedStatsGroup is one group of a stats answer: the pack md (JSON text, escaped for a JSON string), hazard flag
// hz and one bucket of value v at ts.
func listedStatsGroup(md, hz string, ts int64, v string) string {
	return fmt.Sprintf(`{"metric":{"__name__":"c","_stream":"{app=\"pay\"}","__lvp_md":"%s","__lvp_bad":"0","__lvp_hz":%q,"__lvp_p_msg":"x"},"values":[[%d,%q]]}`, md, hz, ts, v)
}

// listedStatsAnswerOf is the stats answer of groups.
func listedStatsAnswerOf(groups ...string) string {
	return `{"status":"success","data":{"resultType":"matrix","result":[` + strings.Join(groups, ",") + `]}}`
}

// TestListedStatsOneReadAndFallback: a clean answer is served from the one stats read and nothing else, groups whose
// packs name the same labels merge into one series, and a flagged group, a value the gate does not pass or an answer
// without the read's groups sends the request to the raw read.
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide
func TestListedStatsOneReadAndFallback(t *testing.T) {
	ask := func(p *Proxy) string {
		v := url.Values{"query": {listedStatsShape}, "start": {"1767225600"}, "end": {"1767226200"}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
		return rec.Body.String()
	}
	newProxy := func(url string) *Proxy {
		p, err := New(Config{BackendURL: url, Cache: cache.NewDisabled(), LogLevel: "error"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		return p
	}
	// The bucket labelled 00:02:00 is (00:02:00, 00:03:00].
	clean, calls := listedStatsFake(t, listedStatsAnswer("", 1767225720, "7.5"))
	p := newProxy(clean.URL)
	body := ask(p)
	if got := calls(); got["/select/logsql/stats_query_range"] != 1 || len(got) != 1 {
		t.Fatalf("clean: reads %v, want the one stats read", got)
	}
	if !strings.Contains(body, `"7.5"`) || !strings.Contains(body, `"msg":"x"`) || strings.Contains(body, `"a":`) {
		t.Fatalf("clean: %s", body)
	}
	// Two packs of the same labels: an empty field and another key order, and a row's _time the pack kept. The
	// series takes the larger value of the bucket both hold, and the bucket only one holds.
	merged, calls := listedStatsFake(t, listedStatsAnswerOf(
		listedStatsGroup(`{\"_time\":\"\",\"app\":\"pay\",\"detected_level\":\"info\",\"empty\":\"\"}`, "", 1767225720, "4"),
		listedStatsGroup(`{\"_time\":\"2026-01-01T00:02:10Z\",\"detected_level\":\"info\",\"app\":\"pay\"}`, "", 1767225720, "9"),
		listedStatsGroup(`{\"detected_level\":\"info\",\"app\":\"pay\",\"__lvp_hz\":\"\",\"__lvp_p_amount\":\"5\"}`, "", 1767225840, "2"),
	))
	body = ask(newProxy(merged.URL))
	if got := calls(); got["/select/logsql/stats_query_range"] != 1 || len(got) != 1 {
		t.Fatalf("merged: reads %v, want the one stats read", got)
	}
	if strings.Count(body, `"metric"`) != 1 || strings.Contains(body, `"4"`) || !strings.Contains(body, `"9"`) || !strings.Contains(body, `"2"`) || strings.Contains(body, "__lvp") || strings.Contains(body, "_time") {
		t.Fatalf("merged: %s, want one series of 9 then 2", body)
	}
	for name, stats := range map[string]string{
		"flagged":   listedStatsAnswer(listedStatsFlagClass, 1767225720, "x"),
		"bad value": strings.Replace(listedStatsAnswer("", 1767225720, "7.5"), `"__lvp_bad":"0"`, `"__lvp_bad":"1"`, 1),
		"nan":       strings.Replace(listedStatsAnswer("", 1767225720, "7.5"), `"__lvp_bad":"0"`, `"__lvp_bad":"2"`, 1),
		"no groups": `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"pay"},"values":[[1767225720,"1"]]}]}}`,
	} {
		srv, calls := listedStatsFake(t, stats)
		body := ask(newProxy(srv.URL))
		if got := calls(); got["/select/logsql/query"] != 1 {
			t.Errorf("%s: reads %v, want the raw read", name, got)
		}
		if !strings.Contains(body, `"3"`) {
			t.Errorf("%s: %s, want the raw read's answer", name, body)
		}
	}
}

// vlLogfmtRecorded are lines of the hostile table and what VictoriaLogs v1.49 and v1.56 unpack from them (amount,
// msg, a), recorded from both with `unpack_logfmt fields (amount, msg, a)`.
var vlLogfmtRecorded = [][4]string{
	{"level=info msg=\"payment processed\" amount=12.5 tx=1", "12.5", "payment processed", ""},
	{"level=info msg=\"pay\"x amount=12.5", "", "pay", ""},
	{"x=\"v\"y msg=hello amount=3", "", "", ""},
	{"=\"zz amount=1\" amount=2 msg=m", "2", "m", ""},
	{"=\" amount=7\" msg=a amount=8", "8", "a", ""},
	{"msg='hi there' amount=4", "4", "hi there", ""},
	{"msg=`hi there` amount=4", "4", "hi there", ""},
	{"amount='4' msg=x", "4", "x", ""},
	{"msg=a\tb amount=5", "5", "a\tb", ""},
	{"msg=a\tamount=5", "", "a\tamount=5", ""},
	{"msg=\"a\\\"b\" amount=6", "6", "a\"b", ""},
	{"msg=a\\b amount=6", "6", "a\\b", ""},
	{"msg\u00a0=x amount=1", "1", "x", ""},
	{"amount\u2003=9 msg=x", "9", "x", ""},
	{"msg=\ufffd amount=1", "1", "\ufffd", ""},
	{"msg=ok amount=1\ufffd", "1\ufffd", "ok", ""},
	{"amount=1 msg=x amount=2", "2", "x", ""},
	{"msg=x msg=y amount=1", "1", "y", ""},
	{"a=9 amount=1 msg=x", "1", "x", "9"},
	{"amount=1 msg=x a=9", "1", "x", "9"},
	{"amount=1 msg=x a=", "1", "x", ""},
	{"amount=1 a msg=x", "1", "x", ""},
	{"msg=a=b amount=1", "1", "a=b", ""},
	{"amount=1=2 msg=x", "1=2", "x", ""},
	{"amount=1 msg=x\"y", "1", "x\"y", ""},
	{"ms\"g=x amount=1", "1", "", ""},
	{"x\"y=1 amount=2 msg=z", "2", "z", ""},
	{"msg=\"abc amount=1", "1", "\"abc", ""},
	{"amount=1 msg=\"abc", "1", "\"abc", ""},
	{"amount= msg=", "", "", ""},
	{"amount=\"\" msg=\"\"", "", "", ""},
	{"amount msg=x", "", "x", ""},
	{"amount=1  msg=x", "1", "x", ""},
	{" amount=1 msg=x ", "1", "x", ""},
	{"amount=\"1.5\" msg=x", "1.5", "x", ""},
	{"amount=\"1 5\" msg=x", "1 5", "x", ""},
	{"Amount=1 amount=2 msg=x", "2", "x", ""},
	{"amount=1e3 msg=x", "1e3", "x", ""},
	{"amount=0x10 msg=x", "0x10", "x", ""},
	{"amount=1_000 msg=x", "1_000", "x", ""},
	{"amount=inf msg=x", "inf", "x", ""},
	{"amount=NaN msg=x", "NaN", "x", ""},
	{"amount=0x1p4 msg=x", "0x1p4", "x", ""},
	{"amount=+.5 msg=x", "+.5", "x", ""},
	{"msg=\"a b\" amount=1", "1", "a b", ""},
	{"amount=1 msg=\"x\"", "1", "x", ""},
	{"my-key=1 amount=2 msg=x", "2", "x", ""},
	{"==1 amount=2 msg=x", "2", "x", ""},
	{"amount==1 msg=x", "=1", "x", ""},
	{"msg=a\nb amount=1", "1", "a\nb", ""},
	{"msg=za\u017c\u00f3\u0142\u0107 amount=1", "1", "za\u017c\u00f3\u0142\u0107", ""},
	{"= amount=1 msg=x", "1", "x", ""},
	{"msg= amount=1", "1", "", ""},
	{"msg=\"\" amount=1", "1", "", ""},
	{"msg=\"\\u00e9\" amount=1", "1", "\u00e9", ""},
	{"msg=\"x\" amount=1 y=\"unterminated", "1", "x", ""},
	{"y=\"unterm amount=1 msg=x", "1", "x", ""},
	{"amount=1 msg=x y=\"a\"b", "1", "x", ""},
	{"amount=1 msg=x =", "1", "x", ""},
	{"amount=1 msg=x =\"q\"", "1", "x", ""},
	{"amount=1 msg=\"a\"=\"b\"", "1", "a", ""},
	{"amount=1 msg=x\u3000y", "1", "x\u3000y", ""},
	{"amount=1 msg=x\u0085y", "1", "x\u0085y", ""},
	{"amount=1\x7f msg=x", "1\x7f", "x", ""},
	{"amount=1 msg=x\u0001", "1", "x\u0001", ""},
	{"amount=1 msg=\"x\ty\"", "1", "x\ty", ""},
	{"\"amount\"=1 msg=x", "", "x", ""},
	{"amount=1 \"msg\"=x", "1", "", ""},
	{"amount =1 msg=x", "", "x", ""},
	{"amount= 1 msg=x", "", "x", ""},
	{"amount=1 msg=x=", "1", "x=", ""},
	{"amount=1 msg==x", "1", "=x", ""},
	{"amount=1 msg=x\"", "1", "x\"", ""},
	{"amount=1 msg=\"x\" z=1 amount=\"2\"", "2", "x", ""},
	{"a=\"5\" amount=1 msg=x", "1", "x", "5"},
	{"amount=1 msg='a b'", "1", "a b", ""},
	{"amount=1 msg=x 'q=1", "1", "x", ""},
	{"amount=1 msg=`a", "1", "`a", ""},
	{"amount=1 msg=`a b` c=1", "1", "a b", ""},
	{"k=`v` amount=1 msg=x", "1", "x", ""},
	{"k='v' amount=1 msg=x", "1", "x", ""},
}

// TestListedStatsAnswersAsTheRawRead: over the same lines, the stats read answers byte for byte as the raw read, so
// both keep the answer cache's fence (lower.ListedLogfmtRowRead).
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide
func TestListedStatsAnswersAsTheRawRead(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	answer := func(off bool, query string) string {
		listedStatsOff.Store(off)
		defer listedStatsOff.Store(false)
		p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.NewDisabled(), LogLevel: "error"})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = p.Shutdown(context.Background()) }()
		fake := listedUnwrapFakeVL(s0, 24000)
		raws := 0
		p.client.Transport = benchRoundTrip(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/select/logsql/query" {
				raws++
			}
			return fake(r)
		})
		p.storeBackendVersion("v1.50.0", "v1.50.0")
		defer func() {
			if (raws == 0) != !off {
				t.Errorf("stats read off %v: %d raw reads", off, raws)
			}
		}()
		v := url.Values{"query": {query}, "start": {strconv.FormatInt(s0.Add(5*time.Minute).Unix(), 10)},
			"end": {strconv.FormatInt(s0.Add(time.Hour).Unix(), 10)}, "step": {"5"}}
		rec := httptest.NewRecorder()
		p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
		return rec.Body.String()
	}
	for _, q := range []string{
		`max_over_time({app="payment-service"} | logfmt a="amount", msg | unwrap a [5m])`,
		`min_over_time({app="payment-service"} | logfmt a="amount", msg | unwrap a [5m])`,
	} {
		stats, raw := answer(false, q), answer(true, q)
		if !strings.Contains(raw, `"msg":"payment processed"`) {
			t.Fatalf("%s: the raw read answers no series: %.300s", q, raw)
		}
		if stats != raw {
			t.Errorf("%s: the stats read answers otherwise than the raw read:\n stats %.400s\n   raw %.400s", q, stats, raw)
		}
	}
}

// The quote flag's filter (unquotedPairBeforeQuote) selects the lines `=[^ "]*="` does: the class without the Kelvin
// sign, or the whole run on a line that holds one.
func TestUnquotedPairBeforeQuoteMatchesTheClass(t *testing.T) {
	plain, run := regexp.MustCompile(`=[^ \x22`+vlFoldBreak+`]*=\x22`), regexp.MustCompile(`=`+vlNotInRunFast(` \x22`, "")+`=\x22`)
	kelvin, want := regexp.MustCompile(vlFoldBreak), regexp.MustCompile(`=[^ "]*="`)
	lines := append(slices.Clone(vlNotInLines), `a=b="c"`, `a=b c="d"`, "a=K=\"c\"", "a=bKc=\"d\"", "a=K \"=\"", `a==""`, `a="b"`, "a=b\xff=\"c\"")
	for _, line := range lines {
		got := plain.MatchString(line) || kelvin.MatchString(line) && run.MatchString(line)
		if got != want.MatchString(line) {
			t.Errorf("%q: the filter selects it %v, the class %v", line, got, want.MatchString(line))
		}
	}
	if f := unquotedPairBeforeQuote().String(); !strings.Contains(f, `\\x{212A}`) {
		t.Errorf("filter %s", f)
	}
}
