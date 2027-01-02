package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// presenceGuardParts names the parts of presenceDirtyFilter: each line guard alone, and each word guard with the key's
// word.
func presenceGuardParts(key string) (names []string, parts []logsql.FilterExpr) {
	line, word := presenceDirtyGuards(key)
	for _, g := range line {
		names, parts = append(names, g.name), append(parts, g.filter)
	}
	for _, g := range word {
		names, parts = append(names, g.name), append(parts, logsql.AllOf{presenceMsg(logsql.FieldOpPhrase, key), g.filter})
	}
	return names, parts
}

// presenceGuardTargets are the lines each guard must fire on, whatever else holds: a guard that matched nothing
// would still pass the agreement check on a table without its line.
var presenceGuardTargets = map[string][]string{
	"whitespace":     {` {"caller":"a"}`, "\t{\"caller\":\"a\"}", "\r\ncaller=x", `  caller=x`},
	"alias word":     {`k8s.pod.name=x`, `{"k8s":{"pod_name":"x"}}`, `{"k8s.pod":{"name":"y"},"k8s_pod_name":"x"}`},
	"empty value":    {"a=1\tcaller=x", `x="a"b caller=v`, `{"caller":"","x":"y"}`, `{"x":"caller=b"}`},
	"value text":     {`caller=x=y`, `caller=x"y`, `{"caller":[1]}`, "caller=x\ty"},
	"single quote":   {`caller='x'`, "caller=``", "caller=`a.go:1`"},
	"duplicate word": {`caller=x caller=y`, `{"caller":"a","caller":"b"}`},
	"JSON hazard":    {`{"x":NaN,"caller":"a"}`, `{"x":+1,"caller":"a"}`, `{"x":.5,"caller":"a"}`},
	"open quote":     {`x="x caller=v`, `a="b\" caller=x`, `x="a" y="b caller=v`, "x=\"a\nb caller=v", `x=" caller=v`},
}

// TestPresenceClassGuardsMatchRecordedLoki holds the presence class's dirty-row guards to Loki: over VictoriaLogs v1.49
// and v1.57 (test/oracle/vl serve), every line of the forward-order table the class calls clean is kept by
// VictoriaLogs' unpack exactly when Loki's `| json | logfmt | drop __error__, __error_details__ | K!=""` keeps it, with
// the value Loki's `| json | logfmt` gives the key (so an equality filter answers as Loki's too), for both keys of the
// table (caller, k8s_pod_name). It also logs, per guard, the lines on which only that guard stands between the
// unpack and a different answer.
//
// conformance: semantics/ungrouped-mixed-parser-sum-filter, quality/presence-guard-regexp-parse-cost
func TestPresenceClassGuardsMatchRecordedLoki(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("requires VictoriaLogs (test/oracle/vl serve) and the recorded Loki pipeline answers: LVP_RUN_ORACLES=1")
	}
	cases := mixedForwardOrderCases()
	answers := lokiProcessAnswers(t, "mixed_parser_forward_order", cases)
	type want struct {
		keep  bool
		value string
	}
	byLine := map[string]map[string]*want{} // line -> key -> Loki's answer
	keyOf := map[string]string{"1": "caller", "2": "k8s_pod_name"}
	for i, c := range cases {
		if len(c.Metadata) != 0 || len(c.Labels) != 1 {
			continue
		}
		pipeline, _, _ := strings.Cut(c.ID, "/")
		if byLine[c.Line] == nil {
			byLine[c.Line] = map[string]*want{"caller": {}, "k8s_pod_name": {}}
		}
		switch pipeline {
		case "0":
			for _, key := range []string{"caller", "k8s_pod_name"} {
				byLine[c.Line][key].value = answers[i].Labels[key]
			}
		case "1", "2":
			byLine[c.Line][keyOf[pipeline]].keep = answers[i].Keep
		}
	}
	lines := make([]string, 0, len(byLine))
	for line := range byLine {
		lines = append(lines, line)
	}
	sort.Strings(lines)
	at := time.Unix(1700000400, 0).UTC()
	var store oraclerun.ServeDataSet
	for i, line := range lines {
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: at.UnixNano(), Stream: [][2]string{{"app", fmt.Sprintf("p%d", i)}}, Fields: [][2]string{{"_msg", line}}})
	}
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.57.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{store})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Stop)
			needed := map[string][]string{}
			dirtyCount := 0
			for _, key := range []string{"caller", "k8s_pod_name"} {
				names, parts := presenceGuardParts(key)
				pipes := presenceUnpackPipes(key)
				fields := []string{presenceValuePrefix + key, presenceMarkField}
				pipes = append(pipes, logsql.PipeFormat{Template: presenceDirtyValue, ResultField: presenceMarkField, If: presenceDirtyFilter(presenceStats{key: key})})
				for i, part := range parts {
					field := fmt.Sprintf("__vlpc_g%d", i)
					pipes = append(pipes, logsql.PipeFormat{Template: "1", ResultField: field, If: part})
					fields = append(fields, field)
				}
				pipes = append(pipes, logsql.PipeFields{Labels: append([]string{"_stream"}, fields...)})
				form := url.Values{"query": {appendMixedClassPipes("*", pipes)}, "start": {at.Add(-time.Minute).Format(time.RFC3339)}, "end": {at.Add(time.Minute).Format(time.RFC3339)}}
				resp, err := http.PostForm(backend.URL+"/select/logsql/query", form)
				if err != nil {
					t.Fatal(err)
				}
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("%d %s", resp.StatusCode, body)
				}
				rows := strings.Split(strings.TrimSpace(string(body)), "\n")
				if len(rows) != len(lines) {
					t.Fatalf("%s: %d rows for %d lines", key, len(rows), len(lines))
				}
				for _, text := range rows {
					var row map[string]string
					if err := json.Unmarshal([]byte(text), &row); err != nil {
						t.Fatal(err)
					}
					var index int
					if _, err := fmt.Sscanf(row["_stream"], `{app="p%d"}`, &index); err != nil {
						t.Fatalf("stream %q: %v", row["_stream"], err)
					}
					line, loki := lines[index], byLine[lines[index]][key]
					for i, name := range names {
						if slices.Contains(presenceGuardTargets[name], line) && (name == "alias word") == (key == "k8s_pod_name") &&
							row[fmt.Sprintf("__vlpc_g%d", i)] != "1" {
							t.Errorf("%s %q: guard %s does not fire on its target line", key, line, name)
						}
					}
					value := row[presenceValuePrefix+key]
					agrees := (value != "") == loki.keep && (!loki.keep || value == loki.value)
					if row[presenceMarkField] == presenceDirtyValue {
						dirtyCount++
						var fired []string
						for i, name := range names {
							if row[fmt.Sprintf("__vlpc_g%d", i)] == "1" {
								fired = append(fired, name)
							}
						}
						if len(fired) == 0 {
							t.Errorf("%s %q: dirty with no guard part", key, line)
						}
						if !agrees && len(fired) == 1 {
							needed[fired[0]] = append(needed[fired[0]], key+" "+line)
						}
						continue
					}
					if !agrees {
						t.Errorf("%s %q: clean, but VictoriaLogs reads %q and Loki keep=%v value %q", key, line, value, loki.keep, loki.value)
					}
				}
			}
			t.Logf("%d lines, %d dirty key readings", len(lines), dirtyCount)
			names, _ := presenceGuardParts("caller")
			for _, name := range names {
				t.Logf("guard %-14s alone separates %d line(s) from a different answer: %q", name, len(needed[name]), needed[name])
			}
		})
	}
}

// presenceAnyCaseLines are lines on the edges of a word in any case: every case of NaN and Inf, the words inside
// longer words, next to digits, underscores, dots and non-ASCII letters, and letters whose lower case is not ASCII.
var presenceAnyCaseLines = []string{
	`{"x":nan}`, `{"x":NAN}`, `{"x":nAn}`, `{"x":-Inf}`, `{"x":iNF}`, `{"x":"InF"}`, `x=NaN caller=a`, `x=infinity`,
	`x=nanosecond`, `x=banana`, `x=NaN1`, `x=1nan`, `x=nan_x`, `x=_inf`, `x=nan.5`, `x=.inf`, `x=nan-x`, `x=énan`,
	`x=nané`, `x=κInf`, `x=İnf`, `x=ınf`, `x=ＮaN`, `x=NAＮ`, `x=ǈnan`, "x=\tnan", "x=nan\u0000", `x="NaN"`, `nan`, `INF`,
	`{"nan":1}`, `{"x":"a nAN b"}`, `x=K nan`, `x=n a n`, `x=infnan`, `x=ﬁnf`,
}

// TestPresenceAnyCaseHazardMatchesPhrases holds the JSON hazard's i(nan) and i(inf) to the sixteen case phrases they
// replace: over VictoriaLogs v1.49 and v1.57 (test/oracle/vl serve), every line of the forward-order table, the
// generated lines and presenceAnyCaseLines that a phrase matches, i() matches too, so no row the phrases mark dirty
// is counted clean. i() also matches `İnf` (VictoriaLogs lowers İ to i): a line it adds must hold a letter outside
// ASCII, and such a row is read raw, as any dirty row, so the answer does not change.
//
// conformance: semantics/ungrouped-mixed-parser-sum-filter
func TestPresenceAnyCaseHazardMatchesPhrases(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("requires VictoriaLogs (test/oracle/vl serve): LVP_RUN_ORACLES=1")
	}
	seen := map[string]bool{}
	var lines []string
	add := func(line string) {
		if !seen[line] {
			seen[line] = true
			lines = append(lines, line)
		}
	}
	for _, c := range mixedForwardOrderCases() {
		add(c.Line)
	}
	for _, key := range []string{"caller", "k8s_pod_name"} {
		for _, line := range presenceGeneratedLines(1998, 3000, key) {
			add(line)
		}
	}
	for _, line := range presenceAnyCaseLines {
		add(line)
	}
	phrases := logsql.AnyOf{}
	for _, w := range []string{"nan", "inf"} {
		for mask := 0; mask < 1<<len(w); mask++ {
			b := []byte(w)
			for i := range b {
				if mask&(1<<i) != 0 {
					b[i] -= 'a' - 'A'
				}
			}
			phrases = append(phrases, presenceMsg(logsql.FieldOpPhrase, string(b)))
		}
	}
	anyCase := logsql.AnyOf{presenceAnyCase("nan"), presenceAnyCase("inf")}
	at := time.Unix(1700000400, 0).UTC()
	var store oraclerun.ServeDataSet
	for i, line := range lines {
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: at.UnixNano(), Stream: [][2]string{{"app", fmt.Sprintf("p%d", i)}}, Fields: [][2]string{{"_msg", line}}})
	}
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.57.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{store})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Stop)
			pipes := []logsql.Pipe{
				logsql.PipeFormat{Template: "1", ResultField: "__vlpc_p", If: phrases},
				logsql.PipeFormat{Template: "1", ResultField: "__vlpc_i", If: anyCase},
				logsql.PipeFields{Labels: []string{"_stream", "__vlpc_p", "__vlpc_i"}},
			}
			form := url.Values{"query": {appendMixedClassPipes("*", pipes)}, "start": {at.Add(-time.Minute).Format(time.RFC3339)}, "end": {at.Add(time.Minute).Format(time.RFC3339)}}
			resp, err := http.PostForm(backend.URL+"/select/logsql/query", form)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("%d %s", resp.StatusCode, body)
			}
			rows := strings.Split(strings.TrimSpace(string(body)), "\n")
			if len(rows) != len(lines) {
				t.Fatalf("%d rows for %d lines", len(rows), len(lines))
			}
			matched := 0
			var added []string
			for _, text := range rows {
				var row map[string]string
				if err := json.Unmarshal([]byte(text), &row); err != nil {
					t.Fatal(err)
				}
				var index int
				if _, err := fmt.Sscanf(row["_stream"], `{app="p%d"}`, &index); err != nil {
					t.Fatalf("stream %q: %v", row["_stream"], err)
				}
				if row["__vlpc_p"] == "1" {
					matched++
				}
				switch line := lines[index]; {
				case row["__vlpc_p"] == "1" && row["__vlpc_i"] != "1":
					t.Errorf("%q: a phrase matches, i() does not", line)
				case row["__vlpc_p"] != "1" && row["__vlpc_i"] == "1":
					if !strings.ContainsFunc(line, func(r rune) bool { return r > unicode.MaxASCII && unicode.IsLetter(r) }) {
						t.Errorf("%q: i() matches an ASCII line no phrase matches", line)
					}
					added = append(added, line)
				}
			}
			if matched == 0 {
				t.Fatal("no line holds NaN or Inf: the check compares nothing")
			}
			t.Logf("%d lines, %d with NaN or Inf in some case; i() adds %q", len(lines), matched, added)
		})
	}
}

func TestPresenceStatsClassAdmission(t *testing.T) {
	for _, tc := range []struct {
		query string
		key   string
		value string
		ok    bool
	}{
		{`sum(count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`, "caller", "", true},
		{`sum by () (rate({app="a"} | json | logfmt | drop __error__, __error_details__ | method="card" [5m]))`, "method", "card", true},
		{`sum(count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ | k8s_pod_name!="" [1m]))`, "k8s_pod_name", "", true},
		{`sum(bytes_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`, "caller", "", true},
		{`sum by () (bytes_rate({app="a"} | json | logfmt | drop __error__, __error_details__ | method="card" [5m]))`, "method", "card", true},
		// Not the class: grouped, reverse order, another filter, a value with a space, a derived label, no drop, a
		// line filter, another function.
		{`sum by (caller) (count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`, "", "", false},
		{`sum(count_over_time({app="a"} | logfmt | json | drop __error__, __error_details__ | caller!="" [1m]))`, "", "", false},
		{`sum(count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ | caller=~"a.*" [1m]))`, "", "", false},
		{`sum(count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ | caller="a b" [1m]))`, "", "", false},
		{`sum(count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ | caller="" [1m]))`, "", "", false},
		{`sum(count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ | level!="" [1m]))`, "", "", false},
		{`sum(count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ | service_name!="" [1m]))`, "", "", false},
		{`sum(count_over_time({app="a"} | json | logfmt | caller!="" [1m]))`, "", "", false},
		{`sum(count_over_time({app="a"} |= "x" | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`, "", "", false},
		{`sum(sum_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ | caller!="" | unwrap n [1m]))`, "", "", false},
	} {
		plan, compiled := compileOrderedJSONMetric(tc.query)
		var got presenceStats
		ok := false
		if compiled {
			got, ok = plan.presenceStatsClass()
		}
		if ok != tc.ok || ok && (got.key != tc.key || got.value != tc.value || got.eq != (tc.value != "")) {
			t.Errorf("%s: class %+v ok=%v, want key %q value %q ok=%v", tc.query, got, ok, tc.key, tc.value, tc.ok)
		}
	}
}

func TestPresenceClassQueries(t *testing.T) {
	query, agg := presenceNativeQuery(`{app="a"}`, presenceStats{key: "k8s_pod_name"}, false)
	for _, part := range []string{
		`| unpack_json if (_msg:="{"*) fields (k8s_pod_name) result_prefix "__vlpc_v_"`,
		`| unpack_logfmt if (NOT _msg:="{"*) fields (k8s_pod_name) result_prefix "__vlpc_v_"`,
		`_msg:k8s OR _msg:k8s_pod OR _msg:k8s_pod_name (__vlpc_v_k8s_pod_name:""`,
		`seq("k8s_pod_name","k8s_pod_name")`,
		`| filter __vlpc_x:="d" OR __vlpc_v_k8s_pod_name:!""`,
		`| fields _time, __vlpc_x | rename __vlpc_x as g`,
	} {
		if !strings.Contains(query, part) {
			t.Errorf("native query lacks %q:\n%s", part, query)
		}
	}
	if agg != "count() as c" {
		t.Errorf("aggregate %q", agg)
	}
	raw := presenceRawQuery(`{app="a"}`, presenceStats{key: "method", value: "card", eq: true})
	// The equality filter reads only the one-way guard (the open quote): every other dirty row is read whatever
	// its value.
	if !strings.HasSuffix(raw, `| delete __vlpc_v_method`) || strings.Count(raw, `__vlpc_v_method:="card"`) != 1 ||
		!strings.Contains(raw, `__vlpc_v_method:="card" NOT _msg:="{"*`) {
		t.Errorf("raw query:\n%s", raw)
	}
	native, _ := presenceNativeQuery(`{app="a"}`, presenceStats{key: "method", value: "card", eq: true}, false)
	if !strings.Contains(native, `__vlpc_x:="d" OR __vlpc_v_method:="card"`) {
		t.Errorf("equality native query:\n%s", native)
	}
	bytes, bytesAgg := presenceNativeQuery(`{app="a"}`, presenceStats{key: "method"}, true)
	if !strings.Contains(bytes, `| fields _time, _msg, __vlpc_x | rename __vlpc_x as g`) || bytesAgg != "sum_len(_msg) as c" {
		t.Errorf("bytes native query %q:\n%s", bytesAgg, bytes)
	}
}

func TestPresenceFieldNamesClean(t *testing.T) {
	for _, tc := range []struct {
		names []string
		ok    bool
	}{
		{[]string{"_msg", "_time", "_stream", "_stream_id", "app", "level", "trace_id"}, true},
		{[]string{"app", "k8s_pod_name"}, false},
		{[]string{"app", "k8s.pod.name"}, false},
		{[]string{"app", "k8s-pod_name_"}, false},
		{[]string{"app", "k8s__pod__name"}, false},
		{[]string{"app", "__vlpc_v_k8s_pod_name"}, false},
		{[]string{"app", "__vlpc_x"}, false},
		{[]string{"app", "k8s_pod"}, true},
	} {
		if got := presenceFieldNamesClean("k8s_pod_name", tc.names); got != tc.ok {
			t.Errorf("%v: %v, want %v", tc.names, got, tc.ok)
		}
	}
}

// presenceGeneratedLines builds n lines from a seeded grammar of JSON and logfmt fragments around the key: escapes,
// quotes, apostrophes, `=`, braces, duplicate and look-alike keys, lenient JSON numbers and literals, whitespace,
// control characters and UTF-8.
func presenceGeneratedLines(seed uint64, n int, key string) []string {
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	hazard := 0 // percent of fragments that are hazards: each line draws its own rate, most lines few or none
	pick := func(options ...string) string { return options[r.IntN(len(options))] }
	keys := []string{key, key, key, key + "2", strings.ToUpper(key[:1]) + key[1:], "x", "msg", key + " ", " " + key, key + "_extracted", "a" + key}
	if strings.Contains(key, "_") {
		keys = append(keys, strings.ReplaceAll(key, "_", "."), strings.ReplaceAll(key, "_", "-"), strings.SplitN(key, "_", 2)[0])
	}
	text := func() string {
		var b strings.Builder
		for i := r.IntN(4); i >= 0; i-- {
			if r.IntN(100) >= hazard {
				b.WriteString(pick("a", "card", "x", "handler3.go:15", "é", "żółw", "1.5", "-", ".", "/api/v1", "GET", "200", "_"))
				continue
			}
			b.WriteString(pick(" ", "=", `"`, `\"`, `\\`, `'`, "{", "}", "[", ":", ",", "\t", "\n", `\u0041`, `\n`, "\x01", `\q`, "NaN", key, key+"=v"))
		}
		return b.String()
	}
	jsonValue := func() string {
		switch r.IntN(10 + 30*(100-hazard)/100) {
		case 0:
			return pick("1", "-0", "0.10", "1e5", "1E5", "1.5e-7", "12345678901234567890", "NaN", "nan", "Inf", "-Infinity", "+1", ".5", "0x10", "01", "1.", "true", "True", "null", "undefined")
		case 1:
			return pick(`{"a":1}`, `[1]`, `[]`, `{}`, `{"`+key+`":"n"}`, `[NaN]`)
		case 2:
			return `"` + pick("", " ", "card", "a\\\"b", "x\\\\y", "x\\ny", "\\u0063", "\\x", "a b") + `"`
		}
		s := text()
		s = strings.NewReplacer(`"`, `\"`, "\n", `\n`, "\t", `\t`, "\x01", `\u0001`).Replace(strings.ReplaceAll(s, `\`, `\\`))
		if r.IntN(8) == 0 {
			s = text() // raw, possibly broken
		}
		return `"` + s + `"`
	}
	logfmtValue := func() string {
		switch r.IntN(6 + 20*(100-hazard)/100) {
		case 0:
			return ""
		case 1:
			return `"` + strings.ReplaceAll(text(), `"`, `\"`) + `"`
		case 2:
			return pick(`'x'`, `"x`, `x"`, `""x`, `"a\"b"`, `x=y`, `{`, `[1]`, "x\ty", `\`, `"\\"`)
		}
		return strings.Map(func(c rune) rune {
			if c == ' ' || c == '"' || c == '=' {
				return -1
			}
			return c
		}, text())
	}
	lines := make([]string, 0, n)
	for len(lines) < n {
		hazard = []int{0, 0, 0, 2, 5, 15, 40}[r.IntN(7)]
		var b strings.Builder
		if r.IntN(40) == 0 {
			b.WriteString(pick(" ", "\t", "\n", "\r\n", "  "))
		}
		pairs := 1 + r.IntN(4)
		if r.IntN(2) == 0 {
			b.WriteByte('{')
			for i := 0; i < pairs; i++ {
				if i > 0 {
					b.WriteString(pick(",", ", ", ",\n"))
				}
				b.WriteString(`"` + pick(keys...) + `"` + pick(":", ": ", " : ") + jsonValue())
			}
			if r.IntN(10) != 0 {
				b.WriteByte('}')
			}
			if r.IntN(12) == 0 {
				b.WriteString(pick(" trailing", "{}", ` caller=t`, `\`))
			}
		} else {
			for i := 0; i < pairs; i++ {
				if i > 0 {
					b.WriteString(pick(" ", "  ", "\t"))
				}
				if r.IntN(10) == 0 {
					b.WriteString(text())
					continue
				}
				b.WriteString(pick(keys...) + "=" + logfmtValue())
			}
			if r.IntN(8) == 0 {
				// A logfmt prefix before a JSON body (a forwarded payload).
				b.WriteString(pick(" ", " msg=\"fwd\" ", "\t") + "{")
				for i := r.IntN(3); i >= 0; i-- {
					b.WriteString(`"` + pick(keys...) + `":` + jsonValue() + pick(",", ""))
				}
				b.WriteString(pick("}", "", "} "+key+"=t"))
			}
		}
		line := b.String()
		if line == "" || !utf8.ValidString(line) {
			continue
		}
		lines = append(lines, line)
	}
	return lines
}

// presenceGeneratedValues are the equality filters the generated differential reads: frequent values of the grammar.
var presenceGeneratedValues = []string{"card", "x", "a"}

// TestPresenceClassGuardsMatchEvaluatorGenerated is a seeded differential of the presence class against the mixed
// raw-row evaluator, which is held to Loki's recorded answers (TestMixedParserForwardOrderMatchesRecordedLoki): over
// generated JSON and logfmt lines around the key, on VictoriaLogs v1.49 and v1.57, every line the class calls clean is
// kept by the unpack exactly when the evaluator keeps it, with the evaluator's value, and every line an equality
// filter's class calls clean equals the filter's value in both or in neither. LVP_PRESENCE_FUZZ_SEED and
// LVP_PRESENCE_FUZZ_LINES choose another seed and size.
//
// conformance: semantics/ungrouped-mixed-parser-sum-filter, quality/presence-guard-regexp-parse-cost
func TestPresenceClassGuardsMatchEvaluatorGenerated(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("requires VictoriaLogs (test/oracle/vl serve): LVP_RUN_ORACLES=1")
	}
	seed, size := uint64(1998), 3000
	if v, err := strconv.ParseUint(os.Getenv("LVP_PRESENCE_FUZZ_SEED"), 10, 64); err == nil {
		seed = v
	}
	if v, err := strconv.Atoi(os.Getenv("LVP_PRESENCE_FUZZ_LINES")); err == nil && v > 0 {
		size = v
	}
	at := time.Unix(1700000400, 0).UTC()
	keys := []string{"caller", "k8s_pod_name"}
	lines := map[string][]string{}
	var store oraclerun.ServeDataSet
	for k, key := range keys {
		lines[key] = presenceGeneratedLines(seed+uint64(k), size, key)
		for i, line := range lines[key] {
			store.Rows = append(store.Rows, oraclerun.ServeRow{TS: at.UnixNano(), Stream: [][2]string{{"app", key}}, Fields: [][2]string{{"_msg", line}, {"vlpc_i", strconv.Itoa(i)}}})
		}
	}
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.57.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{store})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Stop)
			for _, key := range keys {
				plan, ok := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="e"} | json | logfmt | drop __error__, __error_details__ | ` + key + `!="" [1m]))`)
				if !ok {
					t.Fatal("not compiled")
				}
				plan.required, plan.noLabels, plan.projectedLabel = nil, false, ""
				pipes := append(presenceUnpackPipes(key),
					logsql.PipeFormat{Template: presenceDirtyValue, ResultField: presenceMarkField, If: presenceDirtyFilter(presenceStats{key: key})})
				// The equality filters' dirty rows (their one-way guard reads only the rows of their value).
				fields := []string{"vlpc_i", presenceValuePrefix + key, presenceMarkField}
				for i, value := range presenceGeneratedValues {
					field := fmt.Sprintf("__vlpc_e%d", i)
					pipes = append(pipes, logsql.PipeFormat{Template: presenceDirtyValue, ResultField: field, If: presenceDirtyFilter(presenceStats{key: key, value: value, eq: true})})
					fields = append(fields, field)
				}
				pipes = append(pipes, logsql.PipeFields{Labels: fields})
				form := url.Values{"query": {appendMixedClassPipes(`app:=`+strconv.Quote(key), pipes)}, "start": {at.Add(-time.Minute).Format(time.RFC3339)}, "end": {at.Add(time.Minute).Format(time.RFC3339)}}
				resp, err := http.PostForm(backend.URL+"/select/logsql/query", form)
				if err != nil {
					t.Fatal(err)
				}
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("%d %s", resp.StatusCode, body)
				}
				rows := strings.Split(strings.TrimSpace(string(body)), "\n")
				if len(rows) != len(lines[key]) {
					t.Fatalf("%s: %d rows for %d lines", key, len(rows), len(lines[key]))
				}
				dirty, kept, mismatches, equal := 0, 0, 0, 0
				for _, text := range rows {
					var row map[string]string
					if err := json.Unmarshal([]byte(text), &row); err != nil {
						t.Fatal(err)
					}
					index, err := strconv.Atoi(row["vlpc_i"])
					if err != nil {
						t.Fatal(err)
					}
					line := lines[key][index]
					labels, keep, err := plan.processWithStreamLabels(line, map[string]string{"app": "e"}, map[string]string{"app": "e"})
					if err != nil {
						t.Fatalf("%q: %v", line, err)
					}
					value := row[presenceValuePrefix+key]
					for i, want := range presenceGeneratedValues {
						if row[fmt.Sprintf("__vlpc_e%d", i)] == presenceDirtyValue {
							continue
						}
						if value == want {
							equal++
						}
						if (value == want) != (keep && labels[key] == want) {
							if mismatches++; mismatches <= 20 {
								t.Errorf("%s=%q %q: clean, but VictoriaLogs reads %q and the evaluator keep=%v value %q", key, want, line, value, keep, labels[key])
							}
						}
					}
					if row[presenceMarkField] == presenceDirtyValue {
						dirty++
						continue
					}
					if keep {
						kept++
					}
					if (value != "") != keep || keep && value != labels[key] {
						if mismatches++; mismatches <= 20 {
							t.Errorf("%s %q: clean, but VictoriaLogs reads %q and the evaluator keep=%v value %q", key, line, value, keep, labels[key])
						}
					}
				}
				t.Logf("%s: %d lines (seed %d), %d dirty, %d clean kept, %d clean equal readings, %d mismatches", key, len(rows), seed, dirty, kept, equal, mismatches)
			}
		})
	}
}

// TestCollectPresenceStatsRoutes drives the presence class against a fake backend: the clean group alone, a dirty
// bucket read raw and merged, a window whose field names hold the key or are unavailable, an unknown group, a failing
// scan and a release without the capability.
//
// conformance: semantics/ungrouped-mixed-parser-sum-filter
func TestCollectPresenceStatsRoutes(t *testing.T) {
	at := time.Unix(1700002800, 0).UTC()
	bucket := at.Add(-time.Minute).Unix()
	for _, tc := range []struct {
		name, groups, names string
		statsStatus         int
		release             string
		served, fail        bool
		want                float64
	}{
		{name: "clean", groups: `"":"5"`, names: `"app"`, served: true, want: 5},
		{name: "dirty bucket", groups: `"":"5","d":"2"`, names: `"app"`, served: true, want: 6},
		{name: "key field", groups: `"":"5"`, names: `"app","caller"`},
		{name: "no listing", groups: `"":"5"`},
		{name: "unknown group", groups: `"x":"1"`, names: `"app"`, served: true, fail: true},
		{name: "scan fails", groups: `"":"5"`, names: `"app"`, statsStatus: http.StatusBadRequest, served: true, fail: true},
		{name: "unknown release", groups: `"":"5"`, names: `"app"`, release: "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var raw atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				switch r.URL.Path {
				case statsQueryRangePath:
					if tc.statsStatus != 0 {
						http.Error(w, "bad query", tc.statsStatus)
						return
					}
					var series []string
					for _, part := range strings.Split(tc.groups, ",") {
						g, v, _ := strings.Cut(part, ":")
						series = append(series, fmt.Sprintf(`{"metric":{"__name__":"c","%s":%s},"values":[[%d,%s]]}`, mixedStatsGroupField, g, bucket, v))
					}
					fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[%s]}}`, strings.Join(series, ","))
				case "/select/logsql/field_names":
					if tc.names == "" {
						http.Error(w, "no listing", http.StatusServiceUnavailable)
						return
					}
					var values []string
					for _, name := range strings.Split(tc.names, ",") {
						values = append(values, `{"value":`+name+`,"hits":1}`)
					}
					fmt.Fprintf(w, `{"values":[%s]}`, strings.Join(values, ","))
				case "/select/logsql/query":
					raw.Add(1)
					if !strings.Contains(r.FormValue("query"), `| delete __vlpc_v_caller`) {
						t.Errorf("raw read is not the dirty rows' query: %s", r.FormValue("query"))
					}
					// Two dirty rows in the bucket: one Loki keeps (logfmt), one it does not (the key in a JSON string).
					ts := time.Unix(bucket, 0).Add(10 * time.Second).UTC().Format(time.RFC3339Nano)
					fmt.Fprintf(w, "{\"_time\":%q,\"_msg\":\"caller=x caller=y\",\"_stream\":\"{app=\\\"api\\\"}\",\"app\":\"api\"}\n", ts)
					fmt.Fprintf(w, "{\"_time\":%q,\"_msg\":\"{\\\"m\\\":\\\"caller=b\\\"}\",\"_stream\":\"{app=\\\"api\\\"}\",\"app\":\"api\"}\n", ts)
				default:
					t.Errorf("unexpected backend call %s", r.URL.Path)
					w.WriteHeader(http.StatusInternalServerError)
				}
			}))
			t.Cleanup(srv.Close)
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.NewDisabled(), LogLevel: "error", MetadataInventoryParallelism: -1})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			release := "v1.57.0"
			if tc.release != "" {
				release = ""
			}
			p.setReleaseForTest(release)
			plan, ok := compileOrderedJSONMetric(`sum(count_over_time({app="api"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`)
			if !ok {
				t.Fatal("not compiled")
			}
			series, served, err := p.collectPresenceStats(context.Background(), plan, at, at, time.Minute)
			if served != tc.served || (err != nil) != tc.fail {
				t.Fatalf("served=%v error=%v, want served=%v fail=%v", served, err, tc.served, tc.fail)
			}
			if !tc.served || tc.fail {
				return
			}
			entry, ok := series[canonicalLabelsKey(map[string]string{})]
			if !ok || len(series) != 1 {
				t.Fatalf("series %v", series)
			}
			sum := 0.0
			for _, s := range entry.Samples {
				sum += s.value
			}
			if sum != tc.want {
				t.Errorf("count %v, want %v (raw reads %d)", sum, tc.want, raw.Load())
			}
			if wantRaw := strings.Contains(tc.groups, `"d"`); (raw.Load() != 0) != wantRaw {
				t.Errorf("raw reads %d, dirty bucket %v", raw.Load(), wantRaw)
			}
		})
	}
}
