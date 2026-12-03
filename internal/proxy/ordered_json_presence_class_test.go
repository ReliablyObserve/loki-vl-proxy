package proxy

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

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
	"empty value":    {`caller=`, `{"caller":"","x":"y"}`, `{"x":"caller=b"}`},
	"value text":     {`caller=x=y`, `caller=x"y`, `{"caller":[1]}`, "caller=x\ty"},
	"single quote":   {`caller='x'`},
	"duplicate word": {`caller=x caller=y`, `{"caller":"a","caller":"b"}`},
	"JSON hazard":    {`{"x":NaN,"caller":"a"}`, `{"x":+1,"caller":"a"}`, `{"x":.5,"caller":"a"}`},
}

// TestPresenceClassGuardsMatchRecordedLoki holds the presence class's dirty-row guards to Loki: over VictoriaLogs v1.49
// and v1.54 (test/oracle/vl serve), every line of the forward-order table the class calls clean is kept by
// VictoriaLogs' unpack exactly when Loki's `| json | logfmt | drop __error__, __error_details__ | K!=""` keeps it, with
// the value Loki's `| json | logfmt` gives the key (so an equality filter answers as Loki's too), for both keys of the
// table (caller, k8s_pod_name). It also logs, per guard, the lines on which only that guard stands between the
// unpack and a different answer.
//
// conformance: semantics/ungrouped-mixed-parser-sum-filter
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
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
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
				pipes = append(pipes, logsql.PipeFormat{Template: presenceDirtyValue, ResultField: presenceMarkField, If: presenceDirtyFilter(key)})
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
	if !strings.HasSuffix(raw, `| delete __vlpc_v_method`) || strings.Contains(raw, "card") {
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
