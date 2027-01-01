package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Loki's `| json | logfmt` (the forward order) as recorded with its pipeline and engine oracles (test/oracle/loki), the
// behaviour the raw-row evaluator of the ungrouped json-and-logfmt sum is held to:
//
//   - the JSON stage parses leniently: a leading space, trailing text and a truncated object still give labels; the
//     first scalar occurrence of a key wins, even an empty one; a null, array or object first claims nothing; keys are
//     trimmed and sanitized and nesting flattens with `_`; NaN, Inf, +1 or .5 before a key stops the parse; `\u`
//     escapes decode;
//   - the logfmt stage runs after the JSON error and fills only keys the JSON stage did not write; the first non-empty
//     value wins; `caller=x=y`, `x"y`, `caller =x` and `caller= x` give no label; a later bad token never removes an
//     earlier key; a dotted or hyphenated alias (k8s.pod.name) writes the sanitized label;
//   - a key that sanitizes to `__error__` (`..error..`, `{"_":{"error":{"_":1}}}`, `" __error__ "`) survives the drop
//     of the error labels, and the metric engine then leaves the line out (200, the count without it);
//   - a leading digit is prefixed with `_`; a stream label or structured metadata of the key's name wins and the
//     parsed value is name_extracted.

// mixedForwardOrderLines are the edge lines of that table.
var mixedForwardOrderLines = []string{
	`{"caller":"a","msg":"x"}`,
	`{"caller":"a","x":"caller=b"}`,
	`{"x":"caller=b"}`,
	`{"x":"y caller=b"}`,
	`{"caller":"","x":"y"}`,
	`{"caller":"","caller":"a"}`,
	`{"caller":"a","caller":""}`,
	`{"caller":"a","caller":"b"}`,
	`{"caller":"a\"b"}`,
	`{"caller":1}`, `{"caller":null}`, `{"caller":true}`, `{"caller":{"x":"y"}}`, `{"caller":[1]}`,
	`{" caller":"a"}`, `{"caller ":"a"}`, `{"Caller":"a"}`, `{"caller":" "}`,
	`{"msg":"hello caller world"}`,
	`{"msg":"a b"} caller=x`,
	`{"caller":"a"} trailing`,
	` {"caller":"a"}`,
	`{"a":{"caller":"x"}}`,
	`{"k8s":{"pod_name":"x"}}`, `{"k8s.pod.name":"x"}`, `{"k8s-pod-name":"x"}`,
	`{"k8s_pod_name":"","k8s.pod.name":"x"}`, `{"k8s.pod.name":"x","k8s_pod_name":""}`, `{"k8s.pod.name":"x","k8s_pod_name":"y"}`,
	`level=info caller=a`,
	`caller= caller=x`, `caller=x caller=`, `caller=x caller=y`, `caller="" caller=x`,
	`caller=x msg="unterminated`, `caller=x {"a":"b"}`, `level=info caller=h.go:1 msg="forwarded body" {"host_id":"h-1","payload":"zz"}`,
	`a="b\"c" caller=x`, `msg="foo caller=x"`, `msg="foo caller=x" caller=`,
	`true=1 caller=x`, `null=1 caller=x`, `nan=1 caller=x`, `false caller=x`, `true`, `null`, `123 caller=x`, `[1] caller=x`, `"s" caller=x`,
	`caller="a b"`, `caller="x"`, `x=a=b caller=c`, `caller=x=y`, `caller=x"y`, `caller=x\y`,
	`k8s.pod.name=x`, `k8s-pod-name=x`, `k8s_pod_name= k8s.pod.name=x`, `k8s.pod.name=x k8s_pod_name=y`, `k8s_pod_name=y k8s.pod.name=x`,
	`caller`, `caller x=1`, `a b caller=x`, `"q"=1 caller=x`, `caller=é`, "caller=x\tmore=1", `  caller=x`, `=x caller=y`, `caller =x`, `caller= x`,
	`Caller=x`, `caller.=x`, `_caller=x`, `caller_=x`, `__error__=x caller=y`, `caller_extracted=z caller=y`,
	`a=1 a=2 caller=x`, `caller=x a`, `x="a" b caller=y`, `x="a"b caller=y`, `x="a"  caller=y`,
	`caller=y __error__=x`, `caller=y __error_details__=x`, `{"__error__":"x","caller":"a"}`, `{"caller":"a","__error__":"x"}`,
	`caller=x =y`, `caller=x a=b=c`, `caller=x "`, `caller=x ""`, `caller=x =`, `caller="x"y`, `caller="x" y`, `caller=x \"`,
	`{"k8s.pod":{"name":"y"},"k8s_pod_name":"x"}`, `{"k8s_pod_name":"x","k8s.pod":{"name":"y"}}`,
	`{"caller":"a",`, `{"caller":"a"`, `{"a":"b",caller=x}`, `{"caller":"a"}{"b":1}`, `{"caller=x":"1"}`, `{"x":"1"} caller=`,
	`{"caller":"a","x":"b c d"}`, `{"x":"caller"}`, `{"caller":"a","x":{"caller":"b"}}`, `{"x":{"caller":"b"},"caller":"a"}`,
	"caller=x\nmore=1", "level=info caller=x \xff", `level=info caller=x msg="é"`,
	`{"caller":"é"}`, `{"caller":"aA"}`, `{"caller":"\u0000"}`,
	`{"x":NaN,"caller":"a"}`, `{"x":Inf,"caller":"a"}`, `{"x":+1,"caller":"a"}`, `{"x":.5,"caller":"a"}`, `{"x":1.e5,"caller":"a"}`, `{"x":-.5,"caller":"a"}`,
	`{"a\"b":1,"caller":"a"}`, `{"x":1e5,"caller":"a"}`, `{"caller":"a","x":NaN}`, `{"x":nan,"caller":"a"}`, `{"x":-Inf,"caller":"a"}`,
	`{"caller":null,"caller":"a"}`, `{"caller":1,"caller":""}`, `{"caller":[1],"caller":"a"}`, `{"caller":{"x":1},"caller":"a"}`, `{"caller":"","caller":1}`,
	`{"caller":"","m":"x caller=b c"}`, `{"m":"x caller=b c"}`, `{"m":"x caller=b c","caller":""}`,
	`{"caller":"a"}`, `{"x":"1","caller":"a","caller":""}`,
	`..error..=x caller=y`, `0error__=x caller=y`, `9_error__=x caller=y`, `{"_":{"error__":"x"},"caller":"a"}`, `{"":{"":{"error":{"":{"":1}}}},"caller":"a"}`,
	`{"_":{"error":{"_":1}},"caller":"a"}`, `{"..error..":"x","caller":"a"}`, `{" __error__ ":"x","caller":"a"}`,
	"\t{\"caller\":\"a\"}", "\r\ncaller=x", `{"caller":1.0}`, `{"caller":1e5}`, `{"caller":1E5}`, `{"caller":-0}`, `{"caller":0.10}`, `{"caller":-1}`, `{"caller":1.5e-7}`,
	`{"caller":12345678901234567890}`, `{"caller":"x","caller2":"y"}`, `caller=1.0`, `caller=-0`, `caller=card`, `{"caller":"card"}`,
	`{"caller":"x"}`, `{"caller":"x"}`, `{"caller":"a"b"}`, `{"caller":"x\\y"}`, `{"caller":"x\ny"}`, `{"caller":"\x"}`,
	`{"caller":"x","ID":"ab\"cd"}`, `caller=x ID="ab\"cd"`, `ID="ab\"cd" caller=x`, `caller="x\\y"`, `caller="a\"b"`, `caller="x\ty"`,
	`caller="é"`, `msg="a \"caller=y\" b" caller=x`, `msg="a \"b" caller=x`, `{"msg":"a \"caller\":\"y\" b","caller":"x"}`,
	`{"x":Infinity,"caller":"a"}`, `{"x":-Infinity,"caller":"a"}`, `{"x":NAN,"caller":"a"}`, `{"x":[NaN],"caller":"a"}`, `{"x":0x10,"caller":"a"}`,
	`{"x":01,"caller":"a"}`, `{"x":1.,"caller":"a"}`, `{"x":True,"caller":"a"}`, `{"x":undefined,"caller":"a"}`, `{'x':1,"caller":"a"}`, `{x:1,"caller":"a"}`,
	`caller=héllo`, `{"caller":"żółw","msg":"zażółć"}`,
	`x="x caller=v`, `x="x  caller=żółw x=handler3.go:15`, "caller2=\"x\t caller=xGETGET", `a="b\" caller=x`, `x="q\q" caller=v`,
	"x=\"x\tcaller=v\"", `k8s_pod_name2="x k8s_pod_name=y`, `x="a" y="b caller=v`, `x="a"b caller=v`, `x="\u00" caller=v`,
	`x=a"b caller=v`, `"x caller=v`, `x=a" caller=v`, `x= "a caller=v`, `x="a\"" caller=v`, `x"=a caller=v`, `x=" caller=v`, `x="" "y caller=v`,
	`"caller"=x`, `=caller=x`, "a=1\u00a0caller=x", `a="b"c=d caller=x`, `a="b""c" caller=x`, `level=info msg="fwd" {"caller":"a","x":1}`,
	`msg="fwd" {"host_id":"h","caller":"a"} caller=b`, `a="b"	caller=x`, "a=\"b\"\vcaller=x", `a=""caller=x`, `caller =x`, `caller= x`,
	`x="a" caller=v "`, `x="a b" caller=v`, `x="a=b" caller=v`, `x="a" caller=v y="b`, `x="a\\" caller=v`, `"x"=1 caller=v`, `x="multi
line" caller=v`, `x="a` + "\n" + `b caller=v`,
	`caller=x\`, `\caller=x`, `caller\=x`, `{"caller":"x"}\`, `{"a":"\"","caller":"x"}`, `a="\\" caller=x`, `a="\\\"" caller=x`,
	`caller=x\" y`, `a="b\" caller=x "`, `a="b\\" caller=x`, `caller="x`, `caller="x\"`, `caller="`, `caller=""x`, `caller='x'`, `caller=x{`, "caller=x\ty", "a=1\tcaller=x",
}

// mixedForwardOrderBackquoteLines are the table's lines with backquotes: VictoriaLogs' unpack_logfmt strips them
// around a value, Loki's logfmt keeps them. They follow mixedForwardOrderLines in the presence class's table
// (forwardOrderPresenceLines).
var mixedForwardOrderBackquoteLines = []string{
	"caller=``", "caller=`a.go:1`", "caller=`a b`", "caller=`x` y=1", "msg=`a b` caller=x", "caller=a`b", "caller=`x", "caller=\"`x`\"", `{"caller":"` + "`x`" + `"}`,
}

// forwardOrderPresenceLines are the lines of the presence class's table: the forward-order lines, then the
// backquoted ones.
func forwardOrderPresenceLines() []string {
	return append(slices.Clone(mixedForwardOrderLines), mixedForwardOrderBackquoteLines...)
}

// mixedForwardOrderPipelines are the pipelines of the table: the labels after both parsers, and the presence and
// error filters of the ungrouped sum class.
var mixedForwardOrderPipelines = []string{
	`| json | logfmt`,
	`| json | logfmt | drop __error__, __error_details__ | caller!=""`,
	`| json | logfmt | drop __error__, __error_details__ | k8s_pod_name!=""`,
	`| json | logfmt | caller!=""`,
	`| json | logfmt | __error__!="" | drop __error__, __error_details__ | caller!=""`,
}

// mixedForwardOrderCases are the table's lines under each pipeline, and a few lines under a stream label and under
// structured metadata named like the filtered key.
func mixedForwardOrderCases() []oraclerun.ProcessCase {
	var cases []oraclerun.ProcessCase
	for qi, pipeline := range mixedForwardOrderPipelines {
		query := `{app="e"} ` + pipeline
		for li, line := range forwardOrderPresenceLines() {
			cases = append(cases, oraclerun.ProcessCase{ID: fmt.Sprintf("%d/%d", qi, li), Query: query, Labels: map[string]string{"app": "e"}, Line: line})
		}
		for li, line := range []string{`caller=x`, `{"caller":"x"}`, `level=1`, `{"a":"b"}`, `caller=`} {
			cases = append(cases,
				oraclerun.ProcessCase{ID: fmt.Sprintf("%d/s%d", qi, li), Query: query, Labels: map[string]string{"app": "e", "caller": "s"}, Line: line},
				oraclerun.ProcessCase{ID: fmt.Sprintf("%d/m%d", qi, li), Query: query, Labels: map[string]string{"app": "e"}, Metadata: map[string]string{"caller": "m"}, Line: line})
		}
	}
	return cases
}

// TestMixedParserForwardOrderMatchesRecordedLoki: the raw-row evaluator keeps the lines Loki's pipeline keeps and
// gives them Loki's labels, over every line of the table and under each pipeline (recorded with the pipeline oracle).
// A line whose parsed key sanitizes to __error__ is kept by Loki's log pipeline with that label, and the metric engine
// leaves it out: the evaluator, which serves metrics only, leaves it out.
//
// conformance: semantics/ungrouped-mixed-parser-sum-filter, semantics/two-parsers-keep-one
func TestMixedParserForwardOrderMatchesRecordedLoki(t *testing.T) {
	cases := mixedForwardOrderCases()
	answers := lokiProcessAnswers(t, "mixed_parser_forward_order", cases)
	for i, c := range cases {
		loki := answers[i]
		if loki.Error != "" {
			t.Fatalf("%s: Loki %+v", c.ID, loki)
		}
		pipeline := mixedForwardOrderPipelines[i*len(mixedForwardOrderPipelines)/len(cases)]
		base := cloneStringMap(c.Labels)
		for k, v := range c.Metadata {
			base[k] = v
		}
		// The ungrouped sum of the class keeps the lines Loki keeps.
		if strings.Contains(pipeline, "!=") {
			class, ok := compileOrderedJSONMetric(`sum(count_over_time({app="e"} ` + pipeline + ` [1m]))`)
			if !ok {
				t.Fatalf("%s: the ungrouped sum is not compiled", pipeline)
			}
			_, keep, err := class.processWithStreamLabels(c.Line, cloneStringMap(base), c.Labels)
			if err != nil || keep != loki.Keep {
				t.Errorf("%s %q (sum, %s, metadata %v): keep %v err %v, Loki keep %v (labels %v)", c.ID, c.Line, pipeline, c.Metadata, keep, err, loki.Keep, loki.Labels)
			}
		}
		// The reading of every key: the plan of a grouped sum without its label hints.
		plan, ok := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="e"} ` + pipeline + ` [1m]))`)
		if !ok {
			t.Fatalf("%s: not compiled", pipeline)
		}
		plan.required, plan.noLabels, plan.projectedLabel = nil, false, ""
		got, keep, err := plan.processWithStreamLabels(c.Line, base, c.Labels)
		if err != nil {
			t.Errorf("%s %q (%s): %v", c.ID, c.Line, pipeline, err)
			continue
		}
		want := cloneStringMap(loki.Labels)
		if keep != loki.Keep {
			t.Errorf("%s %q (%s, metadata %v): keep %v, Loki %v (labels %v)", c.ID, c.Line, pipeline, c.Metadata, keep, loki.Keep, loki.Labels)
			continue
		}
		if !keep {
			continue
		}
		if parserError := want[errorLabel] == "JSONParserErr" || want[errorLabel] == "LogfmtParserErr"; !parserError {
			// A parsed key that sanitizes to __error__ or __error_details__ is a label of Loki's log pipeline (it
			// survives the drop of the error labels too), apart from the parsers' error. The evaluator, which answers
			// sums, does not write it: no filter on __error__ and no sum but one grouped by the name reads it
			// (TestMixedParserForwardOrderSumsMatchLoki holds the counts to Loki's).
			delete(want, errorLabel)
			delete(want, errorDetailsLabel)
		}
		delete(got, "__preserve_error__") // the evaluator's internal marker of a filter on __error__
		raw, _ := json.Marshal(got)
		got = map[string]string{}
		_ = json.Unmarshal(raw, &got)
		for _, m := range []map[string]string{got, want} {
			if m[errorLabel] != "" {
				m[errorDetailsLabel] = "-"
			}
		}
		if g, w := unwrapLabelsText(got), unwrapLabelsText(want); g != w {
			t.Errorf("%s %q (%s, metadata %v):\n proxy %s\n Loki  %s", c.ID, c.Line, pipeline, c.Metadata, g, w)
		}
	}
}

// TestMixedParserForwardOrderSumsMatchLoki: the ungrouped sums of the class over a stream of the table's lines answer
// what Loki answers (recorded with the engine oracle), over VictoriaLogs v1.49.0 and v1.56.0 themselves (test/oracle/vl
// serve, LVP_RUN_ORACLES=1). The sum without the drop of the error labels is Loki's 400: the stream holds lines the
// JSON parser rejects.
//
// conformance: semantics/ungrouped-mixed-parser-sum-filter, semantics/two-parsers-keep-one
func TestMixedParserForwardOrderSumsMatchLoki(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	stream := oraclerun.EngineStream{Labels: map[string]string{"app": "forward-order"}}
	var store oraclerun.ServeDataSet
	for i, line := range forwardOrderPresenceLines() {
		ts := s0.Add(time.Duration(i) * time.Second)
		stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line})
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", "forward-order"}}, Fields: [][2]string{{"_msg", line}}})
	}
	// A stream whose only lines the JSON parser rejects hold a logfmt key named __error__: Loki's error, and a filter
	// on __error__, read the JSON parser's error, which the key does not replace.
	errorKey := oraclerun.EngineStream{Labels: map[string]string{"app": "forward-order-error-key"}}
	for i := 0; i < 120; i++ {
		ts := s0.Add(time.Duration(i) * time.Second)
		line := []string{`{"caller":"a"}`, `__error__=x caller=y`}[i%2]
		errorKey.Entries = append(errorKey.Entries, oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line})
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", "forward-order-error-key"}}, Fields: [][2]string{{"_msg", line}}})
	}
	// A stream whose JSON lines hold a key that sanitizes to __error__, with no parser error.
	parsedErrorKey := oraclerun.EngineStream{Labels: map[string]string{"app": "forward-order-parsed-error-key"}}
	for i := 0; i < 120; i++ {
		ts := s0.Add(time.Duration(i) * time.Second)
		line := []string{`{"caller":"b"}`, `{"__error__":"x","caller":"a"}`, `{"..error..":"y","caller":"a"}`}[i%3]
		parsedErrorKey.Entries = append(parsedErrorKey.Entries, oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line})
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", "forward-order-parsed-error-key"}}, Fields: [][2]string{{"_msg", line}}})
	}
	// A stream labelled with the filtered key: Loki's filter reads the stream label, and the presence class leaves the
	// window to the evaluator (its field names hold the key).
	streamKey := oraclerun.EngineStream{Labels: map[string]string{"app": "forward-order-stream-key", "caller": "s"}}
	for i := 0; i < 60; i++ {
		ts := s0.Add(time.Duration(i) * time.Second)
		line := []string{`{"caller":"a"}`, `level=info msg=x`, `caller=b`}[i%3]
		streamKey.Entries = append(streamKey.Entries, oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line})
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", "forward-order-stream-key"}, {"caller", "s"}}, Fields: [][2]string{{"_msg", line}}})
	}
	// A stream of backquoted logfmt values: VictoriaLogs' unpack strips the backquotes, Loki's logfmt keeps them, so
	// caller=`` holds a value in Loki and caller=`a.go:1` is not caller="a.go:1".
	backquote := oraclerun.EngineStream{Labels: map[string]string{"app": "forward-order-backquote"}}
	for i := 0; i < 120; i++ {
		ts := s0.Add(time.Duration(i) * time.Second)
		line := []string{"caller=``", "caller=`a.go:1`", `caller=a.go:1`, `level=info msg=x`}[i%4]
		backquote.Entries = append(backquote.Entries, oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line})
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", "forward-order-backquote"}}, Fields: [][2]string{{"_msg", line}}})
	}
	// A stream whose only caller values are backquoted: Loki's equality filter on the unquoted text keeps no line, so
	// it answers no series.
	backquoteOnly := oraclerun.EngineStream{Labels: map[string]string{"app": "forward-order-backquote-only"}}
	for i := 0; i < 120; i++ {
		ts := s0.Add(time.Duration(i) * time.Second)
		line := []string{"caller=`a.go:1`", `level=info msg=x`, "caller=``"}[i%3]
		backquoteOnly.Entries = append(backquoteOnly.Entries, oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line})
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", "forward-order-backquote-only"}}, Fields: [][2]string{{"_msg", line}}})
	}
	queries := []string{
		`sum(count_over_time({app="forward-order"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`,
		`sum by () (count_over_time({app="forward-order"} | json | logfmt | drop __error__, __error_details__ | k8s_pod_name!="" [1m]))`,
		`sum(count_over_time({app="forward-order"} | json | logfmt | drop __error__, __error_details__ | caller="x" [1m]))`,
		`sum(rate({app="forward-order"} | json | logfmt | drop __error__, __error_details__ | caller=~"a.*" [1m]))`,
		`sum(count_over_time({app="forward-order"} | json | logfmt | caller!="" [1m]))`,
		`sum(count_over_time({app="forward-order-error-key"} | json | logfmt | caller!="" [1m]))`,
		`sum(count_over_time({app="forward-order-error-key"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`,
		`sum(count_over_time({app="forward-order-error-key"} | json | logfmt | __error__="JSONParserErr" | drop __error__, __error_details__ [1m]))`,
		`sum(count_over_time({app="forward-order"} | json | logfmt | __error__!="" | drop __error__, __error_details__ | caller!="" [1m]))`,
		`sum(count_over_time({app="forward-order-parsed-error-key"} | json | logfmt | caller!="" [1m]))`,
		`sum(count_over_time({app="forward-order-parsed-error-key"} | json | logfmt | __error__="" | caller!="" [1m]))`,
		`sum(count_over_time({app="forward-order-parsed-error-key"} | json | logfmt | drop __error__, __error_details__ | caller="a" [1m]))`,
		`sum(rate({app="forward-order"} | json | logfmt | drop __error__, __error_details__ | caller="card" [1m]))`,
		`sum by () (count_over_time({app="forward-order"} | json | logfmt | drop __error__, __error_details__ | caller="1.0" [1m]))`,
		`sum(count_over_time({app="forward-order-stream-key"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`,
		`sum(count_over_time({app=~"forward-order.*"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`,
		`sum(bytes_over_time({app="forward-order"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`,
		`sum by () (bytes_rate({app="forward-order"} | json | logfmt | drop __error__, __error_details__ | caller="card" [1m]))`,
		`sum(bytes_over_time({app="forward-order"} | json | logfmt | drop __error__, __error_details__ | k8s_pod_name!="" [1m]))`,
		`sum(count_over_time({app="forward-order-backquote"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`,
		`sum(count_over_time({app="forward-order-backquote"} | json | logfmt | drop __error__, __error_details__ | caller="a.go:1" [1m]))`,
		`sum(count_over_time({app="forward-order-backquote-only"} | json | logfmt | drop __error__, __error_details__ | caller="a.go:1" [1m]))`,
		`sum by () (rate({app="forward-order-backquote-only"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`,
	}
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{stream, errorKey, parsedErrorKey, streamKey, backquote, backquoteOnly}}
	for i, q := range queries {
		set.Requests = append(set.Requests, lokiMetricRequest(fmt.Sprintf("forward-order/%d", i), q, s0.Add(time.Minute).UnixNano(), s0.Add(4*time.Minute).UnixNano(), time.Minute))
	}
	answers := lokiEngineAnswers(t, "mixed_parser_forward_order_sum", []oraclerun.EngineDataSet{set})
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("requires VictoriaLogs (test/oracle/vl serve): LVP_RUN_ORACLES=1")
	}
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{store})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Stop)
			p, err := New(Config{BackendURL: backend.URL, Cache: cache.NewDisabled(), LogLevel: "error", MetadataInventoryParallelism: -1})
			if err != nil {
				t.Fatal(err)
			}
			p.storeBackendVersion(version.name, version.name)
			p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			for i, request := range set.Requests {
				got := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+request.Form, nil)
				want := answers[request.ID]
				reference := recordedParserCase{Status: want.Status, Response: want.Body}
				if want.Status != 200 {
					reference.Response, _ = json.Marshal(want.Error)
				}
				if strings.Contains(queries[i], `caller="a.go:1"`) && strings.Contains(queries[i], "backquote-only") {
					// Loki's filter keeps no line of the stream: it answers no series, and so must the proxy.
					if n, err := forwardOrderSeriesCount(want.Body); want.Status != 200 || err != nil || n != 0 {
						t.Fatalf("%s: Loki %d with %d series (%v), want 200 and none", request.ID, want.Status, n, err)
					}
					if n, err := forwardOrderSeriesCount(got.Body.Bytes()); got.Code != 200 || err != nil || n != 0 {
						t.Errorf("%s %s: proxy %d with %d series (%v), Loki answers none: %s", request.ID, queries[i], got.Code, n, err, got.Body.Bytes())
					}
				} else if err := recordedParserDifference(reference, got.Code, got.Body.Bytes()); err != nil {
					t.Errorf("%s %s: %v", request.ID, queries[i], err)
				}
				// The presence class serves each sum of its shape, except over a window whose stored field names
				// hold the key (the stream labelled caller), which the evaluator answers.
				plan, ok := compileOrderedJSONMetric(queries[i])
				if !ok {
					continue
				}
				if _, class := plan.presenceStatsClass(); !class {
					continue
				}
				form, _ := url.ParseQuery(request.Form)
				start, end, step, err := orderedJSONMetricTimes(httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+form.Encode(), nil), true)
				if err != nil {
					t.Fatal(err)
				}
				_, served, err := p.collectOrderedMixedJSONStats(context.Background(), plan, start, end, step)
				if wantServed := !strings.Contains(queries[i], "forward-order-stream-key") && !strings.Contains(queries[i], `=~"forward-order.*"`); served != wantServed || err != nil {
					t.Errorf("%s %s: presence class served %v (want %v), error %v", request.ID, queries[i], served, wantServed, err)
				}
			}
		})
	}
}

// forwardOrderSeriesCount is the number of series of a Loki matrix answer.
func forwardOrderSeriesCount(body []byte) (int, error) {
	var answer struct {
		Status string `json:"status"`
		Data   struct {
			Result []json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return 0, err
	}
	if answer.Status != "success" {
		return 0, fmt.Errorf("status %q", answer.Status)
	}
	return len(answer.Data.Result), nil
}
