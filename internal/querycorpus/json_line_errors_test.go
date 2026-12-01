package querycorpus_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// jsonLineErrorsPath holds Loki's labels on lines a log query's `| json` stage reads, which the proxy's log answers
// are held to (internal/proxy TestJSONLineErrorLabelsMatchRecordedLoki).
const jsonLineErrorsPath = "../proxy/testdata/json_line_errors_loki.json"

// jsonLineErrorQueries are the log query forms recorded: the stage forms whose error labels the proxy sets, and the
// forms it leaves as they were (an error label read by a filter, a line rewritten before the parser).
var jsonLineErrorQueries = []string{
	`{app="s"} | json`,
	`{app="s"} | json a, b="c"`,
	`{app="s"} | json pipeline, level`,
	`{app="s"} | json | keep level`,
	`{app="s"} | json | drop __error__`,
	`{app="s"} | json | drop __error__, __error_details__`,
	`{app="s"} | json | drop __error_details__`,
	`{app="s"} | json | drop __error__="JSONParserErr"`,
	`{app="s"} | json | drop __error__="LogfmtParserErr"`,
	`{app="s"} | json a, b="c" | drop __error__`,
	`{app="s"} | json x="b.c", y="a[1]", z="[\"k k\"]"`,
	`{app="s"} | json | keep __error__`,
	`{app="s"} | json a | drop __error__="JSONParserErr", __error_details__`,
	`{app="s"} | drop __error__ | json`,
	`{app="s"} | json | line_format "{{.a}}"`,
	`{app="s"} | json | logfmt`,
	`{app="s"} | logfmt | json`,
	`{app="s"} |= "" | json`,
	`{app="s"} | json | __error__=""`,
	`{app="s"} | json | __error__!=""`,
	`{app="s"} | line_format "{{.a}}" | json`,
}

// jsonLineErrorLines are lines a json stage reads: valid objects, the lines the bench seed holds (logfmt and plain
// text), every kind of JSON value that is no object, and objects broken at each place jsonparser reads.
func jsonLineErrorLines() []string {
	lines := []string{``, `{}`, `{ }`, `{"a":"1"}`, `{"level":"debug","message":"hi","n":1,"obj":{"a":"b"}}`,
		`level=info msg="x y"`, `plain text line`, `a="unterminated`, `[1,2]`, `["k"]`, `"s"`, `5`, `null`, `true`,
		`[`, `{`, ` `, ` {"a":"1"}`, "\t{}", `x{"a":1}`, `{"a":"1"} x`, `{"a":"1"`, `{"level":"info"`, `{"a":}`,
		`{"a":NaN}`, `{"a":"1","b":{"c":}}`, `{"a":"1","b":{"c":"d"}`, `{"a":"\q"}`, `{"a":"say \"hi\""}`, `{"a":"é"}`,
		`{"a" "1"}`, `{"a":"1" "b":"2"}`, `{"a":"1",}`, `{,}`, `{"a":[1,2}`, `{"a":[1,{"b":}]}`, `{"a":{"b":{"c":{}}}}`,
		`{"a":"1","a":"2"}`, `{"a b":"c","x-y":"z"}`, `{"":"e"}`, `{"a":1e5,"b":-0.5,"c":true,"d":null}`,
		`{"a":"é😀"}`, `{"a":"` + "\x00" + `"}`, `{'a':'b'}`, `{a:1}`, `}{`, `{"a":"1"}}`, `{{}}`,
		`{"a":null,"b":}`, `{"a":[1],"b":}`, `{"a":{"b":1},"c":}`, `{"a":true "b":1}`, `{"":"e","b":}`, `{"a":{},"b":}`,
		`{"b":{"c":}}`, `{"b":{"c":1,"d":}}`, `{"a":[1,"x"}`, `{"k k":"v","b":}`, `{"a":"1","b":[1,2}`,
		`{"a":"","b":}`, `{"a":1,"b":}`, `{"1":"x","b":}`, `{"-":"x","b":}`}
	deep := strings.Repeat(`{"a":`, 70) + `}` + strings.Repeat(`}`, 70)
	return append(lines, deep, strings.Repeat(`{"a":`, 70)+`1`+strings.Repeat(`}`, 70))
}

// TestRecordJSONLineErrors records Loki's labels with the Loki oracle (LVP_RUN_ORACLES=1).
//
// conformance: semantics/json-error-labels-on-log-rows
func TestRecordJSONLineErrors(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("records with the Loki oracle: LVP_RUN_ORACLES=1")
	}
	lines := jsonLineErrorLines()
	var cases []oraclerun.ProcessCase
	for _, q := range jsonLineErrorQueries {
		for _, l := range lines {
			cases = append(cases, oraclerun.ProcessCase{Query: q, Labels: map[string]string{"app": "s"}, Line: l})
		}
	}
	answers, err := oraclerun.LokiProcess(filepath.Join("..", "..", "test", "oracle", "loki"), cases)
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		Query   string `json:"q"`
		Line    string `json:"line"`
		Keep    bool   `json:"keep"`
		Error   string `json:"error,omitempty"`
		Details string `json:"details,omitempty"`
	}
	rows := make([]row, len(cases))
	for i, a := range answers {
		if a.Error != "" {
			t.Fatalf("%s: Loki rejects the query: %s", cases[i].Query, a.Error)
		}
		rows[i] = row{Query: cases[i].Query, Line: cases[i].Line, Keep: a.Keep, Error: a.Labels["__error__"], Details: a.Labels["__error_details__"]}
	}
	b, err := json.MarshalIndent(rows, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(jsonLineErrorsPath, append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}
