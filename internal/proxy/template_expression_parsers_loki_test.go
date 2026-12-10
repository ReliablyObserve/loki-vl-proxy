package proxy

import "testing"

// templateExpressionParsersVLAnswers holds what VictoriaLogs answered the proxy for
// TestTemplateExpressionParsersMatchLoki.
const templateExpressionParsersVLAnswers = "testdata/template_expression_parsers_vl_answers.json.gz"

// A json parser with expressions and a logfmt parser with keys or flags after a template that calls a function read
// the template's output as Loki's parsers do: a nested member, an array index, an object, an array, a null, a number,
// an escaped string, a missing path, a name a stream label holds, a line that is not JSON; listed logfmt keys under
// their names, a missing key, --keep-empty, and --strict over well formed and malformed lines, in log queries with
// each limit, direction and encoding and in range aggregations, VictoriaLogs v1.49.0 and v1.54.0, against Loki's
// engine over the same lines.
//
// conformance: semantics/template-function-parsers-and-unwrap, loki_api_v1_query_range, loki_api_v1_query
func TestTemplateExpressionParsersMatchLoki(t *testing.T) {
	asJSON := `{app="lf"} | line_format "{\"a\":{\"b\":\"{{ .env | upper }}\"},\"n\":3.5,\"arr\":[1,\"x\"],\"nul\":null,\"esc\":\"q\\\"u\\\\n\",\"env\":\"e\"}"`
	asLogfmt := `{app="lf"} | line_format "a={{ .env | upper }} b= c=\"q z\" d e=1"`
	malformed := `{app="lf"} | line_format "a={{ .env | upper }} b=\"open c=2"`
	equals := `{app="lf"} | line_format "a={{ .env | upper }} =x c=2"`
	lower := `{app="lf"} | line_format "{{ __line__ | lower }}"`
	requests := logRequests([]struct{ id, q string }{
		{"json-expressions", asJSON + ` | json x="a.b", n, first="arr[0]", second="arr[1]", arr, obj="a", nul, esc, missing="zz.y", env`},
		{"json-bracket", asJSON + ` | json k="[\"a\"].b"`},
		{"json-not-json", lower + ` | json x="a"`},
		{"json-filter", asJSON + ` | json x="a.b" | x="DEV"`},
		{"logfmt-keys", asLogfmt + ` | logfmt a, bee="b", c, missing`},
		{"logfmt-keep-empty", asLogfmt + ` | logfmt --keep-empty`},
		{"logfmt-keep-empty-keys", asLogfmt + ` | logfmt --keep-empty b, d`},
		{"logfmt-strict-ok", asLogfmt + ` | logfmt --strict`},
		{"logfmt-strict-open-quote", malformed + ` | logfmt --strict`},
		{"logfmt-strict-empty-key", equals + ` | logfmt --strict`},
		{"logfmt-strict-keys", malformed + ` | logfmt --strict a`},
		{"logfmt-lenient-malformed", malformed + ` | logfmt`},
		{"logfmt-strict-keys-missing", malformed + ` | logfmt --strict a, zz`},
		{"logfmt-strict-quote-in-key", `{app="lf"} | line_format "a={{ .env | upper }} k\"y=1 c=2" | logfmt --strict`},
		{"logfmt-strict-quote-in-value", `{app="lf"} | line_format "a={{ .env | upper }} b=x\"y c=2" | logfmt --strict`},
		{"logfmt-strict-equals-in-value", `{app="lf"} | line_format "a={{ .env | upper }} b=x=y c=2" | logfmt --strict`},
		{"logfmt-strict-bad-escape", `{app="lf"} | line_format "a={{ .env | upper }} b=\"\\q\" c=2" | logfmt --strict`},
		{"logfmt-strict-after-quote", `{app="lf"} | line_format "a={{ .env | upper }} b=\"x\"c=2 d=3" | logfmt --strict`},
		{"logfmt-strict-bare-and-empty", `{app="lf"} | line_format "a={{ .env | upper }} b= d  e" | logfmt --strict --keep-empty`},
		{"logfmt-duplicate-keys", `{app="lf"} | line_format "a={{ .env | upper }} a=x b= b=y" | logfmt a, b`},
		{"logfmt-duplicate-keep-empty", `{app="lf"} | line_format "a={{ .env | upper }} b= b=y" | logfmt --keep-empty`},
		{"logfmt-key-stream-label", `{app="lf"} | line_format "env={{ .env | upper }} x=1" | logfmt --keep-empty env, x`},
		{"json-duplicate-names", asJSON + ` | json x="a.b", x="n"`},
		{"json-stream-label", asJSON + ` | json app="a.b"`},
	})
	requests = append(requests, metricRequests([]struct{ id, q string }{
		{"json-expressions-metric", `sum by (x) (count_over_time(` + asJSON + ` | json x="a.b" [5m]))`},
		{"logfmt-keys-metric", `sum by (a) (rate(` + asLogfmt + ` | logfmt --keep-empty a, b [5m]))`},
		{"logfmt-strict-metric", `sum by (a) (count_over_time(` + malformed + ` | logfmt --strict | drop __error__, __error_details__ [5m]))`},
	})...)
	compareTemplateRowsWithLoki(t, "template_expression_parsers", templateExpressionParsersVLAnswers, requests)
}
