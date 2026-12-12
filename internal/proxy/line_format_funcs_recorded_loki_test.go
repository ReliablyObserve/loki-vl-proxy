package proxy

import (
	"encoding/json"
	"os"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The template functions of line_format against what Loki's pipeline makes of the same entry (test/oracle/loki
// process, recorded under testdata/loki_engine/line_format_functions.jsonl.gz and replayed by default).
//
// Every row is a template; the expected answer of each is Loki's: the line, __error__ and __error_details__. The rows
// cover every name of logql.TemplateFunctionNames with its edge arguments (empty and missing values, negative and
// out-of-range numbers, texts that are no number, Base64, URL, JSON, regular expression, layout or zone, characters of
// more than one byte, results printed by type). A row that reads the clock (now, or date of a value that is no time)
// is left out: its answer depends on when it ran.
//
// Loki reads the local zone of its process for __timestamp__, date, toDate and unixToTime, and the proxy reads its
// own (templateZone): the rows are recorded and replayed in UTC. Record with
//
//	TZ=UTC GOMODCACHE=<a clean module cache> LVP_RUN_ORACLES=1 go test -count=1 -run '^TestLineFormatFunctionsMatchRecordedLoki$' ./internal/proxy/
var lineFormatFunctionTemplates = []string{
	`{{ __line__ }}`,
	`{{ __timestamp__ }}`,
	`{{ __timestamp__ | date "2006-01-02T15:04:05.000Z07:00" }}`,
	`{{ __timestamp__ | unixEpoch }}`,
	`{{ __timestamp__ | unixEpochMillis }}`,
	`{{ __timestamp__ | unixEpochNanos }}`,
	`{{ __timestamp__ | date "Mon Jan 2 15:04:05 MST 2006" }}`,
	`{{ date "2006-01-02 15:04 MST" 1679577215 }}`,
	`{{ date "2006-01-02" (unixToTime "1679577215") }}`,
	`{{ toDate "2006-01-02" "2021-11-02" | unixEpoch }}`,
	`{{ toDate "2006-01-02" "2021-11-02" }}`,
	`{{ toDate "2006-01-02" "not a date" }}`,
	`{{ toDate "2006-01-02" "not a date" | unixEpoch }}`,
	`{{ toDateInZone "2006-01-02" "UTC" "2021-11-02" }}`,
	`{{ toDateInZone "2006-01-02" "Asia/Tokyo" "2021-11-02" }}`,
	`{{ toDateInZone "2006-01-02" "Asia/Tokyo" "2021-11-02" | unixEpoch }}`,
	`{{ toDateInZone "2006-01-02" "Nowhere/Land" "2021-11-02" }}`,
	`{{ toDateInZone "2006-01-02" "Nowhere/Land" "2021-11-02" | unixEpoch }}`,
	`{{ toDateInZone "2006-01-02" "Local" "2021-11-02" | unixEpoch }}`,
	`{{ toDateInZone "2006-01-02" "" "2021-11-02" | unixEpoch }}`,
	`{{ toDateInZone "2006-01-02" "UTC" "bad" }}`,
	`{{ now | unixEpoch | len }}`,
	`{{ unixToTime "1679577215" }}`,
	`{{ unixToTime "1679577215" | unixEpoch }}`,
	`{{ unixToTime "1679577215123" | unixEpochMillis }}`,
	`{{ unixToTime "1679577215123456" | unixEpochNanos }}`,
	`{{ unixToTime "1679577215123456789" | unixEpochNanos }}`,
	`{{ unixToTime "19000" | unixEpoch }}`,
	`{{ unixToTime "9999999" | unixEpochNanos }}`,
	`{{ unixToTime "99999" | unixEpochNanos }}`,
	`{{ unixToTime "12345678" | unixEpochNanos }}`,
	`{{ unixToTime "123456789012" | unixEpochNanos }}`,
	`{{ unixToTime "12345678901234" | unixEpochNanos }}`,
	`{{ unixToTime "12345678901234567" | unixEpochNanos }}`,
	`{{ unixToTime "-5" }}`,
	`{{ unixToTime "" }}`,
	`{{ unixToTime " 1679577215" }}`,
	`{{ unixToTime "1679577215.5" }}`,
	`{{ unixToTime "abc" }}`,
	`{{ unixToTime 1679577215 }}`,
	`{{ unixEpoch "x" }}`,
	`{{ ToLower "HeLLo ÄÖ" }}`,
	`{{ ToUpper "hello äö ß" }}`,
	`{{ upper "hello äö ß" }}`,
	`{{ lower "HELLO ÄÖ" }}`,
	`{{ title "hello world-foo bar_baz o'neil 1st" }}`,
	`{{ title "" }}`,
	`{{ Replace "a-b-c" "-" "+" 1 }}`,
	`{{ Replace "aaa" "a" "b" -1 }}`,
	`{{ Replace "aaa" "" "-" -1 }}`,
	`{{ Replace "aaa" "a" "b" 0 }}`,
	`{{ Trim "xxhixx" "x" }}`,
	`{{ TrimLeft "xxhixx" "x" }}`,
	`{{ TrimRight "xxhixx" "x" }}`,
	`{{ TrimPrefix "/a/b" "/a" }}`,
	`{{ TrimSuffix "a.log" ".log" }}`,
	`{{ TrimSpace "  a b \n" }}`,
	`{{ trim "  a b \n" }}`,
	`{{ trimAll "ab" "abcba" }}`,
	`{{ trimPrefix "ab" "abab" }}`,
	`{{ trimSuffix "ab" "abab" }}`,
	`{{ contains "" "x" }} {{ hasPrefix "" "x" }} {{ hasSuffix "x" "" }}`,
	`{{ contains "a" "abc" }}`,
	`{{ replace "" "-" "abc" }}`,
	`{{ replace "b" "" "abcb" }}`,
	`{{ trunc 2 "héllo" }}`,
	`{{ trunc 5 "hello world" }}`,
	`{{ trunc -5 "hello world" }}`,
	`{{ trunc -2 "a" }}|{{ trunc 0 "abc" }}|`,
	`{{ trunc 50 "hi" }}`,
	`{{ trunc -50 "hi" }}`,
	`{{ .path | trunc 3 }}`,
	`{{ __line__ | trunc 3 }}`,
	`{{ substr 0 5 "hello world" }}`,
	`{{ substr 6 -1 "hello world" }}`,
	`{{ substr 6 99 "hello world" }}`,
	`{{ substr -1 5 "hello world" }}`,
	`{{ substr -1 -1 "hello" }}`,
	`{{ substr -1 99 "hello" }}`,
	`{{ substr 3 2 "hello" }}`,
	`{{ substr 9 12 "hello" }}`,
	`{{ substr 1 3 "héllo" }}`,
	`{{ substr 0 2 __line__ }}`,
	`{{ __line__ | substr 0 3 }}`,
	`{{ repeat 3 "ab" }}`,
	`{{ repeat 0 "ab" }}|`,
	`{{ repeat -1 "a" }}|`,
	`{{ repeat 3 "" }}|`,
	`{{ indent 2 "a\nb" }}`,
	`{{ indent 0 "a" }}`,
	`{{ indent -1 "a" }}`,
	`{{ indent 2 "" }}|`,
	`{{ nindent 2 "a\nb" }}`,
	`{{ nindent -1 "a" }}`,
	`{{ alignLeft 5 "hello world" }}`,
	`{{ alignLeft 5 "hi" }}|`,
	`{{ alignRight 5 "hello world" }}`,
	`{{ alignRight 5 "hi" }}`,
	`{{ alignLeft 3 "héllo" }}`,
	`{{ alignRight 3 "héllo" }}`,
	`{{ alignLeft 8 "héllo" }}|`,
	`{{ alignLeft 0 "abc" }}|`,
	`{{ alignLeft -1 "abc" }}|`,
	`{{ alignRight -1 "abc" }}|`,
	`{{ b64enc "foo" }}`,
	`{{ b64enc "" }}|`,
	`{{ b64dec "Zm9v" }}`,
	`{{ b64dec "###" }}`,
	`{{ b64dec "Zm9" }}`,
	`{{ urlencode "a b/c?d=e&f" }}`,
	`{{ urlencode "ä~*'()" }}`,
	`{{ urldecode "a%2Fb+c" }}`,
	`{{ urldecode "%zz" }}`,
	`{{ urldecode "a%" }}`,
	`{{ count "a|b" "abab" }}`,
	`{{ count "" "abc" }}`,
	`{{ count "x*" "abc" }}`,
	`{{ count "(" "abc" }}`,
	`{{ __line__ | count "XYZ" }}`,
	`{{ regexReplaceAll "(a*)bc" "abc" "${1}a" }}`,
	`{{ regexReplaceAll "b" "abcb" "-" }}`,
	`{{ regexReplaceAll "(" "abc" "x" }}`,
	`{{ regexReplaceAll "a(?P<n>b)" "abab" "${n}-" }}`,
	`{{ regexReplaceAll "(b)" "abc" "$1x" }}`,
	`{{ regexReplaceAll "(b)" "abc" "${1}x" }}`,
	`{{ regexReplaceAllLiteral "(b)" "abc" "$1" }}`,
	`{{ regexReplaceAllLiteral "(" "abc" "$1" }}`,
	`{{ regexReplaceAll "(?i)XYZ" __line__ "q" }}`,
	`{{ add 3 2 5 }}`,
	`{{ add "3" "4.5" "0x10" }}`,
	`{{ add .n .f }}`,
	`{{ add 1 true nil }}`,
	`{{ add "1e3" 1 }}`,
	`{{ add "  7 " 1 }}`,
	`{{ add "-3" 1 }}`,
	`{{ add "3.99" 1 }}`,
	`{{ add "010" 1 }}`,
	`{{ add "0b101" 1 }}`,
	`{{ add "1_000" 1 }}`,
	`{{ add 9223372036854775807 1 }}`,
	`{{ add }}`,
	`{{ add 1 }}`,
	`{{ int "3.7" }} {{ int "x" }} {{ int 3.7 }} {{ int "-3.7" }}`,
	`{{ int "1e3" }} {{ int "" }} {{ int true }} {{ int "0x1f" }}`,
	`{{ float64 "1e3" }} {{ float64 "x" }} {{ float64 3 }} {{ float64 "0x10" }} {{ float64 true }}`,
	`{{ float64 "3.5" }} {{ float64 " 3.5" }} {{ float64 "" }}`,
	`{{ sub 5 2 }} {{ sub "5.5" 2 }}`,
	`{{ mul 5 2 3 }} {{ mul "2.5" 2 }}`,
	`{{ div 7 2 }} {{ mod -7 3 }}`,
	`{{ div 1 0 }}`,
	`{{ mod 1 0 }}`,
	`{{ div "7.9" 2 }}`,
	`{{ addf 3.5 2 5 }} {{ addf "1.5" "x" }}`,
	`{{ subf 5.5 2 1.5 }} {{ mulf 5.5 2 2.5 }} {{ divf 10 2 4 }}`,
	`{{ divf 1 0 }}`,
	`{{ divf 0 0 }}`,
	`{{ divf -1 0 }}`,
	`{{ max 1 2 3 }} {{ max "3" 2 }} {{ min 3 "2" }} {{ maxf 1 "2.5" }} {{ minf 1 2.5 3 }}`,
	`{{ max 1 }} {{ min "x" 5 }}`,
	`{{ ceil 123.001 }} {{ ceil "2.1" }} {{ floor "-2.1" }} {{ floor 123.9999 }}`,
	`{{ ceil "x" }}`,
	`{{ round 123.555555 3 }} {{ round 123.88571428571 5 .2 }}`,
	`{{ round 2.5 0 }} {{ round -2.5 0 }} {{ round 1.005 2 }}`,
	`{{ round "2.5" 0 }}`,
	`{{ addf 0.1 0.2 }}`,
	`{{ mulf 1e21 10 }}`,
	`{{ divf 1 3 }}`,
	`{{ default "x" 0 }} {{ default "x" "0" }} {{ default "x" false }} {{ default "x" nil }}`,
	`{{ default "-" "" }} {{ default "-" "foo" }} {{ .nothing | default "-" }} {{ .empty | default "-" }}`,
	`{{ default 7 0 }}`,
	`{{ default "x" }}`,
	`{{ fromJson "{\"a\":[1,2,{\"b\":3}]}" }}`,
	`{{ (fromJson "{\"a\":{\"b\":3}}").a.b }}`,
	`{{ fromJson "not json" }}|`,
	`{{ fromJson "nope" }}`,
	`{{ fromJson "" }}|`,
	`{{ fromJson "[1,2]" }}`,
	`{{ fromJson "\"s\"" }}`,
	`{{ fromJson "1.5e3" }}`,
	`{{ fromJson "123456789012345678901" }}`,
	`{{ (fromJson "{\"foo\": 55}").foo }}`,
	`{{ range $q := fromJson .queries }}<{{ $q.query }}>{{ end }}`,
	`{{ bytes "1.5KB" }} {{ bytes "1KiB" }} {{ bytes "1k" }} {{ bytes "83KB" }} {{ bytes "83KiB" }}`,
	`{{ bytes "lots" }}`,
	`{{ bytes "" }}`,
	`{{ bytes "1.5 MB" }} {{ bytes "1B" }} {{ bytes "1" }} {{ bytes "1 kib" }}`,
	`{{ bytes "-1KB" }}`,
	`{{ duration_seconds "1h30m" }} {{ duration "250ms" }} {{ duration_seconds "1.5s" }}`,
	`{{ duration_seconds "soon" }}`,
	`{{ duration "" }}`,
	`{{ duration "1d" }}`,
	`{{ duration "-1m" }}`,
	`{{ duration .foo }}`,
	`{{ printf "%s-%d" "a" 3 }}`,
	`{{ print "a" 1 2 "b" }}`,
	`{{ println "a" }}|`,
	`{{ html "<a&b>" }} {{ js "a'b" }} {{ urlquery "a b" }}`,
	`{{ len "abc" }} {{ index "abc" 1 }} {{ slice "abcdef" 1 3 }}`,
	`{{ eq 1 1 }} {{ ne "a" "b" }} {{ lt 1 2 }} {{ and 1 0 }} {{ or 0 "x" }} {{ not true }}`,
	`{{ .nothing }}|`,
	`{{ .path.x }}|`,
	`{{ ._line }}|`,
	`{{ .__line__ }}|`,
	`{{ __line__ | len }}`,
	`{{ __timestamp__.Year }}`,
	`{{ (__timestamp__).Unix }}`,
	`{{ unixToTime "1" | unixEpochNanos }}`,
	`{{ unixToTime "12" | unixEpochNanos }}`,
	`{{ unixToTime "123" | unixEpochNanos }}`,
	`{{ unixToTime "1234" | unixEpochNanos }}`,
	`{{ unixToTime "12345" | unixEpochNanos }}`,
	`{{ unixToTime "-1234" | unixEpochNanos }}`,
	`{{ unixToTime "123456" | unixEpochNanos }}`,
	`{{ unixToTime "1234567" | unixEpochNanos }}`,
	`{{ unixToTime "123456789" | unixEpochNanos }}`,
	`{{ unixToTime "1234567890" | unixEpochNanos }}`,
	`{{ unixToTime "12345678901" | unixEpochNanos }}`,
	`{{ unixToTime "1234567890123" | unixEpochNanos }}`,
	`{{ unixToTime "1234567890123456" | unixEpochNanos }}`,
	`{{ unixToTime "1234567890123456789" | unixEpochNanos }}`,
	`{{ unixToTime "12345678901234567890" | unixEpochNanos }}`,
	`{{ unixToTime "00001" | unixEpochNanos }}`,
	`{{ unixToTime "0000000001" | unixEpochNanos }}`,
	`{{ unixToTime "+1234567890" | unixEpochNanos }}`,
	`{{ unixToTime "-123456789" | unixEpochNanos }}`,
	`{{ int "3.7" }}|{{ add "3.7" 0 }}|{{ float64 "3.7" }}`,
	`{{ int "3." }}|{{ add "3." 0 }}|{{ float64 "3." }}`,
	`{{ int "  3" }}|{{ add "  3" 0 }}|{{ float64 "  3" }}`,
	`{{ int "3 " }}|{{ add "3 " 0 }}|{{ float64 "3 " }}`,
	`{{ int ".5" }}|{{ add ".5" 0 }}|{{ float64 ".5" }}`,
	`{{ int "1.2.3" }}|{{ add "1.2.3" 0 }}|{{ float64 "1.2.3" }}`,
	`{{ int "-0.9" }}|{{ add "-0.9" 0 }}|{{ float64 "-0.9" }}`,
	`{{ int "0x1f.5" }}|{{ add "0x1f.5" 0 }}|{{ float64 "0x1f.5" }}`,
	`{{ int "+4" }}|{{ add "+4" 0 }}|{{ float64 "+4" }}`,
	`{{ int "1e3" }}|{{ add "1e3" 0 }}|{{ float64 "1e3" }}`,
	`{{ int "1_000" }}|{{ add "1_000" 0 }}|{{ float64 "1_000" }}`,
	`{{ int "0o17" }}|{{ add "0o17" 0 }}|{{ float64 "0o17" }}`,
	`{{ int "0b11" }}|{{ add "0b11" 0 }}|{{ float64 "0b11" }}`,
	`{{ int "3.7e1" }}|{{ add "3.7e1" 0 }}|{{ float64 "3.7e1" }}`,
	`{{ int "٣" }}|{{ add "٣" 0 }}|{{ float64 "٣" }}`,
	`{{ divf 2 3 }}`,
	`{{ divf 10 3 }}`,
	`{{ divf 1 7 }}`,
	`{{ divf -1 3 }}`,
	`{{ divf 1 6 }}`,
	`{{ divf 5 2 }}`,
	`{{ divf 1e20 3 }}`,
	`{{ divf 0.1 3 }}`,
	`{{ divf 1 0.3 }}`,
	`{{ divf 2 0.000001 }}`,
	`{{ addf 0.1 0.2 }} {{ mulf 0.1 0.2 }} {{ subf 0.1 0.2 }}`,
	`{{ addf 1.1 1.1 }} {{ mulf 1.1 1.1 }} {{ subf 1.1 1.1 }}`,
	`{{ addf 1e300 1e300 }} {{ mulf 1e300 1e300 }} {{ subf 1e300 1e300 }}`,
	`{{ addf 0.000001 3 }} {{ mulf 0.000001 3 }} {{ subf 0.000001 3 }}`,
	`{{ addf 1e-20 1 }} {{ mulf 1e-20 1 }} {{ subf 1e-20 1 }}`,
	`{{ addf 3 "x" }} {{ mulf 3 "x" }} {{ subf 3 "x" }}`,
	`{{ round 2.675 2 }}`,
	`{{ round 1e300 2 }}`,
	`{{ round 5 -1 }}`,
	`{{ round 0.5 0 }}`,
	`{{ round -0.5 0 }}`,
	`{{ round 2.5 0 .6 }}`,
	`{{ bytes "1.5 MB" }}`,
	`{{ bytes "1500000" }}`,
	`{{ bytes "1MB" }}`,
	`{{ bytes "1 MiB" }}`,
	`{{ bytes "2.5GiB" }}`,
	`{{ bytes "1e3" }}`,
	`{{ bytes "0" }}`,
	`{{ bytes "1.5" }}`,
	`{{ bytes "1KB " }}`,
	`{{ bytes "1 B" }}`,
	`{{ bytes "10b" }}`,
	`{{ bytes "1PB" }}`,
	`{{ bytes "1EiB" }}`,
	`{{ bytes "100EiB" }}`,
	`{{ bytes "huge" }}`,
	`{{ maxf 1 2 }} {{ minf "x" 2 }} {{ max 1.5 1.2 }} {{ min -1.5 1 }}`,
	`{{ ceil 3 }} {{ floor "1e3" }}`,
	`{{ title "hello	world" }}`,
	`{{ title "ÄBC äbc" }}`,
	`{{ title "a1b c.d" }}`,
	`{{ alignLeft 3 "abécd" }}|{{ alignRight 3 "abécd" }}|`,
	`{{ alignLeft 4 "é" }}|`,
	`{{ html 1 }} {{ urlquery 2 3 }}`,
	`{{ printf "%v" __timestamp__ }}`,
	`{{ b64dec "Zm9vYg==" }}|{{ b64dec "Zm9vYg" }}|{{ b64dec "Zm9vYg=" }}|`,
	`{{ urlencode "" }}|{{ urldecode "+%2B" }}|`,
	`{{ fromJson "{\"a\":1}" }}`,
	`{{ fromJson "null" }}|`,
	`{{ fromJson "true" }}`,
	`{{ fromJson "{\"a\":1} x" }}|`,
	`{{ toJson 1 }}`,
	`{{ upper 5 }}`,
	`{{ trunc "3" "abcdef" }}`,
	`{{ repeat "2" "ab" }}`,
	`{{ substr "1" "3" "abcdef" }}`,
	`{{ default "" "" }}|`,
	`{{ default 0 "" }}|`,
	`{{ default .nothing "x" }}`,
	`{{ regexReplaceAll "a" "aaa" "$" }}`,
	`{{ regexReplaceAll "(a)" "aaa" "$2" }}`,
	`{{ regexReplaceAll "(?P<x>a)" "aaa" "$x$x" }}`,
	`{{ regexReplaceAllLiteral "a" "aaa" "${0}" }}`,
	`{{ count "\\d+" "a1b22c333" }}`,
	`{{ Replace "aaa" "a" "b" "1" }}`,
	`{{ Trim 5 "x" }}`,
	`{{ duration "1h" | printf "%T" }}`,
	`{{ bytes "1KB" | printf "%T" }}`,
	`{{ duration_seconds "1µs" }}`,
	`{{ duration "1us" }}`,
	`{{ __timestamp__ | printf "%T" }}`,
	`{{ add 1 2 | printf "%T" }}`,
	`{{ addf 1 2 | printf "%T" }}`,
	`{{ int "1" | printf "%T" }}`,
	`{{ round 1.5 0 | printf "%T" }}`,
	`{{ ceil 1 | printf "%T" }}`,
	`{{ max 1 2 | printf "%T" }}`,
	`{{ maxf 1 2 | printf "%T" }}`,
	`{{ count "a" "a" | printf "%T" }}`,
	`{{ div 4 2 | printf "%T" }}`,
	`{{ toDateInZone "2006-01-02" "Asia/Tokyo" "2021-11-02" | printf "%T" }}`,
	`{{ unixToTime "1679577215" | printf "%T" }}`,
	`{{ fromJson "1" | printf "%T" }}`,
	`{{ date "2006" now | len }}`,
	`{{ __timestamp__ | date "2006-01-02" }}`,
	`{{ unixToTime "0x123" | unixEpochNanos }}`,
	`{{ regexReplaceAll "x*" "abc" "-" }}`,
	`{{ addf "Inf" 1 }}`,
	`{{ divf "NaN" 1 }}`,
	`{{ mulf 1 "-Inf" }}`,
	`{{ alignRight 0 "abc" }}|`,
	`{{ substr 0 0 "" }}|`,
	`{{ trunc 1 "" }}|`,
	`{{ indent 1 "a\nb\nc" }}`,
	`{{ replace "a" "bb" "aaa" }}`,
	`{{ Replace "abc" "b" "" -1 }}`,
	`{{ lower .mixed }} {{ .path | upper }}`,
	`{{ default "-" .nothing }}`,
	`{{ printf "%5.2f|%-4d|%q" 3.14159 7 "x" }}`,
	`{{ toDateInZone "2006-01-02 15:04" "America/New_York" "2021-11-02 09:00" | unixEpoch }}`,
	`{{ round 123.555555 3 }}`,
	`{{ int "010.5" }}|{{ int "1_0.5" }}|{{ int "+3.5" }}|{{ int "-.5" }}|{{ int "07" }}`,
	`{{ mod 10 3 }} {{ mod -10 3 }} {{ div -7 2 }}`,
}

// lineFormatRecordedLabels are the labels of the recorded entry.
func lineFormatRecordedLabels() map[string]string {
	labels := map[string]string{"app": "api"}
	for k, v := range lineFormatFunctionLabels {
		labels[k] = v
	}
	return labels
}

// wireText is s as a JSON answer carries it: a byte that is no UTF-8 is the replacement character.
func wireText(s string) string {
	b, _ := json.Marshal(s)
	var out string
	_ = json.Unmarshal(b, &out)
	return out
}

// conformance: semantics/line-format-template-functions
func TestLineFormatFunctionsMatchRecordedLoki(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		if _, offset := time.Now().Zone(); offset != 0 || os.Getenv("TZ") != "UTC" {
			t.Fatal("record in UTC: TZ=UTC")
		}
	}
	utcTemplates(t)
	labels := lineFormatRecordedLabels()
	ts, _ := strconv.ParseInt(lineFormatFunctionTS, 10, 64)
	cases := make([]oraclerun.ProcessCase, len(lineFormatFunctionTemplates))
	for i, tmpl := range lineFormatFunctionTemplates {
		cases[i] = oraclerun.ProcessCase{Query: `{app="api"} | line_format ` + strconv.Quote(tmpl), Labels: labels, Line: lineFormatFunctionLine, TimestampNs: ts}
	}
	answers := lokiProcessAnswers(t, "line_format_functions", cases)
	for i, tmpl := range lineFormatFunctionTemplates {
		loki := answers[i]
		// The one row whose answer depends on the CPU. 100*2.675 rounds to 267.5, so round answers 2.68, as Loki
		// built for the same CPU does. The compiler for arm64, where the rows were recorded, fuses the product
		// into the subtraction that takes the fraction, which keeps it below one half: 2.67.
		if tmpl == `{{ round 2.675 2 }}` && runtime.GOARCH != "arm64" {
			loki.Line = "2.68"
		}
		got := lfRender(tmpl, labels, lineFormatFunctionLine, lineFormatFunctionTS)
		if loki.Error != "" {
			// Loki refuses the template when it builds the pipeline (a name it does not have): so does the proxy.
			if got.reqErr == nil {
				t.Errorf("%s: Loki refuses it (%s), the proxy answers %q", tmpl, loki.Error, got.line)
			}
			continue
		}
		if got.reqErr != nil {
			t.Errorf("%s: Loki answers %q, the proxy fails the request: %v", tmpl, loki.Line, got.reqErr)
			continue
		}
		if wireText(got.line) != wireText(loki.Line) || got.errorType != loki.Labels[errorLabel] || got.entryErr != loki.Labels[errorDetailsLabel] {
			t.Errorf("%s:\n Loki  %q %q %q\n proxy %q %q %q", tmpl, loki.Line, loki.Labels[errorLabel], loki.Labels[errorDetailsLabel], got.line, got.errorType, got.entryErr)
		}
	}
}
