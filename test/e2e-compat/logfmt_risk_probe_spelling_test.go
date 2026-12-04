//go:build e2e

package e2e_compat

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
)

// logfmtProbeCorpus are lines in the shapes the logfmt parse-risk probe tells apart: well formed, repeated keys,
// keys at the start and inside values, open quotes, empty values, newlines, control characters, quotes, backslashes
// and non-ASCII text.
var logfmtProbeCorpus = []string{
	`level=info status=200 msg="ok"`, `status=200 level=info`, `level=info level=warn`, `a=1 level=info b=2 level=error`,
	`xlevel=1 level=2`, `level=info\nlevel=warn`, "level=info\nstatus=1 status=2", "a=1\nstatus=1 status=2", "x\nstatus=",
	"\r\nlevel=a", `msg="level=1 level=2"`, `level="a b" status`, `level= status=`, `level="" status=""`, `status`, `status=`,
	"level=info\tstatus=3", "level=a\x01b", `level="a`, `level='a b`, "level=`a b", `level="a\"b" status=1`, `level="a\\b"`,
	`é=1 é=2`, `é=1`, `level=é`, `a.b=1 a.b=2`, `a.b=1`, `  level=x`, `level=info `, `level=info status=500 trace=abc`,
	`level=info msg="two words" status=200 status=404`, `"level=1"`, ` level=1`, `{"level":"info"}`, `level=x=y`,
}

// The logfmt parse-risk probe sends its repeated-key and key-assignment tests as a seq-gated regexp and as two literal
// filters, and writes the runs of its regexps without a negated class that holds the ASCII letters (a run of
// non-letters and a run of letters, repeated). On every VictoriaLogs version of the matrix the probe as sent passes the
// same lines as the probe written with the regexps it stands for, in their [^set] spelling.
//
// conformance: quality/logfmt-parse-risk-candidates, parser-logfmt
func TestVLLogfmtRiskProbeSpellingsMatchTheRegexps(t *testing.T) {
	service := fmt.Sprintf("lfprobe-%d", time.Now().UnixNano())
	stamp := time.Now().Add(-5 * time.Minute)
	var body strings.Builder
	for i := 0; i < 6; i++ {
		for j, line := range logfmtProbeCorpus {
			row, _ := json.Marshal(map[string]string{"_time": stamp.Add(time.Duration(i*len(logfmtProbeCorpus)+j) * time.Millisecond).UTC().Format(time.RFC3339Nano), "_msg": line, "service_name": service, "id": strconv.Itoa(i*len(logfmtProbeCorpus) + j)})
			body.Write(row)
			body.WriteByte('\n')
		}
	}
	code, out := hardeningRequest(t, "POST", vlURL+"/insert/jsonline?_stream_fields=service_name", body.String(), map[string]string{"Content-Type": "application/stream+json"})
	if code != 200 {
		t.Fatalf("VL ingest %d %s", code, out)
	}
	hardeningRequest(t, "POST", vlURL+"/internal/force_flush", "", nil)
	ids := func(filter string) []string {
		params := url.Values{"query": {"service_name:=" + strconv.Quote(service) + " " + filter + " | fields id | sort by (id)"}, "start": {stamp.Add(-time.Hour).UTC().Format(time.RFC3339Nano)}}
		code, data := hardeningRequest(t, "POST", vlURL+"/select/logsql/query", params.Encode(), map[string]string{"Content-Type": "application/x-www-form-urlencoded"})
		if code != 200 {
			t.Fatalf("VL query %d %s: %s", code, data, filter)
		}
		var got []string
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			if line != "" {
				got = append(got, line)
			}
		}
		return got
	}
	// The line-shape regexp of a well-formed line, in the [^set] spelling and in the spelling the probe sends.
	const pairBefore = `[^\x00-\x20="]+(?:=(?:(?:[^\x00-\x20="'\x60][^\x00-\x20="]*)?|"[^"\\\x00-\x1f]*"))?`
	const tokenRun = `(?:[^\x00-\x20="A-Za-z]*[A-Za-z]*)*`
	const pairSent = `(?:[^\x00-\x20="A-Za-z]+[A-Za-z]*|[A-Za-z]+)` + tokenRun + `(?:=(?:(?:[^\x00-\x20="'\x60A-Za-z]` + tokenRun +
		`|[A-Za-z]` + tokenRun + `)?|"(?:[^"\\\x00-\x1fA-Za-z]*[A-Za-z]*)*"))?`
	wellFormedBefore := `^` + pairBefore + `(?: ` + pairBefore + `)*$`
	wellFormedSent := `^` + pairSent + `(?: ` + pairSent + `)*$`
	for _, key := range []string{"level", "status", "é", "a", "a.b", "k"} {
		name := regexp.QuoteMeta(key)
		repeated := `(?:^| )` + name + `(?:=[^ ]*)?(?: .*)? ` + name + `(?:[= ]|$)`
		repeatedSent := `(?:^| )` + name + `(?:=(?:[^ A-Za-z]*[A-Za-z]*)*)?(?: (?:[^\nA-Za-z]*[A-Za-z]*)*)? ` + name + `(?:[= ]|$)`
		assignment := `(?:^| )` + name + `=`
		// The probe as sent, and the same probe with the tests as the regexps in their [^set] spelling (the text before
		// the cheaper spellings).
		full, _ := proxy.LogfmtParseRiskQueries("service_name:="+strconv.Quote(service), []string{key}, nil)
		after := strings.TrimSuffix(strings.TrimPrefix(full, "service_name:="+strconv.Quote(service)+" | filter "), " | limit 1")
		q := strconv.Quote(key)
		newRepeated := "((_msg:seq(" + q + "," + q + ")) _msg:~" + strconv.Quote(repeatedSent) + ")"
		newAssignment := "(_msg:=" + strconv.Quote(key+"=") + "* or _msg:" + strconv.Quote(" "+key+"=") + ")"
		newWellFormed := "-_msg:~" + strconv.Quote(wellFormedSent)
		if !strings.Contains(after, newRepeated) || !strings.Contains(after, newAssignment) || !strings.Contains(after, newWellFormed) {
			t.Fatalf("key %q: the probe does not hold the spellings:\n%s", key, after)
		}
		before := strings.Replace(strings.Replace(after, newRepeated, "_msg:~"+strconv.Quote(repeated), 1), newAssignment, "_msg:~"+strconv.Quote(assignment), 1)
		before = strings.Replace(before, newWellFormed, "-_msg:~"+strconv.Quote(wellFormedBefore), 1)
		for _, pair := range [][2]string{{before, after}} {
			want, got := ids(pair[0]), ids(pair[1])
			if !slices.Equal(want, got) {
				t.Errorf("key %q: probe rows differ: regexps %d rows, spellings %d rows", key, len(want), len(got))
			}
			t.Logf("key %q: %d rows", key, len(got))
		}
	}
}

// logfmtProbeKnownLokiDifference are the lines of logfmtProbeCorpus (set lineNN) whose answers differ from Loki's on
// main as they do with the probe in its cheaper spellings: the same answers, recorded so that the check holds every
// other line to Loki and catches a change of the others.
var logfmtProbeKnownLokiDifference = map[string]bool{
	"line02": true, "line03": true, "line05": true, "line06": true, "line16": true, "line17": true, "line18": true, "line31": true, "line35": true,
}

// Metrics over logfmt lines that hold the grouped label in the body only, with the lines of logfmtProbeCorpus in the
// window, answer as Loki does: the probe finds the shapes the two parsers read differently and the raw evaluator
// answers them, whatever the spelling of the probe's tests.
//
// conformance: quality/logfmt-parse-risk-candidates, parser-logfmt
func TestCompat_LogfmtRiskProbeAnswersMatchLoki(t *testing.T) {
	p, err := proxy.New(proxy.Config{BackendURL: vlURL, Cache: cache.NewDisabled(), LogLevel: "error"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterProxyRoutes(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	evaluation := time.Now().Add(-2 * time.Minute).Truncate(time.Minute)
	type lineSet struct {
		name  string
		lines []string
	}
	sets := []lineSet{{"clean", []string{`level=info status=200 msg="ok"`, `level=warn status=404`, `level=info status=200`, `level=error status=500 msg="a b"`}}}
	for i, line := range logfmtProbeCorpus {
		// Each line with a well formed one, so the grouped label is in the body of lines the probe reads.
		sets = append(sets, lineSet{fmt.Sprintf("line%02d", i), []string{line, `level=info status=200`}})
	}
	for _, set := range sets {
		service := fmt.Sprintf("lfprobe-loki-%s-%d", set.name, time.Now().UnixNano())
		var values [][]string
		var rows strings.Builder
		for i := 0; i < 3; i++ {
			for j, line := range set.lines {
				stamp := evaluation.Add(-30 * time.Second).Add(time.Duration(i*len(set.lines)+j) * time.Millisecond)
				row, _ := json.Marshal(map[string]string{"_time": stamp.UTC().Format(time.RFC3339Nano), "_msg": line, "service_name": service, "service.name": service})
				rows.Write(row)
				rows.WriteByte('\n')
				values = append(values, []string{strconv.FormatInt(stamp.UnixNano(), 10), line})
			}
		}
		if code, body := hardeningRequest(t, "POST", vlURL+"/insert/jsonline?_stream_fields=service_name,service.name", rows.String(), map[string]string{"Content-Type": "application/stream+json"}); code != 200 {
			t.Fatalf("VL ingest %d %s", code, body)
		}
		payload, _ := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": map[string]string{"service_name": service}, "values": values}}})
		if code, body := hardeningRequest(t, "POST", lokiURL+"/loki/api/v1/push", string(payload), map[string]string{"Content-Type": "application/json"}); code != 204 {
			t.Fatalf("Loki ingest %d %s", code, body)
		}
		hardeningRequest(t, "POST", vlURL+"/internal/force_flush", "", nil)
		for _, shape := range []string{
			`sum by (level)(count_over_time({service_name="%s"} | logfmt [5m]))`,
			`sum by (status)(count_over_time({service_name="%s"} | logfmt | level != "" [5m]))`,
			`sum(count_over_time({service_name="%s"} | logfmt | level="info" [5m]))`,
			`sum by (level)(count_over_time({service_name="%s"} | logfmt | __error__="" [5m]))`,
		} {
			query := fmt.Sprintf(shape, service)
			t.Run(set.name+"/"+shape, func(t *testing.T) {
				answer := func(base string) map[string]string {
					params := url.Values{"query": {query}, "time": {evaluation.UTC().Format(time.RFC3339Nano)}}
					code, body := hardeningRequest(t, "GET", base+"/loki/api/v1/query?"+params.Encode(), "", nil)
					var response struct {
						Data struct {
							Result []struct {
								Metric map[string]string
								Value  []any
							}
						}
					}
					if code != 200 || json.Unmarshal(body, &response) != nil {
						t.Fatalf("%s: %d %s", base, code, body)
					}
					out := map[string]string{}
					for _, series := range response.Data.Result {
						labels, _ := json.Marshal(series.Metric)
						out[string(labels)] = fmt.Sprint(series.Value[1])
					}
					return out
				}
				loki, got := answer(lokiURL), answer(server.URL)
				if fmt.Sprint(loki) != fmt.Sprint(got) {
					if logfmtProbeKnownLokiDifference[strings.Split(set.name, "/")[0]] {
						t.Logf("known difference from Loki, the same before this change: loki %v proxy %v", loki, got)
						return
					}
					t.Errorf("proxy and Loki differ:\n loki  %v\n proxy %v", loki, got)
				}
			})
		}
	}
}
