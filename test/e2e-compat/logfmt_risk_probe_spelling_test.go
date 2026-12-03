//go:build e2e

package e2e_compat

import (
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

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
// filters. On every VictoriaLogs version of the matrix they pass the same lines as the regexps they stand for.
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
	for _, key := range []string{"level", "status", "é", "a", "a.b", "k"} {
		name := regexp.QuoteMeta(key)
		repeated := `(?:^| )` + name + `(?:=[^ ]*)?(?: .*)? ` + name + `(?:[= ]|$)`
		assignment := `(?:^| )` + name + `=`
		// The probe as sent, and the same probe with the two tests as the regexps (the text before the change).
		full, _ := proxy.LogfmtParseRiskQueries("service_name:="+strconv.Quote(service), []string{key}, nil)
		after := strings.TrimSuffix(strings.TrimPrefix(full, "service_name:="+strconv.Quote(service)+" | filter "), " | limit 1")
		q := strconv.Quote(key)
		newRepeated := "((_msg:seq(" + q + "," + q + ")) _msg:~" + strconv.Quote(repeated) + ")"
		newAssignment := "(_msg:=" + strconv.Quote(key+"=") + "* or _msg:" + strconv.Quote(" "+key+"=") + ")"
		if !strings.Contains(after, newRepeated) || !strings.Contains(after, newAssignment) {
			t.Fatalf("key %q: the probe does not hold the spellings:\n%s", key, after)
		}
		before := strings.Replace(strings.Replace(after, newRepeated, "_msg:~"+strconv.Quote(repeated), 1), newAssignment, "_msg:~"+strconv.Quote(assignment), 1)
		for _, pair := range [][2]string{{before, after}} {
			want, got := ids(pair[0]), ids(pair[1])
			if !slices.Equal(want, got) {
				t.Errorf("key %q: probe rows differ: regexps %d rows, spellings %d rows", key, len(want), len(got))
			}
			t.Logf("key %q: %d rows", key, len(got))
		}
	}
}
