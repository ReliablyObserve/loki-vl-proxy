package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// conformance: semantics/logfmt-duplicate-key-first-wins
func TestFirstGroupCountGuard(t *testing.T) {
	pipes := lower.LogfmtFirstGroupPipes("zone_code")
	re := regexp.MustCompile(pipes[len(pipes)-1].(logsql.PipeExtractRegexp).Pattern)
	for _, line := range []string{"zone.code=east zone_code=west", "zone_code=west zone.code=east", "zone_code=test duration_ms=0"} {
		m := re.FindStringSubmatch(line)
		val, ok := lokiFirstKeyValue(line, true, "zone_code")
		if !ok || len(m) != 2 || m[1] != val {
			t.Errorf("%q %v vs %s", line, m, val)
		}
	}
	for _, line := range []string{`zone_code="west"`, "zone_code= zone_code=b", "x=1 zone_code=b", "zone_code=a bad", "zone_code=a __error__=error", "zone.code=a x=y=z"} {
		if re.MatchString(line) {
			t.Errorf("accepted %q", line)
		}
	}
	for _, label := range []string{"_stream", "level", "service_name", "detected_level", "a.*", "a-b", ""} {
		if lower.LogfmtFirstGroupPipes(label) != nil {
			t.Errorf("accepted %q", label)
		}
	}
}

// conformance: semantics/logfmt-duplicate-key-first-wins
func TestFirstGroupCountDropsWholeAnswerOnCollision(t *testing.T) {
	for _, tc := range []struct {
		name, stream, value string
		ok                  bool
	}{
		{"ordinary", `{app=\"a\"}`, "east", true},
		{"collision", `{zone_code=\"west\"}`, "east", false},
		{"empty", `{app=\"a\"}`, "", false},
		{"missing stream", "", "east", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/select/logsql/stats_query_range" {
					http.Error(w, "unexpected path", 400)
					return
				}
				_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c","lvpFirstStream":"%s","lvpFirstGroup":"%s"},"values":[[1700000000,"3"]]}]}}`, tc.stream, tc.value)
			}))
			defer srv.Close()
			p := flagScreenProxy(t, srv.URL, time.Hour)
			req := httptest.NewRequest("GET", "/loki/api/v1/query_range", nil)
			start := time.Unix(1700000060, 0)
			x := p.readFirstGroupCount(req, &logqlpkg.Grouping{Labels: []string{"zone_code"}}, "*", start, start.Add(time.Minute), time.Minute, time.Minute)
			if (x != nil) != tc.ok {
				t.Fatalf("answer=%v", x)
			}
			if x != nil && (!strings.Contains(string(x.body), `"zone_code":"east"`) || !strings.Contains(string(x.body), `"3"`)) {
				t.Fatal(string(x.body))
			}
		})
	}
}
