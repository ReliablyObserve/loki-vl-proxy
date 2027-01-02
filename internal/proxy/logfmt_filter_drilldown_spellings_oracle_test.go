package proxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// logfmtProbeSpellings are line spellings the logfmt class's full parse-risk probe (logfmtParseRisk) finds: a line
// holding `key=` that is not made of well-formed tokens separated by single spaces, holds the key twice, or assigns
// it a value outside printable ASCII; and, for an underscored key, a line holding one of its other spellings. Each
// sits in its own stream beside a clean line, so a window holding it is answered by the class alone.
var logfmtProbeSpellings = []struct{ name, key, line string }{
	{"tab separator", "caller", "level=info\tcaller=a.go:1 msg=x"},
	{"two spaces", "caller", "level=info  caller=a.go:1"},
	{"leading space", "caller", " level=info caller=a.go:1"},
	{"control byte in the value", "caller", "level=info caller=a.go:1\x01x"},
	{"carriage return at the end", "caller", "level=info caller=a.go:1\r"},
	{"equals sign in the value", "caller", "level=info caller=a.go:1=x"},
	{"quote in an unquoted value", "caller", `level=info caller=a.go"1`},
	{"quote that never closes", "caller", `level=info caller="a.go:1 msg=open`},
	{"quote that never closes before the key", "caller", `level=info msg="open caller=a.go:1`},
	{"escaped quote in the key's value", "caller", `level=info caller="a.go:1 \"q\""`},
	{"escaped quote in an earlier value", "caller", `level=info msg="db \"pool\" x" caller=a.go:1`},
	{"single-quoted value", "caller", `level=info caller='a.go:1'`},
	{"backquoted value", "caller", "level=info caller=`a.go:1`"},
	{"empty backquoted value", "caller", "level=info caller=`` msg=x"},
	{"empty single-quoted value", "caller", "level=info caller='' msg=x"},
	{"token without a key", "caller", `level=info =x caller=a.go:1`},
	{"double equals sign", "caller", `level=info x==y caller=a.go:1`},
	{"quoted value then text before the key", "caller", `level=info x="a"b caller=a.go:1`},
	{"repeated key", "caller", `level=info caller=a.go:1 caller=z.go:9`},
	{"repeated key, first empty", "caller", `level=info caller= caller=a.go:1`},
	{"non-ASCII value", "caller", `level=info caller=żółw.go:1`},
	{"quoted non-ASCII value", "caller", `level=info caller="a.go:1 é"`},
	{"invalid UTF-8 byte in the value", "caller", "level=info caller=a.go:1\xff"},
	{"key inside another quoted value", "caller", `level=info msg="x caller=a.go:1"`},
	{"line opening with a brace", "caller", `{"a":1} level=info caller=a.go:1`},
	{"trailing space", "caller", "level=info caller=a.go:1 "},
	{"dotted spelling of an underscored key", "req_tag", `level=info req.tag=a.go:1`},
	{"dashed spelling of an underscored key", "req_tag", `level=info req-tag=a.go:1`},
}

// logfmtProbeCountingFront passes every request to next and counts the full parse-risk probes: the queries holding
// the probe's well-formed-line test.
type logfmtProbeCountingFront struct {
	next   http.Handler
	mu     sync.Mutex
	probes int
}

func (f *logfmtProbeCountingFront) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/select/logsql/query" {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		form, _ := url.ParseQuery(string(body))
		q := form.Get("query") + r.URL.Query().Get("query")
		if strings.Contains(q, logfmtWellFormedQuoted) || strings.Contains(q, `"`+shortLogfmtWellFormed) {
			f.mu.Lock()
			f.probes++
			f.mu.Unlock()
		}
	}
	f.next.ServeHTTP(w, r)
}

func (f *logfmtProbeCountingFront) take() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.probes
	f.probes = 0
	return n
}

// TestLogfmtDrilldownProbeSpellingsMatchLoki: every line spelling the logfmt class's full parse-risk probe finds is
// answered as Loki answers it by a Logs Drilldown request, which sends no such probe (the class's guards mark the row
// in the stats scan). The probe's verdict over each window is read from VictoriaLogs too, so the table shows it found
// the spelling. Loki's engine and VictoriaLogs v1.49.0 and v1.57.0 answer; LVP_RUN_ORACLES=1 runs them.
//
// conformance: semantics/logfmt-filter-native-guards
func TestLogfmtDrilldownProbeSpellingsMatchLoki(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("LVP_RUN_ORACLES=1 runs Loki's engine and VictoriaLogs")
	}
	t.Cleanup(querycorpus.PauseRecording())
	var rows oraclerun.ServeDataSet
	set := oraclerun.EngineDataSet{}
	type request struct {
		spelling int
		query    string
	}
	var requests []request
	form := func(q string) url.Values {
		return url.Values{"query": {q}, "start": {fmt.Sprint(oracleBase - 3600)}, "end": {fmt.Sprint(oracleBase)}, "step": {"300"}}
	}
	for i, s := range logfmtProbeSpellings {
		app := fmt.Sprintf("sp%02d", i)
		stream := [][2]string{{"app", app}, {"service_name", app}}
		es := oraclerun.EngineStream{Labels: map[string]string{"app": app, "service_name": app}}
		clean := "level=error " + s.key + "=b.go:2"
		for m := range 30 {
			for j, l := range []struct{ line, level string }{{s.line, "info"}, {clean, "error"}} {
				ts := oracleBase*1e9 - int64(m)*60e9 - int64(j+1)*1e8
				es.Entries = append(es.Entries, oraclerun.EngineEntry{TS: ts, Line: l.line, Metadata: map[string]string{"detected_level": l.level}})
				rows.Rows = append(rows.Rows, oraclerun.ServeRow{TS: ts, Stream: stream, Fields: [][2]string{{"_msg", l.line}}})
			}
		}
		set.Streams = append(set.Streams, es)
		for _, filter := range []string{`!=""`, `="a.go:1"`, `=~"a.*"`} {
			q := fmt.Sprintf(`sum by (detected_level) (count_over_time({app=%q} | logfmt | %s%s [5m]))`, app, s.key, filter)
			set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: fmt.Sprint(len(requests)), Form: form(q).Encode()})
			requests = append(requests, request{i, q})
		}
	}
	answers, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), []oraclerun.EngineDataSet{set})
	if err != nil {
		t.Fatal(err)
	}
	loki := make([]string, len(requests))
	for i := range requests {
		a := answers[fmt.Sprint(i)]
		if loki[i] = unstoredLevelMissAnswer(a.Status, a.Body); a.Status != http.StatusOK {
			t.Fatalf("Loki answers %q with %s", requests[i].query, loki[i])
		}
	}
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.57.0", ""}} {
		t.Run(v.version, func(t *testing.T) {
			srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{rows})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(srv.Stop)
			vl := levelSweepVLFront(v.version, srv.URL)
			front := &logfmtProbeCountingFront{next: vl}
			backend := httptest.NewServer(front)
			t.Cleanup(backend.Close)
			p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(60*time.Second, 10000), LogLevel: "error", BackendMinVersion: "v1.40.0",
				BackendVersionCheckTimeout: time.Second, LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
				EmitStructuredMetadata: true, ParseRiskProbeCacheTTL: time.Hour, ParseRiskProbeSettle: 5 * time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			// The probe's verdict over each spelling's window, read from VictoriaLogs as the probe sends it.
			flagged := func(i int) bool {
				s := logfmtProbeSpellings[i]
				full, _ := logfmtParseRiskQueries(fmt.Sprintf(`{app="sp%02d"}`, i), []string{s.key}, nil)
				body := url.Values{"query": {full}, "start": {fmt.Sprint(oracleBase - 3600)}, "end": {fmt.Sprint(oracleBase)}}.Encode()
				req := httptest.NewRequest(http.MethodPost, "/select/logsql/query", strings.NewReader(body))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				rec := httptest.NewRecorder()
				vl.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Fatalf("probe of %q: %d %s", s.name, rec.Code, rec.Body.String())
				}
				return strings.TrimSpace(rec.Body.String()) != ""
			}
			equal := map[int]int{}
			for i, r := range requests {
				res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+form(r.query).Encode(),
					map[string]string{"X-Scope-OrgID": "0", "X-Query-Tags": drilldownQueryTags})
				got := unstoredLevelMissAnswer(res.Code, res.Body.Bytes())
				if got != loki[i] {
					t.Errorf("%s, %s:\n got %s\nLoki %s", logfmtProbeSpellings[r.spelling].name, r.query, got, loki[i])
				} else {
					equal[r.spelling]++
				}
			}
			if n := front.take(); n != 0 {
				t.Errorf("the Drilldown requests sent %d full parse-risk probes, want none", n)
			}
			for i, s := range logfmtProbeSpellings {
				t.Logf("%-40s probe finds it: %-5t Drilldown answers equal to Loki's: %d of 3", s.name, flagged(i), equal[i])
			}
		})
	}
}
