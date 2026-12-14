package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// mixedExplicitHazardVLAnswers holds what VictoriaLogs v1.49.0 and v1.56.0 answered the proxy for
// TestOrderedMixedStatsExplicitHazardRowsMatchRecordedLoki: recorded from their own query handlers (the serve
// oracle, test/oracle/vl) with LVP_RUN_ORACLES=1, replayed otherwise.
const mixedExplicitHazardVLAnswers = "testdata/vl_oracle/ordered_mixed_explicit_hazard.json.gz"

// mixedExplicitHazardRows are the lines that tell the explicit order's class apart from the bare order's: values
// Loki's full JSON parse rejects (NaN, Inf, a leading + or ., an exponent without digits) next to the target, in
// a nested object or an array, or as the target itself; the same spellings inside a string; text outside ASCII; the
// characters the object guards keep out (' < = \ and control characters); lines that are not one JSON object; and
// plain controls. Each line has its own target value, so a line counted in the wrong series shows by name.
func mixedExplicitHazardRows(at time.Time) []pushdownRow {
	lines := []string{
		// Hazard spellings and text outside ASCII inside string values: the object guards admit them natively.
		`{"k":"n1","s":"x: nan"}`, `{"k":"n2","s":": .5"}`, `{"k":"n3","s":"a: +1"}`, `{"k":"n4","s":"inf: Infinity"}`,
		`{"k":"n5","note":"zażółć gęślą jaźń"}`, `{"note":"日本語","k":"n6"}`, `{"k":"n7","e":"🙂"}`,
		`{"k":"n8","p":"` + strings.Repeat("ż", 300) + `"}`, "{\"k\":\"n9\",\"d\":\"\x7f\"}",
		`{"k":"n10","o":{"s":": NaN","u":"ü"}}`, `{"k":"n11","a":[": inf","é",1.5e3]}`, "{\"k\":\"n12\",\"u\":\"\xff\xfe\"}",
		// Hazard values the bare order's full parse rejects.
		`{"k":"h1","n":NaN}`, `{"n":NaN,"k":"h2"}`, `{"k":"h3","n":nan}`, `{"k":"h4","n":Infinity}`, `{"k":"h5","n":inf}`,
		`{"k":"h6","n":-Inf}`, `{"k":"h7","n":+1}`, `{"k":"h8","n":.5}`, `{"k":"h9","n":e5}`, `{"k":"h10","n":1.e5}`,
		`{"o":{"n":NaN},"k":"h11"}`, `{"a":[NaN,+1,.5],"k":"h12"}`, `{"k":NaN}`, `{"k":+1}`, `{"k":.5}`, `{"k":"nan"}`,
		`{"k":"h17","n": NaN}`, `{"k":"h18","n":-.5}`, `{"k":"h19","n":01}`, `{"k":"h20","n":0x10}`, `{"k":"h21","n":NaN,"u":"ł"}`,
		// Characters the object guards keep out.
		"{\"k\":\"x1\",\"t\":\"a\tb\"}", `{"k":"x2","q":"it's"}`, `{"k":"x3","h":"<b>"}`, `{"k":"x4","s":"a=b"}`,
		`{"k":"x5","s":"k=other"}`, "{\"k\":\"x6\",\"s\":\"\\u00e9\"}", "{\"k\":\"x7\",\"nl\":\"a\nb\"}", `{"k":"x8\"y"}`, `{"k":"x9"} `,
		// Not one JSON object.
		`{"k":"b1",}`, `{"k":"b2","n":}`, `{"k":"b3" "x":1}`, `{"k":"b4"}{"k":"z"}`, `{"k":"b5","s":"unterminated}`,
		`{"k":"b6",,"x":1}`, `{"k":"b7","x":[1,2}`,
		// Controls.
		`{"k":"p1"}`, `k=p2`, `{"k":"p3","n":1}`,
	}
	rows := make([]pushdownRow, len(lines))
	for i, msg := range lines {
		rows[i] = pushdownRow{ts: at.Add(time.Duration(i+1) * time.Second), stream: map[string]string{"app": "mixed-explicit-hazard"}, msg: msg}
	}
	return rows
}

func mixedExplicitHazardSet(at time.Time) oraclerun.EngineDataSet {
	set := oraclerun.EngineDataSet{Streams: pushdownEngineStreams(mixedExplicitHazardRows(at))}
	for _, shape := range []struct{ name, stages string }{{"forward", `| json k="[\"k\"]" | logfmt`}, {"reverse", `| logfmt | json`}} {
		for _, function := range []string{"count_over_time", "rate"} {
			query := fmt.Sprintf(`sum by(k)(%s({app="mixed-explicit-hazard"} %s | drop __error__, __error_details__ | k!="" [2m]))`, function, shape.stages)
			set.Requests = append(set.Requests, lokiMetricRequest("explicithazard/"+shape.name+"/"+function, query, at.UnixNano(), at.Add(2*time.Minute).UnixNano(), 30*time.Second))
		}
	}
	return set
}

// The explicit order's class drops the hazard guard, and its certified form holds the message to an object without
// ' < = \ or a control character instead of printable ASCII. Loki's answers for lines that test exactly those guards
// (Loki's engine over the lines, recorded) are what the proxy answers through the route against VictoriaLogs v1.49.0
// and v1.56.0 (their own query handlers, recorded and replayed), for both orders; the lines with hazard spellings in
// string values and text outside ASCII are counted natively by the explicit order (none is read back as a raw row),
// and the bare order's class without its hazard guard answers otherwise than Loki, so the lines do test that guard.
//
// conformance: semantics/two-parsers-keep-one, quality/mixed-explicit-order-guard-cost
func TestOrderedMixedStatsExplicitHazardRowsMatchRecordedLoki(t *testing.T) {
	at := time.Unix(1700006800, 0).UTC()
	set := mixedExplicitHazardSet(at)
	answers := lokiEngineAnswers(t, "ordered_mixed_explicit_hazard", []oraclerun.EngineDataSet{set})
	recording := os.Getenv("LVP_RUN_ORACLES") == "1"
	recorded := map[string]map[string]vlAnswer{}
	if !recording {
		recorded = readVLAnswers(t, mixedExplicitHazardVLAnswers)
	}
	var mu sync.Mutex
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}} {
		upstream := ""
		if recording {
			srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{planSpellingServeSet(mixedExplicitHazardRows(at))})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(srv.Stop)
			upstream = srv.URL
			recorded[v.version] = map[string]vlAnswer{}
		}
		// raw collects the messages the exact complement read back, per request.
		var raw []string
		replay := vlReplayFront(t, v.version, upstream, recorded[v.version], &mu)
		front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rec := httptest.NewRecorder()
			replay.ServeHTTP(rec, r)
			if r.URL.Path == "/select/logsql/query" && strings.Contains(r.Form.Get("query"), "pack_json as "+mixedClassOriginalField) {
				mu.Lock()
				raw = append(raw, mixedExplicitHazardRawMessages(t, rec.Body.String())...)
				mu.Unlock()
			}
			for k, vs := range rec.Header() {
				w.Header()[k] = vs
			}
			w.WriteHeader(rec.Code)
			_, _ = w.Write(rec.Body.Bytes())
		}))
		t.Cleanup(front.Close)
		newProxy := func() *Proxy {
			p, err := New(Config{BackendURL: front.URL, Cache: cache.NewDisabled(), LogLevel: "error", BackendMinVersion: "v1.40.0",
				BackendVersionCheckTimeout: time.Second, BackendFeatureProbesDisabled: true, MetadataInventoryParallelism: -1})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
				t.Fatal(err)
			}
			return p
		}
		for _, request := range set.Requests {
			form, err := url.ParseQuery(request.Form)
			if err != nil {
				t.Fatal(err)
			}
			plan, ok := compileOrderedJSONMetric(form.Get("query"))
			if !ok {
				t.Fatalf("%s: typed mixed plan missing", request.ID)
			}
			bounds := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+request.Form, nil)
			start, end, step, err := orderedJSONMetricTimes(bounds, true)
			if err != nil {
				t.Fatal(err)
			}
			want := recordedParserCase{Status: answers[request.ID].Status, Response: answers[request.ID].Body}
			mu.Lock()
			raw = nil
			mu.Unlock()
			p := newProxy()
			series, served, err := p.collectOrderedMixedJSONStats(context.Background(), plan, start, end, step)
			if err != nil || !served {
				t.Fatalf("%s %s: served=%v error=%v", v.version, request.ID, served, err)
			}
			body, err := buildMixedJSONStatsMatrix(plan, series, start, end, step, p.limits().BufferedBackendBodyBytes)
			if err != nil {
				t.Fatal(err)
			}
			if err := recordedParserDifference(want, http.StatusOK, body); err != nil {
				t.Fatalf("%s %s: %v", v.version, request.ID, err)
			}
			mu.Lock()
			complement := append([]string(nil), raw...)
			mu.Unlock()
			if strings.Contains(request.ID, "/forward/") {
				mixedExplicitHazardAssertNative(t, v.version+" "+request.ID, complement)
			}
			httpAnswer := doCompatProxyRequest(newProxy(), "/loki/api/v1/query_range?"+request.Form, nil)
			if err := recordedParserDifference(want, httpAnswer.Code, httpAnswer.Body.Bytes()); err != nil {
				t.Fatalf("%s %s full HTTP route: %v", v.version, request.ID, err)
			}
			if !strings.Contains(request.ID, "/reverse/") {
				continue
			}
			// The mutation: the bare order's class with its hazard guard removed, and nothing else changed, must answer
			// otherwise than Loki.
			mutated := mixedClassWithoutHazard(t, "k")
			mp := newProxy()
			base, err := mp.translateQueryWithContext(context.Background(), plan.fetchQuery)
			if err != nil {
				t.Fatal(err)
			}
			bucket, ok := slidingStatsBucket(step, plan.window)
			if !ok {
				t.Fatal("no bucket")
			}
			mseries, served, err := mp.collectMixedStatsWithClass(context.Background(), plan, base, mutated, "k", start.Add(-plan.window), start, end, step, bucket)
			if err != nil || !served {
				t.Fatalf("%s %s mutation: served=%v error=%v", v.version, request.ID, served, err)
			}
			mbody, err := buildMixedJSONStatsMatrix(plan, mseries, start, end, step, p.limits().BufferedBackendBodyBytes)
			if err != nil {
				t.Fatal(err)
			}
			if recordedParserDifference(want, http.StatusOK, mbody) == nil {
				t.Fatalf("%s %s: the bare order's class without the hazard guard still answers as Loki; the lines lost their hazard", v.version, request.ID)
			}
		}
	}
	if recording {
		writeVLAnswers(t, mixedExplicitHazardVLAnswers, recorded)
	}
}

// mixedExplicitHazardAssertNative checks which lines the explicit order's exact complement read back: none of the
// lines with hazard spellings in string values or text outside ASCII (the object guards admit them) or with hazard
// values VictoriaLogs parses, every line with a character the object guards keep out.
func mixedExplicitHazardAssertNative(t *testing.T, name string, complement []string) {
	t.Helper()
	read := map[string]bool{}
	for _, msg := range complement {
		// Read by text: a line with a control character is no JSON to Go.
		if m := mixedExplicitHazardTarget.FindStringSubmatch(msg); m != nil {
			read[m[1]] = true
		}
	}
	// h1-h3, h7, h8, h11 and h12 are values both VictoriaLogs versions parse (as numbers) and Loki's explicit parse
	// steps over: without the hazard guard they are counted natively, where the bare order's class sends them to the
	// complement.
	for _, k := range []string{"n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8", "n9", "n10", "n11", "h1", "h2", "h3", "h7", "h8", "h11", "h12", "p1", "p3"} {
		if read[k] {
			t.Errorf("%s: line %s was read by the exact complement; the object guards admit it", name, k)
		}
	}
	for _, k := range []string{"x2", "x3", "x4", "x5", "x6", "x7", "x1"} {
		if !read[k] {
			t.Errorf("%s: line %s was counted natively; the object guards keep it out", name, k)
		}
	}
	if t.Failed() {
		keys := make([]string, 0, len(read))
		for k := range read {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		t.Logf("%s: complement lines %v %q", name, keys, complement)
	}
}

// mixedClassWithoutHazard is the bare order's class for label with the hazard guard removed from its guards and
// nothing else changed.
func mixedClassWithoutHazard(t *testing.T, label string) *mixedJSONRowClass {
	t.Helper()
	class, ok := newMixedJSONRowClassFor(label, false)
	if !ok {
		t.Fatal("no class")
	}
	hazard := logsql.NotExpr{Expr: jsonLokiRejectHazardWithDot(`(?-s:.)`)}.String()
	without := func(guards logsql.AllOf) logsql.AllOf {
		var out logsql.AllOf
		for _, g := range guards {
			if g.String() != hazard {
				out = append(out, g)
			}
		}
		if len(out) != len(guards)-1 {
			t.Fatalf("the class has %d hazard guards, want one", len(guards)-len(out))
		}
		return out
	}
	class.safe = without(class.safe.(logsql.AllOf))
	class.base = without(class.base)
	return class
}

var mixedExplicitHazardTarget = regexp.MustCompile(`"k":"([a-z0-9]+)"`)

// mixedExplicitHazardRawMessages is the original message of every row of a raw complement answer.
func mixedExplicitHazardRawMessages(t *testing.T, body string) []string {
	t.Helper()
	var out []string
	sc := bufio.NewScanner(strings.NewReader(body))
	sc.Buffer(make([]byte, 1<<16), 1<<24)
	for sc.Scan() {
		var row map[string]string
		if err := json.Unmarshal(sc.Bytes(), &row); err != nil {
			continue
		}
		var envelope map[string]string
		if err := json.Unmarshal([]byte(row[mixedClassOriginalField]), &envelope); err != nil {
			t.Fatalf("raw row without its envelope: %s", sc.Text())
		}
		out = append(out, envelope["_msg"])
	}
	return out
}
