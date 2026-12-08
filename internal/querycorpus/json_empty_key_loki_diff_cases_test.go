package querycorpus_test

import (
	"encoding/json"
	"fmt"
	"net/url"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// emptyKeyStream is one stream of the empty-key rows of TestJSONNumberFilterInstantMatchesLoki: its labels, its lines
// in turn and, by turn, the structured metadata each carries (a stored non-stream field in VictoriaLogs).
type emptyKeyStream struct {
	labels   map[string]string
	lines    []string
	metadata []map[string]string
}

// emptyKeyStreams are the data of the empty-key rows, one app per case:
//   - b: a stream label named like the compared key, with a number in the key (another case's difference before the
//     listing);
//   - d: the compared and the grouped name as structured metadata, with the key empty or missing in the line;
//   - n: an empty key with no stored field of the name;
//   - f: a stream label, an empty or missing key, and a number in another key (the filters that read the empty value);
//   - g: a stream label Loki fails to convert, with the key empty;
//   - r: one line repeated with different metadata (VictoriaLogs parses a repeated line once per block);
//   - l, m: the logfmt forms, over a stream label and over structured metadata;
//   - k: a grouped name as structured metadata, with another value in the line (Loki groups by the metadata's).
func emptyKeyStreams() []emptyKeyStream {
	st := func(app string, extra ...string) map[string]string {
		m := map[string]string{"app": app, "service_name": app}
		for i := 0; i+1 < len(extra); i += 2 {
			m[extra[i]] = extra[i+1]
		}
		return m
	}
	const same = `{"status":"","method":"GET"}`
	return []emptyKeyStream{
		{labels: st("b", "status", "502"), lines: []string{`{"status":503,"method":"GET"}`, `{"status":200,"method":"PUT"}`}},
		{labels: st("d"), lines: []string{`{"status":"","method":""}`, `{"id":1}`},
			metadata: []map[string]string{{"status": "502", "method": "GET"}, {"status": "503", "method": "PUT"}}},
		{labels: st("n"), lines: []string{`{"status":"","method":""}`, `{"status":503,"method":"GET"}`}},
		{labels: st("f", "status", "502"), lines: []string{`{"status":"","n":5,"method":"GET"}`, `{"n":7,"method":"PUT"}`}},
		{labels: st("f"), lines: []string{`{"status":"","n":5,"method":"GET"}`}},
		{labels: st("g", "status", "abc"), lines: []string{same}},
		{labels: st("r"), lines: []string{same},
			metadata: []map[string]string{{"status": "502"}, {"status": "200"}, {"status": "503"}}},
		{labels: st("l", "status", "502"), lines: []string{`status= method=GET n=5`, `status method=PUT n=7`, `method=GET n=1`, `status="" method=PUT n=9`}},
		{labels: st("m"), lines: []string{`status= method=GET n=5`, `method=PUT n=7`},
			metadata: []map[string]string{{"status": "502"}, {"status": "503"}}},
		{labels: st("k"), lines: []string{`{"status":503,"method":"GET"}`}, metadata: []map[string]string{{"method": "HEAD"}}},
	}
}

func emptyKeyFixture() metricFixture {
	var f metricFixture
	for s, st := range emptyKeyStreams() {
		f.Streams = append(f.Streams, st.labels)
		for i := 0; ; i++ {
			at := metricEnd.Add(-(metricWindow + 50*time.Minute)).Add(time.Duration(i)*47*time.Second + time.Duration(s)*7*time.Second + time.Duration(i*7919%900)*time.Millisecond + 500*time.Microsecond)
			if !at.Before(metricEnd) {
				break
			}
			md := map[string]string{"detected_level": metricStreamLevels[s%len(metricStreamLevels)]}
			if len(st.metadata) > 0 {
				for k, v := range st.metadata[i%len(st.metadata)] {
					md[k] = v
				}
			}
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: st.lines[i%len(st.lines)], Metadata: md})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// emptyKeyMetricQueries are the metric rows over emptyKeyFixture.
var emptyKeyMetricQueries = []string{
	`sum(count_over_time({app="b"} | json | status >= 500 [5m]))`,
	`sum(count_over_time({app="b"} | json | status < 300 [5m]))`,
	`sum(count_over_time({app="d"} | json | status >= 500 [5m]))`,
	`sum by (method) (count_over_time({app="d"} | json | status >= 500 [5m]))`,
	`sum by (status) (rate({app="d"} | json | status >= 500 [5m]))`,
	`sum(count_over_time({app="n"} | json | status >= 500 [5m]))`,
	`sum by (method) (count_over_time({app="n"} | json | status != 200 [5m]))`,
	`sum(count_over_time({app="f"} | json | n > 1 | status = "" [5m]))`,
	`sum(count_over_time({app="f"} | json | n > 1 | status != "" [5m]))`,
	`sum by (status) (count_over_time({app="f"} | json | n > 1 [5m]))`,
	`sum(count_over_time({app="g"} | json | status > 300 [5m]))`,
	`sort(sum by (method) (count_over_time({app="g"} | json | status > 300 [5m])))`,
	`sum by (status) (count_over_time({app="r"} | json | status >= 100 [5m]))`,
	`sum(count_over_time({app="l"} | logfmt | status >= 500 [5m]))`,
	`sum by (method) (rate({app="l"} | logfmt | status >= 500 [5m]))`,
	`sum(count_over_time({app="m"} | logfmt | status >= 500 [5m]))`,
	`sum by (method) (count_over_time({app="m"} | logfmt --keep-empty | status >= 500 [5m]))`,
	// The logfmt sums under the wrappers.
	`sort(sum(count_over_time({app="l"} | logfmt | status >= 500 [5m] offset 1m)))`,
	`topk(2, sum by (method) (rate({app="l"} | logfmt | status >= 500 [5m])))`,
	`label_replace(sum(count_over_time({app="m"} | logfmt | status >= 500 [5m])) * 2, "x", "y", "", "")`,
	`sum by (method) (count_over_time({app="k"} | json | status >= 500 [5m]))`,
	// An unwrap over the stream with the label: a sum of sums, and an outer aggregation of a per series function,
	// whose series identity is folded.
	`sum by (method) (sum_over_time({app="f",status="502"} | json | status >= 500 | unwrap n [5m]))`,
	`max(max_over_time({app="f",status="502"} | json | status >= 500 | unwrap n [5m]))`,
}

// emptyKeyWrapperQueries are the wrappers of a sum over app w of jsonNumberInstantFixture, whose one stream has the
// label and the empty or missing key.
var emptyKeyWrapperQueries = []string{
	`sort(sum(count_over_time({app="w"} | json | status >= 500 [5m])))`,
	`topk(1, sum by (method) (count_over_time({app="w"} | json | status >= 500 [5m])))`,
	`label_replace(sum(count_over_time({app="w"} | json | status >= 500 [5m])), "x", "y", "", "")`,
	`sum(count_over_time({app="w"} | json | status >= 500 [5m] offset 1m))`,
	// The groupings that expose the parsed key's own label.
	`sum by (status_extracted) (count_over_time({app="w"} | json | status >= 500 [5m]))`,
	// The log volume of Explore, whose drop of the error label a sum adds up.
	`sum by (level, detected_level) (count_over_time({app="w"} | json | status >= 500 | drop __error__ [5m]))`,
}

// emptyKeyLogQueries are the log rows: over app w of jsonNumberInstantFixture ({app="w"}) and over emptyKeyFixture.
var emptyKeyLogQueries = []string{
	`{app="w"} | json | status >= 500`,
	`{app="b"} | json | status >= 500`,
	`{app="d"} | json | status >= 500`,
	`{app="n"} | json | status >= 500`,
	`{app="f"} | json | n > 1`,
	`{app="f"} | json | n > 1 | status = ""`,
	`{app="f"} | json | n > 1 | status != ""`,
	`{app="g"} | json | status > 300`,
	`{app="r"} | json | status >= 100`,
	`{app="l"} | logfmt | status >= 500`,
	`{app="m"} | logfmt | status >= 500`,
}

// emptyKeyLogRequests is a log query's one request kind: query_range over the last 10 minutes.
func emptyKeyLogRequests(q string) []metricRequest {
	form := url.Values{"query": {q}, "limit": {"1000"}, "direction": {"backward"}}
	form.Set("start", metricEnd.Add(-10*time.Minute).Format(time.RFC3339Nano))
	form.Set("end", metricEnd.Format(time.RFC3339Nano))
	return []metricRequest{{kind: "logs", form: form}}
}

// recordLogAnswers replaces, for every log request, the engine oracle's refusal (it answers metric queries only) with
// the streams Loki's pipeline makes of the fixture's lines in the request's window: the Loki oracle's process command.
func recordLogAnswers(t *testing.T, queries []metricQuery, recs []*metricRecord) {
	t.Helper()
	var cases []oraclerun.ProcessCase
	type ref struct {
		query int
		ts    int64
	}
	var refs []ref
	for i, mq := range queries {
		if len(mq.reqs) != 1 || mq.reqs[0].kind != "logs" {
			continue
		}
		start, err1 := time.Parse(time.RFC3339Nano, mq.reqs[0].form.Get("start"))
		end, err2 := time.Parse(time.RFC3339Nano, mq.reqs[0].form.Get("end"))
		if err1 != nil || err2 != nil {
			t.Fatal(err1, err2)
		}
		for _, e := range mq.fix.Entries {
			if e.TS < start.UnixNano() || e.TS >= end.UnixNano() {
				continue
			}
			cases = append(cases, oraclerun.ProcessCase{Query: mq.q, Labels: mq.fix.Streams[e.Stream], Line: e.Line, Metadata: e.Metadata})
			refs = append(refs, ref{i, e.TS})
		}
	}
	if len(cases) == 0 {
		return
	}
	answers, err := oraclerun.LokiProcess(filepath.Join("..", "..", "test", "oracle", "loki"), cases)
	if err != nil {
		t.Fatal(err)
	}
	type stream struct {
		Stream map[string]string `json:"stream"`
		Values [][]string        `json:"values"`
	}
	byQuery := map[int]map[string]*stream{}
	for i, a := range answers {
		r := refs[i]
		if byQuery[r.query] == nil {
			byQuery[r.query] = map[string]*stream{}
		}
		if a.Error != "" {
			t.Fatalf("%s: Loki rejects it: %s", queries[r.query].q, a.Error)
		}
		if !a.Selected || !a.Keep {
			continue
		}
		key, _ := json.Marshal(a.Labels)
		s := byQuery[r.query][string(key)]
		if s == nil {
			s = &stream{Stream: a.Labels}
			byQuery[r.query][string(key)] = s
		}
		s.Values = append(s.Values, []string{strconv.FormatInt(r.ts, 10), a.Line})
	}
	for i, streams := range byQuery {
		keys := make([]string, 0, len(streams))
		for k := range streams {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		result := []*stream{}
		for _, k := range keys {
			result = append(result, streams[k])
		}
		body, err := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "streams", "result": result}})
		if err != nil {
			t.Fatal(err)
		}
		recs[i].Loki["logs"] = metricLokiAnswer{Status: 200, Body: body}
	}
}

// logAnswerEntries are the entries of a streams answer: by timestamp and line, the labels it carries.
func logAnswerEntries(body []byte) (map[string]string, error) {
	var a struct {
		Data struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Stream map[string]string   `json:"stream"`
				Values [][]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &a); err != nil {
		return nil, err
	}
	if a.Data.ResultType != "streams" {
		return nil, fmt.Errorf("result type %q", a.Data.ResultType)
	}
	out := map[string]string{}
	for _, s := range a.Data.Result {
		names := make([]string, 0, len(s.Stream))
		for k := range s.Stream {
			names = append(names, k)
		}
		sort.Strings(names)
		var labels strings.Builder
		for _, k := range names {
			labels.WriteString(k + "=" + strconv.Quote(s.Stream[k]) + " ")
		}
		for _, v := range s.Values {
			if len(v) < 2 {
				return nil, fmt.Errorf("a value of %d elements", len(v))
			}
			out[string(v[0])+" "+string(v[1])] = labels.String()
		}
	}
	return out, nil
}

// logDiffOf is how a run's streams answer differs from Loki's: the entries (timestamp and line) and each entry's
// labels. same says the entries are Loki's, whatever their labels.
func logDiffOf(loki metricLokiAnswer, run metricHandlerRun) (diff string, same bool) {
	if loki.Status != run.status {
		return fmt.Sprintf("status %d where Loki answers %d: %.160s", run.status, loki.Status, run.body), false
	}
	if loki.Status != 200 {
		return "", true
	}
	want, err := logAnswerEntries(loki.Body)
	if err != nil {
		return "Loki: " + err.Error(), false
	}
	got, err := logAnswerEntries([]byte(run.body))
	if err != nil {
		return "proxy: " + err.Error(), false
	}
	same = len(got) == len(want)
	var labels string
	entries := make([]string, 0, len(want))
	for k := range want {
		entries = append(entries, k)
	}
	sort.Strings(entries)
	for _, k := range entries {
		w := want[k]
		g, ok := got[k]
		if !ok {
			same = false
			continue
		}
		if g != w && labels == "" {
			labels = fmt.Sprintf("; labels of one entry: proxy %s, Loki %s", g, w)
		}
	}
	if same && labels == "" {
		return "", true
	}
	return fmt.Sprintf("%d entries where Loki returns %d%s", len(got), len(want), labels), same
}

// jsonNumberDifferentialQueries are every row of TestJSONNumberFilterInstantMatchesLoki with its data and requests.
func jsonNumberDifferentialQueries(t *testing.T) []metricQuery {
	t.Helper()
	w, k := jsonNumberInstantFixture(), emptyKeyFixture()
	var out []metricQuery
	add := func(fix metricFixture, logs bool, qs ...string) {
		for _, q := range qs {
			p, err := planOfText(q)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			mq := metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, streamNames: jsonNumberInstantStreamNames}
			if strings.Contains(q, `{app="d"}`) || strings.Contains(q, `{app="m"}`) || strings.Contains(q, `{app="r"}`) {
				// The compared name is structured metadata only: a tenant's stream label listing does not hold it.
				mq.streamNames = []string{"app", "pod", "service_name"}
			}
			if logs {
				mq.reqs = emptyKeyLogRequests(q)
			} else {
				mq.reqs = metricRequests(q, firstRangeOf(p.Root))
			}
			out = append(out, mq)
		}
	}
	add(w, false, jsonNumberInstantQueries...)
	add(w, false, emptyKeyWrapperQueries...)
	add(k, false, emptyKeyMetricQueries...)
	for _, q := range emptyKeyLogQueries {
		fix := k
		if strings.HasPrefix(q, `{app="w"}`) {
			fix = w
		}
		add(fix, true, q)
	}
	return out
}
