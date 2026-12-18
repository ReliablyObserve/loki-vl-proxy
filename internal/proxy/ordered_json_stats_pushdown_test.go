package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// jsonVolumeLine is one stored line: level is the stream label (empty when the
// stream has none) and msg the raw log line.
type jsonVolumeLine struct {
	ts    time.Time
	level string
	msg   string
}

type jsonVolumeFakeVL struct {
	mu         sync.Mutex
	lines      []jsonVolumeLine
	statsCalls []string
	guardCalls []string
	// candidateCalls holds the candidate probes of the logfmt parse-risk
	// probe (isLogfmtCandidateProbe), which guardCalls leaves out.
	candidateCalls []string
	rawCalls       int
	// lineShapeCalls counts the logfmt parse-risk probes (in guardCalls too).
	lineShapeCalls int
	// presence answers the level presence probe from the lines (see
	// pushdownFakeVL); presenceCalls records the probes.
	presence      bool
	presenceFail  bool
	presenceLine  func(honest string) string
	presenceCalls []string
}

// vlUnpackJSONLevel mirrors VictoriaLogs unpack_json for the level key: only a
// line that is one valid JSON object starting at its first byte yields fields.
func vlUnpackJSONLevel(msg string) string {
	if msg == "" || msg[0] != '{' {
		return ""
	}
	var fields map[string]any
	if json.Unmarshal([]byte(msg), &fields) != nil {
		return ""
	}
	switch v := fields["level"].(type) {
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	}
	return ""
}

// jsonVolumeGuardFake evaluates the guard probes over the lines with the
// unpack of the bucket emulation (vlUnpackJSONLevel): a line yields fields only
// when its first byte opens the object, as in VictoriaLogs before v1.52.
var jsonVolumeGuardFake = &pushdownFakeVL{jsonUnpack: func(msg string) map[string]string {
	if msg == "" || msg[0] != '{' {
		return nil
	}
	return vlUnpackJSONFields(msg)
}}

// fakeVLLevelFilterRE matches the `| filter [-]level:="v"` pipe the pushdown
// renders for a Loki level=/!= label filter.
var fakeVLLevelFilterRE = regexp.MustCompile(`\| filter (-?)level:="([^"]*)"`)

// The regexp guard can omit parentheses around the top-level disjunction.
func isStoredLevelFilterPipe(pipe string) bool {
	return strings.HasPrefix(pipe, "filter (__dl_d:* OR -__dl_l:* OR ") ||
		strings.HasPrefix(pipe, "filter __dl_d:* OR -__dl_l:* OR ")
}

// fakeStoredLevelFilters applies the filter pipes on the copies of the stored
// level fields (translator.BuildStoredLevelCopyFilter) to a stream level.
func fakeStoredLevelFilters(t testing.TB, query, level string) bool {
	values := map[string]string{"__dl_l": level}
	for _, pipe := range splitLogsQLPipes(query) {
		if isStoredLevelFilterPipe(pipe) && !fakeLogsQLMatch(t, strings.TrimPrefix(pipe, "filter "), values) {
			return false
		}
	}
	return true
}

// jsonVolumeDetectedLevelStreamProbe identifies the stored detected_level probe
// independently of whether a stream filter prints with the optional _stream prefix.
func jsonVolumeDetectedLevelStreamProbe(t testing.TB, query string) bool {
	t.Helper()
	q, err := logsql.Parse(query)
	if err != nil {
		t.Fatalf("parse volume guard probe: %v", err)
	}
	for _, pipe := range q.Pipes {
		if filter, ok := pipe.(logsql.PipeFilter); ok {
			if stream, ok := filter.Expr.(logsql.StreamFilter); ok && len(stream.Matchers) == 1 {
				m := stream.Matchers[0]
				if m.Name == "detected_level" && m.Op == "=~" {
					return true
				}
			}
		}
	}
	return false
}

// conformance: quality/logfmt-parse-risk-candidates
func TestJSONVolumeDetectedLevelStreamProbe(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		want        bool
	}{
		{"prefixed", `app:="api" | filter _stream:{detected_level=~".+"} | limit 1`, true},
		{"bare", `app:="api" | filter {detected_level=~".+"} | limit 1`, true},
		{"guarded", `app:="api" | filter {detected_level=~"(?-s:(?:\\b|\\B)(?:.|\\n(?:\\b|\\B))+)"} | limit 1`, true},
		{"line_shape", `app:="api" | filter -level:* _msg:~"level=" | limit 1`, false},
		{"candidate", `app:="api" | filter -level:* _msg:="level="* | limit 1`, false},
		{"other_stream_label", `app:="api" | filter {level=~".+"} | limit 1`, false},
		{"message_text", `app:="api" | filter _msg:="filter _stream:{detected_level" | limit 1`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := jsonVolumeDetectedLevelStreamProbe(t, tc.query); got != tc.want {
				t.Fatalf("detected_level stream probe = %t, want %t", got, tc.want)
			}
		})
	}
}

func newJSONVolumeFakeVL(t testing.TB, lines []jsonVolumeLine) (*httptest.Server, *jsonVolumeFakeVL) {
	t.Helper()
	fake := &jsonVolumeFakeVL{lines: lines}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			if r.Context().Err() == nil { // a cancelled probe is not a failure
				t.Errorf("parse form: %v", err)
			}
			return
		}
		query := r.Form.Get("query")
		switch r.URL.Path {
		case "/select/logsql/stats_query_range":
			fake.mu.Lock()
			fake.statsCalls = append(fake.statsCalls, query)
			fake.mu.Unlock()
			start, end, step, offset, ok := slidingBucketParams(t, r)
			if !ok {
				return
			}
			// The pipes of translator.BuildDetectedLevelChain are emulated whole
			// below; the unpack they hold is not the plan's own.
			// The stored-level plan copies the stored fields, the chain computes the level.
			storedLevel := strings.Contains(query, "copy detected_level as __dl_d, level as __dl_l")
			chain := !storedLevel && strings.Contains(query, "__dl")
			chainQuery := query
			if chain {
				query = withoutLevelChain(query)
			}
			keep := strings.Contains(query, "fields (level) keep_original_fields")
			groupStart := strings.Index(query, "stats by (")
			if groupStart < 0 {
				t.Errorf("fake VL: ungrouped stats query %q", query)
				return
			}
			rest := query[groupStart+len("stats by ("):]
			groupBy := strings.Split(rest[:strings.Index(rest, ")")], ", ")
			bytesMetric := strings.Contains(query, "sum_len(_msg) as c")
			type key struct{ name, level, derived string }
			points := map[key]map[int64]float64{}
			add := func(k key, ts int64, v float64) {
				if points[k] == nil {
					points[k] = map[int64]float64{}
				}
				points[k][ts] += v
			}
			for _, line := range fake.lines {
				ts := line.ts.UnixNano()
				if ts < start || ts >= end {
					continue
				}
				level := line.level
				unpacked, unpack := "", false
				switch {
				case strings.Contains(query, "| unpack_json"):
					unpacked, unpack = vlUnpackJSONLevel(line.msg), true
				case strings.Contains(query, "| unpack_logfmt"):
					unpacked, unpack = slidingLogfmtFields(line.msg)["level"], true
				}
				if unpack && (!keep || level == "") {
					// Without keep_original_fields unpacking overwrites stored fields.
					level = unpacked
				}
				if storedLevel && !fakeStoredLevelFilters(t, query, line.level) {
					continue
				}
				if m := fakeVLLevelFilterRE.FindStringSubmatch(query); m != nil && (level == m[2]) == (m[1] == "-") {
					continue
				}
				derived := ""
				if chain {
					stored := map[string]string{"_msg": line.msg}
					if line.level != "" {
						stored["level"] = line.level
					}
					derived = emulateDetectedLevelChainFor(stored, chainPresence(chainQuery))
				}
				if storedLevel {
					derived = line.level // __dl_l: the stream's level, before any unpack
				}
				bucket := vlTruncate(ts, step, offset)
				value := 1.0
				if bytesMetric {
					value = float64(len(line.msg))
					add(key{"__sample_count", level, derived}, bucket, 1)
				}
				add(key{"c", level, derived}, bucket, value)
			}
			keys := make([]key, 0, len(points))
			for k := range points {
				keys = append(keys, k)
			}
			sort.Slice(keys, func(i, j int) bool {
				return keys[i].name+keys[i].level+"\x00"+keys[i].derived < keys[j].name+keys[j].level+"\x00"+keys[j].derived
			})
			var sb strings.Builder
			sb.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
			for i, k := range keys {
				if i > 0 {
					sb.WriteByte(',')
				}
				fmt.Fprintf(&sb, `{"metric":{"__name__":%q`, k.name)
				for _, field := range groupBy {
					value := ""
					switch field {
					case "level":
						value = k.level
					case "detected_level", "__dl_l":
						value = k.derived
					}
					// VictoriaLogs reports every grouped field, empty or not.
					fmt.Fprintf(&sb, `,%q:%q`, field, value)
				}
				sb.WriteString(`},"values":[`)
				tss := make([]int64, 0, len(points[k]))
				for ts := range points[k] {
					tss = append(tss, ts)
				}
				sort.Slice(tss, func(i, j int) bool { return tss[i] < tss[j] })
				for j, ts := range tss {
					if j > 0 {
						sb.WriteByte(',')
					}
					fmt.Fprintf(&sb, `[%s,%q]`, strconv.FormatFloat(float64(ts)/1e9, 'f', -1, 64), strconv.FormatFloat(points[k][ts], 'f', -1, 64))
				}
				sb.WriteString(`]}`)
			}
			sb.WriteString(`]}}`)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(sb.String()))
		case "/select/logsql/query":
			start := parseFakeVLTime(t, r.Form.Get("start"))
			end := parseFakeVLTime(t, r.Form.Get("end"))
			if isLevelPresenceQuery(query) {
				fake.mu.Lock()
				fake.presenceCalls = append(fake.presenceCalls, query)
				fake.mu.Unlock()
				if fake.presenceFail {
					http.Error(w, "backend failure", http.StatusInternalServerError)
					return
				}
				line := "{}\n"
				if fake.presence {
					var rows []map[string]string
					for _, l := range fake.lines {
						if ts := l.ts.UnixNano(); ts < start || ts >= end {
							continue
						}
						values := map[string]string{"_msg": l.msg}
						if l.level != "" {
							values["level"] = l.level
						}
						rows = append(rows, values)
					}
					if line = levelPresenceResponse(rows); fake.presenceLine != nil {
						line = fake.presenceLine(line)
					}
				}
				_, _ = w.Write([]byte(line))
				return
			}
			guard := strings.HasSuffix(query, " | limit 1")
			// The guard probes of the detected_level pipes, which the generic
			// fake evaluates over the same lines.
			// The guard probes of the detected_level pipes and of the parsed
			// labels, which the generic fake evaluates over the same lines.
			logfmtGuard := guard && !strings.Contains(query, "unpack_json") && !strings.Contains(query, `_msg:"LEVEL"`) && !jsonVolumeDetectedLevelStreamProbe(t, query)
			levelGuard := guard && !logfmtGuard
			candidates := logfmtGuard && isLogfmtCandidateProbe(query)
			fake.mu.Lock()
			switch {
			case candidates:
				fake.candidateCalls = append(fake.candidateCalls, query)
			case guard:
				fake.guardCalls = append(fake.guardCalls, query)
			default:
				fake.rawCalls++
			}
			if logfmtGuard && !candidates {
				fake.lineShapeCalls++
			}
			fake.mu.Unlock()
			w.Header().Set("Content-Type", "application/x-ndjson")
			for _, line := range fake.lines {
				ts := line.ts.UnixNano()
				if ts < start || ts >= end {
					continue
				}
				if levelGuard {
					labels := map[string]string{"app": "api"}
					if line.level != "" {
						labels["level"] = line.level
					}
					if !jsonVolumeGuardFake.guardMatches(t, query, pushdownRow{ts: line.ts, stream: labels, msg: line.msg}) {
						continue
					}
				}
				if candidates && !logfmtCandidateMatches(query, map[string]string{"level": line.level}, line.msg) {
					continue
				}
				if logfmtGuard && !candidates && (line.level != "" || !logfmtLineIsRisk(line.msg, "level")) {
					continue
				}
				row := map[string]string{"_time": line.ts.UTC().Format(time.RFC3339Nano), "_msg": line.msg, "_stream": `{app="api"}`, "app": "api"}
				if line.level != "" {
					row["_stream"] = `{app="api",level="` + line.level + `"}`
					row["level"] = line.level
				}
				encoded, _ := json.Marshal(row)
				_, _ = w.Write(append(encoded, '\n'))
				if guard {
					return
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, fake
}

// lokiJSONVolumeReference evaluates the metric with Loki semantics for fixture
// lines whose invalid JSON holds no level key: level is the stream label, else
// the top-level JSON key; detected_level falls back to unknown; the sample at t
// covers (t-window, t] and steps without lines are absent.
func lokiJSONVolumeReference(lines []jsonVolumeLine, fn string, groupBy []string, start, end time.Time, step, window time.Duration) map[string]map[int64]string {
	return lokiLevelVolumeReference(lines, "json", fn, groupBy, start, end, step, window)
}

// lokiLevelVolumeReference is lokiJSONVolumeReference for parser "json",
// "logfmt" (fixture lines are simple key=value tokens) or "" (no parser). It is
// a hand-built model of Loki's answer for these simple fixtures, not Loki's
// own: detected_level follows Loki's ingest (a stream level, else the level
// key of the body, normalized to a known spelling, else a keyword scan of the
// line). The real-Loki comparison lives in the e2e tests.
func lokiLevelVolumeReference(lines []jsonVolumeLine, parser, fn string, groupBy []string, start, end time.Time, step, window time.Duration) map[string]map[int64]string {
	out := map[string]map[int64]string{}
	for t := start; !t.After(end); t = t.Add(step) {
		values := map[string]float64{}
		for _, line := range lines {
			if !line.ts.After(t.Add(-window)) || line.ts.After(t) {
				continue
			}
			level := line.level
			switch {
			case level != "":
			case parser == "json":
				level = vlUnpackJSONLevel(line.msg)
			case parser == "logfmt":
				level = slidingLogfmtFields(line.msg)["level"]
			}
			// Loki's ingest reads the body of a stream without a level for
			// detected_level whatever the query parses (a logfmt or JSON level
			// key here).
			detected := line.level
			if detected == "" {
				if detected = slidingLogfmtFields(line.msg)["level"]; detected == "" {
					detected = vlUnpackJSONLevel(line.msg)
				}
			}
			if known := canonicalLevel([]byte(detected)); known != "" {
				detected = known
			} else if line.level == "" {
				detected = levelFromKeywords([]byte(line.msg))
			}
			labels := map[string]string{}
			for _, name := range groupBy {
				switch {
				case name == "level" && level != "":
					labels[name] = level
				case name == "detected_level" && detected != "":
					labels[name] = detected
				case name == "detected_level":
					labels[name] = "unknown"
				}
			}
			key := canonicalLabelsKey(labels)
			switch fn {
			case "bytes_over_time":
				values[key] += float64(len(line.msg))
			default:
				values[key]++
			}
		}
		for key, v := range values {
			if fn == "rate" {
				v /= window.Seconds()
			}
			if out[key] == nil {
				out[key] = map[int64]string{}
			}
			out[key][t.Unix()] = strconv.FormatFloat(v, 'f', -1, 64)
		}
	}
	return out
}

func runJSONVolumeQueryRange(t *testing.T, p *Proxy, query string, start, end time.Time, step time.Duration) map[string]map[int64]string {
	t.Helper()
	params := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {strconv.FormatFloat(step.Seconds(), 'f', -1, 64)}}
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("%s: status %d: %s", query, rec.Code, rec.Body)
	}
	var resp struct {
		Data struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Values [][]any           `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || resp.Data.ResultType != "matrix" {
		t.Fatalf("%s: invalid matrix (%v): %s", query, err, rec.Body)
	}
	got := map[string]map[int64]string{}
	for _, series := range resp.Data.Result {
		key := canonicalLabelsKey(series.Metric)
		if got[key] == nil {
			got[key] = map[int64]string{}
		}
		for _, pair := range series.Values {
			ts, _ := pair[0].(float64)
			got[key][int64(ts)], _ = pair[1].(string)
		}
	}
	return got
}

func jsonVolumeFixture(s0 time.Time) []jsonVolumeLine {
	lines := make([]jsonVolumeLine, 0, 120)
	for i := 0; i < 120; i++ { // one line every 5s for 10 minutes, including window edges
		lines = append(lines, jsonVolumeFixtureLine(s0.Add(time.Duration(i)*5*time.Second), i))
	}
	return lines
}

// jsonVolumeFixtureLine returns the i-th line of the rotating fixture shapes.
func jsonVolumeFixtureLine(ts time.Time, i int) jsonVolumeLine {
	switch i % 6 {
	case 0: // stream level wins over a different JSON level (_extracted in Loki)
		return jsonVolumeLine{ts, "info", `{"level":"error","msg":"collision"}`}
	case 1: // unparseable JSON in a stream with a level
		return jsonVolumeLine{ts, "warn", `{"msg": "truncated`}
	case 2: // level only in the JSON body
		return jsonVolumeLine{ts, "", `{"level":"debug","n":` + strconv.Itoa(i) + `}`}
	case 3: // valid JSON without a level key
		return jsonVolumeLine{ts, "", `{"counter":` + strconv.Itoa(i) + `}`}
	case 4: // plain text without a level
		return jsonVolumeLine{ts, "", "plain text " + strings.Repeat("x", i%5)}
	default: // nested objects beside a top-level level key
		return jsonVolumeLine{ts, "", `{"a":{"b":"c"},"level":"warn"}`}
	}
}

// Grafana's Explore logs volume for `{...} | json` must not scan raw rows: with
// parser errors dropped every line counts once, so VictoriaLogs stats buckets
// over unpack_json keep_original_fields are exact.
func TestOrderedJSONLogsVolumeUsesStatsBuckets(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	lines := jsonVolumeFixture(s0)
	start, end := s0.Add(time.Minute), s0.Add(10*time.Minute)
	for _, tc := range []struct {
		query   string
		fn      string
		groupBy []string
		step    time.Duration
		window  time.Duration
		stats   string
	}{
		{`sum by (level, detected_level) (count_over_time({app="api"} | json | drop __error__[1m]))`, "count_over_time", []string{"level", "detected_level"}, time.Minute, time.Minute, "| delete __dl, __dl_*, __j_*, __l_* | stats by (level, detected_level) count() as c"},
		{`sum by (level) (rate({app="api"} | json | drop __error__, __error_details__ [2m]))`, "rate", []string{"level"}, 30 * time.Second, 2 * time.Minute, "unpack_json fields (level) keep_original_fields | stats by (level) count() as c"},
		{`sum by (detected_level) (bytes_over_time({app="api"} | json | drop __error__ [90s]))`, "bytes_over_time", []string{"detected_level"}, time.Minute, 90 * time.Second, "| delete __dl, __dl_*, __j_*, __l_* | stats by (detected_level) sum_len(_msg) as c, count() as __sample_count"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			srv, fake := newJSONVolumeFakeVL(t, lines)
			p := newSlidingTestProxy(t, srv.URL)
			want := lokiJSONVolumeReference(lines, tc.fn, tc.groupBy, start, end, tc.step, tc.window)
			got := runJSONVolumeQueryRange(t, p, tc.query, start, end, tc.step)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("result differs from the Loki reference\n got: %v\nwant: %v", got, want)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			// The detected_level pipes add the guard probes of levelProbes.
			guards := 1
			if strings.Contains(tc.query, "detected_level") {
				guards += levelProbes
			}
			if !strings.Contains(tc.query, "by (level") {
				guards-- // no label to probe: only the detected_level probes run
			}
			chain := chainStatsCalls(fake.statsCalls)
			if fake.rawCalls != 0 || len(chain) != 1 || len(fake.guardCalls) != guards {
				t.Fatalf("expected %d guards and one chain stats call without raw rows: raw=%d stats=%q guard=%q", guards, fake.rawCalls, fake.statsCalls, fake.guardCalls)
			}
			if !strings.HasSuffix(chain[0], tc.stats) {
				t.Fatalf("stats query %q does not end with %q", chain[0], tc.stats)
			}
		})
	}
}

// Loki's JSON parser keeps keys read before a syntax error, and skips leading
// whitespace, while VictoriaLogs unpack_json adds no field for such lines. A
// level-less stream holding one keeps the exact raw evaluator.
func TestOrderedJSONLogsVolumePartialJSONKeepsRawEvaluator(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	for _, msg := range []string{`{"level":"error","msg": truncated`, ` {"level":"error"}`, `{"level":"error"} trailing`} {
		t.Run(msg, func(t *testing.T) {
			lines := []jsonVolumeLine{{s0.Add(10 * time.Second), "info", `{"msg":"ok"}`}, {s0.Add(20 * time.Second), "", msg}}
			srv, fake := newJSONVolumeFakeVL(t, lines)
			p := newSlidingTestProxy(t, srv.URL)
			query := `sum by (level) (count_over_time({app="api"} | json | drop __error__[1m]))`
			got := runJSONVolumeQueryRange(t, p, query, s0.Add(time.Minute), s0.Add(time.Minute), time.Minute)
			at := s0.Add(time.Minute).Unix()
			want := map[string]map[int64]string{
				canonicalLabelsKey(map[string]string{"level": "info"}):  {at: "1"},
				canonicalLabelsKey(map[string]string{"level": "error"}): {at: "1"},
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("partially parsed level lost\n got: %v\nwant: %v", got, want)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			// The bucket query runs beside the guard and its result is discarded.
			if fake.rawCalls != 1 || len(fake.guardCalls) != 1 {
				t.Fatalf("expected the guard to keep the raw evaluator: raw=%d guard=%d", fake.rawCalls, len(fake.guardCalls))
			}
		})
	}
}

// Without a JSON parser only the detected_level volume shapes compile; the
// other routes keep every other plain and logfmt metric.
func TestLevelVolumePlanRequiresDetectedLevelAndDroppedErrors(t *testing.T) {
	for _, tc := range []struct {
		query string
		stats bool
	}{
		{`sum by (detected_level) (count_over_time({env="production"} | json | logfmt | drop __error__[1m]))`, true},
		{`sum by (detected_level) (count_over_time({env="production"} | logfmt | drop __error__ | json [1m]))`, false},
		{`sum by (detected_level) (count_over_time({env="production"} | logfmt | json | drop __error_details__ [1m]))`, false},
		{`sum by (detected_level) (count_over_time({env="production"} | json | logfmt | level!="" | drop __error__ [1m]))`, false},
		{`sum by (detected_level_extracted) (count_over_time({env="production"} | json | logfmt | drop __error__[1m]))`, false},
	} {
		plan, ok := compileOrderedJSONMetric(tc.query)
		if !ok || !plan.mixedParsers || plan.pushdown != tc.stats || plan.withoutJSON != "" {
			t.Errorf("%s: expected ordered mixed plan, stored-level stats %v; got %+v", tc.query, tc.stats, plan)
		}
	}
	for _, query := range []string{
		`sum by (level) (count_over_time({env="production"} | drop __error__[1m]))`,
		`sum by (detected_level) (count_over_time({env="production"}[1m]))`,
		`sum by (detected_level) (count_over_time({env="production"} | logfmt [1m]))`,
		`sum by (detected_level, service_name) (count_over_time({env="production"} | drop __error__[1m]))`,
		`sum by (detected_level) (count_over_time({env="production"} | logfmt level | drop __error__[1m]))`,
	} {
		if plan, ok := compileOrderedJSONMetric(query); ok {
			t.Errorf("%s: unexpected plan %+v", query, plan)
		}
	}
}

func TestOrderedJSONStatsPushdownEligibility(t *testing.T) {
	for _, tc := range []struct {
		query  string
		fields []string
	}{
		{`sum by (level, detected_level) (count_over_time({env="production"} | json | drop __error__[1m]))`, []string{"level"}},
		{`sum by (detected_level) (count_over_time({env="production"} |= "x" | json | drop __error_details__, __error__[1m]))`, nil},
		{`sum by (app, level) (bytes_rate({env="production"} | json | drop __error__ [1m]))`, []string{"app", "level"}},
		{`sum by (level) (rate({env="production"} | json | drop __error__ | json[1m]))`, nil},
		{`sum by (level) (count_over_time({env="production"} | json [1m]))`, []string{"level"}},                          // a strict split: the parser errors fail the query
		{`sum by (level) (count_over_time({env="production"} | json | drop __error_details__ [1m]))`, []string{"level"}}, // __error__ still fails it: strict
		{`sum by (__error__) (count_over_time({env="production"} | json | drop __error__ [1m]))`, nil},
		{`sum by (service_name) (count_over_time({env="production"} | json | drop __error__ [1m]))`, nil},
		{`sum without (level) (count_over_time({env="production"} | json | drop __error__ [1m]))`, nil},
		{`sum by (level) (count_over_time({env="production"} | json | drop __error__ | level="info" [1m]))`, []string{"level"}},
		{`sum by (level, detected_level) (count_over_time({env="production"} | json | status=` + "`200`" + ` | drop __error__ [1m]))`, []string{"level"}},
		// A label filter before the parser reads the stored label; VictoriaLogs applies it.
		{`sum by (level) (count_over_time({env="production"} | level="info" | json | drop __error__ [1m]))`, []string{"level"}},
		{`sum by (level) (count_over_time({env="production"} |= "x" | level="info" | json | drop __error__ [1m]))`, []string{"level"}},
		// After a drop the filter no longer reads the stored label: it stays a stage of the raw evaluator.
		{`sum by (level) (count_over_time({env="production"} | drop level | level="" | json | drop __error__ [1m]))`, nil},
		// A filter on __error__ before the parser compares the empty value; the raw evaluator keeps it.
		{`sum by (level) (count_over_time({env="production"} | __error__="" | json | drop __error__ [1m]))`, nil},
		{`sum by (level) (count_over_time({env="production"} | json | trace_id="x" | drop __error__ [1m]))`, []string{"level"}},
		{`sum by (level) (count_over_time({env="production"} | json | drop __error__, level [1m]))`, nil},
		{`count_over_time({env="production"} | json | drop __error__ [1m])`, nil},
		{`sum by (level, detected_level) (count_over_time({env="production"} | drop __error__[1m]))`, []string{"level"}},
		{`sum by (detected_level) (rate({env="production"} |= "x" | logfmt | drop __error__, __error_details__[1m]))`, nil},
		{`sum by (detected_level) (count_over_time({env="production"} | logfmt | level="error" | drop __error__[1m]))`, nil},
	} {
		t.Run(tc.query, func(t *testing.T) {
			plan, ok := compileOrderedJSONMetric(tc.query)
			if !ok {
				t.Fatal("expected an ordered JSON plan")
			}
			if !reflect.DeepEqual(plan.unpackFields, tc.fields) {
				t.Fatalf("unpack fields %q, want %q", plan.unpackFields, tc.fields)
			}
		})
	}
}

// logfmtLineIsRisk evaluates logfmtParseRisk's patterns for a line without a
// stored field, with the regexp engine VictoriaLogs uses.
func logfmtLineIsRisk(line, field string) bool {
	re := newLogfmtRiskPatterns(field)
	match := func(pattern string) bool { return regexp.MustCompile(pattern).MatchString(line) }
	return match(re.key) && (!match(re.wellFormed) || match(re.repeated) || (match(re.keyAssignment) && !match(re.safeValue)))
}

// Loki's logfmt decoder and VictoriaLogs unpack_logfmt extract the same level
// only from single-space separated key, key=value and key="value" tokens.
func TestLogfmtParseRiskPatterns(t *testing.T) {
	for _, tc := range []struct {
		line  string
		risky bool
	}{
		{`level=warn ts=2026-09-14T21:14:23+02:00 op=UPDATE duration_ms=3194`, false},
		{`msg="disk full" level=error retry`, false},
		{`msg="a level=warn b" user=x`, false},
		{`loglevel=debug msg=ok`, false},
		{`no level here`, false},
		{`{"level":"error"}`, false},
		{"ts=1\tlevel=error", true},         // Loki splits on tabs
		{"ts=1\tlevel=error extra", true},   // same, followed by tokens
		{`level=info level=error`, true},    // repeated key
		{`level level=error`, true},         // bare copy before the value
		{`msg="x"level=error`, true},        // VictoriaLogs stops after the quoted value
		{`msg="a \"b\"" level=error`, true}, // escaped quote
		{`level="err\u006fr"`, true},        // escape inside the level value
		{`a=b=c level=error`, true},         // Loki rejects '=' inside a value
		{`level=错误`, true},                  // non-ASCII value
		{`  level=error`, true},             // leading spaces
		{`level=`, false},                   // empty on both sides
		{`level=level msg=ok`, false},
		{`level='error' msg=x`, true},      // unpack_logfmt unquotes single quotes
		{"level=\x60warn\x60 msg=x", true}, // and backticks
		{`msg='a b' level=warn`, true},
		{`level="a b" x=1 level=warn`, true},
	} {
		if got := logfmtLineIsRisk(tc.line, "level"); got != tc.risky {
			t.Errorf("%q: risky=%v, want %v", tc.line, got, tc.risky)
		}
	}
}

// Grafana's logs volume for a plain selector and for `| logfmt` groups by the
// detected_level alias. VictoriaLogs stats buckets answer both: level keeps
// the stored value, detected_level is Loki's value for the line (the stream's
// level, else the body's level key or keyword) and unknown without any.
func TestLevelVolumePlainAndLogfmtUseStatsBuckets(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	var lines []jsonVolumeLine
	for i := 0; i < 120; i++ {
		ts := s0.Add(time.Duration(i) * 5 * time.Second)
		switch i % 4 {
		case 0: // stored level wins over a different body level
			lines = append(lines, jsonVolumeLine{ts, "info", "level=error msg=collision"})
		case 1:
			lines = append(lines, jsonVolumeLine{ts, "", "level=warn op=update n=" + strconv.Itoa(i)})
		case 2:
			lines = append(lines, jsonVolumeLine{ts, "", "op=select n=" + strconv.Itoa(i)})
		default:
			lines = append(lines, jsonVolumeLine{ts, "debug", `{"msg":"json body"}`})
		}
	}
	start, end := s0.Add(time.Minute), s0.Add(10*time.Minute)
	for _, tc := range []struct {
		query, parser string
		guards        int
		stats         string
	}{
		{`sum by (level, detected_level) (count_over_time({app="api"} | drop __error__[1m]))`, "", 0, "| delete __dl, __dl_*, __j_*, __l_* | stats by (level, detected_level) count() as c"},
		{`sum by (level, detected_level) (count_over_time({app="api"} | logfmt | drop __error__[1m]))`, "logfmt", 1 + levelProbes, "unpack_logfmt fields (level) keep_original_fields | stats by (level, detected_level) count() as c"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			srv, fake := newJSONVolumeFakeVL(t, lines)
			p := newSlidingTestProxy(t, srv.URL)
			want := lokiLevelVolumeReference(lines, tc.parser, "count_over_time", []string{"level", "detected_level"}, start, end, time.Minute, time.Minute)
			got := runJSONVolumeQueryRange(t, p, tc.query, start, end, time.Minute)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("result differs from the Loki reference\n got: %v\nwant: %v", got, want)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			chain := chainStatsCalls(fake.statsCalls)
			if fake.rawCalls != 0 || len(chain) != 1 || len(fake.guardCalls) != tc.guards {
				t.Fatalf("expected %d guard and one chain stats call without raw rows: raw=%d stats=%q guard=%q", tc.guards, fake.rawCalls, fake.statsCalls, fake.guardCalls)
			}
			if !strings.HasSuffix(chain[0], tc.stats) {
				t.Fatalf("stats query %q does not end with %q", chain[0], tc.stats)
			}
		})
	}
}

// -ordered-json-metric-max-bytes bounds the raw rows read and names itself in
// the error, like the row limit does.
func TestOrderedJSONMetricMaxBytesFlag(t *testing.T) {
	stamp := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	row, _ := json.Marshal(map[string]string{"_time": stamp.Format(time.RFC3339Nano), "_msg": strings.Repeat("x", 1<<10), "_stream": `{app="test"}`})
	// One immutable line for every handler: concurrent part reads must not append into a shared backing array.
	line := append(append([]byte(nil), row...), '\n')
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i < 8; i++ {
			_, _ = w.Write(line)
		}
	}))
	defer backend.Close()
	plan, _ := compileOrderedJSONMetric(`sum(rate({app="test"}|json[5m]))`)
	for _, tc := range []struct {
		limit int64
		fails bool
	}{{0, false}, {4 << 10, true}, {64 << 10, false}} {
		p := newTestProxy(t, backend.URL)
		p.orderedJSONMaxBytes = tc.limit
		_, err := p.collectOrderedJSONMetric(t.Context(), plan, stamp.Add(time.Second), stamp.Add(time.Second), time.Second)
		if (err != nil) != tc.fails || (err != nil && limitFlagOf(err) != "-ordered-json-metric-max-bytes") {
			t.Fatalf("limit %d: err=%v, want failure %v carrying the flag", tc.limit, err, tc.fails)
		}
	}
}

// Grafana Explore adds label filters from the query builder after `| json`,
// e.g. `{env="production"} | json | status=` + "`200`" + `; its logs volume
// must stay on stats buckets instead of scanning raw rows up to the row cap.
func TestOrderedJSONLogsVolumeWithLabelFilterUsesStatsBuckets(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	lines := jsonVolumeFixture(s0)
	start, end := s0.Add(time.Minute), s0.Add(10*time.Minute)
	for _, tc := range []struct {
		query, op, stats string
	}{
		{`sum by (level, detected_level) (count_over_time({app="api"} | json | level="warn" | drop __error__[1m]))`, "=", ` | filter (level:* or _msg:"level" or _msg:~"\\\\u") ` + sharedLevelChain("(-level:*)", "level") + ` | filter level:="warn" | stats by (level, detected_level) count() as c`},
		{`sum by (level, detected_level) (count_over_time({app="api"} | json | drop __error__ | level!="warn" [1m]))`, "!=", `| delete __dl, __dl_*, __j_*, __l_* | filter -level:="warn" | stats by (level, detected_level) count() as c`},
	} {
		t.Run(tc.query, func(t *testing.T) {
			srv, fake := newJSONVolumeFakeVL(t, lines)
			p := newSlidingTestProxy(t, srv.URL)
			var kept []jsonVolumeLine
			for _, line := range lines {
				level := line.level
				if level == "" {
					level = vlUnpackJSONLevel(line.msg)
				}
				if (level == "warn") == (tc.op == "=") {
					kept = append(kept, line)
				}
			}
			want := lokiJSONVolumeReference(kept, "count_over_time", []string{"level", "detected_level"}, start, end, time.Minute, time.Minute)
			got := runJSONVolumeQueryRange(t, p, tc.query, start, end, time.Minute)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("result differs from the Loki reference\n got: %v\nwant: %v", got, want)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			chain := chainStatsCalls(fake.statsCalls)
			if fake.rawCalls != 0 || len(chain) != 1 || !strings.HasSuffix(chain[0], tc.stats) {
				t.Fatalf("expected one chain stats call ending %q without raw rows: raw=%d stats=%q", tc.stats, fake.rawCalls, fake.statsCalls)
			}
		})
	}
}

func TestLogsQLLabelFilter(t *testing.T) {
	// VictoriaLogs unquotes double-quoted strings with Go rules, so every
	// backslash a Loki regexp carries must survive as an escape. A regexp
	// matches what Loki's label filter matches: `/api/.*\.json` stays anchored
	// (two literals), '.' kept off newlines.
	for _, tc := range []struct{ op, value, want string }{
		{"=", "200", ` | filter status:="200"`},
		{"!=", `a"b`, ` | filter -status:="a\"b"`},
		{"=~", `2\d\d`, ` | filter status:~"^(?:2\\d\\d)$"`},
		{"!~", "5..", ` | filter -status:~"^(?-s:5..)$"`},
		{"=~", `/api/.*\.json`, ` | filter status:~"^(?-s:/api/.*\\.json)$"`},
		{"=~", `500|404`, ` | filter (status:="500" OR status:="404")`},
		// A common prefix: Loki compares each branch as a substring.
		{"=~", `5xx|503`, ` | filter status:~"^(?-s:(?s:.*)5xx(?s:.*)|(?s:.*)503(?s:.*))$"`},
		{"=~", `api.*`, ` | filter status:~"api"`},
	} {
		condition, err := translator.NewLabelFilterCondition("status", tc.op, tc.value)
		if err != nil {
			t.Fatal(err)
		}
		if got := logsQLLabelFilter(condition); got != tc.want {
			t.Errorf("%s %q: got %s, want %s", tc.op, tc.value, got, tc.want)
		}
	}
}

// A refreshed or widened volume query re-checks only the part of its window
// not already found free of lines the parsers read differently.
func TestCachedStatsPushdownRiskChecksOnlyUncoveredWindow(t *testing.T) {
	s0 := time.Now().Add(-2 * time.Hour).Truncate(time.Minute)
	srv, fake := newJSONVolumeFakeVL(t, jsonVolumeFixture(s0))
	p := newSlidingTestProxy(t, srv.URL)
	ctx := context.Background()
	calls := func() int {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return len(fake.guardCalls)
	}
	for i, tc := range []struct {
		from, to time.Duration
		calls    int
	}{
		{0, 30 * time.Minute, 1},
		{5 * time.Minute, 20 * time.Minute, 1},
		{0, 40 * time.Minute, 2},
		{-10 * time.Minute, 40 * time.Minute, 3},
	} {
		if risky, err := p.cachedStatsPushdownRisk(ctx, "json", `app:="api"`, []string{"level"}, nil, nil, false, s0.Add(tc.from), s0.Add(tc.to)); err != nil || risky {
			t.Fatalf("step %d: risky=%v err=%v", i, risky, err)
		}
		if got := calls(); got != tc.calls {
			t.Fatalf("step %d: %d guard calls, want %d", i, got, tc.calls)
		}
	}
}

// VictoriaLogs' unpack_logfmt does not end a token at a tab, Loki's decoder
// does. The pushdown must decline such a line and the pipeline must be
// evaluated over the rows, which is the only way to return Loki's value.
func TestLogfmtParseRiskUsesRowEvaluator(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	lines := []jsonVolumeLine{
		{s0.Add(10 * time.Second), "", "n=1\tlevel=warn"},
		{s0.Add(20 * time.Second), "", "n=2 level=warn"},
	}
	srv, fake := newJSONVolumeFakeVL(t, lines)
	p := newSlidingTestProxy(t, srv.URL)
	query := `sum by (level, detected_level) (count_over_time({app="api"} | logfmt | drop __error__[1m]))`
	got := runJSONVolumeQueryRange(t, p, query, s0.Add(time.Minute), s0.Add(time.Minute), time.Minute)
	at := s0.Add(time.Minute).Unix()
	want := map[string]map[int64]string{
		canonicalLabelsKey(map[string]string{"level": "warn", "detected_level": "warn"}): {at: "2"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tab-separated logfmt line lost\n got: %v\nwant: %v", got, want)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.rawCalls != 1 {
		t.Fatalf("expected the row evaluator to answer: raw=%d stats=%d guard=%d", fake.rawCalls, len(fake.statsCalls), len(fake.guardCalls))
	}
}

// A clean stream cannot authorize stats for a different stored value.
//
// conformance: semantics/json-parser-error-conditional-unpack, parser-error-and-label-collision, loki_api_v1_query_range
func TestOrderedJSONStoredFilterVerdictIsPerValue(t *testing.T) {
	var mu sync.Mutex
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.FormValue("query")
		mu.Lock()
		queries = append(queries, q)
		mu.Unlock()
		if strings.Contains(q, ` | filter app:="worker"`) {
			_, _ = fmt.Fprintln(w, `{"app":"worker","_msg":"plain"}`)
		}
	}))
	defer srv.Close()
	p := newSlidingTestProxy(t, srv.URL)
	start := time.Now().Add(-2 * time.Hour).Truncate(time.Minute)
	for _, app := range []string{"api", "api", "worker"} {
		filter, err := translator.NewLabelFilterCondition("app", "=", app)
		if err != nil {
			t.Fatal(err)
		}
		plan := orderedJSONMetricPlan{pushdownFilters: []translator.DropCondition{filter}}
		ctx := context.WithValue(t.Context(), phasedJSONProbe{}, p.storedFilterRestriction(&plan, nil))
		risky, err := p.cachedStatsPushdownRisk(ctx, "json", `env:="demo"`, nil, nil, []string{"app"}, false, start, start.Add(time.Hour))
		if err != nil || risky != (app == "worker") {
			t.Fatalf("%s: risky=%v err=%v", app, risky, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(queries) != 2 || !strings.Contains(queries[0], ` | filter app:="api"`) || !strings.Contains(queries[0], vlDefaultMsgValue) || !strings.Contains(queries[0], ` | delete __lvp_body_* | unpack_json fields (app) result_prefix "__lvp_body_" | filter __lvp_body_app:=""`) {
		t.Fatalf("want two isolated stored-label probes, got %q", queries)
	}
}
