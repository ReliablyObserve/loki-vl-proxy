package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// TestListedSafeLineReadsAsBothReadersDo: the lines the projection answers without their line (listedSafeLine) are
// key=value pairs one space apart that VictoriaLogs' unpack_logfmt and Loki's logfmt reader split alike; every line
// either reader may read otherwise keeps its line, as does a line holding a listed key twice (listedKeepLine's dup).
//
// conformance: semantics/unwrap-extraction-list-route-open
func TestListedSafeLineReadsAsBothReadersDo(t *testing.T) {
	safe := regexp.MustCompile(listedSafeLine)
	for line, want := range map[string]bool{
		`amount=12.5`: true, `amount=12.5 msg=ok`: true, `a=1 b= c="x y"`: true, `k.x=1 k-y=2 K=3`: true,
		`amount="9.5" msg="a b"`: true, `x=`: true,
		``: false, `amount`: false, `foo amount=1`: false, `=x amount=1`: false, "a=1\tamount=2": false,
		`amount=1 `: false, ` amount=1`: false, `a=1  b=2`: false, `msg="say \"hi\"" amount=1`: false,
		`amount='16'`: false, "amount=`17`": false, `a="x"b=1`: false, `a=x=y`: false, `a=b"c`: false,
		"a=1\nb=2": false, `a=é`: false, `a="é"`: false, `a="x`: false, `a=\x`: false,
	} {
		if got := safe.MatchString(line); got != want {
			t.Errorf("%q: safe %t, want %t", line, got, want)
		}
	}
	dup := regexp.MustCompile(listedDupLine([]string{"amount", "a"}))
	for line, want := range map[string]bool{
		`amount=5 amount=7`: true, `a=1 amount=2`: true, `amount=2 x=1 a=1`: true, `amount= a`: true,
		`amount=5`: false, `xamount=1 amount=2`: false, `amounts=1 amount=2`: false, `a=1 b=a`: false,
	} {
		if got := dup.MatchString(line); got != want {
			t.Errorf("%q: dup %t, want %t", line, got, want)
		}
	}
}

// TestListedProjectKeys: the keys a projected read unpacks are the list's source key and, for an alias, the alias;
// a key the pipes cannot name plainly, or one of VictoriaLogs' own, projects nothing.
//
// conformance: semantics/unwrap-extraction-list-route-open
func TestListedProjectKeys(t *testing.T) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.NewDisabled(), LogLevel: "error"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	for query, want := range map[string][]string{
		`avg_over_time({app="pay"} | logfmt d="duration_ms" | unwrap d [5m])`:                 {"duration_ms", "d"},
		`max_over_time({app="pay"} | logfmt a="amount" | unwrap a [5m])`:                      {"amount", "a"},
		`max_over_time({app="pay"} | logfmt a="amount" | unwrap bytes(a) [5m])`:               nil,
		`max_over_time({app="pay"} | logfmt msg | unwrap amount [5m])`:                        nil,
		`avg_over_time({app="pay"} | logfmt level="amount" | unwrap level [5m])`:              nil,
		`avg_over_time({app="pay"} | logfmt _a="amount" | unwrap _a [5m])`:                    nil,
		`avg_over_time({app="pay"} | logfmt a_b="amount" | unwrap a_b [5m])`:                  {"amount", "a_b"},
		`avg_over_time({app="pay"} | logfmt amount | unwrap amount [5m])`:                     {"amount"},
		`stddev_over_time({app="pay"} | logfmt amount | unwrap amount [5m])`:                  {"amount"},
		`avg_over_time({app="pay"} | logfmt amount | unwrap duration(amount) [5m])`:           nil,
		`avg_over_time({app="pay"} | logfmt detected_level="x" | unwrap detected_level [5m])`: nil,
	} {
		plan := p.listedLogfmtUnwrapRoute(t.Context(), query)
		if plan == nil {
			t.Fatalf("%s: not routed", query)
		}
		if !slices.Equal(plan.projectKeys, want) {
			t.Errorf("%s: keys %q, want %q", query, plan.projectKeys, want)
		}
	}
}

// projectionFakeVL answers the listed reads of a proxy over rows: a projected read (the pipes of listedProjectionPipes)
// as VictoriaLogs does, by listedKeepLine's rule (whole when whole is set: a backend that leaves the pipes out), any
// other read with the whole rows, and the field listings with the rows' fields.
type projectionFakeVL struct {
	rows   []map[string]string
	keys   []string
	output string
	whole  bool
	// missStored leaves out the keep filter's stored-label clause: a stored field exposed under the output label
	// that the filter does not name.
	missStored bool
	// streams is how the stream listing (listedProjectionStreams) answers: "" lists every stream, "fail" answers
	// 500, "miss" leaves out the first row's stream.
	streams                                       string
	projected, byID, reads, listings, streamReads atomic.Int64
	// lightReads counts the listings and projected reads that are not heavy reads (isHeavyBackendRequest).
	lightReads atomic.Int64
}

func (f *projectionFakeVL) RoundTrip(r *http.Request) (*http.Response, error) {
	_ = r.ParseForm()
	q := r.Form.Get("query")
	var body bytes.Buffer
	switch r.URL.Path {
	case "/select/logsql/query":
		if !isHeavyBackendRequest(r.URL.Path, r.Form, time.Hour) && (strings.Contains(q, "unpack_logfmt fields") || strings.Contains(q, "| stats by (_stream_id")) {
			f.lightReads.Add(1)
		}
		if strings.Contains(q, "| stats by (_stream_id, _stream) count() as "+listedStreamRowsField) {
			f.streamReads.Add(1)
			if f.streams == "fail" {
				return &http.Response{StatusCode: http.StatusInternalServerError, Body: io.NopCloser(strings.NewReader("down")), Request: r}, nil
			}
			counts, order := map[string]int{}, []string{}
			streamOf := map[string]string{}
			for _, row := range f.rows {
				id := row["_stream_id"]
				if f.streams == "miss" && id == f.rows[0]["_stream_id"] {
					continue
				}
				if _, seen := counts[id]; !seen {
					order = append(order, id)
					streamOf[id] = row["_stream"]
				}
				counts[id]++
			}
			for _, id := range order {
				b, _ := json.Marshal(map[string]string{"_stream_id": id, "_stream": streamOf[id], listedStreamRowsField: strconv.Itoa(counts[id])})
				body.Write(append(b, '\n'))
			}
			break
		}
		f.reads.Add(1)
		project := strings.Contains(q, "unpack_logfmt fields") && !f.whole
		if project {
			f.projected.Add(1)
		}
		byID := regexp.MustCompile(`\| delete _msg, _stream(,| |$)`).MatchString(q)
		if project && byID {
			f.byID.Add(1)
		}
		for _, row := range f.rows {
			out := row
			if project {
				out = f.project(row, byID)
			}
			b, _ := json.Marshal(out)
			body.Write(append(b, '\n'))
		}
	case "/select/logsql/field_names", "/select/logsql/stream_field_names":
		f.listings.Add(1)
		hits := map[string]int{}
		for _, row := range f.rows {
			for name := range row {
				if r.URL.Path == "/select/logsql/field_names" || strings.Contains(row["_stream"], name+"=") {
					hits[name]++
				}
			}
		}
		var values []vlValueHits
		for name, n := range hits {
			values = append(values, vlValueHits{Value: name, Hits: int64(n)})
		}
		b, _ := json.Marshal(map[string]any{"values": values})
		body.Write(b)
	default:
		body.WriteString(`{}`)
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(&body), Request: r, ProtoMajor: 1, ProtoMinor: 1}, nil
}

// project is VictoriaLogs' answer of the projection for row: the listed keys' values unpacked, the line kept where
// listedKeepLine keeps it, the line, the stream ID and the stream-only fields dropped.
func (f *projectionFakeVL) project(row map[string]string, byID bool) map[string]string {
	line := row["_msg"]
	values := map[string]string{}
	if regexp.MustCompile(listedSafeLine).MatchString(line) {
		for rest := line; rest != ""; {
			k, v, _ := strings.Cut(rest, "=")
			if strings.HasPrefix(v, `"`) {
				end := strings.Index(v[1:], `"`) + 2
				v, rest = v[1:end-1], strings.TrimPrefix(v[end:], " ")
			} else {
				v, rest, _ = strings.Cut(v, " ")
			}
			if slices.Contains(f.keys, k) {
				values[listedValuePrefix+k] = v
			}
		}
	}
	keep := !regexp.MustCompile(listedSafeLine).MatchString(line) ||
		regexp.MustCompile(listedDupLine(f.keys)).MatchString(line) ||
		row["level"] == "" && row[detectedLevelLabel] == "" || row[f.output] != "" && !f.missStored || row[errorLabel] != ""
	for _, v := range values {
		keep = keep || v != "" && !regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`).MatchString(v)
	}
	out := map[string]string{}
	for name, v := range row {
		if name == "_msg" || name == map[bool]string{true: "_stream", false: "_stream_id"}[byID] ||
			name != "level" && name != "_stream_id" && strings.Contains(row["_stream"], name+"=") {
			continue
		}
		out[name] = v
	}
	for name, v := range values {
		if v != "" {
			out[name] = v
		}
	}
	if keep {
		out[listedLineField] = line
	}
	return out
}

// TestListedProjectionMatchesTheWholeRows: a listed read answered from VictoriaLogs' projection (the listed keys'
// values, the line only where the keep filter keeps it) is byte for byte the answer of the whole rows, for aliases,
// range and instant, over lines both readers split alike, lines they may not, a key twice, rows
// with no stored level, structured metadata and a stored output label the keep filter misses (which reads the window
// again whole); a
// backend that answers the whole rows to the projection's pipes answers alike too.
//
// conformance: semantics/unwrap-extraction-list-route-open
func TestListedProjectionMatchesTheWholeRows(t *testing.T) {
	s0 := time.Unix(1_700_001_000, 0).UTC()
	lines := []string{
		`amount=12.5 msg=ok`, `a=3 amount=4`, `amount=4 a=3`, `amount=7`, `amount= msg=empty`, `msg=none`,
		`amount="9.5" msg="a b"`, `amount=5 amount=6`, `msg="say \"hi\"" amount=8`, `foo amount=10`, "a=1\tamount=12",
		`amount=1e2`, `amount=-3.25`, `amount=14 `, `amount=2 x=1 a=1`, `amount.x=9 Amount=8 xamount=7`,
	}
	var rows []map[string]string
	for i := 0; i < 240; i++ {
		pod, level := fmt.Sprintf("pod-%d", i%5), []string{"info", "error", ""}[i%3]
		stream := fmt.Sprintf(`{app="pay",pod=%q}`, pod)
		row := map[string]string{"_msg": lines[i%len(lines)], "_stream": stream, "_stream_id": "id-" + pod,
			"_time": s0.Add(time.Duration(i) * 13 * time.Second).Format(time.RFC3339Nano), "app": "pay", "pod": pod}
		if level != "" {
			row["level"] = level
		}
		if i%7 == 0 {
			row["trace_id"] = fmt.Sprintf("t%d", i%2) // structured metadata
		}
		rows = append(rows, row)
	}
	end := s0.Add(52 * time.Minute)
	for _, tc := range []struct {
		name, query string
		keys        []string
		stored      bool
	}{
		{"alias", `max_over_time({app="pay"} | logfmt a="amount" | unwrap a [20m])`, []string{"amount", "a"}, false},
		{"alias avg", `avg_over_time({app="pay"} | logfmt amt="amount" | unwrap amt [20m])`, []string{"amount", "amt"}, false},
		{"stored output", `stddev_over_time({app="pay"} | logfmt a="amount" | unwrap a [20m])`, []string{"amount", "a"}, true},
		{"plain key", `avg_over_time({app="pay"} | logfmt amount | unwrap amount [20m])`, []string{"amount"}, false},
		{"plain key stored", `stddev_over_time({app="pay"} | logfmt amount | unwrap amount [20m])`, []string{"amount"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := rows
			if tc.stored {
				data = append(slices.Clone(rows), map[string]string{"_msg": "amount=3", "_stream": `{app="pay",pod="pod-1"}`,
					"_stream_id": "id-pod-1", "_time": s0.Add(30 * time.Minute).Format(time.RFC3339Nano), "app": "pay", "pod": "pod-1",
					"level": "info", tc.keys[len(tc.keys)-1]: "11"})
			}
			output := tc.keys[len(tc.keys)-1]
			for _, instant := range []bool{false, true} {
				var answers []string
				var fakes []*projectionFakeVL
				for _, mode := range []string{"whole", "", "fail", "miss"} {
					whole := mode == "whole"
					fake := &projectionFakeVL{rows: data, keys: tc.keys, output: output, whole: whole, missStored: tc.stored, streams: mode}
					p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.NewDisabled(), LogLevel: "error"})
					if err != nil {
						t.Fatal(err)
					}
					p.client.Transport = fake
					p.storeBackendVersion("v1.56.0", "v1.56.0")
					params := url.Values{"query": {tc.query}}
					path := "/loki/api/v1/query_range?"
					if instant {
						path = "/loki/api/v1/query?"
						params.Set("time", strconv.FormatInt(end.Unix(), 10))
					} else {
						params.Set("start", strconv.FormatInt(s0.Add(5*time.Minute).Unix(), 10))
						params.Set("end", strconv.FormatInt(end.Unix(), 10))
						params.Set("step", "60")
					}
					rec := httptest.NewRecorder()
					if instant {
						p.handleQuery(rec, httptest.NewRequest(http.MethodGet, path+params.Encode(), nil))
					} else {
						p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, path+params.Encode(), nil))
					}
					_ = p.Shutdown(context.Background())
					answers = append(answers, fmt.Sprintf("%d %s", rec.Code, rec.Body))
					fakes = append(fakes, fake)
				}
				for i, mode := range []string{"listed streams", "failed stream listing", "stream missing from the listing"} {
					if answers[i+1] != answers[0] {
						t.Fatalf("instant %t, %s: projected\n%s\nwhole\n%s", instant, mode, answers[i+1], answers[0])
					}
				}
				if !strings.HasPrefix(answers[0], "200 ") || !strings.Contains(answers[0], `"pod-`) {
					t.Fatalf("instant %t: the run proves little: %s", instant, answers[0])
				}
				for i, f := range fakes[1:] {
					if f.projected.Load() == 0 || f.streamReads.Load() != 1 {
						t.Fatalf("instant %t, fake %d: %d projected reads and %d stream listings, want 1 each at least", instant, i, f.projected.Load(), f.streamReads.Load())
					}
				}
				for i, f := range fakes[1:] {
					if f.lightReads.Load() != 0 {
						t.Fatalf("instant %t, fake %d: %d stream listings or projected reads are not heavy reads; each is one, one after the other", instant, i+1, f.lightReads.Load())
					}
				}
				if fakes[1].byID.Load() == 0 || fakes[2].byID.Load() != 0 || fakes[3].byID.Load() == 0 {
					t.Fatalf("instant %t: rows read by _stream_id %d times with the listing and %d without it", instant, fakes[1].byID.Load(), fakes[2].byID.Load())
				}
				// The stored row is in the range's windows, not in the instant's; a stream the listing misses
				// reads the window again whole.
				stored := map[bool]int64{true: 1}[tc.stored && !instant]
				for i, want := range []int64{1 + stored, 1 + stored, 2} {
					if got := fakes[i+1].reads.Load(); got != want {
						t.Fatalf("instant %t, fake %d: %d reads, want %d", instant, i+1, got, want)
					}
				}
			}
		})
	}
}

// TestListedProjectionSkipsAShortRead: a read shorter than listedProjectionMinSpan (an instant query over [5m], a range
// whose read with its windows spans 15 minutes) reads the whole rows without the field listings, and answers as the
// whole rows do; a read of listedProjectionMinSpan is projected.
//
// conformance: semantics/unwrap-extraction-list-route-open
func TestListedProjectionSkipsAShortRead(t *testing.T) {
	s0 := time.Unix(1_700_001_000, 0).UTC()
	var rows []map[string]string
	for i := 0; i < 120; i++ {
		pod := fmt.Sprintf("pod-%d", i%3)
		rows = append(rows, map[string]string{"_msg": fmt.Sprintf("amount=%d msg=ok", i), "_stream": fmt.Sprintf(`{app="pay",pod=%q}`, pod),
			"_stream_id": "id-" + pod, "_time": s0.Add(time.Duration(i) * 15 * time.Second).Format(time.RFC3339Nano),
			"app": "pay", "pod": pod, "level": "info"})
	}
	end := s0.Add(30 * time.Minute)
	for _, tc := range []struct {
		name, window string
		from         time.Time // zero: instant
		projected    bool
	}{
		{"instant 5m", "5m", time.Time{}, false},
		{"range of 15 minutes read", "5m", end.Add(-10 * time.Minute), false},
		{"instant 20m", "20m", time.Time{}, true},
		{"range of 20 minutes read", "5m", end.Add(-15 * time.Minute), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := `avg_over_time({app="pay"} | logfmt a="amount" | unwrap a [` + tc.window + `])`
			var answers []string
			var fakes []*projectionFakeVL
			for _, whole := range []bool{false, true} {
				fake := &projectionFakeVL{rows: rows, keys: []string{"amount", "a"}, output: "a", whole: whole}
				p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.NewDisabled(), LogLevel: "error"})
				if err != nil {
					t.Fatal(err)
				}
				p.client.Transport = fake
				p.storeBackendVersion("v1.56.0", "v1.56.0")
				params := url.Values{"query": {query}}
				rec := httptest.NewRecorder()
				if tc.from.IsZero() {
					params.Set("time", strconv.FormatInt(end.Unix(), 10))
					p.handleQuery(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?"+params.Encode(), nil))
				} else {
					params.Set("start", strconv.FormatInt(tc.from.Unix(), 10))
					params.Set("end", strconv.FormatInt(end.Unix(), 10))
					params.Set("step", "60")
					p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
				}
				_ = p.Shutdown(context.Background())
				answers = append(answers, fmt.Sprintf("%d %s", rec.Code, rec.Body))
				fakes = append(fakes, fake)
			}
			if answers[0] != answers[1] {
				t.Fatalf("short-read rule\n%s\nwhole\n%s", answers[0], answers[1])
			}
			if !strings.HasPrefix(answers[0], "200 ") || !strings.Contains(answers[0], `"pod-`) {
				t.Fatalf("the run proves little: %s", answers[0])
			}
			if got := fakes[0].projected.Load() > 0; got != tc.projected {
				t.Fatalf("projected %t, want %t", got, tc.projected)
			}
			if got := fakes[0].listings.Load() > 0; got != tc.projected {
				t.Fatalf("field listings %t, want %t", got, tc.projected)
			}
		})
	}
}

// TestListedProjectionRowsKeyIsUnambiguous: the memo's key of a row's fields is length-prefixed, so fields whose
// values hold the old delimiter (an embedded NUL, a name and value spelled across it) never share the key of other
// fields of the same stream: the second row misses the memo and builds its own labels.
//
// conformance: semantics/unwrap-extraction-list-route-open
func TestListedProjectionRowsKeyIsUnambiguous(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second map[string]string
	}{
		{"embedded NUL spells two fields", map[string]string{"a": "x\x00b\x00y"}, map[string]string{"a": "x", "b": "y"}},
		{"NUL in a name", map[string]string{"a\x00b": "y"}, map[string]string{"a": "b\x00y"}},
		{"value ending in NUL", map[string]string{"a": "x\x00"}, map[string]string{"a": "x"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newListedProjectionRows([]string{"amount"}, "", nil)
			row := func(fields map[string]string, v string) map[string]string {
				r := map[string]string{"_stream": `{app="pay"}`, listedValuePrefix + "amount": v}
				for k, x := range fields {
					r[k] = x
				}
				return r
			}
			if _, _, _, _, hit, err := m.lookup(row(tc.first, "1")); hit || err != nil {
				t.Fatalf("first row: hit %t, err %v", hit, err)
			}
			m.remember(map[string]string{"app": "pay"})
			if _, labels, _, _, hit, err := m.lookup(row(tc.second, "2")); hit || err != nil {
				t.Fatalf("distinct fields of the same stream hit the memo: labels %q, err %v", labels, err)
			}
			if _, _, _, _, hit, err := m.lookup(row(tc.first, "3")); !hit || err != nil {
				t.Fatalf("the same fields again miss the memo: hit %t, err %v", hit, err)
			}
		})
	}
}

// TestListedDupFilterNeedsTheWords: the repeated-key filter runs its regexp behind seq filters over the ordered pairs of
// keys when every key is a word, and alone when one is not (a dot or a dash splits it into several words).
//
// conformance: semantics/unwrap-extraction-list-route-open
func TestListedDupFilterNeedsTheWords(t *testing.T) {
	for _, tc := range []struct {
		keys []string
		want []string
	}{
		{[]string{"amount"}, []string{`seq("amount","amount")`}},
		{[]string{"amount", "a"}, []string{`seq("amount","amount")`, `seq("amount","a")`, `seq("a","amount")`, `seq("a","a")`}},
		{[]string{"x.amount", "a"}, nil},
		{[]string{"amount-ms"}, nil},
	} {
		got := listedDupFilter(tc.keys).String()
		if !strings.Contains(got, "_msg:~") {
			t.Fatalf("%q: no repeated-key regexp: %s", tc.keys, got)
		}
		if strings.Contains(got, "seq(") != (tc.want != nil) {
			t.Fatalf("%q: %s", tc.keys, got)
		}
		for _, w := range tc.want {
			if !strings.Contains(got, w) {
				t.Fatalf("%q: no %s in %s", tc.keys, w, got)
			}
		}
	}
}

// TestListedProjectionStreamsByteSaving: rows whose _stream is no longer than their _stream_id keep their _stream
// (a read by _stream_id would send no fewer bytes); either way the listing gives the stream fields' hits. A listing
// past listedProjectionStreamsMax streams gives neither.
//
// conformance: semantics/unwrap-listed-plain-key-long-window
func TestListedProjectionStreamsByteSaving(t *testing.T) {
	listing := func(streams, rows int, id string) []byte {
		var b bytes.Buffer
		for i := range streams {
			fmt.Fprintf(&b, `{"_stream_id":"%s%d","_stream":"{app=\"pay\",pod=\"p%d\"}","%s":"%d"}`+"\n", id, i, i, listedStreamRowsField, rows)
		}
		return b.Bytes()
	}
	long := strings.Repeat("0", 48)
	for _, tc := range []struct {
		streams, rows int
		id            string
		byID, fields  bool
	}{
		{3, 1, "id", true, true},
		{3, 5, long, false, true},
		{listedProjectionStreamsMax, 2, "id", true, true},
		{listedProjectionStreamsMax + 1, 2, "id", false, false},
	} {
		streams, fields := listedStreamsOf(listing(tc.streams, tc.rows, tc.id))
		if (streams != nil) != tc.byID || (fields != nil) != tc.fields {
			t.Fatalf("%d streams of %d rows, ids %q: streams %t, stream fields %t; want %t, %t", tc.streams, tc.rows, tc.id, streams != nil, fields != nil, tc.byID, tc.fields)
		}
		if tc.fields {
			want := []vlValueHits{{Value: "app", Hits: int64(tc.streams * tc.rows)}, {Value: "pod", Hits: int64(tc.streams * tc.rows)}}
			slices.SortFunc(fields, func(a, b vlValueHits) int { return strings.Compare(a.Value, b.Value) })
			if !slices.Equal(fields, want) {
				t.Fatalf("%d streams of %d rows: stream fields %v, want %v", tc.streams, tc.rows, fields, want)
			}
		}
	}
}
