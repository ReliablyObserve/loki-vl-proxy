package querycorpus_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// The Loki differential of a log range function over one logfmt parser with its flags (--strict, --keep-empty) past
// the line read's bound, and of the series limit Loki counts over the steps it evaluates. Real Loki (the engine
// oracle, test/oracle/loki, with max_query_series at the replay's 500, and its errors as its HTTP error writer puts
// them on the wire) and real VictoriaLogs (the serve oracle, test/oracle/vl, v1.56.0 and v1.49.0) over the same data,
// through the proxy's real query and query_range handlers, with the query plan's lowering on and off.
//
//   - Data (logfmtFlagsFixture), one line every three seconds over the hour and 20 minutes before it, each stream more
//     distinct lines than the series limit: a key of its own on every line (lfk); the same with one line --strict
//     rejects in the step at which a 60 s grid's series pass the limit (lfs8: Loki fails with the pipeline error
//     there, a 12 s grid passes the limit first, a 180 s grid never reads the line); the same with two rejected lines
//     in two steps (lfs2: Loki names the earlier step's); the same with x written without a value on every fifth
//     line (lfke); text without pairs, a distinct line each (lfp: one series
//     bare or --strict, a series per line with --keep-empty).
//     A stream of fewer distinct lines than the limit (lfm: twelve lines in turn, `e=` without a value, and one line
//     --strict rejects) is answered by the line read, whose buckets a moved window reads again from the caches; one
//     whose lines the flags read as the bare stage does (lfc: three groups of uneven counts, no key without a value)
//     as the query without the flags.
//   - Requests: the metric differential's four (instant, and the hour at step = range, step < range and step > range:
//     the 180 s grid's [1m] windows read 420 of the 1,220 lines the hour's windows hold, under the limit), each with
//     the lowering on and off, and each range request again on a proxy that answered the window five steps earlier
//     first (a moved window, read with the extent cache on as deployed). The data starts 20 minutes before the hour,
//     so the earlier window reads lines too.
//   - The flagged leaf also runs under aggregations, rankings and label_replace (logfmtFlagsQueries' second part).
//
// Every run must be Loki's answer: the data of a 200, and the status, Content-Type and every byte of the body of an
// error. The answers are recorded (logfmtFlagsAnswersPath; LVP_RUN_ORACLES=1 records them again).

const logfmtFlagsAnswersPath = "testdata/logfmt-identity-flags-loki-diff.jsonl.gz"

var logfmtFlagsQueries = []string{
	`count_over_time({app="lfk"} | logfmt [1m])`,
	`count_over_time({app="lfk"} | logfmt --keep-empty [1m])`,
	`count_over_time({app="lfk"} | logfmt --strict [1m])`,
	`count_over_time({app="lfs8"} | logfmt [1m])`,
	`count_over_time({app="lfs8"} | logfmt --strict [1m])`,
	`rate({app="lfs2"} | logfmt --strict --keep-empty [1m])`,
	`count_over_time({app="lfp"} | logfmt --keep-empty [1m])`,
	`count_over_time({app="lfp"} | logfmt --strict [1m])`,
	`bytes_over_time({app="lfp"} | logfmt --strict [1m])`,
	`count_over_time({app="lfm"} | logfmt [1m])`,
	`count_over_time({app="lfm"} | logfmt --keep-empty [1m])`,
	`count_over_time({app="lfm"} | logfmt --strict [1m])`,
	`count_over_time({app="lfm"} | logfmt --strict --keep-empty [1m])`,
	// Under aggregations, rankings and label_replace: Loki fails or keeps the flagged stage's labels through them,
	// but under a sum without labels, whose parser hints skip the parser.
	`sum by (app) (count_over_time({app="lfs8"} | logfmt --strict [1m]))`,
	`sum(count_over_time({app="lfs8"} | logfmt --strict [1m]))`,
	`count by (app) (rate({app="lfs2"} | logfmt --strict --keep-empty [1m]))`,
	`sort(count_over_time({app="lfm"} | logfmt --strict [1m]))`,
	`topk(20, count_over_time({app="lfm"} | logfmt --keep-empty [1m]))`, // k over the series: no pick among ties (Loki's is random)
	`sum by (e) (count_over_time({app="lfm"} | logfmt --keep-empty [1m]))`,
	`sum without (app) (count_over_time({app="lfm"} | logfmt --keep-empty [1m]))`,
	`label_replace(count_over_time({app="lfm"} | logfmt --strict [1m]), "dst", "$1", "n", "(.*)")`,
	`label_replace(count_over_time({app="lfm"} | logfmt --keep-empty [1m]), "dst", "$1", "n", "(.*)")`,
	`sort_desc(bytes_over_time({app="lfp"} | logfmt --keep-empty [1m]))`,
	`max by (app) (count_over_time({app="lfp"} | logfmt --strict [1m]))`,
	// Lines holding e without a value beside lines without e, in every window: Loki keeps the two groups apart, then
	// writes them without the empty label, one series holding the points of both (an instant answer an element of
	// each), the points of one time in an order of its own each request (quality/same-time-points-order-at-random).
	`sum without (app) (count_over_time({app="lfe"} | logfmt --keep-empty [1m]))`,
	`sum without (app) (rate({app="lfe"} | logfmt --keep-empty [1m]))`,
	`sum without (app) (bytes_over_time({app="lfe"} | logfmt --keep-empty [1m]))`,
	`label_replace(count_over_time({app="lfe"} | logfmt --keep-empty [1m]), "dst", "$1", "n", "(.*)")`,
	`sum by (e) (count_over_time({app="lfe"} | logfmt --keep-empty [1m]))`,
	// Windows whose lines the flags read as the bare stage does (--strict rejects none; under --keep-empty no key is
	// without a value) are answered as the query without the flags (serveFlagsNeutral, logfmtLinesNeutral).
	`count_over_time({app="lfe"} | logfmt --strict [1m])`,
	`sum by (n) (count_over_time({app="lfe"} | logfmt --strict [1m]))`,
	`count_over_time({app="lfc"} | logfmt --keep-empty [1m])`,
	`sum without (app) (count_over_time({app="lfc"} | logfmt --keep-empty [1m]))`,
	`topk(1, sum by (n) (rate({app="lfc"} | logfmt --keep-empty [1m])))`,
	`label_replace(count_over_time({app="lfc"} | logfmt --strict --keep-empty [1m]), "dst", "$1", "n", "(.*)")`,
	// An aggregation answering fewer series than its operand: Loki counts the query's series against the limit, not
	// the operand's (a key per line, past the limit), and fails at the step of a rejected line (lfs8).
	`avg by (app) (count_over_time({app="lfk"} | logfmt --strict [1m]))`,
	// Past the limit under a sum by labels (Loki's parser hints): the flag screen's windows. A window whose lines
	// the flags read alike is the query without them (its twin beside it); under --strict a rejected line is read up
	// to the hinted key (lfs8's lines break after x, so a sum by x fails); under --keep-empty a line may leave the
	// grouping label empty (lfke): the span read. An aggregation over the sum is the span read too (the screen leaves it).
	`sum by (x) (count_over_time({app="lfk"} | logfmt --strict [1m]))`,
	`sum by (x) (count_over_time({app="lfk"} | logfmt --keep-empty [1m]))`,
	`sum by (x) (count_over_time({app="lfk"} | logfmt [1m]))`,
	`sort_desc(sum by (x) (count_over_time({app="lfke"} | logfmt --strict [1m])))`,
	`topk(2, sum by (x) (rate({app="lfke"} | logfmt --strict [1m])))`,
	`sum by (x) (count_over_time({app="lfs8"} | logfmt --strict [1m]))`,
	`sum by (app) (count_over_time({app="lfs8"} | logfmt [1m]))`,
	`topk(2, sum by (x) (rate({app="lfke"} | logfmt --keep-empty [1m])))`,
	`sum by (x) (rate({app="lfke"} | logfmt --keep-empty [1m]))`,
	`avg by (app) (count_over_time({app="lfs8"} | logfmt --strict [1m]))`,
}

// logfmtFlagsFixture is the differential's data (see above). The hour's step grids start at metricEnd less the hour.
func logfmtFlagsFixture() metricFixture {
	start := metricEnd.Add(-metricWindow)
	from := start.Add(-20 * time.Minute)
	var fix metricFixture
	add := func(app string, line func(i int, at time.Time) string) {
		stream := len(fix.Streams)
		fix.Streams = append(fix.Streams, map[string]string{"app": app, "service_name": app})
		for i := 0; ; i++ {
			at := from.Add(time.Duration(i)*3*time.Second + 1500*time.Millisecond)
			if at.After(metricEnd) {
				break
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: stream, TS: at.UnixNano(), Line: line(i, at),
				Metadata: map[string]string{"detected_level": "info"}})
		}
	}
	key := func(i int, _ time.Time) string { return "id=" + strconv.Itoa(i) + " x=1" }
	rejectAt := func(marks ...time.Duration) func(int, time.Time) string {
		return func(i int, at time.Time) string {
			for _, m := range marks {
				if d := at.Sub(start.Add(m)); d >= 0 && d < 3*time.Second {
					return "id=" + strconv.Itoa(i) + ` x="unterminated`
				}
			}
			return key(i, at)
		}
	}
	add("lfk", key)
	add("lfke", func(i int, _ time.Time) string {
		if i%5 == 0 {
			return "id=" + strconv.Itoa(i) + " x="
		}
		return key(i, time.Time{})
	})
	// The 60 s grid's union of 20 series a step passes 500 at its 26th step, (start+24m, start+25m].
	add("lfs8", rejectAt(24*time.Minute+30*time.Second))
	add("lfs2", rejectAt(17*time.Minute+10*time.Second, 6*time.Minute+40*time.Second))
	add("lfp", func(i int, _ time.Time) string { return "connection " + strconv.Itoa(i*7919%100003) + " closed" })
	add("lfm", func(i int, at time.Time) string {
		if d := at.Sub(start.Add(40 * time.Minute)); d >= 0 && d < 3*time.Second {
			return `n=1 q="unterminated`
		}
		return "n=" + strconv.Itoa(i%12) + " e="
	})
	add("lfe", func(i int, _ time.Time) string {
		if i%3 == 0 {
			return "n=" + strconv.Itoa(i%4)
		}
		return "n=" + strconv.Itoa(i%4) + " e="
	})
	// Lines the flags read as the bare stage does, three groups of uneven counts.
	add("lfc", func(i int, _ time.Time) string { return "n=" + strconv.Itoa([]int{0, 0, 0, 1, 1, 2}[i%6]) + " m=x" })
	return fix
}

// logfmtFlagsRows are the differential's rows: each query over the fixture, its four requests with the lowering on,
// then with it off, then its range requests moved five steps on from a window the proxy answered first.
func logfmtFlagsRows(t *testing.T) []metricQuery {
	t.Helper()
	fix := logfmtFlagsFixture()
	var out []metricQuery
	for _, q := range logfmtFlagsQueries {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, time.Minute)
		base := reqs[:len(reqs):len(reqs)]
		for _, r := range base {
			r.kind += " lowering off"
			r.loweringOff = true
			reqs = append(reqs, r)
		}
		for _, r := range base {
			if r.instant {
				continue
			}
			r.kind += " moved"
			r.prior = movedFrom(t, r.form, 5)
			reqs = append(reqs, r)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true, maxSeries: 500})
	}
	return out
}

// movedFrom is form's range request five (n) steps earlier: the window a dashboard showed before it moved to form's.
func movedFrom(t *testing.T, form url.Values, n int) url.Values {
	t.Helper()
	step, err := time.ParseDuration(form.Get("step") + "s")
	if err != nil {
		t.Fatalf("step %q: %v", form.Get("step"), err)
	}
	out := url.Values{}
	for k, v := range form {
		out[k] = append([]string(nil), v...)
	}
	for _, k := range []string{"start", "end"} {
		at, err := time.Parse(time.RFC3339Nano, form.Get(k))
		if err != nil {
			t.Fatalf("%s %q: %v", k, form.Get(k), err)
		}
		out.Set(k, at.Add(-time.Duration(n)*step).Format(time.RFC3339Nano))
	}
	return out
}

// TestLogfmtIdentityFlagsMatchLoki replays the recorded answers through the handlers: every request, with the
// lowering on and off, answers as Loki does, an error to the last byte of its body.
//
// conformance: semantics/logfmt-flags-bare-metric-past-line-bound, semantics/logfmt-flags-bare-metric-identity, semantics/logfmt-strict-parser-error-not-raised, semantics/logfmt-keep-empty-empty-label-output-merge, quality/same-time-points-order-at-random, semantics/metric-series-order-label-prefix
func TestLogfmtIdentityFlagsMatchLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := logfmtFlagsRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, logfmtFlagsAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, logfmtFlagsAnswersPath, queries, nil)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if errors == 0 || values == 0 {
		t.Fatalf("%d error answers and %d answers with values compared, want both", errors, values)
	}
	// Each answer with values is Loki's in order too, which the comparison above, by label set and time, does not
	// read: the series in Loki's order, each series' points in order, and every point of a time (a series Loki writes
	// for two groups holds two). The order of the points of one time is Loki's map order, another each request
	// (quality/same-time-points-order-at-random): those points must be Loki's, in any order.
	//
	// A moved window is a moved window only when its prior was answered and stored: the prior must answer as Loki's
	// recorded window would let it (no missing answer), and a moved request after a prior that answered 200 must read
	// some of it again from the proxy's caches.
	answers := readMetricAnswersFrom(t, logfmtFlagsAnswersPath)
	moved, reused, inOrder, sameTimeOrder := 0, 0, 0, 0
	for _, mq := range queries {
		for _, prof := range diffProfiles() {
			// Check both possible winners even when the handler always schedules one first.
			recordLogfmtSuffix(t, mq.q, &metricFront{version: prof.version, answers: answers[mq.q].VL[prof.version]})
			for _, mr := range mq.reqs {
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: answers[mq.q].VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again", prof.name, mr.kind, mq.q, missing[0])
				}
				if loki := answers[mq.q].Loki[mr.kind]; loki.Status == 200 && run.status == 200 {
					ties := strings.HasPrefix(mq.q, "sort(") || strings.HasPrefix(mq.q, "sort_desc(")
					switch exact, same, diff := compareResultOrder(loki.Body, []byte(run.body), ties); {
					case exact:
						inOrder++
					case same:
						sameTimeOrder++
					default:
						t.Errorf("%s %s %s: %s", prof.name, mr.kind, mq.q, diff)
					}
				}
				if mr.prior == nil || run.priorStatus != 200 {
					continue
				}
				moved++
				if run.reuse > 0 {
					reused++
					continue
				}
				// The identity's line read keeps its settled steps; the evaluator under an aggregation, a ranking or
				// label_replace reads every window whole.
				if _, leaf := mq.plan.Root.(*queryplan.RangeAgg); leaf {
					t.Errorf("%s %s %s: the moved window read nothing again from the caches its prior filled", prof.name, mr.kind, mq.q)
				}
			}
		}
	}
	t.Logf("%d answers with values in Loki's order, %d of them in another order of the points of one time only", inOrder+sameTimeOrder, sameTimeOrder)
	t.Logf("%d moved windows after a prior answered 200, %d of them read again from the caches (every one of a range function alone)", moved, reused)
	if moved == 0 {
		t.Fatal("no moved window followed a prior that answered 200")
	}
}

// orderedResult is a matrix or vector answer as written: its series in order, each its labels and its points in
// order (a vector element is a series of one point).
type orderedResult struct {
	resultType string
	series     []orderedResultSeries
}

type orderedResultSeries struct {
	labels string
	points [][2]string
}

func decodeOrderedResult(body []byte) (orderedResult, error) {
	var top struct {
		Data struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Values [][2]json.Number  `json:"values"`
				Value  *[2]json.Number   `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&top); err != nil {
		return orderedResult{}, err
	}
	out := orderedResult{resultType: top.Data.ResultType}
	for _, r := range top.Data.Result {
		values := r.Values
		if r.Value != nil {
			values = [][2]json.Number{*r.Value}
		}
		s := orderedResultSeries{labels: labelsKey(r.Metric)}
		for _, v := range values {
			s.points = append(s.points, [2]string{v[0].String(), v[1].String()})
		}
		out.series = append(out.series, s)
	}
	return out, nil
}

// compareResultOrder compares two answers with values as written. exact is a match in every order. same is a match
// but for the order of points of one time: in a series, a run of points of one time holds the same points in another
// order, and in a vector a run of elements of one label set holds the same values in another order. With ties (an
// instant sort or sort_desc), a vector's run of elements of one value may hold the same elements in another order:
// Loki's sort leaves equal values in the order its map of series gave them. diff tells the first difference
// otherwise.
func compareResultOrder(lokiBody, proxyBody []byte, ties bool) (exact, same bool, diff string) {
	want, err := decodeOrderedResult(lokiBody)
	if err != nil {
		return false, false, "Loki's answer does not decode: " + err.Error()
	}
	got, err := decodeOrderedResult(proxyBody)
	if err != nil {
		return false, false, "the answer does not decode: " + err.Error()
	}
	if got.resultType != want.resultType {
		return false, false, fmt.Sprintf("result type %s, Loki %s", got.resultType, want.resultType)
	}
	if want.resultType == "vector" && ties {
		return compareValueRuns(want, got)
	}
	if want.resultType == "vector" {
		// The elements of one label set are a run of one time's points.
		fold := func(r orderedResult) orderedResult {
			out := orderedResult{resultType: r.resultType}
			for _, s := range r.series {
				if n := len(out.series); n > 0 && out.series[n-1].labels == s.labels {
					out.series[n-1].points = append(out.series[n-1].points, s.points...)
					continue
				}
				out.series = append(out.series, orderedResultSeries{labels: s.labels, points: slices.Clone(s.points)})
			}
			return out
		}
		want, got = fold(want), fold(got)
	}
	if len(got.series) != len(want.series) {
		return false, false, fmt.Sprintf("%d series, Loki %d", len(got.series), len(want.series))
	}
	exact = true
	for i, w := range want.series {
		g := got.series[i]
		if g.labels != w.labels {
			return false, false, fmt.Sprintf("series %d is {%s}, Loki's {%s}", i, g.labels, w.labels)
		}
		if len(g.points) != len(w.points) {
			return false, false, fmt.Sprintf("{%s}: %d points, Loki %d", w.labels, len(g.points), len(w.points))
		}
		for j := 0; j < len(w.points); {
			k := j
			for k < len(w.points) && w.points[k][0] == w.points[j][0] {
				k++
			}
			wr, gr := slices.Clone(w.points[j:k]), slices.Clone(g.points[j:k])
			if !slices.Equal(wr, gr) {
				exact = false
				for _, r := range [][][2]string{wr, gr} {
					slices.SortFunc(r, func(a, b [2]string) int { return strings.Compare(a[0]+" "+a[1], b[0]+" "+b[1]) })
				}
				if !slices.Equal(wr, gr) {
					return false, false, fmt.Sprintf("{%s} at %s: %v, Loki %v", w.labels, w.points[j][0], g.points[j:k], w.points[j:k])
				}
			}
			j = k
		}
	}
	return exact, true, ""
}

// compareValueRuns compares two vectors element by element, a run of elements of one value as a set.
func compareValueRuns(want, got orderedResult) (exact, same bool, diff string) {
	if len(got.series) != len(want.series) {
		return false, false, fmt.Sprintf("%d elements, Loki %d", len(got.series), len(want.series))
	}
	element := func(s orderedResultSeries) string { return fmt.Sprintf("{%s} %v", s.labels, s.points) }
	exact = true
	for j := 0; j < len(want.series); {
		k := j
		for k < len(want.series) && slices.Equal(want.series[k].points, want.series[j].points) {
			k++
		}
		var wr, gr []string
		for i := j; i < k; i++ {
			wr, gr = append(wr, element(want.series[i])), append(gr, element(got.series[i]))
		}
		if !slices.Equal(wr, gr) {
			exact = false
			slices.Sort(wr)
			slices.Sort(gr)
			if !slices.Equal(wr, gr) {
				return false, false, fmt.Sprintf("elements %d to %d: %v, Loki %v", j, k-1, gr, wr)
			}
		}
		j = k
	}
	return exact, true, ""
}

// Record or replay the observed suffix probes on the same tenant as each wrapper.
// A moved window can ask for the last five steps plus one lookback even
// when a fresh recording answers from the prior window. Do not infer the
// answer from a different query, version or tenant.
func recordLogfmtSuffix(t *testing.T, q string, front *metricFront) {
	t.Helper()
	if !strings.Contains(q, `{app="lfc"}`) {
		return
	}
	// On the sparse three-minute grid the first uncovered step asks for
	// a fourteen-minute suffix. Either probe can finish first on both grids.
	for _, window := range []time.Duration{6 * time.Minute, 14 * time.Minute} {
		for _, limit := range []string{"501", "20001"} {
			form := url.Values{}
			form.Set("query", `app:="lfc" | stats count_uniq(_stream, level, detected_level, _msg) limit `+limit+" as n")
			form.Set("start", strconv.FormatInt(metricEnd.Add(-window).UnixNano(), 10))
			form.Set("end", strconv.FormatInt(metricEnd.UnixNano()+1, 10))
			form.Set("timeout", "120000ms")
			req := httptest.NewRequest("POST", "/select/logsql/query", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			w := httptest.NewRecorder()
			front.ServeHTTP(w, req)
			if w.Code != 200 {
				t.Fatalf("suffix probe %s %s: %d %s", q, window, w.Code, w.Body.String())
			}
		}
	}
}
