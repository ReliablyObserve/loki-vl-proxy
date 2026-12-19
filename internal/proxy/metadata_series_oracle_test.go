package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// smOracleEnd is the end of the structured-metadata oracle data set (unix seconds).
const smOracleEnd = 1700003600

// smOracleStream is a stream of the data set: its labels, and per line the structured metadata as Loki's push API
// stores it (sanitized names) and as VictoriaLogs stores it (the names as sent).
type smOracleStream struct {
	labels map[string]string
	lines  []smOracleLine
}

type smOracleLine struct {
	ts       int64
	line     string
	metaLoki map[string]string
	metaVL   [][2]string
}

// smOracleStreams is an OpenTelemetry-like data set: services whose lines carry a per-line trace_id and span_id, a
// pod name and service.name in structured metadata (service.name is service_name_extracted in Loki's series, beside
// the service_name stream label), a line without metadata, a metadata field named like a stream label of another
// stream only, and services with no structured metadata at all.
func smOracleStreams() []smOracleStream {
	var out []smOracleStream
	for si, svc := range []string{"checkout", "pricing", "plain-a", "plain-b"} {
		for _, level := range []string{"info", "error"} {
			for pod := 0; pod < 2; pod++ {
				s := smOracleStream{labels: map[string]string{"app": svc, "service_name": svc, "env": "production", "level": level, "pod": fmt.Sprintf("%s-%d", svc, pod)}}
				for i := 0; i < 14; i++ {
					ts := int64(smOracleEnd-3500+si*17+pod*5+i*233)*int64(time.Second) + int64(si*100+pod)
					l := smOracleLine{ts: ts, line: fmt.Sprintf(`{"msg":"m%d","duration_ms":%d}`, i, 10+(i*37+si)%90)}
					if si < 2 && i%5 != 4 {
						trace := fmt.Sprintf("%s%02d%d%s", svc[:2], i, pod, level[:1])
						podName := fmt.Sprintf("k8s-%s-%d", svc, i%2)
						l.metaLoki = map[string]string{"trace_id": trace, "service_name_extracted": svc, "k8s_pod_name": podName}
						l.metaVL = [][2]string{{"trace_id", trace}, {"service.name", svc}, {"k8s.pod.name", podName}}
						if si == 1 && i%3 == 0 {
							l.metaLoki["region"] = "eu"
							l.metaVL = append(l.metaVL, [2]string{"region", "eu"})
						}
					}
					s.lines = append(s.lines, l)
				}
				out = append(out, s)
			}
		}
	}
	return out
}

// smOracleQueries are the metric functions and wrappers whose answer reads a value per series, the controls whose
// answer sums them, and an instant form of each kind.
var smOracleQueries = []string{
	`count_over_time({env="production"}[5m])`,
	`rate({env="production"}[10m])`,
	`bytes_over_time({app="checkout"}[5m])`,
	`count by (app) (count_over_time({env="production"}[5m]))`,
	`avg by (service_name) (rate({env="production"}[5m]))`,
	`max by (app) (count_over_time({env="production"}[10m]))`,
	`min(count_over_time({env="production"}[5m]))`,
	`stddev by (app) (count_over_time({env="production"}[10m]))`,
	`stdvar(count_over_time({env="production"}[10m]))`,
	`stddev by (app) (count_over_time({app="checkout"} | json [5m]))`,
	`topk(3, count_over_time({env="production"}[10m]))`,
	`bottomk(2, count_over_time({app="pricing"}[10m]))`,
	`sort_desc(count_over_time({app="pricing"}[5m]))`,
	`sum without (pod) (count_over_time({env="production"}[5m]))`,
	`count without (level) (count_over_time({env="production"}[5m]))`,
	`sum by (service_name) (rate({env="production"}[5m]) / count_over_time({env="production"}[5m]))`,
	`count_over_time({env="production"}[5m]) > 0`,
	`sum by (service_name) (max by (service_name, app) (count_over_time({env="production"}[5m])))`,
	`sum by (app) (max_over_time({app="checkout"} | json | unwrap duration_ms [10m]))`,
	`count by (app) (count_over_time({env="production"} | drop trace_id [5m]))`,
	`sum by (app) (count_over_time({env="production"}[5m]))`,
	`sum(rate({env="production"}[5m]))`,
	`count(count_over_time({app="plain-a"}[5m]))`,
	`bottomk(5, max by (app) (count_over_time({env="production"}[5m])))`,
	`topk(3, max by (env) (rate({env="production"}[5m])))`,
}

// smOracleStreamIdentityQueries are smOracleQueries whose answer without the flag is also held to Loki's over the
// same lines without their structured metadata: a ranking over a max by labels (rank-over-stream-first-aggregation-
// range) differs from Loki's without the flag by the series identity alone, every series and value of it.
var smOracleStreamIdentityQueries = map[string]bool{
	`bottomk(5, max by (app) (count_over_time({env="production"}[5m])))`: true,
	`topk(3, max by (env) (rate({env="production"}[5m])))`:               true,
}

// smOracleSeriesLimit is the tenant's max_query_series of the limited run: the data set's series per stream fit it,
// its series per structured-metadata set do not.
const smOracleSeriesLimit = 40

// smOracleLimitQueries are answered under smOracleSeriesLimit.
var smOracleLimitQueries = []string{
	`count_over_time({env="production"}[5m])`,
	`count by (app) (count_over_time({env="production"}[5m]))`,
	`sum without (pod) (count_over_time({app="checkout"}[5m]))`,
	`sum by (app) (rate({env="production"}[5m]))`,
	`count by (trace_id) (count_over_time({env="production"}[5m]))`,
	`avg by (app) (count_over_time({env="production"}[5m]))`,
}

// TestStructuredMetadataSeriesMatchLoki runs the proxy with -structured-metadata-series-identity over VictoriaLogs
// v1.49.0 and v1.56.0 (their own storage and query handlers, test/oracle/vl serve) and holds every answer to the Loki
// engine's (test/oracle/loki engine) over the same rows: the metadata Loki's push API stores (sanitized names) on
// Loki's side, the fields as sent on VictoriaLogs'. Every function and wrapper of smOracleQueries, instant and range
// (a step below, at and above the range), with and without the flag: with it every answer is Loki's; without it the
// series-level answers differ (the stream identity) and the sums do not; those of smOracleStreamIdentityQueries
// equal Loki's over the same lines without their structured metadata. The reads the flag rebuilds carry the
// set_stream_fields pipe and survive VictoriaLogs' parser.
//
// conformance: metric-identity/structured-metadata-splits-series, semantics/rank-over-stream-first-aggregation-range
func TestStructuredMetadataSeriesMatchLoki(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("LVP_RUN_ORACLES=1 runs VictoriaLogs and Loki")
	}
	t.Cleanup(querycorpus.PauseRecording())
	streams := smOracleStreams()
	type request struct {
		id, target, query string
		instant           bool
	}
	var requests, limitRequests []request
	set := oraclerun.EngineDataSet{}
	for _, s := range streams {
		es := oraclerun.EngineStream{Labels: s.labels}
		for _, l := range s.lines {
			meta := map[string]string{"detected_level": s.labels["level"]}
			for k, v := range l.metaLoki {
				meta[k] = v
			}
			es.Entries = append(es.Entries, oraclerun.EngineEntry{TS: l.ts, Line: l.line, Metadata: meta})
		}
		set.Streams = append(set.Streams, es)
	}
	for qi, q := range smOracleQueries {
		instant := url.Values{"query": {q}, "time": {fmt.Sprint(smOracleEnd - 600)}}
		id := fmt.Sprintf("i%d", qi)
		requests = append(requests, request{id: id, target: "/loki/api/v1/query?" + instant.Encode(), query: q, instant: true})
		set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: id, Instant: true, Form: instant.Encode()})
		for _, step := range []int{60, 300, 900} {
			// Bounds on every step's grid: Loki's frontend and the proxy evaluate the same steps.
			form := url.Values{"query": {q}, "start": {fmt.Sprint((smOracleEnd - 3600) / 900 * 900)}, "end": {fmt.Sprint((smOracleEnd - 600) / 900 * 900)}, "step": {fmt.Sprint(step)}}
			id := fmt.Sprintf("r%d-%d", qi, step)
			requests = append(requests, request{id: id, target: "/loki/api/v1/query_range?" + form.Encode(), query: q})
			set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: id, Form: form.Encode()})
		}
	}
	// A 7 s step over 3 h: a bucket grid of 1 s (the gcd of step and range), past 11,000 buckets with the range.
	for qi, q := range smOracleQueries[:4] {
		form := url.Values{"query": {q}, "start": {fmt.Sprint((smOracleEnd - 3*3600) / 7 * 7)}, "end": {fmt.Sprint((smOracleEnd - 600) / 7 * 7)}, "step": {"7"}}
		id := fmt.Sprintf("w%d", qi)
		requests = append(requests, request{id: id, target: "/loki/api/v1/query_range?" + form.Encode(), query: q})
		set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: id, Form: form.Encode()})
	}
	// The same rows under a series limit: a query whose Loki series pass it answers Loki's limit error, one whose
	// series fit answers as without the limit.
	limited := oraclerun.EngineDataSet{Streams: set.Streams, MaxSeries: smOracleSeriesLimit}
	for qi, q := range smOracleLimitQueries {
		for _, instant := range []bool{true, false} {
			form := url.Values{"query": {q}, "time": {fmt.Sprint(smOracleEnd - 600)}}
			path := "/loki/api/v1/query?"
			if !instant {
				form = url.Values{"query": {q}, "start": {fmt.Sprint((smOracleEnd - 3600) / 900 * 900)}, "end": {fmt.Sprint((smOracleEnd - 600) / 900 * 900)}, "step": {"60"}}
				path = "/loki/api/v1/query_range?"
			}
			id := fmt.Sprintf("l%d-%v", qi, instant)
			limitRequests = append(limitRequests, request{id: id, target: path + form.Encode(), query: q, instant: instant})
			limited.Requests = append(limited.Requests, oraclerun.EngineRequest{ID: id, Instant: instant, Form: form.Encode()})
		}
	}
	// The same lines with no structured metadata but the level Loki detects: Loki's series are the streams.
	streamOnly := oraclerun.EngineDataSet{}
	for _, s := range streams {
		es := oraclerun.EngineStream{Labels: s.labels}
		for _, l := range s.lines {
			es.Entries = append(es.Entries, oraclerun.EngineEntry{TS: l.ts, Line: l.line, Metadata: map[string]string{"detected_level": s.labels["level"]}})
		}
		streamOnly.Streams = append(streamOnly.Streams, es)
	}
	for i, r := range set.Requests {
		if smOracleStreamIdentityQueries[requests[i].query] {
			streamOnly.Requests = append(streamOnly.Requests, oraclerun.EngineRequest{ID: "s" + r.ID, Instant: r.Instant, Form: r.Form})
		}
	}
	loki, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), []oraclerun.EngineDataSet{set, limited, streamOnly})
	if err != nil {
		t.Fatal(err)
	}
	var rows []oraclerun.ServeRow
	for _, s := range streams {
		var stream [][2]string
		for _, k := range smSortedKeys(s.labels) {
			stream = append(stream, [2]string{k, s.labels[k]})
		}
		for _, l := range s.lines {
			fields := append(append([][2]string(nil), l.metaVL...), [2]string{"_msg", l.line})
			rows = append(rows, oraclerun.ServeRow{TS: l.ts, Stream: stream, Fields: fields})
		}
	}
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}} {
		srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{{Tenant: 0, Rows: rows}})
		if err != nil {
			t.Fatal(err)
		}
		front := &smFront{version: v.version, upstream: srv.URL}
		fs := httptest.NewServer(front)
		on, off := smOracleProxy(t, fs.URL, true), smOracleProxy(t, fs.URL, false)
		// Every rebuilt read over 30 rows is read in slices of its buckets (slicedSeriesMetadataRead).
		sliced := smOracleProxyWith(t, fs.URL, Config{StructuredMetadataSeriesIdentity: true, MetadataSeriesMaxReadRows: 30})
		slicedSame, slicedRefused := 0, 0
		// Every stats read fails behind rowsFront, so the proxy evaluates each answer it can from rows.
		rowsFront := &smFront{version: v.version, upstream: srv.URL, failStats: true}
		rowsSrv := httptest.NewServer(rowsFront)
		fromRows := smOracleProxy(t, rowsSrv.URL, true)
		rowsSame, rowsFailed := 0, 0
		// Every answer past one byte streams where it may (answer_stream.go), read by a client over HTTP (an answer
		// streams only on a connection that takes its lifetime): the same answers.
		streamed := smOracleProxyWith(t, fs.URL, Config{StructuredMetadataSeriesIdentity: true, StreamedAnswerWriteTimeout: time.Minute})
		streamedSame, streamedCount, repeatChecked, repeatAborted := 0, 0, false, false
		// Every stats read of a bare range function over a small body bound: an answer that is not folded is read again in time chunks merged per
		// series (seriesChunkMerge), and streamed where it may.
		chunked := smOracleProxyWith(t, fs.URL, Config{StructuredMetadataSeriesIdentity: true, StreamedAnswerWriteTimeout: time.Minute})
		chunkedSame, chunkedRefused, chunkedRequests := 0, 0, 0
		// A range `without` the builder folds is always read in time chunks of a share of the read-row bound
		// (matrixFold.chunkRows): under a 400-row bound, chunks of 100 rows, each answer Loki's.
		foldChunked := smOracleProxyWith(t, fs.URL, Config{StructuredMetadataSeriesIdentity: true, MetadataSeriesMaxReadRows: 400, StreamedAnswerWriteTimeout: time.Minute})
		foldChunkedSame, foldChunkedRequests := 0, 0
		matched, offDiffers, series := 0, 0, 0
		streamOnlySame := 0
		for _, r := range requests {
			want := loki[r.id]
			if want.Status != http.StatusOK {
				t.Fatalf("%s %s: Loki answered %d %s", v.version, r.target, want.Status, want.Error)
			}
			wantResult := smResult(t, want.Body)
			got := doCompatProxyRequest(on, r.target, map[string]string{"X-Scope-OrgID": "0"})
			if got.Code != http.StatusOK {
				t.Errorf("%s %s: proxy answered %d %s", v.version, r.target, got.Code, got.Body.String())
				continue
			}
			compare := smCompare
			if strings.HasPrefix(r.query, "topk(") || strings.HasPrefix(r.query, "bottomk(") {
				// Loki keeps its map order among series of equal value at the k-th place, which no reader of the answer can
				// rebuild (semantics/topk-per-step-membership-differs); a split makes such ties common. The values ranked at
				// each step are held to Loki's.
				compare = smCompareRanked
			}
			if diff := compare(wantResult, smResult(t, got.Body.Bytes())); diff != "" {
				t.Errorf("%s %s:\n%s", v.version, r.target, diff)
				continue
			}
			matched++
			answerStreamThreshold.Store(1)
			before := answerStreamsStarted.Load()
			part := smServedRequest(t, streamed, r.target)
			didStream := answerStreamsStarted.Load() > before
			if didStream && !repeatChecked {
				// A streamed answer is kept nowhere: its repeat streams again, and carries the request's stats.
				repeatChecked = true
				rawBody, _ := smServedBody(streamed, r.target)
				raw := string(rawBody)
				if answerStreamsStarted.Load() != before+2 || !strings.Contains(raw, `"stats":{`) {
					t.Errorf("%s %s: the repeat of a streamed answer streamed %d times, stats %v", v.version, r.target, answerStreamsStarted.Load()-before-1, strings.Contains(raw, `"stats":{`))
				}
			}
			if didStream && !repeatAborted {
				// An error after the headers, through every layer of the route: the client reads a cut-off body, and
				// the next request answers in full (no held failure, no stuck flight).
				repeatAborted = true
				answerStreamFailFlush.Store(2)
				cut, cutErr := smServedBody(streamed, r.target)
				answerStreamFailFlush.Store(0)
				again := smServedRequest(t, streamed, r.target)
				if cutErr == nil || json.Valid(cut) || again.Code != http.StatusOK || compare(wantResult, smResult(t, again.Body.Bytes())) != "" {
					t.Errorf("%s %s: aborted answer read %d bytes (error %v); the next answered %d", v.version, r.target, len(cut), cutErr, again.Code)
				}
			}
			answerStreamThreshold.Store(0)
			if didStream {
				streamedCount++
			}
			// A range answer streams at the top of the request only: the bare range functions', a range `without` the
			// builder folds, and the binary expressions, aggregations and bucket answers the proxy evaluates (#2072). An
			// instant answer stays buffered, and so does every answer some code reads back (a binary operand, a union's
			// answer): those write to a capture, not through the stream's links, and one that streamed would not equal
			// Loki's below.
			if didStream && r.instant {
				t.Errorf("%s %s: an instant answer streamed", v.version, r.target)
			}
			if part.Code != http.StatusOK {
				t.Errorf("%s %s: streaming proxy answered %d %s", v.version, r.target, part.Code, part.Body.String())
			} else if diff := compare(wantResult, smResult(t, part.Body.Bytes())); diff != "" {
				t.Errorf("%s %s streamed:\n%s", v.version, r.target, diff)
			} else {
				streamedSame++
			}
			// The answers that are not folded (the bare range functions'), and the `without` and stddev/stdvar answers the
			// builder folds, under the small bound.
			bareRange := (strings.HasPrefix(r.query, "count_over_time(") || strings.HasPrefix(r.query, "rate(") || strings.HasPrefix(r.query, "bytes_over_time(")) && !strings.Contains(r.query, ">")
			builderFolded := strings.Contains(r.query, " without (") || strings.HasPrefix(r.query, "stddev") || strings.HasPrefix(r.query, "stdvar")
			if (bareRange || builderFolded) && !r.instant {
				chunkedRequests++
				bodyBound := maxStatsBucketResponseBytes
				maxStatsBucketResponseBytes = smOracleChunkedBodyBound
				part = smServedRequest(t, chunked, r.target)
				maxStatsBucketResponseBytes = bodyBound
				switch {
				case part.Code == http.StatusInternalServerError && strings.Contains(part.Body.String(), "ResourceExhausted"):
					// A single step whose window passes the bound: Loki's message-size error, as a fold of it answers.
					chunkedRefused++
				case part.Code != http.StatusOK:
					t.Errorf("%s %s: chunked proxy answered %d %s", v.version, r.target, part.Code, part.Body.String())
				default:
					if diff := compare(wantResult, smResult(t, part.Body.Bytes())); diff != "" {
						t.Errorf("%s %s read in merged chunks:\n%s", v.version, r.target, diff)
					} else {
						chunkedSame++
					}
				}
			}
			if strings.Contains(r.query, " without (") && !r.instant {
				foldChunkedRequests++
				if part := smServedRequest(t, foldChunked, r.target); part.Code != http.StatusOK {
					t.Errorf("%s %s: proxy reading the fold in chunks answered %d %s", v.version, r.target, part.Code, part.Body.String())
				} else if diff := compare(wantResult, smResult(t, part.Body.Bytes())); diff != "" {
					t.Errorf("%s %s read in fold chunks:\n%s", v.version, r.target, diff)
				} else {
					foldChunkedSame++
				}
			}
			if part := doCompatProxyRequest(sliced, r.target, map[string]string{"X-Scope-OrgID": "0"}); part.Code == http.StatusBadRequest && strings.Contains(part.Body.String(), "limit reached") {
				// A read over the bound that cannot be read in slices (an instant read, a folded read whose single step
				// passes it) answers Loki's limit error: never an unbounded read.
				slicedRefused++
			} else if part.Code != http.StatusOK {
				t.Errorf("%s %s: sliced proxy answered %d %s", v.version, r.target, part.Code, part.Body.String())
			} else if diff := compare(wantResult, smResult(t, part.Body.Bytes())); diff != "" {
				t.Errorf("%s %s sliced:\n%s", v.version, r.target, diff)
			} else {
				slicedSame++
			}
			if part := doCompatProxyRequest(fromRows, r.target, map[string]string{"X-Scope-OrgID": "0"}); part.Code != http.StatusOK {
				rowsFailed++
			} else if diff := compare(wantResult, smResult(t, part.Body.Bytes())); diff != "" {
				t.Errorf("%s %s from rows:\n%s", v.version, r.target, diff)
			} else {
				rowsSame++
			}
			series += len(wantResult)
			base := doCompatProxyRequest(off, r.target, map[string]string{"X-Scope-OrgID": "0"})
			if compare(wantResult, smResult(t, base.Body.Bytes())) != "" {
				offDiffers++
			}
			if smOracleStreamIdentityQueries[r.query] {
				if base.Code != http.StatusOK {
					t.Errorf("%s %s: proxy without the flag answered %d %s", v.version, r.target, base.Code, base.Body.String())
				} else if diff := smCompare(smResult(t, loki["s"+r.id].Body), smResult(t, base.Body.Bytes())); diff != "" {
					t.Errorf("%s %s without the flag, against Loki over the lines without structured metadata:\n%s", v.version, r.target, diff)
				} else {
					streamOnlySame++
				}
			}
		}
		capped := smOracleProxyLimited(t, fs.URL)
		refused := 0
		for _, r := range limitRequests {
			want := loki[r.id]
			got := doCompatProxyRequest(capped, r.target, map[string]string{"X-Scope-OrgID": "0"})
			if got.Code != want.Status {
				t.Errorf("%s %s under the series limit: proxy %d %s, Loki %d %s %s", v.version, r.target, got.Code, got.Body.String(), want.Status, want.Body, want.Error)
				continue
			}
			if want.Status != http.StatusOK {
				refused++
				if body := strings.TrimSpace(got.Body.String()); body != strings.TrimSpace(want.Error) {
					t.Errorf("%s %s under the series limit: proxy %q, Loki %q", v.version, r.target, body, want.Error)
				}
				continue
			}
			if diff := smCompare(smResult(t, want.Body), smResult(t, got.Body.Bytes())); diff != "" {
				t.Errorf("%s %s under the series limit:\n%s", v.version, r.target, diff)
			}
		}
		if refused == 0 {
			t.Errorf("%s: no request passed the series limit", v.version)
		}
		rebuilt := front.rebuilt()
		front.mu.Lock()
		folded := front.folded
		front.mu.Unlock()
		rowsFront.mu.Lock()
		rowReads := rowsFront.rows
		rowsFront.mu.Unlock()
		// Every answer evaluated from rows is Loki's; each read of rows carried the identity.
		if rowReads == 0 || rowsSame == 0 {
			t.Errorf("%s: %d reads of rows carried the identity, %d answers from rows", v.version, rowReads, rowsSame)
		}
		if folded == 0 {
			t.Errorf("%s: no read folded the stream identity's series", v.version)
		}
		t.Logf("VictoriaLogs %s: %d reads folded the stream identity's series", v.version, folded)
		if rebuilt == 0 {
			t.Errorf("%s: no read carried the identity", v.version)
		}
		// Every rebuilt read the proxy sent is one VictoriaLogs' parser reads back (its clone): the serve oracle answered
		// each with 200, or the request above failed.
		t.Logf("VictoriaLogs %s: %d of %d answers equal Loki's (%d series), %d read in slices (%d refused unsliced); without the flag %d differ; %d reads rebuilt",
			v.version, matched, len(requests), series, slicedSame, slicedRefused, offDiffers, rebuilt)
		// A 30-row bound refuses every request whose step window holds more rows (folded reads are never cut into
		// slices): each answer is Loki's or that limit error, and some are read in slices.
		if slicedSame == 0 || slicedSame+slicedRefused != len(requests) {
			t.Errorf("%s: %d of %d sliced answers equal Loki's, %d refused", v.version, slicedSame, len(requests), slicedRefused)
		}
		t.Logf("VictoriaLogs %s: with every stats read failing, %d answers from rows equal Loki's (%d reads of rows), %d failed", v.version, rowsSame, rowReads, rowsFailed)
		t.Logf("VictoriaLogs %s: streaming every answer it may, %d answers equal Loki's, %d of them streamed", v.version, streamedSame, streamedCount)
		if streamedCount == 0 || streamedSame != matched {
			t.Errorf("%s: %d of %d streaming answers equal Loki's, %d streamed", v.version, streamedSame, matched, streamedCount)
		}
		foldChunks := internalOperationCount(foldChunked, "metadata_series_identity", "fold_chunk_over_rows")
		t.Logf("VictoriaLogs %s: %d of %d range `without` answers read in fold chunks equal Loki's (%v chunks cut over their rows)", v.version, foldChunkedSame, foldChunkedRequests, foldChunks)
		if foldChunks == 0 || foldChunkedRequests == 0 || foldChunkedSame != foldChunkedRequests {
			t.Errorf("%s: %d of %d answers read in fold chunks equal Loki's, %v chunks cut", v.version, foldChunkedSame, foldChunkedRequests, foldChunks)
		}
		merged := internalOperationCount(chunked, "metadata_series_identity", "chunks_merged")
		t.Logf("VictoriaLogs %s: under a %d-byte stats body bound, %d of %d bare range and builder-folded answers equal Loki's (%v read in merged chunks), %d refused one step over it", v.version, smOracleChunkedBodyBound, chunkedSame, chunkedRequests, merged, chunkedRefused)
		if merged == 0 || chunkedSame+chunkedRefused != chunkedRequests {
			t.Errorf("%s: %d of %d answers under the small body bound equal Loki's, %v merged, %d refused", v.version, chunkedSame, chunkedRequests, merged, chunkedRefused)
		}
		t.Logf("VictoriaLogs %s: without the flag, %d of %d answers equal Loki's over the lines without structured metadata", v.version, streamOnlySame, len(streamOnly.Requests))
		if streamOnlySame != len(streamOnly.Requests) {
			t.Errorf("%s: without the flag, %d of %d answers equal Loki's over the lines without structured metadata", v.version, streamOnlySame, len(streamOnly.Requests))
		}
		if offDiffers == 0 {
			t.Errorf("%s: no answer differs without the flag: the data set does not reach the identity", v.version)
		}
		fs.Close()
		rowsSrv.Close()
		srv.Stop()
	}
}

// smServedBody is a request's answer read by a client over HTTP: the body read and the read's error.
func smServedBody(p *Proxy, target string) ([]byte, error) {
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	req, _ := http.NewRequest(http.MethodGet, srv.URL+target, nil)
	req.Header.Set("X-Scope-OrgID", "0")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	return io.ReadAll(resp.Body)
}

// smOracleChunkedBodyBound is the stats body bound of the oracle's merged-chunks pass: the whole range's read of a
// series per line passes it, a chunk of a few steps does not.
const smOracleChunkedBodyBound = 8 << 10

// smServedRequest is doCompatProxyRequest read by a client over HTTP: the status and the body without its stats.
func smServedRequest(t *testing.T, p *Proxy, target string) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	req, _ := http.NewRequest(http.MethodGet, srv.URL+target, nil)
	req.Header.Set("X-Scope-OrgID", "0")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("%s: %v", target, err)
	}
	rec := httptest.NewRecorder()
	rec.Code = resp.StatusCode
	rec.Body.Write(stripQueryStats(body))
	return rec
}

func smSortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func smOracleProxyWith(t *testing.T, backend string, cfg Config) *Proxy {
	t.Helper()
	cfg.BackendURL, cfg.Cache, cfg.LogLevel = backend, cache.New(60*time.Second, 1000), "error"
	cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = "v1.40.0", time.Second
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

func smOracleProxy(t *testing.T, backend string, on bool) *Proxy {
	t.Helper()
	p, err := New(Config{
		BackendURL: backend, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		BackendMinVersion: "v1.40.0", BackendVersionCheckTimeout: time.Second,
		StructuredMetadataSeriesIdentity: on,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

func smOracleProxyLimited(t *testing.T, backend string) *Proxy {
	t.Helper()
	p, err := New(Config{
		BackendURL: backend, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		BackendMinVersion: "v1.40.0", BackendVersionCheckTimeout: time.Second,
		StructuredMetadataSeriesIdentity: true, MaxStatsQuerySeries: smOracleSeriesLimit,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

// smFront passes the proxy's reads to the serve oracle and counts those that carry the identity.
type smFront struct {
	version, upstream string
	mu                sync.Mutex
	withIdentity      int
	folded            int  // reads of the stream identity's series fold (series_fold_stream.go)
	rows              int  // reads of rows (the proxy's evaluator of rows)
	failStats         bool // answers every stats_query_range read but the row count with an error
}

func (f *smFront) rebuilt() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.withIdentity
}

func (f *smFront) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/health":
		_, _ = w.Write([]byte("OK"))
		return
	case "/metrics":
		_, _ = w.Write([]byte(`vm_app_version{version="victoria-logs-20260101-000000-tags-` + f.version + `-0-g0000000", short_version="` + f.version + `"} 1` + "\n"))
		return
	}
	body := make([]byte, 0, 1024)
	if r.Body != nil {
		buf := new(strings.Builder)
		_, _ = io.Copy(buf, r.Body)
		body = []byte(buf.String())
	}
	query := r.URL.Query().Get("query")
	if form, err := url.ParseQuery(string(body)); err == nil && form.Get("query") != "" {
		query = form.Get("query")
	}
	if f.failStats && r.URL.Path == statsQueryRangePath && !strings.HasSuffix(query, "count() as rows") {
		// The stats reads fail, so the proxy evaluates the answer from rows.
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
	if strings.Contains(query, "| set_stream_fields ") && !strings.Contains(query, "_stream |") {
		f.mu.Lock()
		f.withIdentity++
		if r.URL.Path == "/select/logsql/query" && !strings.Contains(query, "| stats ") {
			f.rows++
		}
		if strings.Contains(query, streamSeriesCopy) && strings.Contains(query, "unroll") {
			f.folded++
		}
		f.mu.Unlock()
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, f.upstream+r.URL.RequestURI(), strings.NewReader(string(body)))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	req.Header = r.Header.Clone()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// smSeries is an answer's series by their labels in one spelling, each a map of sample time to value.
type smSeries map[string]map[string]string

func smResult(t *testing.T, body []byte) smSeries {
	t.Helper()
	var resp struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  []any             `json:"value"`
				Values [][]any           `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("answer %s: %v", body, err)
	}
	out := smSeries{}
	for _, s := range resp.Data.Result {
		key, _ := json.Marshal(s.Metric)
		points := map[string]string{}
		values := s.Values
		if s.Value != nil {
			values = [][]any{s.Value}
		}
		for _, v := range values {
			points[fmt.Sprint(v[0])] = fmt.Sprint(v[1])
		}
		out[string(key)] = points
	}
	return out
}

// smCompare is "" when got has want's series and values (finite floats to the last bits), else what differs.
func smCompare(want, got smSeries) string {
	var b strings.Builder
	for k, wp := range want {
		gp, ok := got[k]
		if !ok {
			fmt.Fprintf(&b, "  missing %s\n", k)
			continue
		}
		for ts, wv := range wp {
			if !smClose(wv, gp[ts]) {
				fmt.Fprintf(&b, "  %s at %s: Loki %s, proxy %s\n", k, ts, wv, gp[ts])
			}
		}
		if len(gp) != len(wp) {
			fmt.Fprintf(&b, "  %s: Loki %d points, proxy %d\n", k, len(wp), len(gp))
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			fmt.Fprintf(&b, "  extra %s\n", k)
		}
	}
	if b.Len() > 2000 {
		return b.String()[:2000]
	}
	return b.String()
}

// smCompareRanked is "" when got ranks the same values as want at every sample time: the series names may differ
// where values tie.
func smCompareRanked(want, got smSeries) string {
	values := func(s smSeries) map[string][]float64 {
		out := map[string][]float64{}
		for _, points := range s {
			for ts, v := range points {
				var f float64
				_, _ = fmt.Sscan(v, &f)
				out[ts] = append(out[ts], f)
			}
		}
		for ts := range out {
			sort.Float64s(out[ts])
		}
		return out
	}
	w, g := values(want), values(got)
	var b strings.Builder
	for ts, wv := range w {
		if fmt.Sprint(wv) != fmt.Sprint(g[ts]) {
			fmt.Fprintf(&b, "  at %s: Loki ranks %v, proxy %v\n", ts, wv, g[ts])
		}
	}
	for ts := range g {
		if _, ok := w[ts]; !ok {
			fmt.Fprintf(&b, "  at %s: proxy ranks %v, Loki nothing\n", ts, g[ts])
		}
	}
	return b.String()
}

func smClose(a, b string) bool {
	if a == b {
		return true
	}
	var x, y float64
	if _, err := fmt.Sscan(a, &x); err != nil {
		return false
	}
	if _, err := fmt.Sscan(b, &y); err != nil {
		return false
	}
	return math.Abs(x-y) <= 1e-9*math.Max(math.Abs(x), math.Abs(y))
}
