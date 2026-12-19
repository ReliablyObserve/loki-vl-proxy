// Command engine evaluates LogQL metric and log queries with Loki's own query engine (pkg/logql) over a fixed data
// set, as an oracle for the proxy's answers (internal/querycorpus plan_loki_vl_metric_diff_test.go).
//
//	go run ./engine -in datasets.jsonl -out answers.jsonl
//
// Each input line is a data set (streams, each its labels and its entries) and the requests over it, each a Loki
// query or query_range request form, URL-encoded. Each output line is one request's answer: the HTTP status and
// the body Loki's HTTP layer writes for it. The request is read by Loki's HTTP parameter parser
// (loghttp.ParseInstantQuery, loghttp.ParseRangeQuery), a range request's bounds are aligned to its step as a
// query frontend with align_queries_with_step does, the query runs on logql.NewEngine over an in-memory querier,
// the result is written by Loki's response encoder (marshal.WriteQueryResponseJSON) and an error gets Loki's
// client status and text (server.ClientHTTPStatusAndError).
//
// The querier hands the engine, for each stream the selector selects, every entry of the stream inside the time
// range the engine asks for, through the query's own sample extractor (SelectSampleParams.Expr, Extractors,
// ForStream, Process): the engine does the windowing, the range functions, the aggregations and the binary
// operations. Query splitting, sharding and the results cache of a query frontend are not modelled: the answer is
// the un-split engine result, the semantic reference.
//
// It is a command of its own, like ./align, so the parse oracle (the module's root command), which every product
// pull request builds, does not compile Loki's engine and what it imports. Like the rest of this module it is used
// only in tests (see ../main.go).
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sort"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/httpgrpc"
	"github.com/grafana/dskit/user"
	"github.com/grafana/loki/v3/pkg/iter"
	"github.com/grafana/loki/v3/pkg/loghttp"
	"github.com/grafana/loki/v3/pkg/logproto"
	"github.com/grafana/loki/v3/pkg/logql"
	"github.com/grafana/loki/v3/pkg/logqlmodel/stats"
	"github.com/grafana/loki/v3/pkg/util/httpreq"
	"github.com/grafana/loki/v3/pkg/util/marshal"
	"github.com/grafana/loki/v3/pkg/util/server"
	"github.com/grafana/loki/v3/pkg/util/validation"
	"github.com/prometheus/otlptranslator"
	"github.com/prometheus/prometheus/model/labels"
)

// Entry is one log line of a stream: its time in nanoseconds, the line and its structured metadata.
type Entry struct {
	TS       int64             `json:"ts"`
	Line     string            `json:"line"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// Stream is a stream's labels and its entries (in any order).
type Stream struct {
	Labels  map[string]string `json:"labels"`
	Entries []Entry           `json:"entries"`
}

// Request is a Loki request: Instant is a /loki/api/v1/query request, else /loki/api/v1/query_range; Form is its
// form, URL-encoded. Unaligned runs a range request at its own bounds, as Loki's engine does without a query
// frontend's align_queries_with_step (Loki's default), instead of the step-aligned bounds. QueryTags is the
// X-Query-Tags header the request carries (Grafana sends Source=grafana-lokiexplore-app for Logs Drilldown), read
// by Loki's own header parser into the query context as its HTTP middleware does.
type Request struct {
	ID        string `json:"id"`
	Instant   bool   `json:"instant,omitempty"`
	Form      string `json:"form"`
	Unaligned bool   `json:"unaligned,omitempty"`
	QueryTags string `json:"query_tags,omitempty"`
	// EncodingFlags is the request's X-Loki-Response-Encoding-Flags header (categorize-labels), empty for none.
	EncodingFlags string `json:"encoding_flags,omitempty"`
}

// Input is one data set and the requests over it.
type Input struct {
	Streams  []Stream  `json:"streams"`
	Requests []Request `json:"requests"`
	// MaxSeries is the tenant's max_query_series for the data set's requests; 0 sets none a data set reaches.
	MaxSeries int `json:"max_series,omitempty"`
	// IngestNames renames every structured metadata name as Loki's distributor does at push (the OTLP label namer
	// at its defaults), which the engine alone skips; a name the namer refuses fails the data set, as the push fails.
	IngestNames bool `json:"ingest_names,omitempty"`
}

// Answer is Loki's answer to one request: the HTTP status and the body (the response JSON for a 200, with its
// warnings when Loki gives any, the error text otherwise).
type Answer struct {
	ID     string          `json:"id"`
	Status int             `json:"status"`
	Body   json.RawMessage `json:"body,omitempty"`
	Error  string          `json:"error,omitempty"`
	// HTTP is an engine error as Loki's HTTP error writer puts it on the wire; nil for any other answer.
	HTTP *HTTPAnswer `json:"http,omitempty"`
}

// HTTPAnswer is an answer as written over HTTP: the status, the Content-Type and every byte of the body.
type HTTPAnswer struct {
	Status      int    `json:"status"`
	ContentType string `json:"content_type"`
	Body        string `json:"body"`
}

func main() {
	in := flag.String("in", "", "inputs, one data set per line")
	out := flag.String("out", "", "output file, one answer per request")
	flag.Parse()
	if err := run(*in, *out); err != nil {
		fmt.Fprintln(os.Stderr, "engine:", err)
		os.Exit(1)
	}
}

func run(in, out string) error {
	src, err := os.Open(in)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }() // read only: a close error loses nothing
	dst, err := os.Create(out)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(dst)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	sc := bufio.NewScanner(src)
	sc.Buffer(make([]byte, 1<<20), 1<<28)
	for sc.Scan() {
		var input Input
		if err := json.Unmarshal(sc.Bytes(), &input); err != nil {
			return err
		}
		if input.IngestNames {
			if err := ingestNames(input.Streams); err != nil {
				return err
			}
		}
		q := newQuerier(input.Streams)
		lim := limits{maxSeries: input.MaxSeries}
		for _, r := range input.Requests {
			if err := enc.Encode(answer(q, lim, r)); err != nil {
				return err
			}
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return dst.Close()
}

// limits are the engine's per-tenant limits: none that a test data set reaches, unless it sets its series limit.
type limits struct{ maxSeries int }

func (l limits) MaxQuerySeries(context.Context, string) int {
	if l.maxSeries > 0 {
		return l.maxSeries
	}
	return 1 << 30
}
func (limits) MaxQueryRange(context.Context, string) time.Duration               { return 0 }
func (limits) QueryTimeout(context.Context, string) time.Duration                { return time.Hour }
func (limits) BlockedQueries(context.Context, string) []*validation.BlockedQuery { return nil }
func (limits) EnableMultiVariantQueries(string) bool                             { return false }
func (limits) MaxScanTaskParallelism(string) int                                 { return 1 }
func (limits) DebugEngineTasks(string) bool                                      { return false }
func (limits) DebugEngineStreams(string) bool                                    { return false }

// answer runs one request. A panic of Loki's code is an error answer.
func answer(q *querier, lim limits, r Request) (a Answer) {
	a.ID = r.ID
	defer func() {
		if p := recover(); p != nil {
			a = Answer{ID: r.ID, Status: -1, Error: fmt.Sprintf("panic: %v", p)}
		}
	}()
	path := "/loki/api/v1/query_range"
	if r.Instant {
		path = "/loki/api/v1/query"
	}
	httpReq := httptest.NewRequest(http.MethodGet, path+"?"+r.Form, nil)
	if r.QueryTags != "" {
		httpReq.Header.Set("X-Query-Tags", r.QueryTags)
	}
	if r.EncodingFlags != "" {
		httpReq.Header.Set(httpreq.LokiEncodingFlagsHeader, r.EncodingFlags)
	}
	if err := httpReq.ParseForm(); err != nil {
		return badRequest(a, err)
	}
	var params logql.LiteralParams
	var err error
	if r.Instant {
		var iq *loghttp.InstantQuery
		if iq, err = loghttp.ParseInstantQuery(httpReq); err != nil {
			return badRequest(a, err)
		}
		params, err = logql.NewLiteralParams(iq.Query, iq.Ts, iq.Ts, 0, 0, iq.Direction, iq.Limit, nil, nil)
	} else {
		var rq *loghttp.RangeQuery
		if rq, err = loghttp.ParseRangeQuery(httpReq); err != nil {
			return badRequest(a, err)
		}
		start, end := rq.Start, rq.End
		// A query frontend with align_queries_with_step moves both bounds down to a multiple of the step, in
		// milliseconds.
		if stepMs := rq.Step.Milliseconds(); stepMs > 0 && !r.Unaligned {
			start = time.UnixMilli(start.UnixMilli() / stepMs * stepMs)
			end = time.UnixMilli(end.UnixMilli() / stepMs * stepMs)
		}
		params, err = logql.NewLiteralParams(rq.Query, start, end, rq.Step, rq.Interval, rq.Direction, rq.Limit, nil, nil)
	}
	if err != nil {
		return errAnswer(a, err)
	}
	engine := logql.NewEngine(logql.EngineOpts{}, q, lim, log.NewNopLogger())
	ctx := user.InjectOrgID(context.Background(), "fake")
	if tags := httpreq.ExtractQueryTagsFromHTTP(httpReq); tags != "" {
		ctx = httpreq.InjectQueryTags(ctx, tags)
	}
	flags := httpreq.ExtractEncodingFlags(httpReq)
	ctx = httpreq.AddEncodingFlagsToContext(ctx, flags)
	res, err := engine.Query(params).Exec(ctx)
	if err != nil {
		return errAnswer(a, err)
	}
	var b bytes.Buffer
	if err := marshal.WriteQueryResponseJSON(res.Data, res.Warnings, stats.Result{}, &b, flags); err != nil {
		return errAnswer(a, err)
	}
	// The answer keeps the result and the warnings; the statistics of an in-memory run say nothing.
	var resp struct {
		Status   string   `json:"status"`
		Warnings []string `json:"warnings,omitempty"`
		Data     struct {
			ResultType    string          `json:"resultType"`
			EncodingFlags []string        `json:"encodingFlags,omitempty"`
			Result        json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(b.Bytes(), &resp); err != nil {
		return errAnswer(a, err)
	}
	body, err := json.Marshal(resp)
	if err != nil {
		return errAnswer(a, err)
	}
	a.Status = http.StatusOK
	a.Body = body
	return a
}

// badRequest is the answer to a request Loki's HTTP parameter parser rejects: the query frontend answers it 400
// with the parser's text before any query runs. The frontend's request decoder hands the parser's error up as a
// 400 HTTP-over-gRPC error, which its handler writes with Loki's HTTP error writer: HTTP keeps that answer as it goes
// on the wire.
func badRequest(a Answer, err error) Answer {
	a.Status = http.StatusBadRequest
	a.Error = err.Error()
	w := httptest.NewRecorder()
	server.WriteError(httpgrpc.Errorf(http.StatusBadRequest, "%s", err.Error()), w)
	a.HTTP = &HTTPAnswer{Status: w.Code, ContentType: w.Header().Get("Content-Type"), Body: w.Body.String()}
	return a
}

// errAnswer is the answer to an error of the engine: Loki's client status and text for it.
func errAnswer(a Answer, err error) Answer {
	status, clientErr := server.ClientHTTPStatusAndError(err)
	a.Status = status
	if clientErr != nil {
		a.Error = clientErr.Error()
	} else {
		a.Error = err.Error()
	}
	w := httptest.NewRecorder()
	server.WriteError(err, w)
	a.HTTP = &HTTPAnswer{Status: w.Code, ContentType: w.Header().Get("Content-Type"), Body: w.Body.String()}
	return a
}

// querier is an in-memory logql.Querier over a data set's streams.
type querier struct {
	streams []stream
}

type stream struct {
	labels  labels.Labels
	hash    uint64
	entries []Entry
}

// ingestNames renames the structured metadata names of every entry as a push to Loki stores them.
func ingestNames(in []Stream) error {
	namer := otlptranslator.LabelNamer{}
	for _, s := range in {
		for i, e := range s.Entries {
			if len(e.Metadata) == 0 {
				continue
			}
			renamed := make(map[string]string, len(e.Metadata))
			for name, value := range e.Metadata {
				n, err := namer.Build(name)
				if err != nil {
					return fmt.Errorf("push refused: %w", err)
				}
				renamed[n] = value
			}
			s.Entries[i].Metadata = renamed
		}
	}
	return nil
}

func newQuerier(in []Stream) *querier {
	q := &querier{}
	for _, s := range in {
		entries := append([]Entry(nil), s.Entries...)
		sort.SliceStable(entries, func(i, j int) bool { return entries[i].TS < entries[j].TS })
		ls := labels.FromMap(s.Labels)
		q.streams = append(q.streams, stream{labels: ls, hash: ls.Hash(), entries: entries})
	}
	return q
}

// SelectLogs runs the query's own pipeline (LogSelector, Pipeline, ForStream, ProcessString) over every entry of
// each selected stream in [start, end) (the store's bounds for a log query), as a chunk's entry iterator does: an
// entry carries its structured metadata and parsed labels, its stream the labels the pipeline gives it. The engine
// orders, limits and, with categorize-labels, categorizes the entries.
func (q *querier) SelectLogs(_ context.Context, p logql.SelectLogParams) (iter.EntryIterator, error) {
	expr, err := p.LogSelector()
	if err != nil {
		return nil, err
	}
	pipeline, err := expr.Pipeline()
	if err != nil {
		return nil, err
	}
	from, through := p.Start.UnixNano(), p.End.UnixNano()
	var its []iter.EntryIterator
	for _, s := range q.streams {
		if !selects(expr.Matchers(), s.labels) {
			continue
		}
		sp := pipeline.ForStream(s.labels)
		byLabels := map[string]*logproto.Stream{}
		var order []string
		for _, e := range s.entries {
			if e.TS < from || e.TS >= through {
				continue
			}
			metadata := labels.EmptyLabels()
			if len(e.Metadata) > 0 {
				metadata = labels.FromMap(e.Metadata)
			}
			line, lbs, ok := sp.ProcessString(e.TS, e.Line, metadata)
			if !ok {
				continue
			}
			key := lbs.String()
			st := byLabels[key]
			if st == nil {
				st = &logproto.Stream{Labels: key, Hash: lbs.Hash()}
				byLabels[key] = st
				order = append(order, key)
			}
			st.Entries = append(st.Entries, logproto.Entry{
				Timestamp:          time.Unix(0, e.TS),
				Line:               line,
				StructuredMetadata: logproto.FromLabelsToLabelAdapters(lbs.StructuredMetadata()),
				Parsed:             logproto.FromLabelsToLabelAdapters(lbs.Parsed()),
			})
		}
		for _, k := range order {
			st := byLabels[k]
			if p.Direction == logproto.BACKWARD {
				slices.Reverse(st.Entries)
			}
			its = append(its, iter.NewStreamIterator(*st))
		}
	}
	return iter.NewSortEntryIterator(its, p.Direction), nil
}

// SelectSamples extracts the samples of every selected stream's entries in [start, end] with the query's sample
// extractors; each series is the labels the extractor gives a sample, its samples in time order.
func (q *querier) SelectSamples(_ context.Context, p logql.SelectSampleParams) (iter.SampleIterator, error) {
	expr, err := p.Expr()
	if err != nil {
		return nil, err
	}
	sel, err := expr.Selector()
	if err != nil {
		return nil, err
	}
	extractors, err := expr.Extractors()
	if err != nil {
		return nil, err
	}
	from, through := p.Start.UnixNano(), p.End.UnixNano()
	bySeries := map[string]*logproto.Series{}
	var order []string
	for si, s := range q.streams {
		if !selects(sel.Matchers(), s.labels) {
			continue
		}
		for _, ex := range extractors {
			sx := ex.ForStream(s.labels)
			for ei, e := range s.entries {
				if e.TS < from || e.TS > through {
					continue
				}
				metadata := labels.EmptyLabels()
				if len(e.Metadata) > 0 {
					metadata = labels.FromMap(e.Metadata)
				}
				samples, ok := sx.ProcessString(e.TS, e.Line, metadata)
				if !ok {
					continue
				}
				for _, smp := range samples {
					key := smp.Labels.String()
					sr := bySeries[key]
					if sr == nil {
						sr = &logproto.Series{Labels: key, StreamHash: s.hash}
						bySeries[key] = sr
						order = append(order, key)
					}
					sr.Samples = append(sr.Samples, logproto.Sample{Timestamp: e.TS, Value: smp.Value, Hash: uint64(si)<<32 | uint64(ei+1)})
				}
			}
		}
	}
	series := make([]logproto.Series, 0, len(order))
	for _, k := range order {
		sr := bySeries[k]
		sort.SliceStable(sr.Samples, func(i, j int) bool { return sr.Samples[i].Timestamp < sr.Samples[j].Timestamp })
		series = append(series, *sr)
	}
	return iter.NewMultiSeriesIterator(series), nil
}

func selects(ms []*labels.Matcher, ls labels.Labels) bool {
	for _, m := range ms {
		if !m.Matches(ls.Get(m.Name)) {
			return false
		}
	}
	return true
}
