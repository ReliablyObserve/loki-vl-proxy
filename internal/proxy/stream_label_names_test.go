package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// streamNamesStream is one stream whose labels have names Loki keeps as written (a__b, a_, __x, _x), beside names a
// stream label cannot carry in Loki (a.b, a-b), which are renamed as before.
const streamNamesStream = `{a__b="v1",a_="v2",__x="v3",_x="v4",a.b="v5",a-b="v6",app="shop"}`

// streamNamesLoki is the names Loki answers streamNamesStream's labels under.
var streamNamesLoki = []string{"__x", "_x", "a_", "a__b", "a_b", "app", "service_name"}

// streamNamesBackend answers the VictoriaLogs calls the endpoints under test make with streamNamesStream's data.
func streamNamesBackend(t *testing.T) *httptest.Server {
	t.Helper()
	rows := func(n int) string {
		var b strings.Builder
		for i := 0; i < n; i++ {
			row, _ := json.Marshal(map[string]string{
				"_time": fmt.Sprintf("2026-12-17T10:00:0%d.000000000Z", i), "_msg": fmt.Sprintf("line %d", i),
				"_stream": streamNamesStream, "_stream_id": "0000000000000000aaaaaaaaaaaaaaaa",
			})
			b.Write(row)
			b.WriteByte('\n')
		}
		return b.String()
	}
	names := `{"values":[{"value":"a__b","hits":3},{"value":"a_","hits":3},{"value":"__x","hits":3},{"value":"_x","hits":3},{"value":"a.b","hits":3},{"value":"a-b","hits":3},{"value":"app","hits":3}]}`
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.URL.Path {
		case "/select/logsql/stream_field_names", "/select/logsql/field_names":
			_, _ = w.Write([]byte(names))
		case "/select/logsql/stream_field_values", "/select/logsql/field_values":
			_, _ = w.Write([]byte(`{"values":[{"value":"v1","hits":3}]}`))
		case "/select/logsql/streams":
			v, _ := json.Marshal(streamNamesStream)
			_, _ = fmt.Fprintf(w, `{"values":[{"value":%s,"hits":3}]}`, v)
		case "/select/logsql/query":
			if strings.Contains(r.Form.Get("query"), "uniq by (_stream)") {
				v, _ := json.Marshal(streamNamesStream)
				_, _ = fmt.Fprintf(w, "{\"_stream\":%s}\n", v)
				return
			}
			_, _ = w.Write([]byte(rows(2)))
		case "/select/logsql/stats_query_range", "/select/logsql/stats_query":
			metric := map[string]string{"_stream": streamNamesStream}
			if q := r.Form.Get("query"); strings.Contains(q, "| stats by (") {
				// A grouping by named fields: the stats answer names each field as the query does.
				list := q[strings.LastIndex(q, "| stats by (")+len("| stats by ("):]
				list = list[:strings.Index(list, ")")]
				if !strings.Contains(list, "_stream") {
					metric = map[string]string{}
				}
				for _, f := range strings.Split(list, ",") {
					if f = strings.TrimSpace(f); f != "_stream" {
						metric[f] = "g-" + f
					}
				}
			}
			m, _ := json.Marshal(metric)
			_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":%s,"values":[[1790935200,"3"],[1790935260,"2"]]}]}}`, m)
		case "/select/logsql/hits":
			v, _ := json.Marshal(streamNamesStream)
			_, _ = fmt.Fprintf(w, `{"hits":[{"fields":{"_stream":%s},"timestamps":["2026-12-17T10:00:00Z"],"values":[3],"total":3}]}`, v)
		default:
			http.NotFound(w, r)
		}
	}))
}

func newStreamNamesProxy(t *testing.T, backend string) *Proxy {
	t.Helper()
	p, err := New(Config{
		BackendURL:        backend,
		Cache:             cache.New(60*time.Second, 1000),
		LogLevel:          "error",
		LabelStyle:        LabelStyleUnderscores,
		MetadataFieldMode: MetadataFieldModeTranslated,
	})
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

func streamNamesKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// A stream label keeps the name it was pushed with in every answer that lists a stream's labels: Loki renames
// structured metadata names at ingest and none of a stream label's (semantics/stream-label-names-renamed).
//
// conformance: semantics/stream-label-names-renamed, loki_api_v1_series, loki_api_v1_labels, loki_api_v1_query_range
func TestStreamLabelNamesAreKeptAsWritten(t *testing.T) {
	vl := streamNamesBackend(t)
	defer vl.Close()
	p := newStreamNamesProxy(t, vl.URL)
	win := "start=1790935000000000000&end=1790935400000000000"
	hdr := map[string]string{"X-Scope-OrgID": "0"}

	t.Run("series", func(t *testing.T) {
		w := doCompatProxyRequest(p, "/loki/api/v1/series?"+win+"&"+url.Values{"match[]": {`{app="shop"}`}}.Encode(), hdr)
		var got struct {
			Data []map[string]string `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.Data) != 1 {
			t.Fatalf("series answer %s: %v", w.Body, err)
		}
		if keys := streamNamesKeys(got.Data[0]); strings.Join(keys, ",") != strings.Join(streamNamesLoki, ",") {
			t.Fatalf("series label names %v, want %v", keys, streamNamesLoki)
		}
	})

	t.Run("labels", func(t *testing.T) {
		w := doCompatProxyRequest(p, "/loki/api/v1/labels?"+win, hdr)
		var got struct {
			Data []string `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatalf("labels answer %s: %v", w.Body, err)
		}
		for _, want := range []string{"a__b", "a_", "__x", "_x", "a_b", "app"} {
			if !contains(got.Data, want) {
				t.Errorf("labels %v lack %q", got.Data, want)
			}
		}
		for _, bad := range []string{"a.b", "a-b"} {
			if contains(got.Data, bad) {
				t.Errorf("labels %v hold the unrenamed %q", got.Data, bad)
			}
		}
	})

	t.Run("log lines", func(t *testing.T) {
		w := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+win+"&"+url.Values{"query": {`{app="shop"}`}, "limit": {"10"}}.Encode(), hdr)
		var got struct {
			Data struct {
				Result []struct {
					Stream map[string]string `json:"stream"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.Data.Result) == 0 {
			t.Fatalf("query_range answer %s: %v", w.Body, err)
		}
		for _, r := range got.Data.Result {
			for _, want := range []string{"a__b", "a_", "__x", "_x", "a_b"} {
				if _, ok := r.Stream[want]; !ok {
					t.Errorf("stream %v lacks %q", streamNamesKeys(r.Stream), want)
				}
			}
		}
	})

	t.Run("label values", func(t *testing.T) {
		// `a__b` is a stream label here: Loki lists its values under that name; `a_b` is no label of this stream.
		w := doCompatProxyRequest(p, "/loki/api/v1/label/a__b/values?"+win, hdr)
		var got struct {
			Data []string `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || !contains(got.Data, "v1") {
			t.Fatalf("values of a__b: %s: %v", w.Body, err)
		}
	})

	t.Run("volume", func(t *testing.T) {
		// Loki's volume series carry the labels the selector names.
		w := doCompatProxyRequest(p, "/loki/api/v1/index/volume?"+win+"&"+url.Values{"query": {`{a__b="v1", a_="v2", __x="v3"}`}}.Encode(), hdr)
		var got struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.Data.Result) == 0 {
			t.Fatalf("volume answer %s: %v", w.Body, err)
		}
		for _, want := range []string{"a__b", "a_", "__x"} {
			if _, ok := got.Data.Result[0].Metric[want]; !ok {
				t.Errorf("volume series %v lacks %q", streamNamesKeys(got.Data.Result[0].Metric), want)
			}
		}
	})

	t.Run("tail entry", func(t *testing.T) {
		entry, ok := p.indexLabelTailEntry(p.labelsFor(aliasScopeContext(t, p, "0")), map[string]interface{}{
			"_time": "2026-12-17T10:00:00Z", "_msg": "line", "_stream": streamNamesStream,
		}, nil)
		if !ok {
			t.Fatal("no tail entry")
		}
		for _, want := range []string{"a__b", "a_", "__x", "_x", "a_b"} {
			if _, found := entry.stream[want]; !found {
				t.Errorf("tail entry %v lacks %q", streamNamesKeys(entry.stream), want)
			}
		}
	})

	t.Run("detected labels", func(t *testing.T) {
		w := doCompatProxyRequest(p, "/loki/api/v1/detected_labels?"+win+"&"+url.Values{"query": {`{app="shop"}`}}.Encode(), hdr)
		var got struct {
			DetectedLabels []struct {
				Label string `json:"label"`
			} `json:"detectedLabels"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.DetectedLabels) == 0 {
			t.Fatalf("detected_labels answer %s: %v", w.Body, err)
		}
		var names []string
		for _, d := range got.DetectedLabels {
			names = append(names, d.Label)
		}
		for _, want := range []string{"a__b", "a_"} {
			if !contains(names, want) {
				t.Errorf("detected labels %v lack %q", names, want)
			}
		}
	})

	t.Run("metric series by stream", func(t *testing.T) {
		w := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+win+"&"+url.Values{"query": {`count_over_time({app="shop"}[1m])`}, "step": {"60"}}.Encode(), hdr)
		var got struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.Data.Result) == 0 {
			t.Fatalf("metric answer %s: %v", w.Body, err)
		}
		for _, want := range []string{"a__b", "a_", "__x", "_x", "a_b"} {
			if _, ok := got.Data.Result[0].Metric[want]; !ok {
				t.Errorf("series %v lacks %q", streamNamesKeys(got.Data.Result[0].Metric), want)
			}
		}
	})
}

// A grouping names the label as the query spells it: a stream label `a__b` is `a__b` in the series, `a_` is `a_`, and a
// name Loki has no label of (`a_b`, which is not the stream label `a__b`) is read as written, not as that stream label.
//
// conformance: semantics/stream-label-names-renamed, loki_api_v1_query_range
func TestStreamLabelNamesGroupedMetricsAreKeptAsWritten(t *testing.T) {
	vl := streamNamesBackend(t)
	defer vl.Close()
	p := newStreamNamesProxy(t, vl.URL)
	hdr := map[string]string{"X-Scope-OrgID": "0"}
	// The listings a Grafana session makes first teach the scope its stream fields and the fields it holds.
	win := "start=1790935000000000000&end=1790935400000000000"
	doCompatProxyRequest(p, "/loki/api/v1/labels?"+win, hdr)
	p.labelsFor(aliasScopeContext(t, p, "0")).LearnFieldAliases([]string{"a__b", "a_", "__x", "_x", "a.b", "app"})

	metricKeys := func(query string) []string {
		w := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+win+"&step=60&"+url.Values{"query": {query}}.Encode(), hdr)
		var got struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.Data.Result) == 0 {
			t.Fatalf("%s: answer %d %s: %v", query, w.Code, w.Body, err)
		}
		return streamNamesKeys(got.Data.Result[0].Metric)
	}
	if got := metricKeys(`sum by (a__b, a_, __x) (count_over_time({app="shop"}[1m]))`); strings.Join(got, ",") != "__x,a_,a__b" {
		t.Errorf("grouped by the stream labels: series names %v, want __x, a_, a__b as written", got)
	}
	if got := metricKeys(`sum by (a_b) (count_over_time({app="shop"}[1m]))`); strings.Join(got, ",") != "a_b" {
		t.Errorf("grouped by a_b: series names %v", got)
	}
	// The stream field a__b taught no alias: a filter or grouping on a_b reads the field a_b, as Loki reads its label.
	if got := p.labelsFor(aliasScopeContext(t, p, "0")).ToVL("a_b"); got != "a_b" {
		t.Errorf("a_b reads the field %q, want a_b: a__b is the stream label's own name", got)
	}
}

// A stream field that Loki keeps as written teaches no alias, whichever listing reaches the scope first: a listing of
// every field holds `a__b` too, and `a_b` is not a Loki label of the stream label `a__b`. The names are kept per
// tenant, inside the store's budgets, and given back with the scope.
//
// conformance: semantics/stream-label-names-renamed, semantics/learned-aliases-per-tenant
func TestStreamKeptFieldsTeachNoAlias(t *testing.T) {
	fields := []string{"a__b", "a.b", "app"}
	for _, order := range []string{"fields-first", "stream-first"} {
		t.Run(order, func(t *testing.T) {
			base := newBoundedAliasTranslator(4, 2, 8, 16)
			a, b := base.forAliasScope(aliasKeyOf(1)), base.forAliasScope(aliasKeyOf(2))
			if order == "fields-first" {
				a.LearnFieldAliases(fields)
			}
			a.LearnStreamFieldAliases([]string{"a__b", "a.b"})
			if order == "stream-first" {
				a.LearnFieldAliases(fields)
			}
			if got := base.forAliasScope(aliasKeyOf(1)).ToVL("a_b"); got == "a__b" {
				t.Errorf("a_b reads the stream field a__b, which Loki answers as a__b")
			}
			// Another tenant listing a stored field a__b learns the alias a stored field has.
			b.LearnFieldAliases([]string{"a__b"})
			if got := base.forAliasScope(aliasKeyOf(2)).ToVL("a_b"); got != "a__b" {
				t.Errorf("tenant b reads a_b as %q: a stored a__b is a_b to Loki", got)
			}
			checkAliasStoreInvariants(t, base.learnedScopes)
		})
	}
	// A scope at its budget learns no more names, kept ones included, and the counts stay exact.
	base := newBoundedAliasTranslator(2, 1, 2, 4)
	sc := base.forAliasScope(aliasKeyOf(1))
	sc.LearnStreamFieldAliases([]string{"a__b", "c__d", "e__f", "g.h"})
	checkAliasStoreInvariants(t, base.learnedScopes)
	if got := aliasEntries(base.learnedScopes); got > 2 {
		t.Errorf("the tenant holds %d names past its budget of 2", got)
	}
}

// The grouping is read from the typed query, not its text: a by() inside a line filter names nothing, a stored field
// `a__b` is answered `a_b` whatever the text holds, and a without() grouping names no label.
//
// conformance: semantics/stream-label-names-renamed, loki_api_v1_query_range
func TestStreamLabelNamesGroupingIsReadFromTheTypedQuery(t *testing.T) {
	vl := streamNamesBackend(t)
	defer vl.Close()
	p := newStreamNamesProxy(t, vl.URL)
	hdr := map[string]string{"X-Scope-OrgID": "0"}
	// A tenant whose a__b is a stored field only: the listing of every field taught the alias a_b, no stream listing.
	p.labelsFor(aliasScopeContext(t, p, "0")).LearnFieldAliases([]string{"a__b"})
	win := "start=1790935000000000000&end=1790935400000000000"
	keys := func(query string) []string {
		w := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+win+"&step=60&"+url.Values{"query": {query}}.Encode(), hdr)
		var got struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.Data.Result) == 0 {
			t.Fatalf("%s: answer %d %s: %v", query, w.Code, w.Body, err)
		}
		return streamNamesKeys(got.Data.Result[0].Metric)
	}
	for _, q := range []string{
		`sum by (a_b) (count_over_time({app="shop"} |= "by (a__b)" [1m]))`,
		`sum by (a_b) (count_over_time({app="shop"} |= "x__" [1m]))`,
	} {
		if got := keys(q); strings.Join(got, ",") != "a_b" {
			t.Errorf("%s: series names %v, want a_b", q, got)
		}
	}
	if got := keys(`sum by (a__b) (count_over_time({app="shop"} |= "x" [1m]))`); strings.Join(got, ",") != "a__b" {
		t.Errorf("a grouping that spells a__b is answered %v, want a__b as written", got)
	}
}
