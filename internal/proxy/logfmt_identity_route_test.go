package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// logfmtIdentityFakeBackend answers the identity route's reads: the field listings of a window of one stream, the
// series probe with a clean canonical value per row (a timestamp key on every line), and counts the stats reads.
func logfmtIdentityFakeBackend(t *testing.T, probeRows int) (*httptest.Server, *atomic.Int64, *atomic.Int64) {
	t.Helper()
	var probes, stats atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"_msg","hits":100000},{"value":"app","hits":100000}]}`))
		case "/select/logsql/stream_field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
		case "/select/logsql/stats_query_range":
			stats.Add(1)
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		case "/select/logsql/query":
			_ = r.ParseForm()
			if !strings.Contains(r.Form.Get("query"), "| uniq by (__lvp_sid, __lvp_d)") {
				return // the level fields' presence: none
			}
			probes.Add(1)
			var b strings.Builder
			for i := 0; i < probeRows; i++ {
				fmt.Fprintf(&b, `{"__lvp_sid":"{__lvp_p_ts=\"%d\",_stream=\"{app=\\\"a\\\"}\",detected_level=\"info\"}","__lvp_d":""}`+"\n", i)
			}
			_, _ = w.Write([]byte(b.String()))
		default:
			http.NotFound(w, r)
		}
	}))
	return srv, &probes, &stats
}

// A window of a series per line answers Loki's series limit error from the series probe, before the stats read that
// would hold every series at every bucket; a window under the limit reads on, and a request that keeps a partial
// answer at the limit (Drilldown) is not probed.
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels
func TestLogfmtIdentitySeriesProbe(t *testing.T) {
	const q = `count_over_time({app="a"} | logfmt [1m])`
	run := func(t *testing.T, probeRows int, ctx context.Context) (int64, int64, error) {
		srv, probes, stats := logfmtIdentityFakeBackend(t, probeRows)
		defer srv.Close()
		p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
			LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 500})
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestProxy(p)
		plan := p.logfmtIdentityPlan(q)
		if plan == nil {
			t.Fatal("the route does not take the query")
		}
		spec, ok := p.bareParserMetricSpec(p.labelsFor(ctx), q)
		if !ok {
			t.Fatal("no spec")
		}
		end := time.Unix(1_800_000_000, 0)
		spec, ok = resolveBareParserMetricRangeWindow(spec, fmt.Sprint(end.Add(-time.Hour).Unix()), fmt.Sprint(end.Unix()), "60")
		if !ok {
			t.Fatal("unresolved window")
		}
		_, served, err := p.fetchLogfmtIdentityBuckets(ctx, plan, spec, end.Add(-time.Hour).UnixNano(), end.UnixNano(), int64(time.Minute))
		if !served {
			t.Fatal("the route did not serve the window")
		}
		return probes.Load(), stats.Load(), err
	}
	t.Run("over the limit", func(t *testing.T) {
		probes, stats, err := run(t, 1002, context.Background())
		if err == nil || !strings.Contains(err.Error(), "maximum number of series (500) reached") || probes != 1 || stats != 0 {
			t.Fatalf("err %v, %d probes, %d stats reads", err, probes, stats)
		}
	})
	t.Run("under the limit", func(t *testing.T) {
		probes, stats, err := run(t, 400, context.Background())
		if err != nil || probes != 1 || stats != 1 {
			t.Fatalf("err %v, %d probes, %d stats reads", err, probes, stats)
		}
	})
	t.Run("partial answer kept", func(t *testing.T) {
		probes, stats, err := run(t, 1002, context.WithValue(context.Background(), seriesLimitScopeKey{}, &seriesLimitScope{drilldown: true}))
		if err != nil || probes != 0 || stats != 1 {
			t.Fatalf("err %v, %d probes, %d stats reads", err, probes, stats)
		}
	})
}

// The filter of a marked canonical value fits the read's room as rendered (quotes escaped); a value too long for it is
// read by a prefix cut at a character, and the read keeps only the rows of the values it names.
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels
func TestLogfmtIdentityGroupTerm(t *testing.T) {
	short := `{__lvp_p_a="1",_stream="{app=\"a\"}"}`
	if term := logfmtIdentityGroupTerm(short, 1000); term.Op != logsql.FieldOpExact || term.Value != short {
		t.Fatalf("short value: %+v", term)
	}
	long := `{__lvp_p_msg="` + strings.Repeat(`é"x`, 5000) + `",_stream="{app=\"a\"}"}`
	term := logfmtIdentityGroupTerm(long, 1000)
	if term.Op != logsql.FieldOpExactPrefix || !strings.HasPrefix(long, term.Value) || term.Value == "" {
		t.Fatalf("long value: op %v, %d bytes", term.Op, len(term.Value))
	}
	if n := len(term.String()); n > 500 {
		t.Fatalf("prefix filter of %d bytes past half the room", n)
	}
	if !utf8.ValidString(term.Value) {
		t.Fatal("the prefix cuts a character")
	}
	quoted := strings.Repeat(`"`, 600)
	if term := logfmtIdentityGroupTerm(quoted, 1000); term.Op != logsql.FieldOpExactPrefix || len(term.String()) > 500 {
		t.Fatalf("escaped value: op %v, %d bytes", term.Op, len(term.String()))
	}

	r := &logfmtIdentityRowRead{first: false, want: map[string]bool{"v1": true}}
	for _, c := range []struct {
		row   map[string]interface{}
		first bool
		want  bool
	}{
		{map[string]interface{}{"__lvp_sid": "v1", "__lvp_d": ""}, false, true},
		{map[string]interface{}{"__lvp_sid": "v2", "__lvp_d": ""}, false, false},
		{map[string]interface{}{"__lvp_sid": "v1", "__lvp_d": "1"}, false, false},
		{map[string]interface{}{"__lvp_sid": "v9", "__lvp_d": "1"}, true, true},
	} {
		r.first = c.first
		if got := r.counts(c.row); got != c.want {
			t.Fatalf("row %v (first %v): counts %v", c.row, c.first, got)
		}
	}
}
