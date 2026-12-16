package lower

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus/plancorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// rootMergeProfile is a profile whose handlers answer a range function at the root over a parser's unwrapped label from
// the bucket merge, with the proxy's built-in stats slots and series limit.
var rootMergeProfile = Profile{RootMerge: true, StatsSlots: 6, SeriesLimit: 1000}

// The route rule decides the bucket merge of a range function at the root over an unwrapped label after a json or
// logfmt parser of every key on a profile whose handlers run it (Profile RootMerge), for the requests the merge reads in
// one stats read: an instant request, a range equal to the step or longer. Every other shape, profile and request keeps
// a delegation of its own.
//
// conformance: architecture-syntax-package-layering
func TestRouteDecidesTheRootMerge(t *testing.T) {
	hour := time.Hour
	for _, c := range []struct {
		q           string
		prof        *Profile
		req         RouteRequest
		window      Window
		bucket      time.Duration
		offset      time.Duration
		extremeText bool
		seriesCount bool
		construct   string
	}{
		{q: `avg_over_time({app="a"} | json | unwrap n [5m])`, req: RouteRequest{Instant: true}, window: WindowInstant, seriesCount: true},
		{q: `max_over_time({app="a"} | logfmt | unwrap n [5m])`, req: RouteRequest{Step: 5 * time.Minute, Span: hour}, window: WindowTumbling, bucket: 5 * time.Minute, extremeText: true, seriesCount: true},
		{q: `min_over_time({app="a"} |= "x" | json | __error__="" | unwrap n [5m])`, req: RouteRequest{Step: time.Minute, Span: hour}, window: WindowBuckets, bucket: time.Minute, extremeText: true, seriesCount: true},
		{q: `first_over_time({app="a"} | logfmt | unwrap n [5m] offset 2m)`, req: RouteRequest{Instant: true, End: routeTestEnd}, window: WindowInstant, offset: 2 * time.Minute, extremeText: true, seriesCount: true},
		{q: `last_over_time({app="a"} | json | unwrap n [5m])`, req: RouteRequest{Step: 2 * time.Minute, Span: hour}, window: WindowBuckets, bucket: time.Minute, extremeText: true, seriesCount: true},
		// __error__="" after the unwrap drops the samples the conversion rejects: the merge reads the same requests
		{q: `avg_over_time({app="a"} | json | unwrap n | __error__="" [5m])`, req: RouteRequest{Instant: true}, window: WindowInstant, seriesCount: true},
		{q: `min_over_time({app="a"} | json | unwrap n | __error__="" [5m] offset 2m)`, req: RouteRequest{Step: time.Minute, Span: hour, End: routeTestEnd}, window: WindowBuckets, bucket: time.Minute, offset: 2 * time.Minute, extremeText: true, seriesCount: true},
		{q: `max_over_time({app="a"} | logfmt | __error__="" | unwrap n | __error__="" | __error__="" [5m])`, req: RouteRequest{Step: 5 * time.Minute, Span: hour}, window: WindowTumbling, bucket: 5 * time.Minute, extremeText: true, seriesCount: true},
		{q: `avg_over_time({app="a"} | json | unwrap n | __error__="" [5m])`, req: RouteRequest{Step: 15 * time.Minute, Span: hour}, construct: "RangeAgg route root window"},
		// a conversion reads the value as a number: no text to keep
		{q: `stddev_over_time({app="a"} | json | unwrap duration_seconds(n) [5m])`, req: RouteRequest{Instant: true}, window: WindowInstant, seriesCount: true},
		{q: `max_over_time({app="a"} | json | unwrap bytes(n) [5m])`, req: RouteRequest{Instant: true}, window: WindowInstant, seriesCount: true},
		// no series count without a series limit, nor from the limit the merge's first count does not read
		{q: `avg_over_time({app="a"} | json | unwrap n [5m])`, prof: &Profile{RootMerge: true, StatsSlots: 6}, req: RouteRequest{Instant: true}, window: WindowInstant},
		{q: `avg_over_time({app="a"} | json | unwrap n [5m])`, prof: &Profile{RootMerge: true, StatsSlots: 6, SeriesLimit: 10_000}, req: RouteRequest{Instant: true}, window: WindowInstant},
		// a long grid with fewer than two stats slots is one read
		{q: `avg_over_time({app="a"} | json | unwrap n [30s])`, prof: &Profile{RootMerge: true, StatsSlots: 1, SeriesLimit: 1000}, req: RouteRequest{Step: 6 * time.Second, Span: hour}, window: WindowBuckets, bucket: 6 * time.Second, seriesCount: true},
		// the requests the merge does not read in one stats read
		{q: `avg_over_time({app="a"} | json | unwrap n [5m])`, req: RouteRequest{Step: 15 * time.Minute, Span: hour}, construct: "RangeAgg route root window"},
		{q: `avg_over_time({app="a"} | json | unwrap n [30s])`, req: RouteRequest{Step: 6 * time.Second, Span: hour}, construct: "RangeAgg route root parts"},
		{q: `avg_over_time({app="a"} | json | unwrap n [5m])`, req: RouteRequest{Step: time.Minute, Span: 24 * hour}, construct: "RangeAgg route root parts"},
		{q: `avg_over_time({app="a"} | json | unwrap n [3h])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route root raw race"},
		{q: `avg_over_time({app="a"} | json | unwrap n [1001ms])`, req: RouteRequest{Step: time.Second, Span: hour}, construct: "RangeAgg route no bucket grid"},
		{q: `avg_over_time({app="a"} | json | unwrap n [5m])`, req: RouteRequest{Span: hour}, construct: "RangeAgg route step"},
		// the shapes the merge does not answer, or not as a query of their own
		{q: `avg_over_time({app="a"} | json | unwrap n [5m])`, prof: &Profile{}, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | unwrap n | __error__!="" [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | unwrap n | __error__=~"" [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | unwrap n | __error__="SampleExtractionErr" [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | unwrap n | __error__="" or __error__="x" [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | unwrap n | __error__="" | k="a" [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | unwrap n | __error_details__="" [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | k!="z" | unwrap n [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | __error__="" or k="z" | unwrap n [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json n | unwrap n [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | drop k | unwrap n [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | unwrap n [5m]) by (k)`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `sum_over_time({app="a"} | json | unwrap n [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `stdvar_over_time({app="a"} | json | unwrap n [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap stdvar"},
		{q: `quantile_over_time(0.5, {app="a"} | json | unwrap n [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap quantile"},
		{q: `max_over_time({app="a"} | logfmt | unwrap n [5m]) * 2`, req: RouteRequest{Instant: true}, construct: "BinOp operand RangeAgg route unwrap pipeline"},
		{q: `topk(2, avg_over_time({app="a"} | json | unwrap n [5m]))`, req: RouteRequest{Instant: true}, construct: "Rank operand RangeAgg route unwrap pipeline"},
		{q: `label_replace(min_over_time({app="a"} | json | unwrap n [5m]), "x", "$1", "app", "(.*)")`, req: RouteRequest{Instant: true}, construct: "LabelReplace operand RangeAgg route unwrap pipeline"},
	} {
		t.Run(c.q, func(t *testing.T) {
			prof := rootMergeProfile
			if c.prof != nil {
				prof = *c.prof
			}
			if c.req.End.IsZero() {
				c.req.End = routeTestEnd
			}
			p := planOf(t, c.q)
			q, err := RouteQuery(p, prof, c.req)
			if c.construct != "" {
				var nl *NotLoweredError
				if !errors.As(err, &nl) || nl.Construct != c.construct {
					t.Fatalf("RouteQuery = %+v, %v; want a delegation named %q", q.Operands(), err, c.construct)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			r := q.Operands()[0]
			if !r.RootMerge || r.Window != c.window || r.Bucket != c.bucket || r.Offset != c.offset || r.ExtremeText != c.extremeText || r.SeriesCount != c.seriesCount || !r.LevelProbe || !r.Counted || r.Identity {
				t.Fatalf("Route = rootMerge %v window %d bucket %v offset %v extremeText %v seriesCount %v probe %v counted %v identity %v", r.RootMerge, r.Window, r.Bucket, r.Offset, r.ExtremeText, r.SeriesCount, r.LevelProbe, r.Counted, r.Identity)
			}
			// The text is the lowering's root identity: the canonical value of the series, before the unwrap gate.
			op, err := Plan(p, Profile{RootIdentity: true})
			if err != nil {
				t.Fatal(err)
			}
			if text := op.(physical.VLQuery).Text; text != r.Text || !strings.Contains(r.Text, "__lvp_sid") {
				t.Fatalf("route text %q\nroot identity %q", r.Text, text)
			}
		})
	}
}

// Every corpus row the rule routes through the bucket merge on some request is a range function at the root the proxy
// reads as the root identity (RootDynamicUnwrapIdentity), and on a profile without the merge the rule keeps its
// delegation.
//
// conformance: architecture-syntax-package-layering
func TestRouteRootMergeIsTheRootIdentity(t *testing.T) {
	qs, err := plancorpus.Queries("../../..")
	if err != nil {
		t.Fatal(err)
	}
	merged := 0
	for _, q := range qs {
		p := routePlan(q)
		if p == nil {
			continue
		}
		for _, req := range []RouteRequest{{Instant: true, End: routeTestEnd}, {Step: 5 * time.Minute, Span: time.Hour, End: routeTestEnd}} {
			r, err := Route(p, rootMergeProfile, req)
			if err != nil || !r.RootMerge {
				continue
			}
			merged++
			if !RootDynamicUnwrapIdentity(p) {
				t.Fatalf("%q: merged, but not the root identity", q)
			}
			if r, err := Route(p, Profile{}, req); err == nil || r.RootMerge {
				t.Fatalf("%q: routed through the merge on a profile without it: %+v", q, r)
			}
		}
	}
	if merged == 0 {
		t.Fatal("no corpus row merged")
	}
}
