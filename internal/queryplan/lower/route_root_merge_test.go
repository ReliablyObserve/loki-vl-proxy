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
		{q: `sum_over_time({app="a"} | json | unwrap n [5m])`, req: RouteRequest{Instant: true}, window: WindowInstant, seriesCount: true},
		// an extraction list of plain keys that names the unwrapped label: the merge reads the same requests, the series
		// are the stream and the listed labels
		{q: `sum_over_time({app="a"} | json n, m | unwrap n [5m])`, req: RouteRequest{Instant: true}, window: WindowInstant, seriesCount: true},
		{q: `max_over_time({app="a"} | logfmt n, m | unwrap n [5m])`, req: RouteRequest{Step: 5 * time.Minute, Span: hour}, window: WindowTumbling, bucket: 5 * time.Minute, extremeText: true, seriesCount: true},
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
		{q: `avg_over_time({app="a"} | json m | unwrap n [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | drop k | unwrap n [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | unwrap n [5m]) by (k)`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap pipeline"},
		{q: `stdvar_over_time({app="a"} | json | unwrap n [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap stdvar"},
		{q: `quantile_over_time(0.5, {app="a"} | json | unwrap n [5m])`, req: RouteRequest{Instant: true}, construct: "RangeAgg route unwrap quantile"},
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

// A binary operation hands each operand to the handlers as a query of its own, so an operand that is a range function
// at the root the merge answers takes the merge on a profile that has it, with the requests it sends alone; every
// operand the merge does not answer keeps the delegation of its own, named as the operand's, and so does an operand
// of a ranking or a label_replace (they read the translator's stats).
//
// conformance: architecture-syntax-package-layering
func TestRouteDecidesTheRootMergeOfBinaryOperands(t *testing.T) {
	hour := time.Hour
	instant := RouteRequest{Instant: true, End: routeTestEnd}
	type operand struct {
		merge   bool
		window  Window
		bucket  time.Duration
		extreme bool
	}
	for _, c := range []struct {
		q         string
		prof      *Profile
		req       RouteRequest
		operands  []operand
		construct string
	}{
		{q: `max_over_time({app="a"} | logfmt | unwrap n [5m]) * 2`, req: instant, operands: []operand{{true, WindowInstant, 0, true}}},
		{q: `2 * avg_over_time({app="a"} | json | unwrap n [5m])`, req: RouteRequest{Step: 5 * time.Minute, Span: hour, End: routeTestEnd}, operands: []operand{{true, WindowTumbling, 5 * time.Minute, false}}},
		{q: `max_over_time({app="a"} | logfmt | unwrap n [5m]) / vector(2)`, req: RouteRequest{Step: time.Minute, Span: hour, End: routeTestEnd}, operands: []operand{{true, WindowBuckets, time.Minute, true}}},
		// two operands of their own selectors
		{q: `avg_over_time({app="a"} | json | unwrap n [5m]) / min_over_time({app="b"} | logfmt | unwrap n [5m])`, req: RouteRequest{Step: time.Minute, Span: hour, End: routeTestEnd},
			operands: []operand{{true, WindowBuckets, time.Minute, false}, {true, WindowBuckets, time.Minute, true}}},
		// one operand the merge reads and one the stats read, in either order
		{q: `last_over_time({app="a"} | json | unwrap n [5m]) / sum(rate({app="b"}[5m]))`, req: instant, operands: []operand{{true, WindowInstant, 0, true}, {false, WindowInstant, 0, false}}},
		{q: `sum(rate({app="b"}[5m])) / last_over_time({app="a"} | json | unwrap n [5m])`, req: instant, operands: []operand{{false, WindowInstant, 0, false}, {true, WindowInstant, 0, true}}},
		// an operand that keeps only the samples the conversion accepts is the merge's too
		{q: `avg_over_time({app="a"} | json | unwrap n | __error__="" [5m]) * 2`, req: instant, operands: []operand{{true, WindowInstant, 0, false}}},
		// operands of one selector read one level probe: windows that differ are decided by which operand's probe is answered first
		{q: `avg_over_time({app="a"} | json | unwrap n [5m]) / avg_over_time({app="a"} | json | unwrap n [10m])`, req: RouteRequest{Step: time.Minute, Span: hour, End: routeTestEnd}, construct: "BinOp route shared level probe"},
		{q: `avg_over_time({app="a"} | json | unwrap n [5m]) / avg_over_time({app="a"} | json | unwrap n [10m])`, req: instant, operands: []operand{{true, WindowInstant, 0, false}, {true, WindowInstant, 0, false}}},
		// the requests an operand's route does not decide are the operand's delegation
		{q: `avg_over_time({app="a"} | json | unwrap n [5m]) * 2`, req: RouteRequest{Step: 15 * time.Minute, Span: hour, End: routeTestEnd}, construct: "BinOp operand RangeAgg route root window"},
		{q: `avg_over_time({app="a"} | json | unwrap n [30s]) * 2`, req: RouteRequest{Step: 6 * time.Second, Span: hour, End: routeTestEnd}, construct: "BinOp operand RangeAgg route root parts"},
		{q: `avg_over_time({app="a"} | json | unwrap n [3h]) * 2`, req: instant, construct: "BinOp operand RangeAgg route root raw race"},
		{q: `avg_over_time({app="a"} | json | unwrap n [5m]) / stdvar_over_time({app="b"} | json | unwrap n [5m])`, req: instant, construct: "BinOp operand RangeAgg route unwrap stdvar"},
		{q: `avg_over_time({app="a"} | json | unwrap n [5m]) * 2`, prof: &Profile{}, req: instant, construct: "BinOp operand RangeAgg route unwrap pipeline"},
		{q: `avg_over_time({app="a"} | json | unwrap n | __error__!="" [5m]) * 2`, req: instant, construct: "BinOp operand RangeAgg route unwrap pipeline"},
		// the operations the handlers read another way, around the merge's function
		{q: `topk(2, avg_over_time({app="a"} | json | unwrap n [5m])) * 2`, req: instant, construct: "BinOp operand Rank"},
		{q: `label_replace(avg_over_time({app="a"} | json | unwrap n [5m]), "x", "$1", "app", "(.*)") * 2`, req: instant, construct: "BinOp operand LabelReplace"},
		{q: `sum(avg_over_time({app="a"} | json | unwrap n [5m])) * 2`, req: instant, construct: "BinOp operand VectorAgg route unwrap pipeline"},
		{q: `sum without () (avg_over_time({app="a"} | json | unwrap n [5m])) * 2`, req: instant, construct: "BinOp operand VectorAgg without empty"},
		{q: `avg_over_time({app="a"} | json | unwrap n [5m]) > bool 2`, req: instant, construct: "BinOp bool"},
	} {
		t.Run(c.q, func(t *testing.T) {
			prof := rootMergeProfile
			if c.prof != nil {
				prof = *c.prof
			}
			q, err := RouteQuery(planOf(t, c.q), prof, c.req)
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
			got := q.Operands()
			if !q.Binary || len(got) != len(c.operands) {
				t.Fatalf("RouteQuery = binary %v, %d operands; want %d", q.Binary, len(got), len(c.operands))
			}
			for i, want := range c.operands {
				r := got[i]
				if r.RootMerge != want.merge {
					t.Fatalf("operand %d: RootMerge %v, want %v", i, r.RootMerge, want.merge)
				}
				if !want.merge {
					continue
				}
				if r.Window != want.window || r.Bucket != want.bucket || r.ExtremeText != want.extreme || !r.LevelProbe || !r.Counted || r.Identity || !strings.Contains(r.Text, "__lvp_sid") {
					t.Fatalf("operand %d: window %d bucket %v extremeText %v probe %v counted %v identity %v text %q", i, r.Window, r.Bucket, r.ExtremeText, r.LevelProbe, r.Counted, r.Identity, r.Text)
				}
			}
		})
	}
}

// RootIdentityOperand names the plans the route parity runs on the Loki-compatible profile besides the root's own: a
// binary operation with a range function of the root identity as an operand. A ranking or a label_replace over one
// reads the translator's stats (no merge), and an aggregation around it is read from the stats too.
//
// conformance: architecture-syntax-package-layering
func TestRootIdentityOperand(t *testing.T) {
	for q, want := range map[string]bool{
		`avg_over_time({app="a"} | json | unwrap n [5m]) * 2`:                                 true,
		`2 * stdvar_over_time({app="a"} | json | unwrap n [5m])`:                              true,
		`rate({app="b"}[5m]) / last_over_time({app="a"} | logfmt | unwrap n [5m])`:            true,
		`avg_over_time({app="a"} | json | unwrap n [5m])`:                                     false,
		`sum_over_time({app="a"} | json | unwrap n [5m]) * 2`:                                 true,
		`sum(avg_over_time({app="a"} | json | unwrap n [5m])) * 2`:                            false,
		`topk(2, avg_over_time({app="a"} | json | unwrap n [5m]))`:                            false,
		`label_replace(avg_over_time({app="a"} | json | unwrap n [5m]), "x", "$1", "a", "b")`: false,
		`rate({app="b"}[5m]) / rate({app="c"}[5m])`:                                           false,
	} {
		if got := RootIdentityOperand(planOf(t, q)); got != want {
			t.Errorf("RootIdentityOperand(%q) = %v, want %v", q, got, want)
		}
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
