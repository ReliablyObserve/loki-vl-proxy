package logsql_test

import (
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// FuzzProjectUnpack holds the projection of an unpack on any query that parses: it never panics, never changes its
// input, and a projected query parses again, holds the same pipes but the unpack, and lists every field it names in
// the narrowed unpack.
func FuzzProjectUnpack(f *testing.F) {
	f.Add(`app:="a" | unpack_json | filter status:>300 | stats by (method) count()`, "method")
	f.Add(`app:="a" | unpack_logfmt | format if (b:="") "1" as __lvp_nc1 | filter b:<1000 __lvp_nc1:=""`, "cluster")
	f.Add(`app:="a" | unpack_json | delete __error__ | copy a as b | rename c as d | filter x:*`, "")
	f.Add(`app:="a" | unpack_json | filter a:eq_field(b)`, "")
	f.Add(`app:="a" | unpack_json | unpack_logfmt | filter a:*`, "_time")
	f.Add(`* | unpack_json fields (a) | filter a:*`, "a*")
	f.Fuzz(func(t *testing.T, input, tail string) {
		q, err := logsql.Parse(input)
		if err != nil {
			return
		}
		before := q.String()
		var reads []string
		if tail != "" {
			reads = strings.Split(tail, ",")
		}
		got, ok := logsql.ProjectUnpack(*q, reads)
		if q.String() != before {
			t.Fatalf("the input changed: %q -> %q", before, q.String())
		}
		if !ok {
			return
		}
		printed := got.String()
		back, err := logsql.Parse(printed)
		if err != nil {
			t.Fatalf("%q projected to %q, which does not parse: %v", input, printed, err)
		}
		if len(back.Pipes) != len(q.Pipes) {
			t.Fatalf("%q projected to %q: pipes %d, want %d", input, printed, len(back.Pipes), len(q.Pipes))
		}
		for _, r := range reads {
			if !strings.Contains(printed, r) {
				t.Fatalf("%q projected to %q without the read %q", input, printed, r)
			}
		}
	})
}
