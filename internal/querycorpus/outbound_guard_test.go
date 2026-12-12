package querycorpus_test

import (
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus/plancorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// The outbound guard (logsql.GuardReservedFieldCase, which the proxy runs on every query it sends) leaves every
// text of the plan corpus as it is, byte for byte, under every profile, the lowering's and the string translator's
// alike, unless its LogQL query names _time, _stream or _stream_id in another letter case (the rows of
// semantics/reserved-field-name-case-outbound); such a text is rewritten once and only once: a second pass changes
// nothing.
//
// conformance: semantics/reserved-field-name-case-outbound
func TestOutboundGuardOverTheCorpus(t *testing.T) {
	queries, err := plancorpus.Queries("../..")
	if err != nil {
		t.Fatal(err)
	}
	rows, rewritten := 0, 0
	check := func(q string, op physical.Op) {
		var texts []string
		collectQueryTexts(reflect.ValueOf(&op), &texts)
		for _, text := range texts {
			rows++
			sent := logsql.GuardReservedFieldCase(text)
			if sent == text {
				continue
			}
			rewritten++
			if !namesReservedFieldOtherCase(q) {
				t.Errorf("%s: the guard rewrites %s to %s, and the query names no such field", q, text, sent)
			}
			if again := logsql.GuardReservedFieldCase(sent); again != sent {
				t.Errorf("the guard's %s is rewritten again to %s", sent, again)
			}
		}
	}
	for _, q := range queries {
		expr, err := logql.Parse(logql.CanonicalizeLogRanges(q))
		var plan *queryplan.Plan
		if err == nil {
			if p, err := queryplan.Build(expr, queryplan.Inputs{}); err == nil {
				queryplan.Resolve(p)
				plan = p
			}
		}
		for _, prof := range planProfiles() {
			if plan != nil {
				if op, err := nativeLowering(q, plan, prof); err == nil {
					check(q, op)
				}
			}
			if legacy, ok := prof.translate(q); ok {
				if op, err := translator.DecodePhysical(legacy); err == nil {
					check(q, op)
				}
			}
		}
	}
	t.Logf("%d texts, %d rewritten", rows, rewritten)
	if rows < 20000 {
		t.Fatalf("only %d texts", rows)
	}
	if rewritten == 0 {
		t.Error("no corpus text is rewritten: the rows of semantics/reserved-field-name-case-outbound are missing")
	}
}

// namesReservedFieldOtherCase reports a query that names _time, _stream or _stream_id in another case as a word.
func namesReservedFieldOtherCase(q string) bool {
	for i := 0; i < len(q); i++ {
		if q[i] != '_' || i > 0 && isWordByte(q[i-1]) {
			continue
		}
		j := i + 1
		for j < len(q) && isWordByte(q[j]) {
			j++
		}
		if logsql.ReservedFieldNameOtherCase(q[i:j]) {
			return true
		}
	}
	return false
}

func isWordByte(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// collectQueryTexts appends the VictoriaLogs query texts an operator tree holds.
func collectQueryTexts(v reflect.Value, out *[]string) {
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if !v.IsNil() {
			collectQueryTexts(v.Elem(), out)
		}
	case reflect.Struct:
		switch x := v.Interface().(type) {
		case physical.VLQuery:
			*out = append(*out, x.Text)
			return
		case physical.VLStats:
			*out = append(*out, x.Text)
			return
		}
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				collectQueryTexts(v.Field(i), out)
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			collectQueryTexts(v.Index(i), out)
		}
	}
}

// The regexp guard (logsql.GuardRegexpExact, which the proxy runs on every query it sends to a VictoriaLogs release
// before v1.56.0) leaves every text of the plan corpus as it is, byte for byte, under every profile, unless its LogQL
// query holds a regexp line filter of a shape the older matcher reads unlike RE2, or a pattern line filter with two
// captures (which lowers to such a regexp): the constructs the response-key fence @regexp-re2-exact-v1: reads. Such
// a text is rewritten once, still parses, and a second pass changes nothing.
//
// conformance: vl-regexp-re2-exact, semantics/regexp-line-filter-exact-below-vl-1-56
func TestRegexpGuardOverTheCorpus(t *testing.T) {
	queries, err := plancorpus.Queries("../..")
	if err != nil {
		t.Fatal(err)
	}
	rows, rewritten, reencoded := 0, 0, 0
	rewrittenQueries := map[string]bool{}
	check := func(q string, op physical.Op) {
		var texts []string
		collectQueryTexts(reflect.ValueOf(&op), &texts)
		for _, text := range texts {
			rows++
			sent := logsql.GuardRegexpExact(text)
			if sent == text {
				continue
			}
			rewritten++
			rewrittenQueries[q] = true
			if !holdsInexactLineRegexp(q) {
				t.Errorf("%s: the guard rewrites %s to %s, and the query holds no such regexp", q, text, sent)
			}
			if _, err := logsql.Parse(sent); err != nil {
				t.Errorf("%s: the guard's %s does not parse: %v", q, sent, err)
			}
			if again := logsql.GuardRegexpExact(sent); again != sent {
				t.Errorf("the guard's %s is rewritten again to %s", sent, again)
			}
		}
	}
	for _, q := range queries {
		expr, err := logql.Parse(logql.CanonicalizeLogRanges(q))
		var plan *queryplan.Plan
		if err == nil {
			if p, err := queryplan.Build(expr, queryplan.Inputs{}); err == nil {
				queryplan.Resolve(p)
				plan = p
			}
		}
		for _, prof := range planProfiles() {
			if plan != nil {
				if op, err := nativeLowering(q, plan, prof); err == nil {
					check(q, op)
					// The lowering under the gate (Caps.ExactRegexps) writes each text as the guard sends it.
					exact := prof.lowerProfile()
					exact.Caps.ExactRegexps = true
					if eop, err := lower.PlanQuery(logql.CanonicalizeLogRanges(q), plan, exact); err != nil {
						t.Errorf("%s: the lowering under the gate fails: %v", q, err)
					} else if want := lower.GuardRegexps(op); !physical.Equal(eop, want) {
						t.Errorf("%s: the lowering under the gate writes %s, want %s", q, physical.Encode(eop), physical.Encode(want))
					}
				}
			}
			if legacy, ok := prof.translate(q); ok {
				if op, err := translator.DecodePhysical(legacy); err == nil {
					check(q, op)
					reencoded++
					checkReencoded(t, q, op)
				}
			}
		}
	}
	if reencoded < 10000 {
		t.Fatalf("only %d translator texts read back", reencoded)
	}
	names := make([]string, 0, len(rewrittenQueries))
	for q := range rewrittenQueries {
		names = append(names, q)
	}
	sort.Strings(names)
	t.Logf("%d texts, %d rewritten, of %d queries: %q", rows, rewritten, len(names), names)
	if rows < 20000 {
		t.Fatalf("only %d texts", rows)
	}
	if rewritten == 0 {
		t.Error("no corpus text is rewritten: the rows of semantics/regexp-line-filter-exact-below-vl-1-56 are missing")
	}
}

// checkReencoded holds the proxy's reading of a string translator text under the gate (exactTranslation in
// internal/proxy): the operator with its regexps guarded (lower.GuardRegexps), encoded and read back, holds each
// text of the operator as GuardRegexpExact writes it, in order; an operator the guard leaves alone is left as it is.
func checkReencoded(t *testing.T, q string, op physical.Op) {
	t.Helper()
	guarded := lower.GuardRegexps(op)
	if physical.Equal(guarded, op) {
		return
	}
	back, err := translator.DecodePhysical(physical.Encode(guarded))
	if err != nil {
		t.Errorf("%s: the guarded translator text does not read back: %v", q, err)
		return
	}
	var want, got []string
	collectQueryTexts(reflect.ValueOf(&op), &want)
	collectQueryTexts(reflect.ValueOf(&back), &got)
	if len(want) != len(got) {
		t.Errorf("%s: %d texts read back, want %d", q, len(got), len(want))
		return
	}
	for i := range want {
		if w := logsql.GuardRegexpExact(want[i]); got[i] != w {
			t.Errorf("%s: text %d reads back as %s, want %s", q, i, got[i], w)
		}
	}
}

// holdsInexactLineRegexp reports a LogQL query with a regexp line filter (or alternative) that logsql.ExactRegexp
// rewrites, or a pattern line filter with two captures or more.
func holdsInexactLineRegexp(q string) bool {
	expr, err := logql.Parse(logql.CanonicalizeLogRanges(q))
	if err != nil {
		return false
	}
	found := false
	walkLogQueries(expr, func(lq *logql.LogQuery) {
		for _, st := range lq.Pipeline {
			s, ok := st.(*logql.LineFilterStage)
			if !ok {
				continue
			}
			for _, a := range append([]logql.LineFilterAlt{{Value: s.Value, IP: s.IP}}, s.Or...) {
				switch {
				case a.IP:
				case s.Op == logql.LineFilterContainsPat || s.Op == logql.LineFilterExcludePat:
					found = found || strings.Count(a.Value, "<") >= 2
				case s.Op == logql.LineFilterMatchRe || s.Op == logql.LineFilterExcludeRe:
					if _, ok := logsql.ExactRegexp(a.Value, false); ok {
						found = true
					}
				}
			}
		}
	})
	return found
}

// walkLogQueries calls fn for each log query under expr.
func walkLogQueries(expr logql.Expr, fn func(*logql.LogQuery)) {
	switch n := expr.(type) {
	case *logql.LogQuery:
		fn(n)
	case *logql.RangeAggregation:
		walkLogQueries(n.Inner, fn)
	case *logql.VectorAggregation:
		walkLogQueries(n.Inner, fn)
	case *logql.BinOpExpr:
		walkLogQueries(n.Left, fn)
		walkLogQueries(n.Right, fn)
	case *logql.OpaqueMetricExpr:
		if n.Inner != nil {
			walkLogQueries(n.Inner, fn)
		}
	}
}
