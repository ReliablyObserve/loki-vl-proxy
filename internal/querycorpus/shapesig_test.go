package querycorpus_test

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// shapeSignature is the shape of a parsed LogQL tree: the kinds of its nodes, operators, groupings and stages, top
// down, without label names, values, numbers, durations or regexp text. A run of line filters is one `line` (`lineip`
// when one of them is an ip filter) and a label filter stage is the sorted set of value kinds it compares; the
// operators of both are the grammar sweep's own dimension. Two queries with one signature exercise the same
// constructs, so the generated differential runs one representative of each signature on every data set, request
// profile and limit profile instead of every spelling the grammar sweep writes.
//
// It is read from the typed tree only, never from text. TestShapeSignatureRefinesLokiFacts holds it to Loki's own
// tree: two queries Loki accepts with one signature must have one set of Loki facts.
func shapeSignature(e logql.Expr) string {
	var b strings.Builder
	writeShape(&b, e)
	return b.String()
}

func writeShape(b *strings.Builder, e logql.Expr) {
	switch x := e.(type) {
	case nil:
		b.WriteString("nil")
	case *logql.LogQuery:
		b.WriteString("log{")
		writeSelectorShape(b, x.Selector)
		b.WriteString("}")
		prev := ""
		for _, st := range x.Pipeline {
			var sb strings.Builder
			writeStageShape(&sb, st)
			if t := sb.String(); t != prev || !strings.HasPrefix(t, "line") {
				b.WriteString("|" + t)
				prev = t
			}
		}
	case *logql.StreamSelector:
		b.WriteString("log{")
		writeSelectorShape(b, x)
		b.WriteString("}")
	case *logql.RangeAggregation:
		b.WriteString(string(x.Op))
		if x.HasParam {
			b.WriteString("(p,")
		} else {
			b.WriteString("(")
		}
		writeShape(b, x.Inner)
		b.WriteString("[r]")
		if x.OffsetDuration != 0 {
			b.WriteString(" offset")
		}
		b.WriteString(")")
		b.WriteString(groupingShape(x.Grouping))
	case *logql.VectorAggregation:
		b.WriteString(string(x.Op))
		b.WriteString(groupingShape(x.Grouping))
		if x.HasParam {
			b.WriteString("(k,")
		} else {
			b.WriteString("(")
		}
		writeShape(b, x.Inner)
		b.WriteString(")")
	case *logql.BinOpExpr:
		b.WriteString("(")
		writeShape(b, x.Left)
		b.WriteString(" ")
		b.WriteString(x.Op)
		if x.ReturnBool {
			b.WriteString(" bool")
		}
		if m := x.VectorMatching; m != nil {
			b.WriteString(" ")
			b.WriteString(m.Card)
			b.WriteString(countShape(len(m.MatchLabels)))
			if m.GroupSide != "" {
				b.WriteString(" ")
				b.WriteString(m.GroupSide)
				b.WriteString(countShape(len(m.Include)))
			}
		}
		b.WriteString(" ")
		writeShape(b, x.Right)
		b.WriteString(")")
	case *logql.LiteralExpr:
		b.WriteString("lit")
	case *logql.BadLiteralExpr:
		b.WriteString("badlit")
	case *logql.OpaqueMetricExpr:
		b.WriteString(x.Func)
		if !x.Typed {
			b.WriteString("~")
		}
		b.WriteString("(")
		if x.Inner != nil {
			writeShape(b, x.Inner)
		} else if inner := opaqueOperand(x); inner != nil {
			writeShape(b, inner)
		}
		b.WriteString(")")
	default:
		fmt.Fprintf(b, "%T", e)
	}
}

// opaqueOperand parses the sample expression of an untyped call (`approx_topk(k, expr)`): the text after the call's
// first top-level comma, up to its closing parenthesis. Nil when there is none or it does not parse.
func opaqueOperand(x *logql.OpaqueMetricExpr) logql.Expr {
	raw := strings.TrimSpace(x.Raw)
	open := strings.IndexByte(raw, '(')
	if open < 0 || !strings.HasSuffix(raw, ")") {
		return nil
	}
	body := raw[open+1 : len(raw)-1]
	depth := 0
	for i, r := range body {
		switch r {
		case '(', '{', '[':
			depth++
		case ')', '}', ']':
			depth--
		case ',':
			if depth == 0 {
				if e, err := logql.Parse(body[i+1:]); err == nil {
					return e
				}
				return nil
			}
		}
	}
	return nil
}

// countShape buckets a count of names: none, one, or several.
func countShape(n int) string {
	switch n {
	case 0:
		return "()"
	case 1:
		return "(1)"
	}
	return "(n)"
}

func groupingShape(g *logql.Grouping) string {
	if g == nil {
		return ""
	}
	kw := " by"
	if g.Without {
		kw = " without"
	}
	return kw + countShape(len(g.Labels))
}

// writeSelectorShape writes the selector's operators, sorted: {=,=~}.
func writeSelectorShape(b *strings.Builder, s *logql.StreamSelector) {
	if s == nil {
		return
	}
	ops := make([]string, len(s.Matchers))
	for i, m := range s.Matchers {
		ops[i] = m.Op.String()
	}
	sort.Strings(ops)
	b.WriteString(strings.Join(ops, ","))
}

// errorLabel marks a stage that reads or lists Loki's error labels, which change what a pipeline keeps.
func errorLabel(name string) string {
	if name == "__error__" || name == "__error_details__" {
		return "!err"
	}
	return ""
}

func writeStageShape(b *strings.Builder, st logql.Stage) {
	switch x := st.(type) {
	case *logql.LineFilterStage:
		b.WriteString("line")
		ip := x.IP
		for _, a := range x.Or {
			ip = ip || a.IP
		}
		if ip {
			b.WriteString("ip")
		}
	case *logql.ParserStage:
		b.WriteString(parserShape(x.Type))
		if x.Strict {
			b.WriteString("--strict")
		}
		if x.KeepEmpty {
			b.WriteString("--keep-empty")
		}
		if x.Fields != nil {
			b.WriteString(countShape(len(x.Fields)))
		}
	case *logql.LabelFilterStage:
		b.WriteString("filter(")
		if x.Expr != nil {
			kinds := map[string]bool{}
			labelFilterKinds(x.Expr, kinds)
			ks := make([]string, 0, len(kinds))
			for k := range kinds {
				ks = append(ks, k)
			}
			sort.Strings(ks)
			b.WriteString(strings.Join(ks, ","))
		} else {
			b.WriteString("raw")
		}
		b.WriteString(")")
	case *logql.DropStage:
		b.WriteString("drop")
		writeNamesShape(b, x.Labels, x.Matchers)
	case *logql.KeepStage:
		b.WriteString("keep")
		writeNamesShape(b, x.Labels, x.Matchers)
	case *logql.DecolorizeStage:
		b.WriteString("decolorize")
	case *logql.UnwrapStage:
		b.WriteString("unwrap")
		if x.Converter != "" {
			b.WriteString(" " + x.Converter)
		}
		b.WriteString(errorLabel(x.Label))
	case *logql.LineFormatStage:
		b.WriteString("line_format")
	case *logql.LabelFormatStage:
		b.WriteString("label_format(")
		for i, f := range x.Formats {
			if i > 0 {
				b.WriteString(",")
			}
			if f.Rename {
				b.WriteString("rename")
			} else {
				b.WriteString("tmpl")
			}
			b.WriteString(errorLabel(f.Name))
		}
		b.WriteString(")")
	default:
		fmt.Fprintf(b, "%T", st)
	}
}

func writeNamesShape(b *strings.Builder, labels []string, matchers []logql.DropMatcher) {
	var parts []string
	err := ""
	for _, l := range labels {
		parts = append(parts, "n")
		if e := errorLabel(l); e != "" {
			err = e
		}
	}
	for _, m := range matchers {
		parts = append(parts, m.Op)
		if e := errorLabel(m.Name); e != "" {
			err = e
		}
	}
	sort.Strings(parts)
	b.WriteString("(" + strings.Join(parts, ",") + ")" + err)
}

// labelFilterKinds collects the value kinds a label filter compares, with the error-label mark.
func labelFilterKinds(f *logql.LabelFilterExpr, out map[string]bool) {
	if f == nil {
		return
	}
	if f.Op == logql.LabelFilterAnd || f.Op == logql.LabelFilterOr {
		labelFilterKinds(f.Left, out)
		labelFilterKinds(f.Right, out)
		return
	}
	out[f.Kind.String()+errorLabel(f.Name)] = true
}

func parserShape(t logql.ParserType) string {
	switch t {
	case logql.ParserJSON:
		return "json"
	case logql.ParserLogfmt:
		return "logfmt"
	case logql.ParserRegexp:
		return "regexp"
	case logql.ParserPattern:
		return "pattern"
	case logql.ParserUnpack:
		return "unpack"
	}
	return "parser" + strconv.Itoa(int(t))
}

// sweepMatcherOp reads the operator of a recorded Loki matcher (`name="value"`, names as the sweep writes them).
var sweepMatcherOp = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(=~|!~|!=|=)`)

// lokiShapeKey is what Loki's recorded tree facts say about a query's shape, without names and values: the
// projection a signature must refine.
func lokiShapeKey(f *sweepFacts) string {
	if f == nil {
		return "-"
	}
	offsets := make([]string, len(f.Offsets))
	for i, o := range f.Offsets {
		offsets[i] = strconv.FormatBool(o != 0)
	}
	ops := make([]string, 0, len(f.Matchers))
	for _, m := range f.Matchers {
		if g := sweepMatcherOp.FindStringSubmatch(m); g != nil {
			ops = append(ops, g[1])
		} else {
			ops = append(ops, "?")
		}
	}
	sort.Strings(ops)
	return fmt.Sprintf("outer=%s ungrouped=%t offsets=%s matchers=%s stages=%s pipeline=%t binary=%s",
		f.Outer, f.Ungrouped, strings.Join(offsets, ","), strings.Join(ops, ","), strings.Join(f.Stages, ","), f.Pipeline, f.Binary)
}

// sweepSignatures parses every query of the sweep Loki accepts and groups it by signature. Queries the proxy's
// parser cannot read are returned apart (the sweep's own classes hold them).
func sweepSignatures(t *testing.T) (bySig map[string][]string, facts map[string]*sweepFacts, unparsed []string) {
	t.Helper()
	qs := sweepQueries()
	loki := readSweepLoki(t, sweepLokiPath, qs)
	bySig, facts = map[string][]string{}, map[string]*sweepFacts{}
	for _, q := range qs {
		row, ok := loki[q.Q]
		if !ok || !row.Accept {
			continue
		}
		e, err := logql.Parse(q.Q)
		if err != nil {
			unparsed = append(unparsed, q.Q)
			continue
		}
		sig := shapeSignature(e)
		bySig[sig] = append(bySig[sig], q.Q)
		facts[q.Q] = row.Facts
	}
	return bySig, facts, unparsed
}

func TestShapeSignatureRefinesLokiFacts(t *testing.T) {
	bySig, facts, unparsed := sweepSignatures(t)
	accepted := len(facts) + len(unparsed)
	if accepted == 0 {
		t.Fatal("no query of the sweep is recorded as accepted by Loki")
	}
	var merged []string
	for sig, qs := range bySig {
		keys := map[string]string{}
		for _, q := range qs {
			k := lokiShapeKey(facts[q])
			if _, ok := keys[k]; !ok {
				keys[k] = q
			}
		}
		if len(keys) > 1 {
			var ex []string
			for k, q := range keys {
				ex = append(ex, fmt.Sprintf("    %s\n      e.g. %q", k, q))
			}
			sort.Strings(ex)
			merged = append(merged, fmt.Sprintf("  %s (%d queries) holds %d Loki shapes:\n%s", sig, len(qs), len(keys), strings.Join(ex, "\n")))
		}
	}
	sort.Strings(merged)
	t.Logf("grammar sweep: %d queries Loki accepts, %d read by the proxy's parser, %d signatures", accepted, len(facts), len(bySig))
	if len(merged) > 0 {
		max := len(merged)
		if max > 20 {
			max = 20
		}
		t.Fatalf("%d signatures merge queries Loki's tree tells apart (first %d):\n%s", len(merged), max, strings.Join(merged[:max], "\n"))
	}
}

func TestShapeSignatureDropsNamesAndValues(t *testing.T) {
	same := [][2]string{
		{`sum by (a) (rate({x="1"} | json | y > 2 [5m]))`, `sum by (b) (rate({z="q"} | json | w > 7 [1h]))`},
		{`count_over_time({a="b"} |= "x" [1m] offset 5m)`, `count_over_time({c="d"} |~ "yy" != "z" [10m] offset 1h)`},
		{`rate({a="b"} | json | x > 1 or y = 2 [1m])`, `rate({a="b"} | json | z <= 3 [1m])`},
		{`topk(3, sum by (a, b) (rate({a="b"}[1m])))`, `topk(10, sum by (c, d, e) (rate({a="c"}[5m])))`},
		{`rate({a="b"}[1m]) / on (a) group_left (b) rate({a="c"}[1m])`, `rate({a="x"}[5m]) / on (c) group_left (d) rate({a="y"}[5m])`},
	}
	for _, p := range same {
		a, b := mustShape(t, p[0]), mustShape(t, p[1])
		if a != b {
			t.Errorf("want one signature:\n  %s -> %s\n  %s -> %s", p[0], a, p[1], b)
		}
	}
	differ := [][2]string{
		{`sum(rate({a="b"}[1m]))`, `sum by () (rate({a="b"}[1m]))`},
		{`sum by (a) (rate({a="b"}[1m]))`, `sum without (a) (rate({a="b"}[1m]))`},
		{`count_over_time({a="b"}[1m])`, `count_over_time({a="b"}[1m] offset 5m)`},
		{`rate({a="b"} | json [1m])`, `rate({a="b"} | logfmt [1m])`},
		{`rate({a="b"} | json | x="1" [1m])`, `rate({a="b"} | json | __error__="" [1m])`},
		{`rate({a="b"} | json | x > 1 [1m])`, `rate({a="b"} | json | x > 1s [1m])`},
		{`rate({a="b"} | json | x > 1 [1m])`, `rate({a="b"} | json | x > 1 | y > 2 [1m])`},
		{`sum_over_time({a="b"} | unwrap x [1m])`, `sum_over_time({a="b"} | unwrap bytes(x) [1m])`},
		{`rate({a="b"}[1m]) > 1`, `rate({a="b"}[1m]) > bool 1`},
		{`{a="b"} |= "x"`, `{a="b"} |= ip("1.2.3.4")`},
		{`{a="b"} | drop a`, `{a="b"} | drop a="1"`},
	}
	for _, p := range differ {
		if mustShape(t, p[0]) == mustShape(t, p[1]) {
			t.Errorf("want two signatures: %s and %s both -> %s", p[0], p[1], mustShape(t, p[0]))
		}
	}
}

func mustShape(t *testing.T, q string) string {
	t.Helper()
	e, err := logql.Parse(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return shapeSignature(e)
}
