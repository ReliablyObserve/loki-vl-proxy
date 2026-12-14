package lower

import (
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/translatorspelling"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// binOpLowering holds the lowering of q to the string translator under prof: same is whether both write the same
// operators and the same text, byte for byte; delegated whether the lowering leaves q to the translator (then the
// construct it names); ok is false when q does not parse or the translator rejects it.
func binOpLowering(t testing.TB, q string, prof rangeProfile) (lowered, legacy string, same bool, construct string, ok bool) {
	t.Helper()
	q = handlerText(q)
	p := rangeAggPlan(q)
	if p == nil {
		return "", "", false, "", false
	}
	legacy, terr := translator.TranslateLogQLWithCapabilities(logql.CanonicalizeLogRanges(q), prof.label, prof.stream, prof.caps)
	legacy = guardedLegacy(p, legacy, terr)
	legacy = guardedTranslationText(legacy, prof.caps)
	if strings.HasPrefix(legacy, `"`) && logql.ValidateLogQL(q) != "" {
		// A spelling the request's rewrite keeps because the validation rejects the query, which the translator
		// reads as a phrase: the proxy answers Loki's error before anything is planned or translated.
		return "", "", false, "", false
	}
	op, lerr := PlanQuery(q, p, prof.lowerProfile())
	// A label called _time, _stream, _stream_id or _msg is the stream tag in the lowering and a field filter VictoriaLogs
	// rejects or misreads in the translator (semantics/translator-writes-reserved-field-names): not compared.
	if ReadsReservedField(p, prof.lowerProfile()) {
		return "", "", false, "", false
	}
	var nl *NotLoweredError
	if errors.As(lerr, &nl) {
		return "", legacy, false, nl.Construct, terr == nil
	}
	if terr != nil {
		if lerr == nil {
			t.Fatalf("%s: %s: lowered, the translator rejects it: %v", prof.name, q, terr)
		}
		return "", "", false, "", false
	}
	if lerr != nil {
		t.Fatalf("%s: %s: lowering failed: %v", prof.name, q, lerr)
	}
	// The levels the proxy evaluates (a ranking, stddev or stdvar, around which a label_replace may stand) are held to
	// the proxy's route in the corpus shadow, not to the translator's text for the whole query.
	if physical.Evaluated(op) {
		return "", legacy, false, "proxy-evaluated", true
	}
	if EmptyWithoutOperand(p.Root) {
		// The translator reads `without ()` as no clause and writes the operand ungrouped; the lowering keeps every
		// series, as Loki does (semantics/binary-operand-without-empty-collapses): held to the lowering of the same
		// query with a label in each clause, the label taken out of the folds, not to the translator or the route.
		if same, compared := emptyWithoutLikeLabelled(t, q, p, op, prof); compared {
			return physical.Encode(op), "", same, "", true
		}
		return "", "", false, "", false
	}
	if RoutedBinary(p.Root) {
		// A binary operation with an operand that has a without clause, or a vector(n), is held to the proxy's binary
		// route: each operand is what the translator writes for its printed LogQL alone (the corpus shadow holds it to
		// proxy.BinaryOperandsPhysical), and the whole is not the translator's text for the query. A bool or set operator
		// or a chain is routed for its evaluation, not its operands: its text can be the translator's, as the text
		// carries no bool.
		lowered, routed, same := routeOperands(t, q, op.(physical.Binary), prof)
		routedText := translatorShape(p.Root.(*queryplan.BinOp)) != nil
		return lowered, routed, same && (routedText || physical.Encode(op) != legacy), "", true
	}
	want, _ := translator.DecodePhysical(legacy)
	lowered = physical.Encode(op)
	same = lowered == legacy && physical.Equal(want, op)
	if c := translatorspelling.Case(q, p); !same && c != "" {
		// A spelling the translator reads otherwise than the plan, which the proxy serves from the plan: held to a
		// spelling or a route the translator reads right (spellingHeldHere), and to Loki by the case's differential
		// (internal/proxy TestPlanSpellingsMatchLoki).
		if !spellingHeldHere(t, q, c, op, prof) {
			return lowered, legacy, false, "", true
		}
		return lowered, legacy, false, "known divergence " + c, true
	}
	return lowered, legacy, same, "", true
}

// spellingHeldHere holds the lowering of a spelling the translator reads otherwise than the plan to a reference it
// reads right: the translator's text of the respelled query (a quantile literal, an unwrap conversion with blanks), or
// the proxy's binary route for the binary operation under any label_replace calls (routeOperands).
func spellingHeldHere(t testing.TB, q, c string, op physical.Op, prof rangeProfile) bool {
	switch c {
	case translatorspelling.QuantileLiteral, translatorspelling.UnwrapConversionBlank:
		ref, err := translator.TranslateLogQLWithCapabilities(logql.CanonicalizeLogRanges(translatorspelling.Respell(q)), prof.label, prof.stream, prof.caps)
		// Respell translates again, so apply the same outbound regexp guard as on the original query.
		return err == nil && physical.Encode(op) == guardedTranslationText(ref, prof.caps)
	}
	inner := q
	if lm, ok := op.(physical.LabelMap); ok {
		op = lm.In
		expr, err := logql.Parse(logql.CanonicalizeLogRanges(q))
		for err == nil {
			o, ok := expr.(*logql.OpaqueMetricExpr)
			if !ok || o.Inner == nil {
				break
			}
			expr = o.Inner
		}
		if err != nil {
			return false
		}
		inner = expr.String()
	}
	b, ok := op.(physical.Binary)
	if !ok {
		return false
	}
	_, _, held := routeOperands(t, inner, b, prof)
	return held
}

// routeOperands holds the operands of a lowered binary operation to the proxy's binary route under prof: each operand
// that is not a number or a vector(n) is the translator's text for its printed LogQL (logql.Expr.String) alone, byte
// for byte and operator for operator, and an operand that is itself a binary operation is held to the route the same
// way, operation by operation (the route sends it through the handlers, which take the binary route again:
// proxy.binaryRoutePhysical), not to the translator's text for it. It returns both sides' texts joined by " ||| " for
// a failure message.
func routeOperands(t testing.TB, q string, op physical.Binary, prof rangeProfile) (lowered, routed string, same bool) {
	t.Helper()
	expr, err := logql.Parse(logql.CanonicalizeLogRanges(q))
	if err != nil {
		t.Fatalf("%s: %s: %v", prof.name, q, err)
	}
	bin, ok := expr.(*logql.BinOpExpr)
	if !ok {
		return physical.Encode(op), "", false
	}
	return routeBinary(bin, op, prof)
}

// routeBinary is routeOperands of one binary operation of the route, bin, lowered to op.
func routeBinary(bin *logql.BinOpExpr, op physical.Binary, prof rangeProfile) (lowered, routed string, same bool) {
	same = true
	var lt, rt []string
	for i, side := range [2]logql.Expr{bin.Left, bin.Right} {
		got := op.L
		if i == 1 {
			got = op.R
		}
		if _, lit := side.(*logql.LiteralExpr); lit {
			lt, rt = append(lt, physical.Encode(got)), append(rt, side.String())
			continue
		}
		if nested, chain := side.(*logql.BinOpExpr); chain {
			b, isBinary := got.(physical.Binary)
			if !isBinary || b.Op != nested.Op || b.Bool != nested.ReturnBool {
				lt, rt = append(lt, physical.Encode(got)), append(rt, nested.String())
				same = false
				continue
			}
			l, r, s := routeBinary(nested, b, prof)
			lt, rt = append(lt, "("+l+")"), append(rt, "("+r+")")
			same = same && s
			continue
		}
		if v, vector := VectorLiteral(side.String()); vector {
			// A vector(n) is answered from the constant: no translation, a VectorOp of its number.
			vo, isVector := got.(physical.VectorOp)
			same = same && isVector && vo.V == v
			lt, rt = append(lt, physical.Encode(got)), append(rt, side.String())
			continue
		}
		text := logql.CanonicalizeLogRanges(side.String())
		legacy, terr := translator.TranslateLogQLWithCapabilities(text, prof.label, prof.stream, prof.caps)
		legacy = guardedLegacy(rangeAggPlan(text), legacy, terr)
		legacy = guardedTranslationText(legacy, prof.caps)
		want, derr := translator.DecodePhysical(legacy)
		enc := physical.Encode(got)
		same = same && terr == nil && derr == nil && enc == legacy && physical.Equal(want, got)
		lt, rt = append(lt, enc), append(rt, legacy)
	}
	return strings.Join(lt, " ||| "), strings.Join(rt, " ||| "), same
}

// A binary operation between the range and vector aggregations the lowering writes, and numbers, lowers to the
// operators the string translator's text decodes to: the operator, each operand's own query, a number as written,
// and the vector matching modifiers in the order the query has them, with Loki's reading of on(), ignoring() and
// group_left/group_right; label_replace calls lower to the label rewrite around the expression, innermost first.
//
// conformance: architecture-syntax-package-layering
func TestPlanLowersBinaryOperations(t *testing.T) {
	rate := `rate({app="a"}[5m])`
	sum := `sum by (app) (count_over_time({app="b"}[5m]))`
	lower := func(q string) physical.Op {
		t.Helper()
		op, err := PlanQuery(q, rangeAggPlan(q), Profile{})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return op
	}
	alone := func(q string) physical.Op { return lower(q) }
	for _, c := range []struct {
		q    string
		want physical.Op
	}{
		{rate + ` / 2`, physical.Binary{Op: "/", L: alone(rate), R: physical.ScalarOp{V: 2, Text: "2"}}},
		{`0.5 * ` + sum, physical.Binary{Op: "*", L: physical.ScalarOp{V: 0.5, Text: "0.5"}, R: alone(sum)}},
		{rate + ` - -1`, physical.Binary{Op: "-", L: alone(rate), R: physical.ScalarOp{V: -1, Text: "-1"}}},
		{rate + ` >= ` + sum, physical.Binary{Op: ">=", L: alone(rate), R: alone(sum)}},
		{rate + ` / on(app) ` + sum, physical.Binary{Op: "/", L: alone(rate), R: alone(sum), Tail: "@@@on:app",
			Match: &physical.Matching{MatchOn: true, On: []string{"app"}}}},
		{rate + ` / on() ` + sum, physical.Binary{Op: "/", L: alone(rate), R: alone(sum), Tail: "@@@on:",
			Match: &physical.Matching{MatchOn: true}}},
		{rate + ` + ignoring() ` + sum, physical.Binary{Op: "+", L: alone(rate), R: alone(sum), Tail: "@@@ignoring:",
			Match: &physical.Matching{}}},
		{rate + ` * on(app, env) group_left(pod) ` + sum, physical.Binary{Op: "*", L: alone(rate), R: alone(sum),
			Tail: "@@@on:app, env@@@group_left:pod", Match: &physical.Matching{MatchOn: true, On: []string{"app", "env"}, GroupSide: "group_left", GroupLeft: []string{"pod"}}}},
		{rate + ` / ignoring(pod) group_right() ` + sum, physical.Binary{Op: "/", L: alone(rate), R: alone(sum),
			Tail: "@@@ignoring:pod@@@group_right:", Match: &physical.Matching{Ignoring: []string{"pod"}, GroupSide: "group_right"}}},
		{`label_replace(` + sum + `, "d", "$1", "app", "(.*)")`, physical.LabelMap{
			Replace: []physical.LabelReplace{{DstLabel: "d", Replacement: "$1", SrcLabel: "app", Regex: "(.*)"}}, In: alone(sum)}},
		{`label_replace(label_replace(` + rate + ` * 2, "a", "x", "app", ".*"), "b", "y", "a", ".+")`, physical.LabelMap{
			Replace: []physical.LabelReplace{{DstLabel: "a", Replacement: "x", SrcLabel: "app", Regex: ".*"}, {DstLabel: "b", Replacement: "y", SrcLabel: "a", Regex: ".+"}},
			In:      physical.Binary{Op: "*", L: alone(rate), R: physical.ScalarOp{V: 2, Text: "2"}}}},
		// An operand with a without clause is lowered alone, its fold on the operand (held to the proxy's binary
		// route in the corpus shadow, not to the translator's text for the whole query).
		{`sum without (pod) (` + rate + `) / 2`, physical.Binary{Op: "/", L: alone(`sum without (pod) (` + rate + `)`), R: physical.ScalarOp{V: 2, Text: "2"}}},
		{`100 < max(` + rate + `) without (pod, node)`, physical.Binary{Op: "<", L: physical.ScalarOp{V: 100, Text: "100"}, R: alone(`max without (pod, node) (` + rate + `)`)}},
		{sum + ` / on(app) group_left(env) count without (pod) (` + rate + `)`, physical.Binary{Op: "/", L: alone(sum), R: alone(`count without (pod) (` + rate + `)`),
			Tail: "@@@on:app@@@group_left:env", Match: &physical.Matching{MatchOn: true, On: []string{"app"}, GroupSide: "group_left", GroupLeft: []string{"env"}}}},
		{`sum without (pod) (sum by (app, pod) (` + rate + `)) - sum without (pod) (` + rate + `)`,
			physical.Binary{Op: "-", L: alone(`sum without (pod) (sum by (app, pod) (` + rate + `))`), R: alone(`sum without (pod) (` + rate + `)`)}},
		{`label_replace(sum without (pod) (` + rate + `), "d", "$1", "app", "(.*)")`, physical.LabelMap{
			Replace: []physical.LabelReplace{{DstLabel: "d", Replacement: "$1", SrcLabel: "app", Regex: "(.*)"}}, In: alone(`sum without (pod) (` + rate + `)`)}},
	} {
		if got := lower(c.q); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s:\n got %#v\nwant %#v", c.q, got, c.want)
		}
	}
}

// Every case the lowering leaves to the string translator is named.
//
// conformance: architecture-syntax-package-layering
func TestPlanDelegatesBinaryOperations(t *testing.T) {
	rate := `rate({app="a"}[5m])`
	for q, construct := range map[string]string{
		`1 + 2`:                                  "BinOp scalar operands",
		`2 * max(sum without () (` + rate + `))`: "BinOp operand without empty nest",
		`count without () (sum_over_time({app="a"} | unwrap n [5m])) / 2`:              "BinOp operand without empty unwrap",
		`sum without () (` + rate + `) / sum by (app) (sum without () (` + rate + `))`: "BinOp operand without empty nest",
		`label_replace(sum without (pod) (` + rate + `) / 2, "a", "b", "c", "d")`:      "LabelReplace operand BinOp",
		rate + ` and 1`:                         "BinOp set operator",
		`vector(1) or ` + rate:                  "BinOp set operator",
		rate + ` > bool vector(1)`:              "BinOp bool",
		`1 > bool 2`:                            "BinOp bool",
		rate + ` / (topk(2, ` + rate + `) + 1)`: "BinOp operand BinOp",
		`topk(2, ` + rate + `) / 2`:             "BinOp operand Rank",
		`{app="a"} > 1`:                         "BinOp operand LogSelect",

		`label_replace(` + rate + `, "a", "b", "c", "d") / 2`: "BinOp operand LabelReplace",
		`stddev(` + rate + `) / 2`:                            "BinOp operand VectorAgg",
		// The bytes of the binary text's markers in an operand's quoted text: the readers of the text split there.
		`rate({app="a|||"}[5m]) / 2`:                                        "BinOp marker text",
		`rate({app="a"} |= "x" or "__lvp_lr:" [5m]) / 2`:                    "BinOp marker text",
		`sum(rate({app="a"} | json x="@@@" [5m])) / 2`:                      "BinOp marker text",
		`rate({app="a"} | logfmt | y="a|||b" [5m]) / 2`:                     "BinOp marker text",
		`rate({app="a"} | drop y="@@@x" [5m]) / 2`:                          "BinOp marker text",
		`sum by (y) (rate({app="a"} | keep y="__binary__:" [5m])) / 2`:      "BinOp marker text",
		`rate({app="a"} | line_format "{{.a}}|||" [5m]) / 2`:                "BinOp marker text",
		`rate({app="a"} | label_format y="@@@" [5m]) / 2`:                   "BinOp marker text",
		`2 * sum(label_replace(rate({app="@@@"}[5m]), "a", "b", "c", "d"))`: "BinOp marker text",
		`rate({app="a"} |= "@@@" [5m]) / 2`:                                 "BinOp marker text",
		`rate({app="a"} |= "a|||b" [5m]) / 2`:                               "BinOp marker text",
		`2 * rate({app="a"} |= "x__binary__:/:y" [5m])`:                     "BinOp marker text",

		`label_replace(topk(2, ` + rate + ` > 1), "a", "b", "c", "d")`:            "LabelReplace operand Rank",
		`label_replace(vector(1), "a", "b", "c", "d")`:                            "LabelReplace operand VectorLit",
		`label_replace(` + rate + ` and ` + rate + `, "a", "b", "c", "d")`:        "LabelReplace operand BinOp",
		`label_replace(sum by (service_name) (` + rate + `), "a", "b", "c", "d")`: "LabelReplace service_name grouping",
		`label_replace(` + rate + `, "a", "\x00", "c", "d")`:                      "LabelReplace argument with NUL",

		strings.Repeat(`label_replace(`, 17) + rate + strings.Repeat(`, "a", "b", "c", "d")`, 17): "LabelReplace nesting",
	} {
		p := rangeAggPlan(q)
		if p == nil {
			t.Fatalf("%s: does not parse", q)
		}
		_, err := PlanQuery(q, p, Profile{})
		var nl *NotLoweredError
		if !errors.As(err, &nl) || nl.Construct != construct {
			t.Errorf("%s: got %v, want not lowered: %s", q, err, construct)
		}
		if len(construct) > 48 {
			t.Errorf("%s: the construct name %q is longer than the shadow's label allows", q, construct)
		}
	}
	// The spellings the string translator reads otherwise than the tree (quoted text, blanks, operator, number and
	// vector matching spellings, parentheses around an operand or the call) are lowered from the tree as the spaced
	// spelling: the proxy serves the plan's text for them (translatorspelling names each case).
	for q, spaced := range map[string]string{
		`rate({app="a"} |~ "(?i)x" [5m]) / 2`:               ``,
		`rate({app="a"} |= "a  b" [5m]) / 2`:                ``,
		`sum by ( hos ) (` + rate + `)  / 2`:                `sum by (hos) (` + rate + `) / 2`,
		rate + `  / 2`:                                      rate + ` / 2`,
		rate + ` / on(app,env) ` + rate:                     rate + ` / on(app, env) ` + rate,
		rate + ` / on(app) group_left ` + rate:              rate + ` / on(app) group_left() ` + rate,
		rate + `/2`:                                         rate + ` / 2`,
		rate + "\n/ 2":                                      rate + ` / 2`,
		rate + ` / 1e3`:                                     rate + ` / 1000`,
		rate + ` / 2.50`:                                    rate + ` / 2.5`,
		`(` + rate + `) / 2`:                                rate + ` / 2`,
		`sum( ` + rate + `) / 2`:                            `sum(` + rate + `) / 2`,
		`label_replace (` + rate + `, "a", "b", "c", "d")`:  `label_replace(` + rate + `, "a", "b", "c", "d")`,
		`label_replace((` + rate + `), "a", "b", "c", "d")`: `label_replace(` + rate + `, "a", "b", "c", "d")`,
	} {
		got, err := PlanQuery(q, rangeAggPlan(q), Profile{})
		if err != nil {
			t.Errorf("%s: %v, want it lowered", q, err)
			continue
		}
		if spaced == "" {
			continue
		}
		if want, err := PlanQuery(spaced, rangeAggPlan(spaced), Profile{}); err != nil || physical.Encode(got) != physical.Encode(want) {
			t.Errorf("%s: lowers to %s, %s to %v (%v)", q, physical.Encode(got), spaced, want, err)
		}
	}
}

// The binary lowering writes what the string translator writes for the corpus shapes, under every profile, byte for
// byte (the corpus and binop_grid_test.go hold it on many more).
//
// conformance: architecture-syntax-package-layering
func TestPlanBinaryOperationsMatchTranslator(t *testing.T) {
	for _, q := range []string{
		`sum by (level) (count_over_time({app="api-gateway",env="production"}[5m])) * 100`,
		`sum(rate({app="a"}[5m])) / sum(rate({app="b"}[5m]))`,
		`rate({app="a",pod="p1"}[5m]) / ignoring(pod) rate({app="a",pod="p2"}[5m])`,
		`sum by (app) (rate({app="a"}[5m])) > on(app) group_left(env) sum by (app, env) (rate({app="b"}[5m]))`,
		`2 * bytes_rate({app="a"} |= "x" [1m] offset 1h)`,
		`sum by (detected_level) (rate({app="a"}[5m])) / 60`,
		`sum by (service_name) (count_over_time({app="a"}[5m])) / 2`,
		`label_replace(sum by (app) (rate({app="api-gateway"}[5m])), "app_short", "$1", "app", "(.*)-.*")`,
		`label_replace(label_replace(sum by (app) (count_over_time({namespace="prod"}[1m])) * 2, "x", "$1", "app", "(.*)"), "y", "$1", "app", "(.*)")`,
		`label_replace(max without (pod) (rate({app="a"}[5m])), "d", "$1", "app", "(.*)")`,
		// held to the proxy's binary route: each operand is the translator's text for it alone
		`max without (pod) (rate({app="uw"} | unwrap amount [5m])) > 2`,
		`count without (pod) (max_over_time({app="x"} | logfmt | unwrap amount [5m])) > 0`,
		`sum without (pod) (rate({app="uw"} | unwrap amount [5m])) / sum without (pod) (rate({app="uw"} [5m]))`,
		`sum without (pod) (count_over_time({app="a"}[5m])) / sum without (node) (count_over_time({app="a"}[5m]))`,
		`sum by (app) (rate({app="a"}[5m])) > ignoring(pod) group_right avg(rate({app="a"}[5m])) without (pod)`,
	} {
		for _, prof := range rangeProfiles() {
			lowered, legacy, same, construct, ok := binOpLowering(t, q, prof)
			if !ok || construct != "" || !same {
				t.Errorf("%s: %s: delegated %q (ok %v)\n lowered %s\n  string %s", prof.name, q, construct, ok, lowered, legacy)
			}
		}
	}
}

// FuzzBinOpLowering holds the lowering of binary operations and label_replace calls to the string translator on
// any operator, operands of every kind (without clauses in the head and tail form, nested and empty among them),
// numbers, vector matching modifiers, bool, label_replace arguments and the values and line filters of the operands:
// both write the same operators and text, or the lowering leaves the query to the translator; a binary operation with
// an operand that has a without clause is held to the proxy's binary route (each operand the translator's text for
// it alone, routeOperands).
//
// conformance: architecture-syntax-package-layering
func FuzzBinOpLowering(f *testing.F) {
	f.Add("a", "x", "app", "$1", uint8(0), uint8(0), uint8(0), uint8(0))
	f.Add("service_name", "a  b", "pod", "(.*)", uint8(7), uint8(3), uint8(5), uint8(9))
	f.Add("k8s.pod", "(x)", "a-b", "*bad", uint8(200), uint8(91), uint8(11), uint8(70))
	f.Add("é", "@@@on:x", "env", "", uint8(13), uint8(250), uint8(130), uint8(255))
	f.Add("a", "x", "app", "$1", uint8(0), uint8(0), uint8(0), uint8(0x20))
	f.Add("a", "x", "app", "$1", uint8(1), uint8(8), uint8(0x80), uint8(0x40))
	f.Add("a", "x", "app", "$1", uint8(2), uint8(6), uint8(0), uint8(0xe0))
	// vector(n) operands: on either side and both, with the matching modifiers, every operator class, and the
	// spellings the route does not read as one.
	f.Add("a", "x", "app", "$1", uint8(0), uint8(72), uint8(9), uint8(0))
	f.Add("a", "x", "app", "$1", uint8(2), uint8(0), uint8(24), uint8(12))
	f.Add("a", "x", "app", "$1", uint8(0), uint8(72), uint8(5), uint8(16))
	f.Add("a", "x", "app", "$1", uint8(10), uint8(72), uint8(39), uint8(20))
	f.Add("a", "x", "app", "$1", uint8(6), uint8(8), uint8(54), uint8(8))
	f.Add("a", "x", "app", "$1", uint8(15), uint8(72), uint8(9), uint8(0))
	f.Add("a", "x", "app", "$1", uint8(12), uint8(72), uint8(24), uint8(4))
	f.Add("a", "x", "app", "$1", uint8(1), uint8(80), uint8(69), uint8(0x80))
	// a clause with no label (a fold that keeps every series): the head and tail spellings, every aggregation, beside a
	// number, a vector(n), a clause with labels and a nest.
	f.Add("a", "x", "app", "$1", uint8(0), uint8(112), uint8(14), uint8(0))
	f.Add("a", "x", "app", "$1", uint8(1), uint8(232), uint8(104), uint8(0x24))
	f.Add("a", "x", "app", "$1", uint8(2), uint8(112), uint8(2), uint8(0x30))
	f.Add("a", "x", "app", "$1", uint8(3), uint8(0), uint8(89), uint8(0x80))
	f.Add("a", "x", "app", "$1", uint8(0), uint8(112), uint8(6), uint8(0))
	f.Add("a", "x", "app", "$1", uint8(0), uint8(112), uint8(179), uint8(0))
	f.Add("a", "x", "app", "$1", uint8(7), uint8(8), uint8(194), uint8(8))
	f.Add("a", "x", "app", "$1", uint8(0), uint8(112), uint8(239), uint8(0))
	// bool and set operators over two range functions: the route evaluates them, and their text is the translator's.
	f.Add("a", "x", "app", "$1", uint8(15), uint8(0), uint8(0), uint8(0))
	f.Add("a", "x", "app", "$1", uint8(12), uint8(0), uint8(0), uint8(0))
	// A chain whose operand holds a parenthesis in a quoted line filter: the route evaluates the operand as a binary
	// operation of its own, so it is held to the route operation by operation, not to the translator's text for it.
	f.Add("0", "(", "0", "0", uint8('G'), uint8('U'), uint8(0), uint8('F'))
	// A chain with a vector(n) spelled with a blank before its parenthesis, which the route sends on as a query: left
	// to the translator (screenChainVectors).
	f.Add("0", "0", "0", "0", uint8(0x9a), uint8(0xc7), uint8('d'), uint8('E'))
	f.Fuzz(func(t *testing.T, sel, line, label, arg string, opSel, left, right, mod uint8) {
		ident := func(s string) string {
			var b strings.Builder
			for _, r := range s {
				if r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' && b.Len() > 0 {
					b.WriteRune(r)
				}
			}
			if b.Len() == 0 {
				return "x"
			}
			return b.String()
		}
		lbl := ident(label)
		selector := `{app="` + escapeValue(sel) + `"}`
		filter := []string{``, ` |= ` + strconv.Quote(line), ` != ` + strconv.Quote(line), ` | ` + lbl + `="` + escapeValue(line) + `"`}[mod%4]
		// A blank, tab or newline between the function and its parenthesis is a phrase to the translator, which the
		// text screens of the operands leave to it.
		callPad := []string{"", " ", "\t", "\n"}[mod>>5&3]
		inner := []string{"rate", "count_over_time", "bytes_rate", "bytes_over_time", "absent_over_time"}[left%5] + callPad + `(` + selector + filter + `[5m])`
		operand := func(k uint8) string {
			switch k % 15 {
			case 0, 1:
				return inner
			case 2:
				return `sum(` + inner + `)`
			case 3:
				return `sum by (` + lbl + `) (` + inner + `)`
			case 4:
				return `count by (` + lbl + `, app) (` + inner + `)`
			case 5:
				return `max(` + inner + `) by (` + lbl + `)`
			case 6:
				return strconv.Itoa(int(k))
			case 7:
				return []string{"0.5", "-1", "1e3", "100", "2.50"}[k/12%5]
			case 8:
				return `sum without (` + lbl + `) (` + inner + `)`
			case 9:
				// The spellings the proxy's route reads as a vector(n) and the ones it sends on as a query.
				n := strconv.Itoa(int(k))
				return []string{`vector(` + n + `)`, `vector (` + n + `)`, `vector( ` + n + ` )`, `vector(` + n + ` )`}[k/15%4]
			case 10:
				return `(` + inner + ` * 2)`
			case 12:
				return []string{"max", "count", "min", "avg"}[k/15%4] + `(` + inner + `) without (` + lbl + `, pod)`
			case 13:
				return `sum without (` + lbl + `) (sum by (` + lbl + `, app) (` + inner + `))`
			case 14:
				// A clause with no label, in the head and the tail spelling, over every aggregation; with the blanks
				// the translator reads unlike the plan, and next to a clause with a label or a nest the lowering names.
				agg := []string{"sum", "max", "count", "min", "avg"}[k/15%5]
				switch k / 75 % 4 {
				case 1:
					return agg + `(` + inner + `) without ()`
				case 2:
					return agg + ` without ( ) (` + inner + `)`
				case 3:
					return agg + ` without () (sum by (` + lbl + `, app) (` + inner + `))`
				}
				return agg + ` without () (` + inner + `)`
			}
			return `stddev(` + inner + `)`
		}
		op := []string{"/", "*", "+", "-", "%", "^", "==", "!=", ">=", "<=", ">", "<", "and", "or", "unless", "> bool"}[opSel%16]
		matching := []string{``, ` on(` + lbl + `)`, ` ignoring(` + lbl + `)`, ` on()`, ` on(` + lbl + `, app) group_left(` + ident(sel) + `)`,
			` ignoring(` + lbl + `) group_right`, ` on (` + lbl + `)`, ` on(` + lbl + `,app)`}[mod>>2%8]
		q := operand(left>>3) + ` ` + op + matching + ` ` + operand(right)
		if right&0x80 != 0 {
			q = `label_replace(` + q + `, "` + escapeValue(lbl) + `", "` + escapeValue(arg) + `", "` + lbl + `", "` + escapeValue(arg) + `")`
		}
		if mod&0x80 != 0 {
			q = `label_replace(` + operand(right) + `, "d", "` + escapeValue(arg) + `", "` + lbl + `", "(.*)")`
		}
		for _, prof := range rangeProfiles() {
			if lowered, legacy, same, construct, ok := binOpLowering(t, q, prof); ok && construct == "" && !same {
				t.Fatalf("%s: %s:\n lowered %s\n  string %s", prof.name, q, lowered, legacy)
			}
		}
	})
}
