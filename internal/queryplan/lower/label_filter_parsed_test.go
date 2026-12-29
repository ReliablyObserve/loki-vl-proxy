package lower

import (
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// parsedLowering is parserLowering held to the string translator byte for byte, the text a flipped query serves. A
// query with a numeric equality the lowering writes as a numeric comparison is not compared: the translator writes the
// exact text of the literal (semantics/label-filter-numeric-equality; TestPlanLowersNumericEquality).
func parsedLowering(t testing.TB, q string, prof parserProfile) (lowered, legacy, construct string, delegated, ok bool) {
	t.Helper()
	lowered, legacy, construct, _, delegated, ok = parsedLoweringSame(t, q, prof)
	return lowered, legacy, construct, delegated, ok
}

// parsedLoweringSame is parsedLowering with same, the lowering's and the translator's queries read alike
// (parserLowering): the text of a `| pattern` stage is the lowering's own (capturemarkers.Stages.Compared).
func parsedLoweringSame(t testing.TB, q string, prof parserProfile) (lowered, legacy, construct string, same, delegated, ok bool) {
	t.Helper()
	lowered, legacy, construct, same, delegated, ok = parserLowering(t, q, prof)
	// So is one with a keep matcher a later stage reads, whose rejected values the lowering blanks
	// (semantics/keep-names-and-matchers).
	if ok && !delegated && (queryWritesNumericEquality(q) || queryWritesKeepBlank(q) || queryWritesKeepStreamValue(q, prof.label)) {
		return "", "", "", false, false, false
	}
	return lowered, legacy, construct, same, delegated, ok
}

// queryWritesNumericEquality is WritesNumericEquality for a query text.
func queryWritesNumericEquality(q string) bool {
	expr, err := logql.Parse(q)
	if err != nil {
		return false
	}
	p, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		return false
	}
	queryplan.Resolve(p)
	return WritesNumericEquality(p)
}

// queryWritesKeepBlank is WritesKeepBlank for a query text.
func queryWritesKeepBlank(q string) bool {
	expr, err := logql.Parse(q)
	if err != nil {
		return false
	}
	p, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		return false
	}
	queryplan.Resolve(p)
	return WritesKeepBlank(p)
}

// queryWritesLevelAfterStage is WritesLevelAfterStage for a query text.
func queryWritesLevelAfterStage(q string) bool {
	expr, err := logql.Parse(q)
	if err != nil {
		return false
	}
	p, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		return false
	}
	queryplan.Resolve(p)
	return WritesLevelAfterStage(p)
}

// queryWritesKeepStreamValue is WritesKeepStreamValue for a query text under the profile's label translator.
func queryWritesKeepStreamValue(q string, label translate.LabelTranslateFunc) bool {
	expr, err := logql.Parse(q)
	if err != nil {
		return false
	}
	p, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		return false
	}
	queryplan.Resolve(p)
	return WritesKeepStreamValue(p, Profile{Label: label})
}

// A label filter after a json or logfmt parser lowers to the query the string translator writes, byte for byte,
// under every profile: the filter pipe of its own, the keys a sanitized label can be stored under, an alias a
// json stage defines rewritten to its key, the stream labels read from their scratch copies, and the name_extracted
// labels read from the second unpack of the keys.
//
// conformance: architecture-syntax-package-layering
func TestPlanLowersLabelFiltersAfterParser(t *testing.T) {
	queries := []string{
		`{app="a"} | json | status >= 500`,
		`{app="a"} | logfmt | level="error"`,
		`{app="a"} | json | a=~"x|y" or b!="z"`,
		`{app="a"} | json | addr=ip("10.0.0.0/8")`,
		`{app="a"} | json | http_status="5"`,
		`{app="a"} | json | http_status!=""`,
		`{app="a"} | json | http_status=""`,
		`{app="a"} | json | http_status=~"x*"`,
		`{app="a"} | json | http_status!~"x|y|"`,
		`{app="a"} | json | a_b_c_d_e_f_g_h="x"`,
		`{app="a"} | json | k8s_pod_name="p"`,
		`{app="a"} | json | k8s.pod.name="p"`,
		`{app="a"} | json | _x_y="p"`,
		`{app="a"} | json | __error__=""`,
		`{app="a"} | json | __error__!="" and __error_details__=~"x.*"`,
		`{app="a"} | logfmt --strict | status>=500 | level="e"`,
		`{app="a"} | json | status>=500 | status<600`,
		`{app="a"} | json | a="1" | a="2"`,
		`{app="a"} | json | a_b="1" and (c_d="2" or e_f!="3")`,
		`{app="a"} | json | a_b="1", c_d="2"`,
		`{app="a"} | json | a_b="1" c_d="2"`,
		`{app="a"} | json | (a_b="1")`,
		`{app="a"} | json |= "x" | a="1"`,
		`{app="a"} | json | a="1" |= "x" | b="2" != "y"`,
		`{app="a"} | json | a="1" |> "<_> x <_> y" | b_c="2"`,
		`{app="a"} | json | drop q | a_b="1"`,
		`{app="a"} | json | a_b="1" | keep a_b`,
		`{app="a"} | json | logfmt | a_b="1"`,
		`{app="a"} | a_b="1" | json | a_b="2"`,
		`{app="a"} | json | level="" | x_y!=""`,
		`{app="a"} | json | a=~".*"`,
		`{app="a"} | json | a=~"a.*"`,
		`{app="a"} | json | d>5s and b<=1KB`,
		// a regexp or pattern parser's labels and the stream labels read after them are text: the translator's exact text
		"{app=\"a\"} | regexp `(?P<m>\\d+)` | m == 5 | pod != 5s",
		"{app=\"a\"} | pattern `<m> <_>` | pod = 1KB | m != 2",
		`{app="a"} | json x="y.z" | x="e"`,
		`{app="a"} | json x="y.z" | x ="e"`,
		`{app="a"} | json x="y.z" | x="e" and y_z="r"`,
		`{app="a"} | json x="y.z", st="status" | st>=500`,
		`{app="a"} | json http_status="a.b" | http_status="1"`,
		`{app="a"} | json | pod_extracted="1"`,
		`{app="a"} | json | service_name_extracted!=""`,
		`{app="a"} | json | logfmt | a_extracted="1" |= "k" | b_extracted=~"p|q"`,
		`{app="a"} | json | a_extracted="1" | logfmt | a_extracted="2"`,
		`{app="a"} | json | pod="p"`,
		`{app="a"} | pod="p" | json | pod!="q"`,
		`{app="a"} | json | logfmt | env=~"p|q" |= "k"`,
		`{app="a"} | json | drop pod | pod="p"`,
		`{app="a"} | json | pod=ip("10.0.0.0/8")`,
		`{app="a", env=~"prod|stg"} | json | status>=500`,
		`{service_name="x", pod!="y"} | logfmt | a_b="1"`,
	}
	for _, prof := range parserProfiles() {
		for _, q := range queries {
			lowered, legacy, construct, same, delegated, ok := parsedLoweringSame(t, q, prof)
			if !ok {
				continue
			}
			if delegated {
				// A stream-labels profile leaves a service_name filter (derived) to the string translator.
				if strings.Contains(q, "service_name") && (construct == "LogSelect label filter service_name" || strings.HasPrefix(construct, "LogSelect level filter")) {
					continue
				}
				t.Errorf("%s: %s: not lowered (%s)", prof.name, q, construct)
				continue
			}
			if !same || (lowered != legacy && !queryLowersPattern(q)) {
				t.Errorf("%s: %s:\n lowered %s\n  string %s", prof.name, q, lowered, legacy)
			}
		}
	}
}

// What the lowering leaves to the string translator after a parser, and why.
//
// conformance: architecture-syntax-package-layering
func TestPlanDelegatesLabelFiltersAfterParser(t *testing.T) {
	for q, construct := range map[string]string{
		// a numeric equality literal with no single reading in Loki and VictoriaLogs.
		`{app="a"} | json | status=0x10`:     numericEqualityConstruct,
		`{app="a"} | json | d!=1d`:           numericEqualityConstruct,
		`{app="a"} | logfmt | b=0.0005KB`:    numericEqualityConstruct,
		`{app="a"} | json | a="1" and b=1_0`: numericEqualityConstruct,
		// the string translator reads the stage text.
		`{app="a"} | json a_b="a_b" | a_b="1"`:      "LogSelect label filter json extraction label",
		`{app="a"} | json a_b | a_b="1"`:            "LogSelect label filter json extraction label",
		`{app="a"} | json x="service_name" | x="1"`: "LogSelect label filter json extraction label",
		`{app="a"} | json x="a b" | x="1"`:          "LogSelect label filter json extraction label",
		`{app="a"} | json | extract ="x"`:           "LogSelect label filter extract name",
		`{app="a"} | extract >5`:                    "LogSelect label filter extract name",
		// the parsers' text is read as naming the labels they extract, flags included.
		`{app="a"} | logfmt --strict | a_extracted="1"`:            "LogSelect label filter _extracted with parser arguments",
		`{app="a"} | json a | a_extracted="1"`:                     "LogSelect label filter _extracted with parser arguments",
		`{app="a"} | json | logfmt --keep-empty | a_extracted="1"`: "LogSelect label filter _extracted with parser arguments",
		// derived labels.
		`{app="a"} | drop detected_level | json | logfmt | detected_level="e"`: levelAfterStageConstruct,
		`{app="a"} | json | service_name="s"`:                                  "LogSelect label filter service_name",
	} {
		lowered, _, construct2, delegated, ok := parsedLowering(t, q, parserProfiles()[0])
		if !ok {
			if construct != "" {
				t.Errorf("%s: no parse", q)
			}
			continue
		}
		switch {
		case construct == "" && delegated:
			t.Errorf("%s: not lowered (%s), want lowered: %s", q, construct2, lowered)
		case construct != "" && (!delegated || construct2 != construct):
			t.Errorf("%s: got %q (delegated %v), want not lowered: %s", q, construct2, delegated, construct)
		}
	}
}

// The builders of the keys a label filter after a parser names are the string translator's.
//
// conformance: architecture-syntax-package-layering
func TestParsedKeyBuilders(t *testing.T) {
	for label, want := range map[string]string{
		"plain":           "plain",
		"a_b":             "a_b a.b a-b",
		"a_b_c":           "a_b_c a.b_c a_b.c a.b.c a-b-c",
		"a_":              "a_ a-",
		"a_b_c_d_e_f_g_h": "a_b_c_d_e_f_g_h a.b.c.d.e.f.g.h a-b-c-d-e-f-g-h",
	} {
		if got := strings.Join(translate.ParsedKeyVariants(label), " "); got != want {
			t.Errorf("ParsedKeyVariants(%q) = %q, want %q", label, got, want)
		}
	}
	for _, c := range []struct {
		label, translated string
		keys              bool
	}{
		{"a_b", "a_b", true}, {"a_b", "a.b", false}, {"ab", "ab", false}, {"_a_b", "_a_b", false}, {"a.b_c", "a.b_c", false},
		{"a-b_c", "a-b_c", false}, {"", "", false}, {"a_b\x00c", "a_b\x00c", false}, {"a_b\x01c", "a_b\x01c", false},
	} {
		if got := translate.ParsedKeysOf(c.label, c.translated); (got != nil) != c.keys {
			t.Errorf("ParsedKeysOf(%q, %q) = %v, want keys %v", c.label, c.translated, got, c.keys)
		}
	}
	re, _ := translate.LookupLabelFilterOp("=~")
	nre, _ := translate.LookupLabelFilterOp("!~")
	eq, _ := translate.LookupLabelFilterOp("=")
	ne, _ := translate.LookupLabelFilterOp("!=")
	gt, _ := translate.LookupLabelFilterOp(">")
	for _, c := range []struct {
		value string
		op    translate.LabelFilterOp
		ip    bool
		want  bool
	}{
		{"", eq, false, true}, {"x", eq, false, false}, {"", ne, false, false}, {"x", ne, false, true},
		{"x*", re, false, true}, {"x+", re, false, false}, {"x*", nre, false, false}, {"x+", nre, false, true},
		{"(", re, false, false}, {"(", nre, false, true}, {"5", gt, false, false}, {"10.0.0.0/8", eq, true, false}, {"10.0.0.0/8", ne, true, false},
	} {
		if got := translate.ParsedKeyMatchesEmpty(c.value, c.op, c.ip); got != c.want {
			t.Errorf("ParsedKeyMatchesEmpty(%q, %+v, %v) = %v, want %v", c.value, c.op, c.ip, got, c.want)
		}
	}
	if op, ok := translate.LookupLabelFilterOp("<>"); ok {
		t.Errorf("LookupLabelFilterOp of an unknown operator = %+v", op)
	}
	if base, ok := translate.ExtractedBase("a_extracted"); !ok || base != "a" {
		t.Errorf("ExtractedBase(a_extracted) = %q, %v", base, ok)
	}
	for _, label := range []string{"_extracted", "extracted", "a.b_extracted", "a_extracted_", "a-b_extracted", ""} {
		if base, ok := translate.ExtractedBase(label); ok && label != "a_extracted_" {
			t.Errorf("ExtractedBase(%q) = %q, want none", label, base)
		}
	}
}

// FuzzLabelFilterAfterParserLowering holds the lowering of label filters after a json or logfmt parser to the string
// translator, byte for byte, on any names, operators, values, trees, parsers and surrounding stages, under profiles
// with and without stream labels: both write the same query, or the lowering leaves the query to the translator. A
// value the translator cuts (translatorReadsStageMarker) is left out; the seed control-chars-in-label-value is one.
//
// conformance: architecture-syntax-package-layering
func FuzzLabelFilterAfterParserLowering(f *testing.F) {
	f.Add("status", "error", "http_status", "x|y", uint8(0), uint8(0), uint8(0))
	f.Add("a_extracted", "", "pod", ".*", uint8(7), uint8(3), uint8(5))
	f.Add("k8s_pod_name", "10.0.0.0/8", "a.b", "é\n\\d", uint8(200), uint8(9), uint8(255))
	profiles := parserProfiles()
	f.Fuzz(func(t *testing.T, n1, v1, n2, v2 string, ops, shape, which uint8) {
		ident := func(s string) string {
			var b strings.Builder
			for _, r := range s {
				if r == '_' || r == '.' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' && b.Len() > 0 {
					b.WriteRune(r)
				}
			}
			if b.Len() == 0 {
				return "x"
			}
			return b.String()
		}
		quote := func(v string, bit uint8) string {
			if bit != 0 && !strings.Contains(v, "`") {
				return "`" + v + "`"
			}
			return strconv.Quote(v)
		}
		leaf := func(name, v string, op, bit uint8) string {
			name = ident(name)
			switch op % 14 {
			case 0:
				return name + "=" + quote(v, bit)
			case 1:
				return name + "!=" + quote(v, bit)
			case 2:
				return name + "=~" + quote(v, bit)
			case 3:
				return name + "!~" + quote(v, bit)
			case 4:
				return name + ">=" + strconv.Itoa(len(v))
			case 5:
				return name + " < " + strconv.Itoa(len(v)) + "s"
			case 6:
				return name + ">" + strconv.Itoa(len(v)) + "KB"
			case 7:
				return name + "==" + strconv.Itoa(len(v))
			case 8:
				return name + "=ip(" + strconv.Quote(v) + ")"
			case 9:
				return name + `!=ip("10.0.0.0/8")`
			case 10:
				return name + `=""`
			case 11:
				return name + `!=""`
			case 12:
				return name + "_extracted" + `="x"`
			}
			return name + "_extracted" + `!~"p|q"`
		}
		parsers := []string{`| json`, `| logfmt`, `| json | logfmt`, `| json ` + ident(n2) + `="` + ident(v2) + `"`, `| logfmt --strict`, `| json a`}
		l1, l2 := leaf(n1, v1, ops, shape>>4), leaf(n2, v2, ops>>4, shape>>5)
		var stage string
		switch shape % 6 {
		case 0:
			stage = l1
		case 1:
			stage = l1 + " and " + l2
		case 2:
			stage = l1 + " or " + l2
		case 3:
			stage = "(" + l1 + ", " + l2 + ") or " + l1
		case 4:
			stage = l1 + " | " + l2
		default:
			stage = l1 + ` |= "k" | ` + l2
		}
		pre := ""
		if which%4 == 0 {
			pre = ` | ` + leaf(n2, v2, ops>>2, 0)
		}
		q := `{app="a"}` + pre + ` ` + parsers[int(which>>2)%len(parsers)] + ` | ` + stage
		if which%5 == 0 {
			q += ` | drop q`
		}
		if translatorReadsStageMarker(q) {
			return // the translator cuts the value (semantics/translator-reads-marker-bytes-in-quoted-value)
		}
		for _, prof := range profiles {
			if lowered, legacy, _, same, delegated, ok := parsedLoweringSame(t, q, prof); ok && !delegated && (!same || (lowered != legacy && !queryLowersPattern(q))) {
				t.Fatalf("%s: %s:\n lowered %s\n  string %s", prof.name, q, lowered, legacy)
			}
		}
	})
}

// A label filter after a json or logfmt parser on a label the translation reads from a stored field spelled with dots
// (an OpenTelemetry attribute: host_id is host.id) reads the stored field where the entry holds it and the parser's key
// otherwise, as Loki's label of that name reads (semantics/otel-name-label-filter-after-parser; the answers are held to
// Loki by TestOTelParsedLabelFilterMatchesLoki in internal/proxy). A label whose translation is not a dotted spelling
// of it, service_name, a filter before the parser and an untranslated label keep their filters.
//
// conformance: semantics/otel-name-label-filter-after-parser
func TestStoredDottedLabelAfterParser(t *testing.T) {
	otel := func(s string) string {
		switch s {
		case "host_id":
			return "host.id"
		case "k8s_pod_name":
			return "k8s.pod.name"
		case "service_name":
			return "service.name"
		case "detected_level":
			return "level"
		case "trace_id":
			return "traceID"
		}
		return s
	}
	for _, tc := range []struct{ q, want string }{
		{`{app="a"} | logfmt | host_id!=""`, `app:="a" | unpack_logfmt | filter ((host.id:* "host.id":!"") OR (NOT host.id:* host_id:!""))`},
		{`{app="a"} | json | host_id="h-1"`, `app:="a" | unpack_json | filter ((host.id:* "host.id":="h-1") OR (NOT host.id:* (host_id:="h-1" OR "host-id":="h-1")))`},
		{`{app="a"} | logfmt | host_id=""`, `app:="a" | unpack_logfmt | filter ((host.id:* "host.id":="") OR (NOT host.id:* (host_id:="" "host-id":="")))`},
		{`{app="a"} | logfmt | host_id!="h-1"`, `app:="a" | unpack_logfmt | filter ((host.id:* -"host.id":="h-1") OR (NOT host.id:* (-host_id:="h-1" -"host-id":="h-1")))`},
		{`{app="a"} | logfmt | k8s_pod_name=~"pod-.*"`, `app:="a" | unpack_logfmt | filter ((k8s.pod.name:* "k8s.pod.name":~"pod-") OR (NOT k8s.pod.name:* (k8s_pod_name:~"pod-" OR "k8s.pod_name":~"pod-" OR "k8s_pod.name":~"pod-" OR "k8s-pod-name":~"pod-")))`},
		// Not one: a filter before the parser, a label the translation does not spell with dots, an untranslated one.
		{`{app="a"} | host_id="h-1" | logfmt`, `app:="a" "host.id":="h-1" | unpack_logfmt`},
		{`{app="a"} | logfmt | trace_id="t"`, `app:="a" | unpack_logfmt | filter traceID:="t"`},
		{`{app="a"} | logfmt | caller="c"`, `app:="a" | unpack_logfmt | filter caller:="c"`},
	} {
		expr, err := logql.Parse(tc.q)
		if err != nil {
			t.Fatal(err)
		}
		p, err := queryplan.Build(expr, queryplan.Inputs{})
		if err != nil {
			t.Fatal(err)
		}
		queryplan.Resolve(p)
		op, err := Plan(p, Profile{Label: otel, Caps: logsql.CapabilitiesFor("v1.54.0")})
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		if got := op.(physical.VLQuery).Text; got != tc.want {
			t.Errorf("%s:\n got  %s\n want %s", tc.q, got, tc.want)
		}
		if _, err := logsql.Parse(op.(physical.VLQuery).Text); err != nil {
			t.Errorf("%s: does not parse: %v", tc.q, err)
		}
		dotted := strings.Contains(tc.want, "NOT ")
		if WritesStoredDottedLabel(p, Profile{Label: otel}) != dotted {
			t.Errorf("%s: WritesStoredDottedLabel %v, want %v", tc.q, !dotted, dotted)
		}
	}
}
