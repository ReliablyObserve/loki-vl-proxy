package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// conformance: semantics/nested-value-guard
func TestNestedValueGuardEligibility(t *testing.T) {
	const tail = ` | drop __error__, __error_details__ [1m]))`
	for _, c := range []struct {
		query string
		want  string // the guard, "" for none
	}{
		{`sum by (level, detected_level) (count_over_time({app="a"} | json | error_name="ErrX"` + tail, "error_name=ErrX"},
		{`sum(count_over_time({app="a"} | json | error_name="ErrX" [5m]))`, "error_name=ErrX"},
		{`sum by (level) (rate({app="a"} | json | error_name="ErrX"` + tail, "error_name=ErrX"},
		// Grouped by the label, a label without an underscore or with two, a non-exact filter, logfmt.
		{`sum by (error_name) (count_over_time({app="a"} | json | error_name="ErrX"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | code="ErrX"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | error_type_name="ErrX"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | error_name!="ErrX"` + tail, ""},
		// A regexp that spells only a literal is the exact filter (Loki anchors it). A regexp is guarded too, unless it
		// accepts the empty value, holds an anchor, or spells a quote or a backslash; a negated regexp is not.
		{`sum by (level) (count_over_time({app="a"} | json | error_name=~"ErrX"` + tail, "error_name=ErrX"},
		{`sum by (level) (count_over_time({app="a"} | json | error_name=~"Err.*"` + tail, "error_name=~Err.*"},
		{`sum by (level) (count_over_time({app="a"} | json | error_name=~"(?i)errx"` + tail, "error_name=~(?i)errx"},
		{`sum by (level) (count_over_time({app="a"} | json | error_name=~".*"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | error_name=~"^Err"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | error_name=~"a\\\"b"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | error_name!~"ErrX"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | logfmt | error_name="ErrX"` + tail, ""},
		// Values whose spelling a JSON scalar of another type or VictoriaLogs' number reading shares.
		{`sum by (level) (count_over_time({app="a"} | json | error_name="5"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | error_name="1e5"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | error_name="true"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | error_name="NaN"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | error_name="Inf"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | error_name="a b"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | error_name="[x]"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | error_name="` + strings.Repeat("x", 65) + `"` + tail, ""},
		// A line filter keeps the guard; a keep stage and a second parser leave it out.
		{`sum by (level) (count_over_time({app="a"} |= "x" | json | error_name="ErrX"` + tail, "error_name=ErrX"},
		{`sum by (level) (count_over_time({app="a"} | json | keep level, error_name | error_name="ErrX"` + tail, ""},
		{`sum by (level) (count_over_time({app="a"} | json | logfmt | error_name="ErrX"` + tail, ""},
		// The label filtered twice.
		{`sum by (level) (count_over_time({app="a"} | json | error_name="ErrX" | error_name!="Y"` + tail, ""},
	} {
		plan, ok := compileOrderedJSONMetric(c.query)
		got := ""
		if !ok {
			if c.want != "" {
				t.Fatalf("no plan: %s", c.query)
			}
			continue
		}
		if guards := (&Proxy{}).nestedValueGuards(plan, map[string]string{}); len(guards) == 1 {
			got = guards[0].String()
		} else if len(guards) > 1 {
			t.Fatalf("%s: %d guards", c.query, len(guards))
		}
		if got != c.want {
			t.Errorf("%s: guard %q, want %q", c.query, got, c.want)
		}
	}
	plan, _ := compileOrderedJSONMetric(`sum by (level) (count_over_time({app="a"} | json | error_name="ErrX"` + tail)
	if guards := (&Proxy{}).nestedValueGuards(plan, map[string]string{"error_name": "error.name"}); len(guards) != 0 {
		t.Errorf("a label with a stored spelling has guards %v", guards)
	}
}

// conformance: semantics/nested-value-guard
func TestNestedValueGuardValueSpellings(t *testing.T) {
	for v, want := range map[string]bool{
		"ErrX": true, "a.b": true, "x-1": true, "svc:main": true, "a_b": true,
		"": false, "1": false, "-2.5": false, "1E3": false, "TRUE": false, "null": false, "-Infinity": false, "nan": false,
		"a\"b": false, "a\\b": false, "é": false, "[a]": false,
	} {
		if got := nestedValueGuardValueOK(v); got != want {
			t.Errorf("nestedValueGuardValueOK(%q) = %v, want %v", v, got, want)
		}
	}
}

// markPipes turn exactly the sources holding the value as written into the marker, in both the nested and the
// dotted and top-level spellings, and leave every other source as it is.
//
// conformance: semantics/nested-value-guard
func TestNestedValueGuardMarkPipes(t *testing.T) {
	g := nestedValueGuard{label: "error_name", parent: "error", key: "name", value: "ErrX"}
	for line, want := range map[string]string{
		`{"error":{"name":"ErrX"}}`: `{"error":{"name":@}}`,
		`{"error":{"message":"m","name":"ErrX","stack":"s"},"meta":{"error":{"name":"ErrX"}}}`: `{"error":{"message":"m","name":@,"stack":"s"},"meta":{"error":{"name":@}}}`,
		`{"error_name":"ErrX","error.name":"ErrX"}`:                                            `{"error_name":@,"error.name":@}`,
		`{"error":{"name":"ErrXY"}}`:                                                           `{"error":{"name":"ErrXY"}}`,
		`{"error":{"name":"Err\u0058"}}`:                                                       `{"error":{"name":"Err\u0058"}}`,
		`{"error":{"cause":{"name":"ErrX"}}}`:                                                  `{"error":{"cause":{"name":"ErrX"}}}`,
		`{"error":{"msg":"a {\"name\":\"ErrX\"}","name":"ErrX"}}`:                              `{"error":{"msg":"a {\"name\":\"ErrX\"}","name":@}}`,
	} {
		pipes := g.markPipes()
		rr := pipes[1].(logsql.PipeReplaceRegexp)
		if got := regexp.MustCompile(rr.Regex).ReplaceAllString(line, rr.Replacement); got != want {
			t.Errorf("%s: marked %s, want %s", line, got, want)
		}
	}
}

// guardFields evaluates the guard's filter trees over a line: field values as VictoriaLogs' unpack_json gives them
// (nestedValueGuardVLValue) and _msg. It covers exactly the node kinds the guard builds.
func guardEval(t testing.TB, f logsql.FilterExpr, fields map[string]string) bool {
	t.Helper()
	switch n := f.(type) {
	case logsql.Group:
		return guardEval(t, n.Expr, fields)
	case logsql.AllOf:
		for _, e := range n {
			if !guardEval(t, e, fields) {
				return false
			}
		}
		return true
	case logsql.AnyOfLower:
		for _, e := range n {
			if guardEval(t, e, fields) {
				return true
			}
		}
		return false
	case logsql.Exclude:
		return !guardEval(t, n.Expr, fields)
	case logsql.FieldFilter:
		name := strings.Trim(n.Field, "`")
		v := fields[name]
		switch n.Op {
		case logsql.FieldOpAny:
			return v != ""
		case logsql.FieldOpExact:
			return v == n.Value
		case logsql.FieldOpRegexp:
			return regexp.MustCompile(n.Value).MatchString(v)
		}
	}
	t.Fatalf("guardEval: unexpected node %T %v", f, f)
	return false
}

// nestedValueGuardLokiLabel is Loki's error_name of a JSON line as LogQL documents `| json`: nested objects flattened
// with "_", every other character of a key turned into "_", the first value of a label kept, arrays skipped, a
// scalar as written (a string decoded), a null skipped. It is held to Loki's recorded answers by
// TestNestedValueGuardModelsMatchRecordedOracles.
func nestedValueGuardLokiLabel(line, label string) (string, bool) {
	dec := json.NewDecoder(strings.NewReader(line))
	dec.UseNumber()
	seen := map[string]string{}
	var walk func(prefix string) error
	walk = func(prefix string) error {
		for dec.More() {
			tok, err := dec.Token()
			if err != nil {
				return err
			}
			key := sanitizeModelKey(tok.(string))
			if prefix != "" {
				key = prefix + "_" + key
			}
			tok, err = dec.Token()
			if err != nil {
				return err
			}
			switch v := tok.(type) {
			case json.Delim:
				if v == '{' {
					if err := walk(key); err != nil {
						return err
					}
				} else {
					depth := 1
					for depth > 0 {
						tok, err := dec.Token()
						if err != nil {
							return err
						}
						if d, ok := tok.(json.Delim); ok {
							if d == '[' || d == '{' {
								depth++
							} else {
								depth--
							}
						}
					}
					continue
				}
				if _, err := dec.Token(); err != nil {
					return err
				}
			case string:
				if _, ok := seen[key]; !ok {
					seen[key] = v
				}
			case json.Number:
				if _, ok := seen[key]; !ok {
					seen[key] = v.String()
				}
			case bool:
				if _, ok := seen[key]; !ok {
					seen[key] = map[bool]string{true: "true", false: "false"}[v]
				}
			case nil:
				// Loki skips a null: a later source of the label is read (recorded).
			}
		}
		return nil
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return "", false
	}
	if err := walk(""); err != nil {
		return "", false
	}
	return seen[label], true
}

func sanitizeModelKey(k string) string {
	k = strings.TrimSpace(k)
	b := []byte(k)
	for i, c := range b {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
			b[i] = '_'
		}
	}
	return string(b)
}

// nestedValueGuardVLValue is VictoriaLogs' unpack_json value of a dotted field: nested objects flattened with ".",
// the last value of a path kept, an array value as its JSON text, a string decoded, a null skipped.
func nestedValueGuardVLValue(line, field string) string {
	seen := map[string]string{}
	var walk func(obj []byte, prefix string) bool
	walk = func(obj []byte, prefix string) bool {
		dec := json.NewDecoder(strings.NewReader(string(obj)))
		if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
			return false
		}
		for dec.More() {
			tok, err := dec.Token()
			if err != nil {
				return false
			}
			key := tok.(string)
			if prefix != "" {
				key = prefix + "." + key
			}
			var v json.RawMessage
			if err := dec.Decode(&v); err != nil {
				return false
			}
			switch {
			case v[0] == '{':
				if !walk(v, key) {
					return false
				}
			case v[0] == '"':
				var s string
				_ = json.Unmarshal(v, &s)
				seen[key] = s
			case string(v) == "null":
				// VictoriaLogs skips a null: the value read before stays (recorded).
			default:
				seen[key] = string(v)
			}
		}
		return true
	}
	if !walk([]byte(line), "") {
		return ""
	}
	return seen[field]
}

// nestedValueGuardStatsCount is whether the guarded stats count a line: the top-level label when the body holds it,
// else the nested name mapped onto it (not an array), equal to the value.
func nestedValueGuardStatsCount(line string, g nestedValueGuard) bool {
	top := nestedValueGuardVLValue(line, g.label)
	if top != "" {
		return top == g.value
	}
	nested := nestedValueGuardVLValue(line, g.dotted())
	return nested != "" && !strings.HasPrefix(nested, "[") && nested == g.value
}

// nestedValueGuardOtherwiseFlagged is a line the probes flag whatever the guard says: one VictoriaLogs does not parse
// whole (the spelling probe's sentinel check), a key spelled so that it sanitizes to the label (its alias clause),
// an escape in a key or the label's key twice (the partial-parse probe).
func nestedValueGuardOtherwiseFlagged(line string) bool {
	var v map[string]json.RawMessage
	if json.Unmarshal([]byte(line), &v) != nil || strings.TrimSpace(line) != line {
		return true
	}
	if regexp.MustCompile(orderedJSONKeyAliasPattern([]string{"error_name"})).MatchString(line) {
		return true
	}
	key := jsonKeyPattern("error_name")
	return regexp.MustCompile(orderedJSONEscapedKey).MatchString(line) || regexp.MustCompile(key+`(?s:.*)`+key).MatchString(line)
}

// checkNestedValueGuardLine holds one line to the guard's promise: a line the probes do not flag is counted by the
// guarded stats exactly when Loki's error_name is the value.
func checkNestedValueGuardLine(t testing.TB, line string) {
	t.Helper()
	g := nestedValueGuard{label: "error_name", parent: "error", key: "name", value: "ErrX"}
	if nestedValueGuardOtherwiseFlagged(line) {
		return
	}
	rr := g.markPipes()[1].(logsql.PipeReplaceRegexp)
	fields := map[string]string{"_msg": line, g.dotted(): nestedValueGuardVLValue(line, g.dotted()),
		g.markField(): regexp.MustCompile(rr.Regex).ReplaceAllString(line, rr.Replacement)}
	if guardEval(t, g.risk(g.dotted()), fields) {
		return
	}
	loki, _ := nestedValueGuardLokiLabel(line, g.label)
	if got := nestedValueGuardStatsCount(line, g); got != (loki == g.value) {
		t.Fatalf("not flagged, the stats count it %v where Loki's error_name is %q: %s", got, loki, line)
	}
}

// conformance: semantics/nested-value-guard
func TestNestedValueGuardEdgeLines(t *testing.T) {
	lines := nestedValueGuardOracleLines()
	for _, line := range lines[:nestedValueGuardStoredFrom(lines)] {
		checkNestedValueGuardLine(t, strings.ReplaceAll(line, nestedValueGuardOracleValue, "ErrX"))
	}
}

// TestNestedValueGuardModelsMatchRecordedOracles holds the test models to the recorded oracles: Loki's error_name
// of every oracle line, and the lines VictoriaLogs' guarded stats count.
//
// conformance: semantics/nested-value-guard
func TestNestedValueGuardModelsMatchRecordedOracles(t *testing.T) {
	rec := readNestedValueGuardOracle(t)
	lines := nestedValueGuardOracleLines()
	g := nestedValueGuard{label: "error_name", parent: "error", key: "name", value: nestedValueGuardOracleValue}
	for i, line := range lines[:nestedValueGuardStoredFrom(lines)] {
		if strings.HasPrefix(rec.Loki[i], "!") {
			continue
		}
		var probe map[string]json.RawMessage
		if json.Unmarshal([]byte(line), &probe) != nil || strings.TrimSpace(line) != line {
			continue // the model reads whole objects only
		}
		if got, _ := nestedValueGuardLokiLabel(line, "error_name"); got != rec.Loki[i] {
			t.Errorf("line %d: the Loki model reads %q, Loki %q: %s", i, got, rec.Loki[i], line)
		}
		counted := false
		for _, n := range rec.VL["v1.54.0"].Counted {
			counted = counted || n == i
		}
		if got := nestedValueGuardStatsCount(line, g); got != counted {
			t.Errorf("line %d: the VictoriaLogs model counts it %v, VictoriaLogs %v: %s", i, got, counted, line)
		}
	}
}

// FuzzNestedValueGuard holds the guard's promise on any JSON line: not flagged means counted exactly when Loki's
// error_name is the value. The patterns run in Go's linear-time regexp engine, as in VictoriaLogs.
func FuzzNestedValueGuard(f *testing.F) {
	for _, line := range nestedValueGuardOracleLines() {
		f.Add(line)
	}
	f.Fuzz(func(t *testing.T, line string) {
		if len(line) > 4096 {
			return
		}
		checkNestedValueGuardLine(t, line)
	})
}

// conformance: semantics/nested-value-guard
func TestNestedValueGuardTextsParse(t *testing.T) {
	guarded, old, partial, stats, chain := nestedValueGuardOracleTexts(t)
	for _, text := range []string{guarded, old, partial, stats, chain} {
		if _, err := logsql.Parse(text); err != nil {
			t.Errorf("does not parse: %v\n%s", err, text)
		}
	}
	for _, want := range []string{`(_msg:error _msg:name)`, `result_prefix "__vlng_"`, `"<__vlng_error.name>" as error_name`, "| delete `__vlng_error.name`"} {
		if !strings.Contains(stats, want) {
			t.Errorf("the stats pipes miss %s:\n%s", want, stats)
		}
	}
	if strings.Contains(old, "__vlng_") || strings.Contains(old, `error[._]name`) || !strings.Contains(guarded, `error[._]name`) {
		t.Errorf("the guard is not where it belongs:\nguarded %s\nold %s", guarded, old)
	}
	if n := len(guarded); n > vlDefaultMaxQueryLen {
		t.Errorf("the guarded probe is %d bytes, over VictoriaLogs' default -search.maxQueryLen", n)
	}
	// The pattern grows with the value: the longest value a guard takes still fits.
	g := nestedValueGuard{label: "error_name", parent: "error", key: "name", value: strings.Repeat("x", 64)}
	if n := len(g.risk("`error.name`").String()); n > vlDefaultMaxQueryLen/2 {
		t.Errorf("the guard of a 64-byte value is %d bytes", n)
	}
}

// conformance: semantics/nested-value-guard
func TestNestedValueGuardVerdictKey(t *testing.T) {
	if k := nestedValueGuardsVerdictKey(context.Background()); k != "" {
		t.Errorf("a plan without guards changes its verdict key: %q", k)
	}
	a := withNestedValueGuards(context.Background(), []nestedValueGuard{{label: "error_name", parent: "error", key: "name", value: "A"}})
	b := withNestedValueGuards(context.Background(), []nestedValueGuard{{label: "error_name", parent: "error", key: "name", value: "B"}})
	if nestedValueGuardsVerdictKey(a) == nestedValueGuardsVerdictKey(b) {
		t.Error("two values share a verdict")
	}
	if plain := context.Background(); withoutNestedValueGuards(plain) != plain {
		t.Error("withoutNestedValueGuards changes a context without guards")
	}
	if len(nestedValueGuardsFrom(withoutNestedValueGuards(a))) != 0 {
		t.Error("withoutNestedValueGuards keeps the guards")
	}
}

// guardProbeServer answers the key-spelling probe: the guarded text with refuse (VictoriaLogs' query length refusal)
// or with a row when risky, the text before the guard with a row when oldRisky.
type guardProbeServer struct {
	refuse, risky, oldRisky bool
	mu                      sync.Mutex
	guarded, old            int
}

func (s *guardProbeServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	q := r.Form.Get("query")
	if r.URL.Path != "/select/logsql/query" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.Contains(q, `error[._]name`) {
		s.guarded++
		if s.refuse {
			http.Error(w, "the query length exceeds -search.maxQueryLen", http.StatusBadRequest)
			return
		}
		if s.risky {
			_, _ = w.Write([]byte(`{"_msg":"x"}` + "\n"))
		}
		return
	}
	s.old++
	if s.oldRisky {
		_, _ = w.Write([]byte(`{"_msg":"x"}` + "\n"))
	}
}

// The guarded probe reports its outcome, and a text VictoriaLogs refuses as too long is sent as before the guard.
//
// conformance: semantics/nested-value-guard
func TestNestedValueGuardProbeOutcomes(t *testing.T) {
	g := []nestedValueGuard{{label: "error_name", parent: "error", key: "name", value: "ErrX"}}
	for _, c := range []struct {
		name                 string
		srv                  *guardProbeServer
		risky                bool
		outcome              string
		guardedSent, oldSent int
	}{
		{"clean", &guardProbeServer{}, false, "clean", 1, 0},
		{"risky", &guardProbeServer{risky: true}, true, "risky", 1, 0},
		{"refused, old probe clean", &guardProbeServer{refuse: true}, false, "too_long", 2, 1},
		{"refused, old probe risky", &guardProbeServer{refuse: true, oldRisky: true}, true, "too_long", 2, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(c.srv)
			defer srv.Close()
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.NewDisabled(), LogLevel: "error", MetadataInventoryParallelism: -1})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = p.Shutdown(context.Background()) }()
			rt := newRequestTelemetry()
			ctx := withNestedValueGuards(context.WithValue(context.Background(), requestTelemetryKey, rt), g)
			end := time.Unix(1_800_000_000, 0)
			risky, err := p.orderedJSONKeySpellingRisk(ctx, `{app="a"}`, []string{"level", "error_name"}, map[string]string{}, end.Add(-time.Hour), end)
			if err != nil {
				t.Fatal(err)
			}
			if risky != c.risky {
				t.Errorf("risky %v, want %v", risky, c.risky)
			}
			rt.mu.Lock()
			n := rt.internalOpsByType[internalOperationBreakdownKey("nested_value_guard", c.outcome)]
			rt.mu.Unlock()
			if n != 1 {
				t.Errorf("outcome %s counted %d times", c.outcome, n)
			}
			if c.srv.guarded != c.guardedSent || c.srv.old != c.oldSent {
				t.Errorf("sent %d guarded and %d old probes, want %d and %d", c.srv.guarded, c.srv.old, c.guardedSent, c.oldSent)
			}
		})
	}
}

// The race returns the first exact answer, cancels the other side and counts the outcome; when neither side answers,
// the raw rows' error stands, as without the guard.
//
// conformance: semantics/nested-value-guard
func TestNestedValueGuardRace(t *testing.T) {
	errRaw := errors.New("raw rows over the limit")
	errVL := errors.New("backend failed")
	type side struct {
		delay time.Duration
		body  string
		risky bool
		err   error
	}
	for _, c := range []struct {
		name          string
		raw, guard    side
		want          string
		wantErr       error
		outcome       string
		cancelledSide string
	}{
		{"raw read answers alone", side{delay: 20 * time.Millisecond, body: "raw"}, side{delay: 0, body: "stats"}, "raw", nil, "raw_first", ""},
		{"raw over the limit, stats answer", side{err: errRaw}, side{delay: 20 * time.Millisecond, body: "stats"}, "stats", nil, "stats_first", ""},
		{"guard flags, raw answers late", side{delay: 50 * time.Millisecond, body: "raw"}, side{risky: true}, "raw", nil, "raw_first", ""},
		{"guard flags, raw fails", side{delay: 20 * time.Millisecond, err: errRaw}, side{risky: true}, "", errRaw, "risky", ""},
		{"guard probe fails, raw fails", side{err: errRaw}, side{err: errVL}, "", errRaw, "raw_error", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			rt := newRequestTelemetry()
			ctx := context.WithValue(context.Background(), requestTelemetryKey, rt)
			var rawCancelled, guardCancelled, guardStarted atomic.Bool
			wait := func(ctx context.Context, d time.Duration, cancelled *atomic.Bool) error {
				select {
				case <-time.After(d):
					return nil
				case <-ctx.Done():
					cancelled.Store(true)
					return ctx.Err()
				}
			}
			body, served, disagreement, err := (&Proxy{}).nestedValueGuardRace(ctx,
				func(ctx context.Context) ([]byte, error) {
					if err := wait(ctx, c.raw.delay, &rawCancelled); err != nil {
						return nil, err
					}
					return []byte(c.raw.body), c.raw.err
				},
				func(ctx context.Context) (bool, error) {
					guardStarted.Store(true)
					if c.guard.risky || c.guard.err != nil {
						return c.guard.risky, c.guard.err
					}
					return false, wait(ctx, c.guard.delay, &guardCancelled)
				},
				func(ctx context.Context) ([]byte, bool, bool, error) {
					return []byte(c.guard.body), true, false, ctx.Err()
				})
			// The raw rows' answer comes back as the raw route's (not served by the stats, a parse disagreement), so the
			// caller records it and keeps its steps as without the guard; the stats' answer is served.
			if err != c.wantErr || string(body) != c.want || served != (c.want == "stats") || disagreement != (c.want == "raw") {
				t.Fatalf("got %q served=%v disagreement=%v err=%v, want %q err=%v", body, served, disagreement, err, c.want, c.wantErr)
			}
			rt.mu.Lock()
			n := rt.internalOpsByType[internalOperationBreakdownKey("nested_value_guard", c.outcome)]
			rt.mu.Unlock()
			if n != 1 {
				t.Errorf("outcome %s counted %d times", c.outcome, n)
			}
			if c.want == "raw" && guardStarted.Load() {
				t.Error("the guarded side started beside a raw read that answered")
			}
			switch c.cancelledSide {
			case "raw":
				if !rawCancelled.Load() {
					t.Error("the raw read was not cancelled")
				}
			case "guard":
				if !guardCancelled.Load() {
					t.Error("the guarded side was not cancelled")
				}
			}
		})
	}
}

// When the raw rows fail and the guarded stats need the caller's next attempt (the level chain), the race answers that
// attempt's error, carrying the raw rows' error; the next attempt's race reuses it instead of reading the rows again.
//
// conformance: semantics/nested-value-guard
func TestNestedValueGuardRaceNextAttempt(t *testing.T) {
	errRaw := errors.New("raw rows over the limit")
	rt := newRequestTelemetry()
	ctx := context.WithValue(context.Background(), requestTelemetryKey, rt)
	reads := 0
	raw := func(context.Context) ([]byte, error) { reads++; return nil, errRaw }
	clean := func(context.Context) (bool, error) { return false, nil }
	p := &Proxy{}
	_, served, _, err := p.nestedValueGuardRace(ctx, raw, clean, func(context.Context) ([]byte, bool, bool, error) {
		return nil, false, false, errLevelNotStored
	})
	if served || !errors.Is(err, errLevelNotStored) {
		t.Fatalf("first attempt: served=%v err=%v, want errLevelNotStored", served, err)
	}
	if got := withNestedValueGuardRawErr(ctx, errLevelNotStored); got != ctx {
		t.Error("a plain errLevelNotStored changed the context")
	}
	next := withNestedValueGuardRawErr(ctx, err)
	body, served, _, err := p.nestedValueGuardRace(next, raw, clean, func(context.Context) ([]byte, bool, bool, error) {
		return []byte("chain"), true, false, nil
	})
	if !served || string(body) != "chain" || err != nil {
		t.Fatalf("next attempt: %q served=%v err=%v, want the chain's stats", body, served, err)
	}
	if reads != 1 {
		t.Errorf("the raw rows were read %d times, want once", reads)
	}
	_, _, _, err = p.nestedValueGuardRace(next, raw, clean, func(context.Context) ([]byte, bool, bool, error) {
		return nil, false, false, errors.New("stats failed")
	})
	if err != errRaw {
		t.Errorf("neither side answered: err %v, want the raw rows' error", err)
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	for outcome, want := range map[string]int{"next_attempt": 1, "stats_first": 1, "raw_error": 1} {
		if n := rt.internalOpsByType[internalOperationBreakdownKey("nested_value_guard", outcome)]; n != want {
			t.Errorf("outcome %s counted %d times, want %d", outcome, n, want)
		}
	}
}

// Every text of the per-line split and the regexp guard parses, fits VictoriaLogs' default query length, keeps _msg
// as it is, and deletes its scratch fields; the regexp guard's string pattern cannot run past a closing quote.
// conformance: semantics/nested-value-guard
func TestNestedValueGuardSplitTexts(t *testing.T) {
	texts := nestedValueGuardAllTexts(t)
	for _, text := range texts {
		if _, err := logsql.Parse(text); err != nil {
			t.Errorf("does not parse: %v\n%s", err, text)
		}
		if len(text) > vlDefaultMaxQueryLen {
			t.Errorf("%d bytes, over VictoriaLogs' default -search.maxQueryLen:\n%s", len(text), text)
		}
	}
	g := nestedValueGuard{label: "error_name", parent: "error", key: "name", value: "ErrX"}
	for _, rows := range []bool{false, true} {
		text := appendPipes("", g.splitPipes(rows)...)
		if strings.Contains(text, "at _msg") || !strings.Contains(text, "| delete "+g.storedField()+", "+g.splitField()+", "+g.markField()) {
			t.Errorf("split pipes rewrite _msg or keep a scratch field: %s", text)
		}
	}
	for _, c := range []struct {
		re, pattern string
		ok          bool
	}{
		{`Err.*`, `[^\n"\\]*Err[^\n"\\]*`, true},
		{`Err.*|7`, ``, true},
		{`(?i)errx`, ``, true},
		{`.*`, ``, false},
		{`a|`, ``, true},
		{`^Err`, ``, false},
		{`a\"b`, ``, false},
		{`a\\b`, ``, false},
		{`[^a]+`, ``, true},
		{`(`, ``, false},
	} {
		lokiPattern, pattern, ok := nestedValueGuardRegexp(c.re)
		if ok != c.ok || c.pattern != "" && pattern != c.pattern {
			t.Errorf("%q: %q %q %v, want %q %v", c.re, lokiPattern, pattern, ok, c.pattern, c.ok)
		}
		if !ok {
			continue
		}
		narrowed := regexp.MustCompile(`^"(?:` + pattern + `)"`)
		for _, s := range []string{`"ErrX"`, `"ErrX","x":"y"`, `"a\"ErrX"`, "\"Err\nX\""} {
			if m := narrowed.FindString(s); m != "" && strings.ContainsAny(m[1:len(m)-1], "\"\\\n") {
				t.Errorf("%q: the string pattern runs past a string: %q in %q", c.re, m, s)
			}
		}
	}
	if !reflect.DeepEqual(guardClass([]rune{0, unicode.MaxRune}), []rune{0, '\n' - 1, '\n' + 1, '"' - 1, '"' + 1, '\\' - 1, '\\' + 1, unicode.MaxRune}) {
		t.Errorf("guardClass: %v", guardClass([]rune{0, unicode.MaxRune}))
	}
	plan, _ := compileOrderedJSONMetric(nestedValueGuardQuery)
	guards := []nestedValueGuard{g}
	if !nestedValueGuardSplits(plan, guards, false) || nestedValueGuardSplits(plan, guards, true) || nestedValueGuardSplits(plan, append(guards, g), false) {
		t.Error("a range sum over one guard splits; an instant query or two guards do not")
	}
	merged := map[string]manualSeriesSamples{"x": {}}
	if out, err := (&Proxy{}).addNestedValueGuardRows(context.Background(), plan, merged, `{app="a"}`, time.Unix(0, 0), time.Unix(60, 0), time.Minute); err != nil || len(out) != 1 {
		t.Errorf("no split in ctx: %v %v", out, err)
	}
}

// A split's raw rows are read with the guard's row pipes and added to the stats' series.
// conformance: semantics/nested-value-guard
func TestNestedValueGuardSplitRowsMerge(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	var queries []string
	var mu sync.Mutex
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		queries = append(queries, r.FormValue("query"))
		mu.Unlock()
		if r.URL.Path != "/select/logsql/query" || strings.HasSuffix(r.FormValue("query"), " | limit 1") {
			_, _ = w.Write([]byte("{}\n"))
			return
		}
		for _, ts := range []time.Duration{30 * time.Second, 90 * time.Second} {
			_ = json.NewEncoder(w).Encode(map[string]string{"_time": s0.Add(ts).Format(time.RFC3339Nano), "_stream": `{app="a"}`, "level": "error",
				"_msg": `{"level":"error","error":{"name":"ErrX"},"error_name":"Other"}`})
		}
	}))
	defer backend.Close()
	p := newTestProxy(t, backend.URL)
	plan, _ := compileOrderedJSONMetric(`sum by (level) (count_over_time({app="a"} | json | error_name="ErrX" | drop __error__, __error_details__ [1m]))`)
	g := nestedValueGuard{label: "error_name", parent: "error", key: "name", value: "ErrX"}
	merged, err := p.addNestedValueGuardRows(withNestedValueGuardRows(context.Background(), g), plan, map[string]manualSeriesSamples{}, `{app="a"}`, s0.Add(time.Minute), s0.Add(2*time.Minute), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(merged) != 1 {
		t.Fatalf("series %v", merged)
	}
	for _, s := range merged {
		// Loki's error_name is ErrX for the line (the nested name comes first): both rows count.
		if s.Metric["level"] != "error" || len(s.Samples) != 2 {
			t.Fatalf("series %+v", s)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	// The transport normalizes regexps in these row pipes before sending them.
	want := logsql.GuardRegexpExact(`{app="a"}` + g.texts().splitRows)
	if !strings.Contains(want, " | filter (error_name:*") || !strings.Contains(want, "`__vlns_error.name`:=\"ErrX\"") {
		t.Fatalf("expected row pipes lost their stored-label and parsed-value restrictions: %s", want)
	}
	if len(queries) == 0 || !strings.HasPrefix(queries[len(queries)-1], want) {
		t.Fatalf("the raw rows were not read with the split's row pipes: %v", queries)
	}
}
