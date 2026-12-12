package logsql_test

import (
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

var testMark = logsql.JSONMark{Sentinel: "__vlp", Flag: "__lvp_perr"}

// parsedMark also counts an empty line and a placeholder as parsed (the unpack check's mark).
var parsedMark = logsql.JSONMark{Sentinel: "__vlp", Flag: "__lvp_perr", Parsed: []string{"", "missing _msg; see x"}}

// The lines a mark counts as parsed get the sentinel right after the unpack, before the line is restored and before
// the raw-row flag, and the lookup leaves them out; every text parses and is not marked twice.
//
// conformance: semantics/unpack-parser-error-not-raised
func TestJSONMarkParsedLines(t *testing.T) {
	const parsed = `format if (_msg:="" OR _msg:="missing _msg; see x") "1" as __vlp`
	for _, tc := range []struct {
		got  func() (string, bool)
		want string
	}{
		{func() (string, bool) { return parsedMark.MarkStats(`job:="sp" | unpack_json | stats count() as c`) }, `| unpack_json | ` + parsed + ` | stats by (__vlp) count() as c`},
		{func() (string, bool) {
			return parsedMark.MarkStats(`job:="sp" | unpack_json | stats by (_stream) sum_len(_msg) as b`)
		}, `| unpack_json | ` + parsed + ` | replace ("{\"__vlp\":1,", "{") at _msg limit 1`},
		{func() (string, bool) { return parsedMark.MarkRows(`job:="sp" | unpack_json`) }, `| unpack_json | ` + parsed + ` | replace ("{\"__vlp\":1,", "{") at _msg limit 1`},
		{func() (string, bool) { return parsedMark.Lookup(`job:="sp"`, 8) }, `unpack_json from __vlm fields (__vlp) | format if (__vlm:="" OR __vlm:="missing _msg; see x") "1" as __vlp | filter NOT __vlp:*`},
	} {
		got, ok := tc.got()
		if !ok || !strings.Contains(got, tc.want) {
			t.Errorf("got %s (%v)\nwant %s", got, ok, tc.want)
			continue
		}
		if _, err := logsql.Parse(got); err != nil {
			t.Errorf("%s does not parse: %v", got, err)
		}
		if _, twice := parsedMark.MarkStats(got); twice {
			t.Errorf("%s: marked twice", got)
		}
	}
	if got, _ := testMark.MarkStats(`job:="sp" | unpack_json | stats count() as c`); strings.Contains(got, "format if") {
		t.Errorf("a mark with no parsed lines writes the format: %s", got)
	}
}

// A stats query gets the splice before its first unpack_json and the sentinel in every stats grouping, the line
// restored only when a later pipe reads it; a shape the mark cannot follow is left alone, and every text it writes
// parses back to the same query.
//
// conformance: semantics/json-parser-error-under-wrappers
func TestJSONMarkStats(t *testing.T) {
	const splice = `replace ("{", "{\"__vlp\":1,") at _msg limit 1 | replace ("{\"__vlp\":1,}", "{\"__vlp\":1}") at _msg limit 1`
	const restore = `replace ("{\"__vlp\":1,", "{") at _msg limit 1 | replace ("{\"__vlp\":1}", "{}") at _msg limit 1`
	for _, tc := range []struct {
		in, want string
		restored bool
	}{
		{`job:="sp" | unpack_json | stats by (_stream) count() as i | math i/60 as r | stats by (app) sum(r)`, `stats by (_stream, __vlp) count() as i | math i/60 as r | stats by (app, __vlp) sum(r)`, false},
		{`job:="sp" | unpack_json | stats count() as c`, `| unpack_json | stats by (__vlp) count() as c`, false},
		{`job:="sp" | unpack_json | stats by (_stream) sum_len(_msg) as b | stats count()`, `stats by (_stream, __vlp) sum_len(_msg) as b`, true},
		{`job:="sp" | unpack_json | filter _msg:~"x" | stats count() as c`, `stats by (__vlp) count() as c`, true},
		{`job:="sp" | math ((_time - 1) % 3) as p | filter p:>1 | unpack_json fields (app) keep_original_fields | stats by (app) count() as c`, `unpack_json fields (app, __vlp) keep_original_fields`, false},
		// A level derivation's conditional unpack comes first: the mark goes around the leaf's plain one.
		{`job:="sp" | unpack_json if (-x:*) from _msg fields (level) result_prefix "__j_" | format if (-x:*) "<__j_level>" as y | unpack_json | stats by (y) count() as c`, `| unpack_json | stats by (y, __vlp) count() as c`, false},
		{`job:="sp" | unpack_json | stats (app) count() as c`, "", false},
		{`job:="sp" | unpack_json | stats by () count() as c`, `stats by (__vlp) count() as c`, false},
		{`job:="sp" | filter _msg:"a | b" | unpack_json | stats count() as c`, `| filter _msg:"a | b" | replace`, false},
		{`job:="sp" | unpack_json | stats by (app) count() as c | sort by (c desc) | limit 2`, "", false},
		{`job:="sp" | unpack_json | limit 9`, "", false},
		{`job:="sp" | unpack_json from x | stats count()`, "", false},
		{`job:="sp" | unpack_logfmt | stats count()`, "", false},
		{`job:="sp" | unpack_json | fields _time, app | stats count()`, `| fields _time, app, __vlp | stats by (__vlp) count()`, false},
		{`job:="sp" | unpack_json | stats count() | fields x`, "", false},
		{`not a query (`, "", false},
	} {
		got, ok := testMark.MarkStats(tc.in)
		if ok != (tc.want != "") {
			t.Errorf("%s: rewritten %v: %s", tc.in, ok, got)
			continue
		}
		if !ok {
			if got != tc.in {
				t.Errorf("%s: changed to %s", tc.in, got)
			}
			continue
		}
		if !strings.Contains(got, tc.want) || !strings.Contains(got, splice) || strings.Contains(got, restore) != tc.restored {
			t.Errorf("%s:\n got %s\nwant %s (restored %v)", tc.in, got, tc.want, tc.restored)
		}
		if _, err := logsql.Parse(got); err != nil {
			t.Errorf("%s: the marked text does not parse: %v", got, err)
		}
		if !keepsText(tc.in, got) {
			t.Errorf("%s: the marked text %s does not keep the query's own text", tc.in, got)
		}
		if _, ok := testMark.MarkStats(got); ok {
			t.Errorf("%s: marked twice", got)
		}
	}
}

// A raw-row read is marked when its rows carry the mark; the lookup reads the stored rows of base that the mark sets,
// oldest first, without the sentinel, the copy or the dropped fields.
//
// conformance: semantics/json-parser-error-under-wrappers
func TestJSONMarkRowsAndLookup(t *testing.T) {
	for in, marked := range map[string]bool{
		`job:="sp" | unpack_json`:                        true,
		`job:="sp" | unpack_json | fields _time, _msg`:   true,
		`job:="sp" | unpack_json | stats count()`:        false,
		`job:="sp" | fields _time, _stream, _msg, level`: false,
	} {
		got, ok := testMark.MarkRows(in)
		if ok != marked || ok && !strings.Contains(got, `format if (NOT __vlp:*) "1" as __lvp_perr | delete __vlp`) || !ok && got != in {
			t.Errorf("MarkRows(%s) = %s, %v", in, got, ok)
		}
	}
	got, ok := testMark.Lookup(`job:="sp" | math ((_time - 1) % 3) as __lvp_window_phase | filter __lvp_window_phase:>1`, 8, "__lvp_window_phase")
	if !ok {
		t.Fatal("no lookup")
	}
	for _, part := range []string{`copy _msg as __vlm`, `replace ("{", "{\"__vlp\":1,") at __vlm limit 1`, `unpack_json from __vlm fields (__vlp)`, `filter NOT __vlp:*`, `delete __vlm, __vlp, __lvp_window_phase`, `sort by (_time)`, `limit 8`} {
		if !strings.Contains(got, part) {
			t.Errorf("lookup %s: no %q", got, part)
		}
	}
	if _, err := logsql.Parse(got); err != nil {
		t.Errorf("the lookup does not parse: %v", err)
	}
	if _, ok := testMark.Lookup(`not a query (`, 8); ok {
		t.Error("a lookup of a broken base")
	}
}

// The census reads of the JSON parser error check: the failing lines that open no JSON object (after JSON
// whitespace) listed by field name and grouped with their oldest row each, and the failing lines that open one, oldest
// first; the line class is read on the stored line, the validity on its copy.
//
// conformance: semantics/parser-error-label-filter-after-format
func TestJSONMarkCensusReads(t *testing.T) {
	base := `job:="sp" | math ((_time - 1) % 3) as __lvp_window_phase | filter __lvp_window_phase:>1`
	names, ok1 := testMark.FailingFieldNames(base, "__lvp_window_phase")
	groups, ok2 := testMark.FailingGroups(base, []string{"_stream", "level", "service.name"}, "__lvp_row", 1001, "__lvp_window_phase")
	objects, ok3 := testMark.FailingObjects(base, 1001, "__lvp_window_phase")
	oldest, ok4 := testMark.Oldest(base, "__lvp_row", "__lvp_window_phase")
	times, ok5 := testMark.FailingObjectTimes(base, 1001, "__lvp_window_phase")
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 {
		t.Fatal("no census read")
	}
	for got, parts := range map[string][]string{
		oldest:  {`filter NOT __vlp:* | delete __vlm, __vlp, __lvp_window_phase | stats row_min(_time) as __lvp_row`},
		times:   {`filter NOT __vlp:* AND _msg:~"^[ \\t\\r\\n]*\\{"`, `| fields _time | limit 1001`},
		names:   {`filter NOT __vlp:* AND NOT _msg:~"^[ \\t\\r\\n]*\\{"`, `delete __vlm, __vlp, __lvp_window_phase | field_names`},
		groups:  {`filter NOT __vlp:* AND NOT _msg:~"^[ \\t\\r\\n]*\\{"`, `| stats by (_stream, level, service.name) row_min(_time) as __lvp_row | limit 1001`},
		objects: {`filter NOT __vlp:* AND _msg:~"^[ \\t\\r\\n]*\\{"`, `| sort by (_time) | limit 1001`},
	} {
		for _, part := range append(parts, `copy _msg as __vlm`, `unpack_json from __vlm fields (__vlp)`) {
			if !strings.Contains(got, part) {
				t.Errorf("census read %s: no %q", got, part)
			}
		}
		if _, err := logsql.Parse(got); err != nil {
			t.Errorf("the census read %s does not parse: %v", got, err)
		}
	}
	if _, ok := testMark.FailingGroups(`not a query (`, nil, "r", 1); ok {
		t.Error("a census of a broken base")
	}
	if _, ok := testMark.FailingObjects(`not a query (`, 1); ok {
		t.Error("a census of a broken base")
	}
	if _, ok := testMark.Oldest(`not a query (`, "r"); ok {
		t.Error("an oldest-row read of a broken base")
	}
	if _, ok := testMark.FailingObjectTimes(`not a query (`, 1); ok {
		t.Error("a census of a broken base")
	}
	if _, ok := testMark.FailingFieldNames(`not a query (`); ok {
		t.Error("a census of a broken base")
	}
	if logsql.ObjectLine().String() != `_msg:~"^[ \\t\\r\\n]*\\{"` {
		t.Errorf("ObjectLine is %s", logsql.ObjectLine())
	}
}

// A filter after the unpack keeps, beside its own lines, a marked line that opens with a brace or JSON whitespace (a
// line cut inside its object, whose keys VictoriaLogs' unpack does not extract and Loki's parser does): a stats query
// counts it in a marked group, a raw-row read flags it "2" ahead of the filter. Filters after the stats, and a query
// with no filter after the unpack, are as before; a regular expression runs only on dropped lines whitespace leads.
//
// conformance: semantics/parser-error-tail-open
func TestJSONMarkExemptsCutObjects(t *testing.T) {
	// AND binds before OR: a brace, or whitespace AND ObjectLine.
	const prefix = `(_msg:="{"* OR (_msg:=" "* OR _msg:="	"* OR _msg:="\r"* OR _msg:="\n"*) AND _msg:~"^[ \\t\\r\\n]*\\{")`
	for _, tc := range []struct {
		in, want string
		rows     bool
	}{
		{`job:="sp" | unpack_json fields (method) | filter method:="GET" | stats by (method) count() as c`, `| filter (method:="GET") or (NOT __vlp:* AND ` + prefix + `) | stats by (method, __vlp) count() as c`, false},
		{`job:="sp" | unpack_json | filter a:="1" or b:~"x" | filter d:* | stats count() as c | filter c:>1`, `| filter (a:="1" or b:~"x") or (NOT __vlp:* AND ` + prefix + `) | filter (d:*) or (NOT __vlp:* AND ` + prefix + `) | stats by (__vlp) count() as c | filter c:>1`, false},
		{`job:="sp" | filter p:>1 | unpack_json | stats count() as c`, `| filter p:>1 | replace`, false},
		{`job:="sp" | unpack_json | filter method:="GET"`, `| delete __vlp | format if (__lvp_perr:="1" AND NOT (method:="GET") AND ` + prefix + `) "2" as __lvp_perr | filter (method:="GET") or (__lvp_perr:="2")`, true},
		{`job:="sp" | unpack_json | fields _time, _msg, method | filter method:="GET"`, `| fields _time, _msg, method, __lvp_perr | format if (__lvp_perr:="1" AND NOT (method:="GET") AND ` + prefix + `) "2" as __lvp_perr | filter (method:="GET") or (__lvp_perr:="2")`, true},
	} {
		mark := testMark.MarkStats
		if tc.rows {
			mark = testMark.MarkRows
		}
		got, ok := mark(tc.in)
		if !ok || !strings.Contains(got, tc.want) {
			t.Errorf("%s:\n got %s (%v)\nwant %s", tc.in, got, ok, tc.want)
			continue
		}
		// The one regular expression of an exemption is ObjectLine's, behind the whitespace prefixes.
		if strings.Count(got, "_msg:~") != strings.Count(tc.in, "_msg:~")+strings.Count(got, `AND _msg:~"^[ \\t\\r\\n]*\\{")`) {
			t.Errorf("%s: a regular expression added outside the exemption: %s", tc.in, got)
		}
		if _, err := logsql.Parse(got); err != nil {
			t.Errorf("%s: the marked text does not parse: %v", got, err)
		}
		if !keepsText(tc.in, got) {
			t.Errorf("%s: the marked text %s does not keep the query's own text", tc.in, got)
		}
	}
	if got := logsql.ObjectPrefix().String(); got != strings.Trim(prefix, "()") {
		t.Errorf("ObjectPrefix is %s", got)
	}
}

// FuzzJSONMark marks fuzzed queries: it never panics, a marked text parses, keeps the query's own text, holds the
// sentinel, and is not marked again.
func FuzzJSONMark(f *testing.F) {
	for _, seed := range []string{
		`a:=b | unpack_json | stats by (_stream) count() as c`,
		`a:=b | unpack_json fields (x, y) keep_original_fields | stats count() | math c/2 as d`,
		`a:=b | math ((_time - 1) % 3) as p | filter p:>1 | unpack_json | limit 9`,
		`a:=b | unpack_json | stats by (_stream) sum_len(_msg) as b | stats count()`,
		`a:=b | unpack_json from x`,
		`* | unpack_json | stats by (a) count() as c | sort by (c) | limit 1`,
		`"x" | unpack_json | fields _msg`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, query string) {
		if len(query) > 4096 {
			return
		}
		for _, mark := range []func(string) (string, bool){testMark.MarkStats, testMark.MarkRows, parsedMark.MarkStats, parsedMark.MarkRows} {
			got, ok := mark(query)
			if !ok {
				if got != query {
					t.Fatalf("an unmarked query changed: %q -> %q", query, got)
				}
				continue
			}
			if !strings.Contains(got, testMark.Sentinel) {
				t.Fatalf("%q: marked without the sentinel: %q", query, got)
			}
			if _, err := logsql.Parse(got); err != nil || !keepsText(query, got) {
				t.Fatalf("%q: the marked text %q does not parse or keep the query's text: %v", query, got, err)
			}
			if _, twice := mark(got); twice {
				t.Fatalf("%q: marked twice", got)
			}
		}
		if lookup, ok := testMark.Lookup(query, 3); ok {
			if _, err := logsql.Parse(lookup); err != nil {
				t.Fatalf("%q: the lookup %q does not parse: %v", query, lookup, err)
			}
		}
	})
}

// keepsText reports whether marked holds every byte of query, in order: the mark only inserts.
func keepsText(query, marked string) bool {
	i := 0
	for j := 0; j < len(marked) && i < len(query); j++ {
		if marked[j] == query[i] {
			i++
		}
	}
	return i == len(query)
}
