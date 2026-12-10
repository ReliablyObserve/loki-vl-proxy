package proxy

import (
	"strings"
	"testing"
	"time"
)

// conformance: semantics/logfmt-filter-native-guards
func TestLogfmtFilterClassAdmission(t *testing.T) {
	const sel = `{app="a"}`
	for _, tc := range []struct {
		query string
		key   string
		ok    bool
	}{
		{`sum by (detected_level) (count_over_time(` + sel + ` | logfmt | caller!="" [1m]))`, "caller", true},
		{`sum by (detected_level) (count_over_time(` + sel + ` | logfmt | caller="card" [1m]))`, "caller", true},
		{`sum by (detected_level) (count_over_time(` + sel + ` | logfmt | caller=~"a.*" [1m]))`, "caller", true},
		{`sum by (detected_level) (rate(` + sel + ` | logfmt | caller!="" [1m]))`, "caller", true},
		{`sum by (detected_level) (bytes_over_time(` + sel + ` | logfmt | caller!="" [1m]))`, "caller", true},
		{`sum by (detected_level) (count_over_time(` + sel + ` | logfmt | k8s_pod_name!="" [1m]))`, "k8s_pod_name", true},
		// Not the class: another grouping, a value with a space, an empty-matching filter, a regexp that names a
		// space, a line filter, another function, the json parser, a second stage.
		{`sum by (level) (count_over_time(` + sel + ` | logfmt | caller!="" [1m]))`, "", false},
		{`sum(count_over_time(` + sel + ` | logfmt | caller!="" [1m]))`, "", false},
		{`sum by (detected_level) (count_over_time(` + sel + ` | logfmt | caller="a b" [1m]))`, "", false},
		{`sum by (detected_level) (count_over_time(` + sel + ` | logfmt | caller="" [1m]))`, "", false},
		{`sum by (detected_level) (count_over_time(` + sel + ` | logfmt | caller=~"a b" [1m]))`, "", false},
		{`sum by (detected_level) (count_over_time(` + sel + ` |= "x" | logfmt | caller!="" [1m]))`, "", false},
		{`sum by (detected_level) (count_over_time(` + sel + ` | json | caller!="" [1m]))`, "", false},
		{`sum by (detected_level) (count_over_time(` + sel + ` | logfmt | caller!="" | method="x" [1m]))`, "", false},
		{`sum by (detected_level) (sum_over_time(` + sel + ` | logfmt | caller!="" | unwrap n [1m]))`, "", false},
	} {
		plan, compiled := compileOrderedJSONMetric(tc.query)
		ok := false
		var c logfmtFilterClass
		if compiled {
			c, ok = plan.logfmtFilterClassOf(nil)
		}
		if ok != tc.ok || ok && c.key != tc.key {
			t.Errorf("%s: class %+v ok=%v, want key %q ok=%v", tc.query, c, ok, tc.key, tc.ok)
		}
	}
}

// conformance: semantics/logfmt-filter-native-guards
func TestLogfmtRegexpUTF8Safe(t *testing.T) {
	for pattern, want := range map[string]bool{
		`x.*`:       true,
		`a|x`:       true,
		`[a-z]+`:    true,
		`[^a]+`:     true,
		`.+`:        true,
		`a b`:       false,
		`[a ]`:      false,
		`[^ ]`:      false,
		"\uFFFD":    false,
		`(?i)k`:     true,
		`(?i)abc`:   true,
		`(unclosed`: false,
		`\s`:        false,
	} {
		if got := logfmtRegexpUTF8Safe(pattern); got != want {
			t.Errorf("%q: %v, want %v", pattern, got, want)
		}
	}
}

// conformance: semantics/logfmt-filter-native-guards
func TestLogfmtFilterClassQueries(t *testing.T) {
	plan, ok := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | logfmt | k8s_pod_name!="" [1m]))`)
	if !ok {
		t.Fatal("not compiled")
	}
	c, ok := plan.logfmtFilterClassOf(map[string]string{"k8s_pod_name": "k8s.pod.name"})
	if !ok {
		t.Fatal("not admitted")
	}
	if got := c.valueField(); got != "__vlg_k8s_pod_name" {
		t.Errorf("value field %q", got)
	}
	if !strings.Contains(c.unpackPipe(), `unpack_logfmt fields (k8s_pod_name) result_prefix "__vlg_"`) {
		t.Errorf("unpack pipe %q", c.unpackPipe())
	}
	dirty := c.dirtyFilter().String()
	for _, part := range []string{
		`k8s_pod_name:*`,                     // a stored field of the key's name
		"`k8s.pod.name`:*",                   // a stored name the key maps to
		`_msg:k8s_pod`,                       // an alias word of an underscored key
		`seq("k8s_pod_name","k8s_pod_name")`, // a duplicate key
	} {
		if !strings.Contains(dirty, part) {
			t.Errorf("dirty filter lacks %q:\n%s", part, dirty)
		}
	}
	if !strings.HasPrefix(c.marker(), " | format if (") || !strings.HasSuffix(c.marker(), `"1" as __vlr`) {
		t.Errorf("marker %q", c.marker())
	}
	row := c.rowQuery(`{app="a"}`)
	if !strings.HasSuffix(row, "| delete __vlg_k8s_pod_name") || strings.Count(row, "| filter ") != 2 {
		t.Errorf("row query %q", row)
	}
	// No negated class that holds a letter: VictoriaLogs parses each at 4-15 ms (the Kelvin sign branch spelling).
	for _, text := range []string{dirty, row, c.marker()} {
		if strings.Contains(text, `[^a-z`) || strings.Contains(text, `A-Za-z]`) {
			t.Errorf("a letter class in the guards: %s", text)
		}
	}
}

func TestLogfmtLegacyProbeHeadFor(t *testing.T) {
	for window, want := range map[time.Duration]time.Duration{
		time.Hour:        0,
		2 * time.Hour:    0,
		6 * time.Hour:    logfmtLegacyProbeGrace,
		24 * time.Hour:   logfmtLegacyProbeGrace,
		90 * time.Minute: 0,
		3*time.Hour + 1:  logfmtLegacyProbeGrace,
	} {
		if got := logfmtLegacyProbeHeadFor(window); got != want {
			t.Errorf("window %v: head %v, want %v", window, got, want)
		}
	}
}

// BenchmarkLogfmtFilterClassQueries measures the class's own new code: admitting a plan and writing the marker, the
// row query and the pipeline text a request sends.
func BenchmarkLogfmtFilterClassQueries(b *testing.B) {
	plan, ok := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | logfmt | caller!="" [1m]))`)
	if !ok {
		b.Fatal("not compiled")
	}
	b.ReportAllocs()
	for b.Loop() {
		c, ok := plan.logfmtFilterClassOf(nil)
		if !ok {
			b.Fatal("not admitted")
		}
		_ = c.marker()
		_ = c.rowQuery(`{app="a"}`)
		_ = c.prefilter() + c.unpackPipe()
	}
}
