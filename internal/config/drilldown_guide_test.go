package config

import (
	"bufio"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// DrilldownTuningGuidePath is the hand-written Logs Drilldown tuning guide
// whose settings table this test holds to the flags and the Helm chart.
const DrilldownTuningGuidePath = "docs/drilldown-tuning.md"

var (
	guideRowRe       = regexp.MustCompile("^\\| `-([a-zA-Z][a-zA-Z0-9._-]*)` \\| ([^|]+) \\| ([^|]+) \\| `([^`]+)` \\|")
	guideFlagRe      = regexp.MustCompile("`-([a-z][a-z0-9.-]*[a-z0-9])`")
	helmArgValueRe   = regexp.MustCompile(`^\s{2}([a-zA-Z][a-zA-Z0-9._-]+):\s*"?([^"#]*?)"?\s*(#.*)?$`)
	guideTableHeader = "| Setting | Default | Chart | Helm value |"
)

// guideChartManaged are the flags the chart sets from a key of its
// cacheHandover block rather than from extraArgs (the chart sizes the grace
// period and the startup probe from them).
var guideChartManaged = map[string]string{
	"cache-shutdown-flush-timeout": "shutdownFlushTimeoutSeconds",
	"cache-startup-warm-bytes":     "startupWarmBytes",
	"cache-startup-warm-timeout":   "startupWarmTimeoutSeconds",
	"cache-startup-peer-restore":   "peerRestore",
}

// helmBlockValues reads the keys a top-level block of the chart's values sets
// (commented examples are not set).
func helmBlockValues(t *testing.T, valuesPath, block string) map[string]string {
	t.Helper()
	file, err := os.Open(valuesPath)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	out := map[string]string{}
	inBlock := false
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, block+":") {
			inBlock = true
			continue
		}
		if inBlock && len(line) > 0 && line[0] != ' ' && line[0] != '#' {
			break
		}
		if !inBlock {
			continue
		}
		if m := helmArgValueRe.FindStringSubmatch(line); m != nil {
			out[m[1]] = strings.TrimSpace(m[2])
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// The Drilldown tuning guide's settings table states each flag's binary
// default, the value the Helm chart sets and the Helm key exactly as the
// binary and the chart have them, and every flag the guide names exists, so
// the hand-written guide cannot drift from the configuration.
// conformance: operator-configurable-limits
func TestDrilldownTuningGuideMatchesFlags(t *testing.T) {
	root := repoRoot(t)
	byName := map[string]Flag{}
	for _, f := range flags(t) {
		byName[f.Name] = f
	}
	valuesPath := filepath.Join(root, "charts", "loki-vl-proxy", "values.yaml")
	chart := helmBlockValues(t, valuesPath, "extraArgs")
	handover := helmBlockValues(t, valuesPath, "cacheHandover")
	raw, err := os.ReadFile(filepath.Join(root, DrilldownTuningGuidePath))
	if err != nil {
		t.Fatal(err)
	}
	guide := string(raw)
	if !strings.Contains(guide, guideTableHeader) {
		t.Fatalf("%s has no settings table starting with %q", DrilldownTuningGuidePath, guideTableHeader)
	}
	rows := 0
	inTable := false
	for _, line := range strings.Split(guide, "\n") {
		if strings.HasPrefix(line, guideTableHeader) {
			inTable = true
			continue
		}
		if !inTable || strings.HasPrefix(line, "| ---") {
			continue
		}
		if !strings.HasPrefix(line, "|") {
			inTable = false
			continue
		}
		m := guideRowRe.FindStringSubmatch(line)
		if m == nil {
			t.Errorf("settings row not in the form | `-flag` | default | chart | `helm key` | ...: %s", line)
			continue
		}
		rows++
		name, def, chartCell, helm := m[1], strings.TrimSpace(m[2]), strings.TrimSpace(m[3]), m[4]
		f, ok := byName[name]
		if !ok {
			t.Errorf("-%s: no such flag", name)
			continue
		}
		if want := defaultCell(f); def != want {
			t.Errorf("-%s: guide default %s, binary default %s", name, def, want)
		}
		wantChart, wantHelm := "—", HelmKeyOf(name)
		if v, ok := chart[name]; ok {
			wantChart = "`" + v + "`"
		}
		if key, ok := guideChartManaged[name]; ok {
			v, set := handover[key]
			if !set {
				t.Errorf("-%s: the chart has no cacheHandover.%s", name, key)
			}
			wantChart, wantHelm = "`"+v+"`", "cacheHandover."+key+" (chart-managed)"
		}
		if chartCell != wantChart {
			t.Errorf("-%s: guide chart value %s, chart sets %s", name, chartCell, wantChart)
		}
		if want := wantHelm; helm != want {
			t.Errorf("-%s: guide Helm value %s, registry %s", name, helm, want)
		}
	}
	if rows < 10 {
		t.Fatalf("settings table has %d rows; the parser is broken", rows)
	}
	for _, m := range guideFlagRe.FindAllStringSubmatch(guide, -1) {
		if _, ok := byName[m[1]]; !ok {
			t.Errorf("%s names -%s, which is not a flag", DrilldownTuningGuidePath, m[1])
		}
	}
}
