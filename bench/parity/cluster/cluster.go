// Package cluster groups the differing requests of a differential run (bench/parity: run.py's results.jsonl) into
// gap signatures and ranks them; bench/cmd/paritycluster runs it.
//
// Each differing request belongs to exactly one cluster. Its signature is (endpoint class, query shape, kind,
// detail): the query shape is the outer operation plus the parser, stages and filter kinds the query uses (line
// filter, label filter, pattern filter, keep/drop, unwrap, ...), and kind/detail come from the request's most
// fundamental differing facet (status before series before labels before values), with error texts reduced to a
// template. Two requests share a cluster only when they differ from Loki the same way on the same kind of query.
//
// Rank: user impact first (explore- and drilldown-visible before the Grafana datasource path, API-only and edge
// cases), then how many distinct corpus queries hit the signature. A facet the diff marks as a recorded deviation
// carries its registry case id in the detail; such clusters are listed apart and not ranked, and
// conformance/scripts/parity_gaps.py fails when the id is not a registry case whose status says the difference is
// recorded.
//
// The registry claims clusters by id (conformance/registry/cases, gap.clusters), so the id is the hash Python's
// cluster.py gave it: SHA-1 of the signature's JSON text as Python writes it, first 8 hex digits.
package cluster

import (
	"bufio"
	"bytes"
	"crypto/sha1" // #nosec G505 -- a content identifier the registry claims clusters by, not a security control
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strings"
	"unicode"
)

// Row is one line of results.jsonl.
type Row = map[string]any

// ImpactOrder ranks the surfaces that show an answer, most visible first.
var ImpactOrder = []string{"explore-visible", "drilldown-visible", "grafana-datasource", "api-only", "edge"}

// endpointImpact is the surface that shows an endpoint's answer (the registry's consumer lists, narrowed to the first
// one that renders it).
var endpointImpact = map[string]string{
	"query_range": "explore-visible", "query": "grafana-datasource", "labels": "explore-visible",
	"label_values": "explore-visible", "series": "grafana-datasource", "tail": "explore-visible",
	"detected_fields": "drilldown-visible", "detected_field_values": "drilldown-visible",
	"detected_labels": "drilldown-visible", "patterns": "drilldown-visible", "volume": "drilldown-visible",
	"volume_range": "drilldown-visible", "index_stats": "drilldown-visible", "format_query": "api-only",
}

var stages = []string{"json", "logfmt", "pattern", "regexp", "unpack", "line_format", "label_format", "keep", "drop",
	"unwrap", "decolorize", "detected_level"}

// The facet that names a request's difference, most fundamental first: a request whose status differs also differs
// in everything after it.
var priority = []string{"status", "error-text", "result-type", "shape", "order", "entries", "series", "values-set",
	"names", "field", "labels", "category", "line", "values", "points", "stats", "cardinality", "patterns", "format",
	"field-type", "field-parsers", "field-cardinality"}

// Python's re and str classes are Unicode-aware: \s is str.isspace, \w is a letter, a number or "_", \d is a decimal
// digit. Go's are ASCII, so the patterns spell the Unicode classes out.
const (
	pySpace = `[\t\n\v\f\r\x1c-\x1f \x{85}\x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}]`
	pyWord  = `[\p{L}\p{N}_]`
	pyDigit = `\p{Nd}`
)

var (
	stagePatterns = func() []*regexp.Regexp {
		out := make([]*regexp.Regexp, len(stages))
		for i, s := range stages {
			// \b after a stage name (which ends in a word character): the next character is no word character.
			out[i] = regexp.MustCompile(`\|` + pySpace + `*` + regexp.QuoteMeta(s) + `(?:[^\p{L}\p{N}_]|$)`)
		}
		return out
	}()
	labelFilter   = regexp.MustCompile(`\|` + pySpace + `*[A-Za-z_](?:` + pyWord + `|\.)*` + pySpace + `*(?:=~|!~|!=|>=|<=|==|=|>|<)`)
	lineFilter    = regexp.MustCompile(`\|[=~]|[}"` + "`" + `]` + pySpace + `*![=~]` + pySpace + `*["` + "`" + `]`)
	patternFilter = regexp.MustCompile(`\|>|!>`)
	leadingAgg    = regexp.MustCompile(`^` + pySpace + `*([a-z_]+)`)
	quoted        = regexp.MustCompile("(\"[^\"]*\"|'[^']*'|`[^`]*`)")
	number        = regexp.MustCompile(pyDigit + `+(?:\.` + pyDigit + `+)?`)
)

func isPySpace(r rune) bool {
	switch {
	case r >= '\t' && r <= '\r', r >= 0x1c && r <= 0x20, r == 0x85, r == 0xa0, r == 0x1680,
		r >= 0x2000 && r <= 0x200a, r == 0x2028, r == 0x2029, r == 0x202f, r == 0x205f, r == 0x3000:
		return true
	}
	return false
}

// Shape is a coarse query shape: parser and stages, label filter, aggregation.
func Shape(query string) string {
	if query == "" {
		return "-"
	}
	var parts []string
	for i, p := range stagePatterns {
		if p.MatchString(query) {
			parts = append(parts, stages[i])
		}
	}
	if labelFilter.MatchString(query) {
		parts = append(parts, "label-filter")
	}
	if lineFilter.MatchString(query) {
		parts = append(parts, "line-filter")
	}
	if patternFilter.MatchString(query) {
		parts = append(parts, "pattern-filter")
	}
	head := "logs"
	if m := leadingAgg.FindStringSubmatch(query); m != nil && !strings.HasPrefix(strings.TrimLeftFunc(query, isPySpace), "{") {
		head = m[1]
	}
	if len(parts) > 0 {
		return head + "[" + strings.Join(parts, ",") + "]"
	}
	return head
}

func str(row Row, key string) string {
	s, _ := row[key].(string)
	return s
}

func endpointClass(row Row) string {
	switch ep := str(row, "endpoint"); ep {
	case "ds_query":
		return "grafana:ds_query"
	case "resource":
		if v, ok := row["resource_endpoint"]; ok {
			return "grafana:" + pyStr(v)
		}
		return "grafana:resource"
	default:
		return ep
	}
}

func impactOf(row Row) string {
	ep := str(row, "endpoint")
	if ep == "ds_query" || ep == "resource" {
		if strings.HasPrefix(str(row, "origin"), "dd-") {
			return "drilldown-visible"
		}
		return "explore-visible"
	}
	base, ok := endpointImpact[ep]
	if !ok {
		base = "api-only"
	}
	// cluster.py moved a plain-encoded query to grafana-datasource and kept a plain query_range on its base: both
	// are the base already.
	return base
}

// SignatureID is the cluster id of a signature: registry cases claim clusters by it.
func SignatureID(signature []string) string {
	sum := sha1.Sum([]byte(pyJSON(signature))) // #nosec G401 -- see the import
	return hex.EncodeToString(sum[:])[:8]
}

func params(row Row) map[string]any {
	p, _ := row["params"].(map[string]any)
	return p
}

// queryShape is the shape of the request's LogQL (a Grafana resource call has none).
func queryShape(row Row) string {
	if truthy(row["resource"]) {
		return "-"
	}
	q, _ := params(row)["query"].(string)
	return Shape(q)
}

// ErrorTemplate is an error message with its query-specific parts (quoted text, numbers) masked.
func ErrorTemplate(text string) string {
	t := quoted.ReplaceAllLiteralString(pyLower(text), "Q")
	t = number.ReplaceAllLiteralString(t, "N")
	return runes(strings.Join(strings.FieldsFunc(t, isPySpace), " "), 80)
}

// Facet is one difference run.py found in a request.
type Facet = map[string]any

func facets(row Row) []Facet {
	list, _ := row["facets"].([]any)
	out := make([]Facet, 0, len(list))
	for _, f := range list {
		if m, ok := f.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

func rankOf(f Facet) int {
	k := str(f, "kind")
	for i, p := range priority {
		if p == k {
			return i
		}
	}
	return 99
}

// Primary returns the first undocumented facet by priority, or the first documented one, and the others.
func Primary(fs []Facet) (Facet, []Facet) {
	ranked := append([]Facet(nil), fs...)
	sort.SliceStable(ranked, func(i, j int) bool {
		di, dj := truthy(ranked[i]["documented"]), truthy(ranked[j]["documented"])
		if di != dj {
			return !di
		}
		return rankOf(ranked[i]) < rankOf(ranked[j])
	})
	return ranked[0], ranked[1:]
}

func detailOf(item Facet) string {
	detail := pyStr(item["detail"])
	if k := str(item, "kind"); k == "status" || k == "error-text" {
		lokiText, proxyText := sides(pyStr(item["example"]))
		detail = detail + ": " + detailTemplate(proxyText, sameApartFromSeries(lokiText, proxyText))
	}
	if truthy(item["documented"]) {
		detail = detail + " [" + pyStr(item["documented"]) + "]"
	}
	return detail
}

// sides splits a status or error-text facet's example, "loki <text> | proxy <text>", into its two texts (the
// whole example is the proxy's when it has no " | proxy ").
func sides(example string) (loki, proxy string) {
	loki, proxy, found := strings.Cut(example, " | proxy ")
	if !found {
		return "", example
	}
	return strings.TrimPrefix(loki, "loki "), proxy
}

// seriesMarker opens the series a pipeline error names: "pipeline error: '<type>' for series: '{...}'".
const seriesMarker = "for series: '{"

// sameApartFromSeries reports whether both sides fail with a pipeline error that names a series, and their texts are
// the same up to that series: the same error type and template, so only which series is named differs. Loki names
// one series of those that fail, chosen at random (quality/pipeline-error-series-chosen-at-random), so that part
// says nothing about the proxy; any other difference keeps its own cluster.
func sameApartFromSeries(loki, proxy string) bool {
	l, _, lokiNames := strings.Cut(pyLower(loki), seriesMarker)
	p, _, proxyNames := strings.Cut(pyLower(proxy), seriesMarker)
	return lokiNames && proxyNames && l == p
}

var wordRun = regexp.MustCompile(pyWord + `+`)

// maskHex replaces each word (Python's \b on both sides) of six or more hexadecimal digits holding a letter and a
// digit with H: a trace id or another generated value that differs on every run.
func maskHex(text string) string {
	return wordRun.ReplaceAllStringFunc(text, func(w string) string {
		if len(w) < 6 || strings.Trim(w, "0123456789abcdef") != "" || !strings.ContainsAny(w, "abcdef") ||
			!strings.ContainsAny(w, "0123456789") {
			return w
		}
		return "H"
	})
}

// detailTemplate is the template of an error text in a cluster's detail: ErrorTemplate with the generated values
// masked too (maskHex), and with the named series masked (to S) when maskSeries says that series is all the two
// sides' texts differ in. The sweep corpus groups texts by ErrorTemplate, which stays as it was.
func detailTemplate(text string, maskSeries bool) string {
	t := pyLower(text)
	if before, _, named := strings.Cut(t, seriesMarker); maskSeries && named {
		t = before + "for series: S"
	}
	t = quoted.ReplaceAllLiteralString(maskHex(t), "Q")
	t = number.ReplaceAllLiteralString(t, "N")
	return runes(strings.Join(strings.FieldsFunc(t, isPySpace), " "), 80)
}

// SignatureOf is a differing request's signature: endpoint class, query shape, primary facet kind and detail.
func SignatureOf(row Row) []string {
	item, _ := Primary(facets(row))
	return []string{endpointClass(row), queryShape(row), str(item, "kind"), detailOf(item)}
}

// Cluster is one gap signature of a run.
type Cluster struct {
	ID         string
	Signature  []string
	Documented any
	Requests   int
	queries    map[string]bool
	Queries    int
	Sources    map[string]int
	Encodings  map[string]int
	Shapes     map[string]int
	Impacts    map[string]int
	impactSeen []string
	Also       map[string]int
	Examples   []map[string]any
	Impact     string
	Rank       int
}

// Differs reports whether a row differs from Loki (and so belongs to a cluster).
func Differs(row Row) bool {
	return row["verdict"] == "diff" && len(facets(row)) > 0
}

// Clusters groups the differing rows, one cluster per signature, and ranks them.
func Clusters(rows []Row) []*Cluster {
	byID := map[string]*Cluster{}
	var order []*Cluster
	for _, row := range rows {
		if !Differs(row) {
			continue
		}
		item, others := Primary(facets(row))
		query := params(row)["query"]
		for _, alt := range []any{row["resource"], row["origin"], row["id"]} {
			if truthy(query) {
				break
			}
			query = alt
		}
		signature := SignatureOf(row)
		key := SignatureID(signature)
		c := byID[key]
		if c == nil {
			c = &Cluster{ID: key, Signature: signature, Documented: item["documented"], queries: map[string]bool{},
				Sources: map[string]int{}, Encodings: map[string]int{}, Shapes: map[string]int{}, Impacts: map[string]int{},
				Also: map[string]int{}}
			byID[key] = c
			order = append(order, c)
		}
		c.Requests++
		qkey := pyJSON(query)
		c.queries[qkey] = true
		c.Sources[pyStr(row["source"])]++
		encoding, ok := row["encoding"]
		if !ok {
			encoding = "-"
		}
		c.Encodings[pyStr(encoding)]++
		c.Shapes[queryShape(row)]++
		impact := impactOf(row)
		if c.Impacts[impact] == 0 {
			c.impactSeen = append(c.impactSeen, impact)
		}
		c.Impacts[impact]++
		for _, other := range others {
			c.Also[pyStr(other["kind"])+": "+pyStr(other["detail"])]++
		}
		if len(c.Examples) < 3 && !hasExample(c.Examples, qkey) {
			origin, ok := row["origin"]
			if !ok {
				origin = ""
			}
			c.Examples = append(c.Examples, map[string]any{"query": query, "endpoint": row["endpoint"],
				"encoding": row["encoding"], "origin": origin, "excerpt": item["example"]})
		}
	}
	for _, c := range order {
		c.Queries = len(c.queries)
		c.Impact = c.impactSeen[0]
		for _, imp := range c.impactSeen[1:] {
			if impactIndex(imp) < impactIndex(c.Impact) {
				c.Impact = imp
			}
		}
	}
	sort.SliceStable(order, func(i, j int) bool {
		a, b := order[i], order[j]
		if da, db := truthy(a.Documented), truthy(b.Documented); da != db {
			return !da
		}
		if ia, ib := impactIndex(a.Impact), impactIndex(b.Impact); ia != ib {
			return ia < ib
		}
		if a.Queries != b.Queries {
			return a.Queries > b.Queries
		}
		return a.Requests > b.Requests
	})
	rank := 0
	for _, c := range order {
		if !truthy(c.Documented) {
			rank++
			c.Rank = rank
		}
	}
	return order
}

func hasExample(examples []map[string]any, qkey string) bool {
	for _, e := range examples {
		if pyJSON(e["query"]) == qkey {
			return true
		}
	}
	return false
}

func impactIndex(impact string) int {
	for i, s := range ImpactOrder {
		if s == impact {
			return i
		}
	}
	panic(fmt.Sprintf("cluster: impact %q is not in ImpactOrder", impact))
}

func counts(m map[string]int) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// JSON is the cluster as clusters.json holds it.
func (c *Cluster) JSON() map[string]any {
	examples := make([]any, len(c.Examples))
	for i, e := range c.Examples {
		examples[i] = e
	}
	out := map[string]any{"id": c.ID, "signature": c.Signature, "documented": c.Documented, "requests": c.Requests,
		"queries": c.Queries, "sources": counts(c.Sources), "encodings": counts(c.Encodings), "shapes": counts(c.Shapes),
		"impacts": counts(c.Impacts), "also": counts(c.Also), "examples": examples, "impact": c.Impact}
	if !truthy(c.Documented) {
		out["rank"] = c.Rank
	}
	return out
}

// verdicts are the counters of a corpus source.
var verdicts = []string{"requests", "same", "diff", "vacuous", "blocked"}

// Summary counts the requests of each corpus source by verdict: {source: {requests, same, diff, vacuous, blocked}}.
func Summary(rows []Row) (map[string]any, error) {
	total := map[string]map[string]int{}
	for _, row := range rows {
		source := pyStr(row["source"])
		s := total[source]
		if s == nil {
			s = map[string]int{}
			for _, v := range verdicts {
				s[v] = 0
			}
			total[source] = s
		}
		s["requests"]++
		verdict := "blocked"
		if v, ok := row["verdict"]; ok {
			verdict = pyStr(v)
		}
		if _, ok := s[verdict]; !ok || verdict == "requests" {
			return nil, fmt.Errorf("row %s: verdict %q is none of same, diff, vacuous, blocked", pyStr(row["id"]), verdict)
		}
		s[verdict]++
	}
	out := make(map[string]any, len(total))
	for source, s := range total {
		out[source] = counts(s)
	}
	return out, nil
}

// List is the clusters as clusters.json holds them.
func List(clusters []*Cluster) []any {
	list := make([]any, len(clusters))
	for i, c := range clusters {
		list[i] = c.JSON()
	}
	return list
}

// File is clusters.json.
func File(clusters []any, stats map[string]any) string {
	return pyJSONIndent(map[string]any{"summary": stats, "clusters": clusters})
}

// cell is a Markdown table cell: pipes escaped, one line, backticks swapped, cut to limit code points.
func cell(v any, limit int) string {
	text := strings.NewReplacer("|", `\|`, "\n", " ", "`", "'").Replace(pyStr(v))
	if len([]rune(text)) <= limit {
		return text
	}
	return runes(text, limit-3) + "..."
}

func field(v any, key string) any {
	m, _ := v.(map[string]any)
	return m[key]
}

func item(v any, i int) any {
	l, _ := v.([]any)
	if i < len(l) {
		return l[i]
	}
	if s, ok := v.([]string); ok && i < len(s) {
		return s[i]
	}
	return nil
}

func strs(v any) []string {
	switch l := v.(type) {
	case []string:
		return l
	case []any:
		out := make([]string, len(l))
		for i, s := range l {
			out[i] = pyStr(s)
		}
		return out
	}
	return nil
}

// Markdown is report.md: the run's health, its request counts and the top gap signatures. It reads the clusters and
// the counts as clusters.json holds them (List, Summary), so the Python adapter can hand them back.
func Markdown(clusters []any, stats map[string]any, health any, top int) string {
	lines := []string{"# Proxy vs Loki differential run", ""}
	if truthy(health) {
		lines = append(lines, "## Both sides healthy", "", "```", runes(pyJSONIndent(health), 3000), "```", "")
	}
	lines = append(lines, "## Requests", "", "| source | requests | same | differ | both empty | blocked |",
		"|---|---:|---:|---:|---:|---:|")
	sources := make([]string, 0, len(stats))
	for s := range stats {
		sources = append(sources, s)
	}
	sort.Strings(sources)
	for _, source := range sources {
		s := stats[source]
		lines = append(lines, fmt.Sprintf("| %s | %s | %s | %s | %s | %s |", source, pyStr(field(s, "requests")),
			pyStr(field(s, "same")), pyStr(field(s, "diff")), pyStr(field(s, "vacuous")), pyStr(field(s, "blocked"))))
	}
	var gaps, documented []any
	for _, c := range clusters {
		if truthy(field(c, "documented")) {
			documented = append(documented, c)
		} else {
			gaps = append(gaps, c)
		}
	}
	lines = append(lines, "", fmt.Sprintf("## Gap signatures (%d)", len(gaps)), "",
		"| # | id | impact | endpoint | head | kind | detail | queries | requests | example |",
		"|---:|---|---|---|---|---|---|---:|---:|---|")
	if top < 0 { // Python's gaps[:top] with a negative top drops that many from the end
		top = max(len(gaps)+top, 0)
	}
	for _, c := range gaps[:min(top, len(gaps))] {
		example := item(field(c, "examples"), 0)
		sig := strs(field(c, "signature"))
		cells := make([]string, len(sig))
		for i, s := range sig {
			cells[i] = cell(s, 90)
		}
		lines = append(lines, fmt.Sprintf("| %s | `%s` | %s | ", pyStr(field(c, "rank")), pyStr(field(c, "id")),
			pyStr(field(c, "impact")))+strings.Join(cells, " | ")+fmt.Sprintf(" | %s | %s | `%s` — %s |",
			pyStr(field(c, "queries")), pyStr(field(c, "requests")), cell(field(example, "query"), 160),
			cell(field(example, "excerpt"), 160)))
	}
	if len(documented) > 0 {
		lines = append(lines, "", "## Documented deviations (not gaps)", "", "| id | rule | endpoint | detail | requests |",
			"|---|---|---|---|---:|")
		for _, c := range documented {
			sig := strs(field(c, "signature"))
			lines = append(lines, fmt.Sprintf("| `%s` | %s | %s | %s | %s |", pyStr(field(c, "id")),
				pyStr(field(c, "documented")), sig[0], cell(sig[3], 160), pyStr(field(c, "requests"))))
		}
	}
	return strings.Join(lines, "\n") + "\n"
}

// Decode reads one JSON value with its numbers kept as written.
func Decode(raw []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	return v, nil
}

// ReadRows reads results.jsonl: one JSON object per non-blank line.
func ReadRows(r io.Reader) ([]Row, error) {
	var rows []Row
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<30)
	for n := 1; sc.Scan(); n++ {
		line := sc.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		v, err := Decode(line)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", n, err)
		}
		row, ok := v.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("line %d: not a JSON object", n)
		}
		rows = append(rows, row)
	}
	return rows, sc.Err()
}

// LoadRows reads the results.jsonl at path.
func LoadRows(path string) ([]Row, error) {
	f, err := os.Open(path) // #nosec G304 -- the run directory the caller names
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return ReadRows(f)
}

// pyLower is Python's str.lower(): the full lowercase mapping, where U+0130 becomes "i" and a combining dot, and a
// capital sigma at the end of a word becomes the final sigma.
func pyLower(s string) string {
	if isASCII(s) {
		return strings.ToLower(s)
	}
	rs := []rune(s)
	var b strings.Builder
	for i, r := range rs {
		switch {
		case r == 'İ':
			b.WriteString("i\u0307")
		case r == 'Σ' && finalSigma(rs, i):
			b.WriteRune('ς')
		default:
			b.WriteRune(unicode.ToLower(r))
		}
	}
	return b.String()
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func cased(r rune) bool { return unicode.IsUpper(r) || unicode.IsLower(r) || unicode.IsTitle(r) }

func caseIgnorable(r rune) bool {
	return unicode.In(r, unicode.Mn, unicode.Me, unicode.Cf, unicode.Lm, unicode.Sk) ||
		strings.ContainsRune("'.:^`\u00b7\u2018\u2019\u2024\u2027", r)
}

// finalSigma is Unicode's Final_Sigma condition: a cased letter before (skipping case-ignorable ones), none after.
func finalSigma(rs []rune, i int) bool {
	before := false
	for j := i - 1; j >= 0; j-- {
		if !caseIgnorable(rs[j]) {
			before = cased(rs[j])
			break
		}
	}
	if !before {
		return false
	}
	for j := i + 1; j < len(rs); j++ {
		if !caseIgnorable(rs[j]) {
			return !cased(rs[j])
		}
	}
	return true
}
