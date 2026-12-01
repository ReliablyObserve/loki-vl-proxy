package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Field value translation (-field-value-translation).
//
// A field can hold several spellings of one value: an ingest pipeline normalizes some sources (production, prd and
// live become prod) while a client still writes the long spelling in its queries and alerts. The configuration names
// one canonical value for each class of spellings. A query value that is an alias is replaced by its canonical value
// before any handler reads the query, so the translation is one value in, one value out: the match is never widened.
// A value that is already canonical, or in no class, is left exactly as sent.
//
// The translation reads the query text, never the stored data. It reaches every place the grammar has a string
// matcher: the matchers of a stream selector ({env="production"}, in a log query, a metric query at any depth, a
// binary expression and a label_replace, and in match[] and match), a label filter in any position of a pipeline
// (| env="staging", with and, or, commas and parentheses, also behind json, logfmt, regexp, pattern, unpack, drop and
// keep), and the matchers of a drop or keep stage. A name that a label_format assigns is the exception for the rest of
// that pipeline: the label then holds a template result, not the stored field.
//
// The matchers = and != are translated by value; =~ and !~ when the regex is a plain alternation of literals
// (production|staging), alone or in one group. Every other regex is left as written.
//
// The text is edited in place, at the string literals only. The parsed query is the definition of the result: the
// edit is applied only when the parse of the edited text is exactly the parse of the query with the same values
// translated (translateChecked), so a query is never partly translated, and a construct the scan does not reach is
// left as sent. A query the validation rejects is never changed, so an error answer names the text as sent.

const (
	maxFieldValueFields  = 64
	maxFieldValueClasses = 1024
	maxFieldValueAliases = 8192
	maxFieldValueLength  = 1024
)

// fieldValueTranslation is the parsed -field-value-translation table: for each VictoriaLogs field, the canonical
// value of every alias.
type fieldValueTranslation struct {
	byField map[string]map[string]string
	// needles are the aliases of every field: a query that holds none of them cannot change.
	needles []string
}

type fieldValueTranslationEntry struct {
	VLField string `json:"vl_field"`
	// Mode is translate (the default): an alias becomes its canonical value, a canonical value passes through.
	Mode    string `json:"mode"`
	Classes []struct {
		Canonical string   `json:"canonical"`
		Aliases   []string `json:"aliases"`
	} `json:"classes"`
}

// parseFieldValueTranslation reads the JSON table: [{"vl_field":"deployment.environment","classes":[{"canonical":
// "prod","aliases":["production","prd"]}]}]. An empty text is no table (nil). A table that is ambiguous fails: an
// alias in two classes, an alias that is another class's canonical value, an empty value.
func parseFieldValueTranslation(text string) (*fieldValueTranslation, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil, nil
	}
	var entries []fieldValueTranslationEntry
	if err := json.Unmarshal([]byte(text), &entries); err != nil {
		return nil, fmt.Errorf("invalid -field-value-translation: %w", err)
	}
	if len(entries) == 0 {
		return nil, nil
	}
	if len(entries) > maxFieldValueFields {
		return nil, fmt.Errorf("invalid -field-value-translation: %d fields, at most %d", len(entries), maxFieldValueFields)
	}
	t := &fieldValueTranslation{byField: make(map[string]map[string]string, len(entries))}
	seen := make(map[string]bool, len(entries))
	classes, aliases := 0, 0
	for _, entry := range entries {
		field := strings.TrimSpace(entry.VLField)
		if field == "" {
			return nil, fmt.Errorf("invalid -field-value-translation: an entry has no vl_field")
		}
		if seen[field] {
			return nil, fmt.Errorf("invalid -field-value-translation: field %q appears twice", field)
		}
		seen[field] = true
		switch entry.Mode {
		case "", "translate":
		default:
			return nil, fmt.Errorf("invalid -field-value-translation: field %q has mode %q, only translate is supported", field, entry.Mode)
		}
		canonicals := make(map[string]bool, len(entry.Classes))
		for _, class := range entry.Classes {
			if err := checkFieldValue(field, "canonical", class.Canonical); err != nil {
				return nil, err
			}
			if canonicals[class.Canonical] {
				return nil, fmt.Errorf("invalid -field-value-translation: field %q has the canonical value %q twice", field, class.Canonical)
			}
			canonicals[class.Canonical] = true
		}
		byAlias := make(map[string]string)
		for _, class := range entry.Classes {
			classes++
			for _, alias := range class.Aliases {
				if err := checkFieldValue(field, "alias", alias); err != nil {
					return nil, err
				}
				if alias == class.Canonical {
					continue // already canonical: nothing to translate
				}
				if canonicals[alias] {
					return nil, fmt.Errorf("invalid -field-value-translation: field %q: the alias %q is the canonical value of another class", field, alias)
				}
				if previous, dup := byAlias[alias]; dup {
					return nil, fmt.Errorf("invalid -field-value-translation: field %q: the alias %q is in the classes %q and %q", field, alias, previous, class.Canonical)
				}
				byAlias[alias] = class.Canonical
				aliases++
				t.needles = append(t.needles, alias)
			}
		}
		if len(byAlias) > 0 {
			t.byField[field] = byAlias
		}
	}
	if classes > maxFieldValueClasses || aliases > maxFieldValueAliases {
		return nil, fmt.Errorf("invalid -field-value-translation: %d classes and %d aliases, at most %d and %d", classes, aliases, maxFieldValueClasses, maxFieldValueAliases)
	}
	if len(t.byField) == 0 {
		return nil, nil
	}
	return t, nil
}

func checkFieldValue(field, kind, value string) error {
	if value == "" {
		return fmt.Errorf("invalid -field-value-translation: field %q has an empty %s", field, kind)
	}
	if len(value) > maxFieldValueLength {
		return fmt.Errorf("invalid -field-value-translation: field %q has a %s of %d bytes, at most %d", field, kind, len(value), maxFieldValueLength)
	}
	return nil
}

// newValue is the canonical value for the value of a matcher on field with the operator op, and whether it
// differs. It is the one rule that the text scan and the check against the parsed tree both apply.
//
//   - = and !=: the canonical value of an alias.
//   - =~ and !~: a regex that is a plain alternation of literals, alone or in one group ((?:a|b) or (a|b)), with each
//     alias in it replaced. Any other regex is left as written.
func (t *fieldValueTranslation) newValue(field, op, value string) (string, bool) {
	aliases := t.byField[field]
	if aliases == nil {
		return "", false
	}
	switch op {
	case "=", "!=":
		canonical, ok := aliases[value]
		return canonical, ok
	case "=~", "!~":
		prefix, body, suffix := splitRegexGroup(value)
		parts := strings.Split(body, "|")
		changed := false
		for i, part := range parts {
			if !plainAlternative(part) {
				return "", false
			}
			if canonical, ok := aliases[part]; ok {
				parts[i] = canonical
				changed = true
			}
		}
		if !changed {
			return "", false
		}
		return prefix + strings.Join(parts, "|") + suffix, true
	}
	return "", false
}

// splitRegexGroup splits (?:a|b) or (a|b), the whole regex in one group with no group inside, into the group
// opening, the alternation and the closing. Any other value is its own alternation.
func splitRegexGroup(value string) (prefix, body, suffix string) {
	for _, open := range [...]string{"(?:", "("} {
		if strings.HasPrefix(value, open) && strings.HasSuffix(value, ")") && len(value) > len(open)+1 {
			inner := value[len(open) : len(value)-1]
			if !strings.ContainsAny(inner, "()") {
				return open, inner, ")"
			}
		}
	}
	return "", value, ""
}

// translate returns query with the alias values of its string matchers replaced, and whether it changed. vlField
// maps a label name of the query to its VictoriaLogs field. It edits the text only, at the string literals, so the
// rest of the query keeps its spelling; translateChecked proves the edit against the parsed query. A query that holds
// no alias costs one scan for each alias and allocates nothing.
func (t *fieldValueTranslation) translate(query string, vlField func(string) string) (string, bool) {
	if t == nil || !t.mayChange(query) {
		return query, false
	}
	s := valueScanner{t: t, q: query, vlField: vlField}
	s.scan()
	if len(s.edits) == 0 {
		return query, false
	}
	var b strings.Builder
	b.Grow(len(query))
	last := 0
	for _, e := range s.edits {
		b.WriteString(query[last:e.start])
		b.WriteString(e.text)
		last = e.end
	}
	b.WriteString(query[last:])
	return b.String(), true
}

// mayChange is the cheap screen of translate. A query with a backslash is always scanned: an alias can be written
// with an escape (produc\x74ion), which holds no needle as text.
func (t *fieldValueTranslation) mayChange(query string) bool {
	if strings.IndexByte(query, '\\') >= 0 {
		return true
	}
	for _, needle := range t.needles {
		if strings.Contains(query, needle) {
			return true
		}
	}
	return false
}

// valueEdit replaces query[start:end], a string literal, by text.
type valueEdit struct {
	start, end int
	text       string
}

// valueScanner finds the string literals of the matchers of a query, in every place the grammar has them: the
// matchers of a stream selector, the string comparisons of a label filter (any boolean combination, with
// parentheses), and the matchers of a drop or keep stage. A label_format that assigns a name blocks that name for the
// rest of its pipeline: the label then holds a template result, not the stored field.
type valueScanner struct {
	t       *fieldValueTranslation
	q       string
	vlField func(string) string
	edits   []valueEdit
	blocked map[string]bool
}

func (s *valueScanner) scan() {
	q := s.q
	for i := 0; i < len(q); {
		switch q[i] {
		case '"', '`':
			i = literalEnd(q, i)
		case '{':
			s.blocked = nil
			if next, ok := s.selector(i); ok {
				i = next
			} else {
				i++
			}
		case '|':
			if i+1 < len(q) && (q[i+1] == '=' || q[i+1] == '~') {
				i += 2 // a line filter: |= and |~
				continue
			}
			i = s.stage(i + 1)
		default:
			i++
		}
	}
}

// candidate records the edit of the literal q[start:end] of a matcher on name, when its value is translated.
func (s *valueScanner) candidate(name, op string, start, end int) {
	if end > len(s.q) || end-start < 2 || s.q[end-1] != s.q[start] {
		return
	}
	field := s.vlField(name)
	if s.blocked[field] {
		return
	}
	value, ok := literalValue(s.q[start:end])
	if !ok {
		return
	}
	if canonical, ok := s.t.newValue(field, op, value); ok {
		s.edits = append(s.edits, valueEdit{start, end, strconv.Quote(canonical)})
	}
}

// selector reads {name op "value", ...} at q[open] and records the matchers it holds. ok is false when the text is
// not a plain selector; then nothing is recorded from it.
func (s *valueScanner) selector(open int) (int, bool) {
	q := s.q
	mark := len(s.edits)
	i := open + 1
	for {
		i = skipSpace(q, i)
		if i >= len(q) {
			s.edits = s.edits[:mark]
			return open, false
		}
		if q[i] == '}' {
			return i + 1, true
		}
		name, next := readName(q, i)
		if name == "" {
			s.edits = s.edits[:mark]
			return open, false
		}
		i = skipSpace(q, next)
		op, next := readMatchOp(q, i)
		if op == "" {
			s.edits = s.edits[:mark]
			return open, false
		}
		i = skipSpace(q, next)
		if i >= len(q) || (q[i] != '"' && q[i] != '`') {
			s.edits = s.edits[:mark]
			return open, false
		}
		end := literalEnd(q, i)
		if end > len(q) {
			s.edits = s.edits[:mark]
			return open, false
		}
		s.candidate(name, op, i, end)
		i = skipSpace(q, end)
		if i < len(q) && q[i] == ',' {
			i++
		}
	}
}

// stageKeywords are the stages whose text is not a label filter.
var stageKeywords = map[string]bool{
	"json": true, "logfmt": true, "regexp": true, "pattern": true, "unpack": true, "line_format": true,
	"label_format": true, "decolorize": true, "unwrap": true, "drop": true, "keep": true,
}

// stage reads what follows a | at q[from] and returns where the main scan goes on.
func (s *valueScanner) stage(from int) int {
	q := s.q
	i := skipSpace(q, from)
	word, next := readName(q, i)
	switch {
	case word == "" && i < len(q) && q[i] == '(':
		return s.labelFilter(i) // a parenthesised label filter
	case word == "":
		return from
	case word == "drop" || word == "keep":
		return s.dropKeep(next)
	case word == "label_format":
		return s.labelFormat(next)
	case stageKeywords[word]:
		return next
	}
	return s.labelFilter(i)
}

// labelFilter reads a label filter expression from q[i]: comparisons joined by and, or, a comma or nothing, with
// parentheses. It stops at the first token the grammar does not allow there (a | or [ or ] or a closing parenthesis
// that has no opening one). A string comparison (= != =~ !~ against a quoted value) is a candidate; a number,
// duration, bytes size, comparison operator, function call or any other token is skipped.
func (s *valueScanner) labelFilter(i int) int {
	q := s.q
	depth := 0
	for i < len(q) {
		i = skipSpace(q, i)
		if i >= len(q) {
			return i
		}
		c := q[i]
		switch {
		case c == '(':
			depth++
			i++
		case c == ')':
			if depth == 0 {
				return i
			}
			depth--
			i++
		case c == ',' || c == '<' || c == '>' || c == '=' || c == '!':
			i++ // a separator, or a comparison operator (or the rest of one)
		case c == '"' || c == '`':
			i = literalEnd(q, i)
		case isNumberStart(c):
			i = skipNumber(q, i)
		case isNameStart(c):
			i = s.filterComparison(i)
		default:
			return i // | [ ] } and anything else ends the stage
		}
	}
	return i
}

func isNumberStart(c byte) bool { return c >= '0' && c <= '9' || c == '.' || c == '-' || c == '+' }

func isNameStart(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c >= 0x80
}

// skipNumber skips a number, a duration or a bytes size (500, 1.5s, 10MB) that starts at q[i].
func skipNumber(q string, i int) int {
	i++
	for i < len(q) && (q[i] >= '0' && q[i] <= '9' || q[i] >= 'a' && q[i] <= 'z' || q[i] >= 'A' && q[i] <= 'Z' || q[i] == '.' || q[i] == '_') {
		i++
	}
	return i
}

// filterComparison reads the name at q[i] of a label filter and what follows it: a string matcher records a
// candidate, anything else (a keyword such as and and or, a function name, the left side of a number comparison)
// only moves on. It returns where the scan goes on.
func (s *valueScanner) filterComparison(i int) int {
	q := s.q
	name, next := readName(q, i)
	j := skipSpace(q, next)
	op, after := readMatchOp(q, j)
	if op == "" || !labelFilterOperator(q, j) {
		return next
	}
	k := skipSpace(q, after)
	if k < len(q) && (q[k] == '"' || q[k] == '`') {
		end := literalEnd(q, k)
		s.candidate(name, op, k, end)
		return end
	}
	return after
}

// dropKeep reads the list of a drop or keep stage after its keyword: bare names and name op "value" matchers.
func (s *valueScanner) dropKeep(i int) int {
	q := s.q
	for {
		i = skipSpace(q, i)
		name, next := readName(q, i)
		if name == "" {
			return i
		}
		i = skipSpace(q, next)
		if op, after := readMatchOp(q, i); op != "" && labelFilterOperator(q, i) {
			k := skipSpace(q, after)
			if k < len(q) && (q[k] == '"' || q[k] == '`') {
				end := literalEnd(q, k)
				s.candidate(name, op, k, end)
				i = end
			} else {
				i = after
			}
		}
		i = skipSpace(q, i)
		if i < len(q) && q[i] == ',' {
			i++
			continue
		}
		return i
	}
}

// labelFormat reads the list of a label_format stage (dst=src or dst="template", comma separated) and blocks each
// destination name for the rest of the pipeline.
func (s *valueScanner) labelFormat(i int) int {
	q := s.q
	for {
		i = skipSpace(q, i)
		name, next := readName(q, i)
		if name == "" {
			return i
		}
		if s.blocked == nil {
			s.blocked = make(map[string]bool)
		}
		s.blocked[s.vlField(name)] = true
		i = skipSpace(q, next)
		if i >= len(q) || q[i] != '=' {
			return i
		}
		i = skipSpace(q, i+1)
		if i < len(q) && (q[i] == '"' || q[i] == '`') {
			i = literalEnd(q, i)
		} else {
			_, i = readName(q, i)
		}
		i = skipSpace(q, i)
		if i < len(q) && q[i] == ',' {
			i++
			continue
		}
		return i
	}
}

// plainAlternative reports a regex alternative that matches only itself: letters, digits, _ and -, and any valid
// UTF-8 text beyond ASCII (no regex metacharacter is outside ASCII).
func plainAlternative(part string) bool {
	if !utf8.ValidString(part) {
		return false
	}
	for i := 0; i < len(part); i++ {
		c := part[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '-', c >= 0x80:
		default:
			return false
		}
	}
	return true
}

func skipSpace(q string, i int) int {
	for i < len(q) && (q[i] == ' ' || q[i] == '\t' || q[i] == '\n' || q[i] == '\r') {
		i++
	}
	return i
}

// readName reads a label name at q[i]: letters, digits, _ and . (a dotted name is a field name), and any non-ASCII byte.
func readName(q string, i int) (string, int) {
	start := i
	for i < len(q) {
		c := q[i]
		// Any non-ASCII byte belongs to a name: Loki's lexer reads names of any Unicode letters, and a one-character
		// name that starts no token. The check against the parsed query settles what the name really is.
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '.' || c >= 0x80 {
			i++
			continue
		}
		break
	}
	if start == i || q[start] >= '0' && q[start] <= '9' {
		return "", start
	}
	return q[start:i], i
}

// readMatchOp reads =~, !~, != or = at q[i]. A == is not a string matcher.
func readMatchOp(q string, i int) (string, int) {
	if i >= len(q) {
		return "", i
	}
	two := ""
	if i+1 < len(q) {
		two = q[i : i+2]
	}
	switch two {
	case "=~", "!~", "!=":
		return two, i + 2
	case "==":
		return "", i
	}
	if q[i] == '=' {
		return "=", i + 1
	}
	return "", i
}

// labelFilterOperator reports a string matcher operator at q[i] (not a comparison such as ==, >, <=).
func labelFilterOperator(q string, i int) bool {
	op, next := readMatchOp(q, i)
	if op == "" {
		return false
	}
	return next >= len(q) || q[next] != '='
}

// literalEnd is the index after the string literal that starts at q[i] (a double-quoted one with backslash escapes,
// or a back-quoted one); len(q)+1 when it is not terminated.
func literalEnd(q string, i int) int {
	quote := q[i]
	for j := i + 1; j < len(q); j++ {
		switch {
		case quote == '"' && q[j] == '\\':
			j++
		case q[j] == quote:
			return j + 1
		}
	}
	return len(q) + 1
}

// literalValue is the value of the string literal lit.
func literalValue(lit string) (string, bool) {
	if len(lit) < 2 {
		return "", false
	}
	if lit[0] == '`' {
		return lit[1 : len(lit)-1], true
	}
	v, err := strconv.Unquote(lit)
	return v, err == nil
}

// translateRequestFieldValues applies the table to the query of a request, and to the selectors of match[] and
// match, after the request rewrite. A query the validation rejects is left as sent.
func (p *Proxy) translateRequestFieldValues(r *http.Request) {
	t := p.fieldValues
	if t == nil {
		return
	}
	// The cache keys, the flights and the multi-tenant fan-out read the raw query. A rewritten request is encoded again
	// by setRequestQuery (parameters sorted, one escaping), and a client sends its parameters in the order it built
	// them, so the alias and the canonical spelling of one request would get two keys and the cached answer of one
	// would not serve the other. Every request gets the one encoding while a table is configured.
	if r.URL.RawQuery != "" {
		r.URL.RawQuery = r.URL.Query().Encode()
	}
	if query := r.FormValue("query"); query != "" {
		if text, ok := p.translateFieldValues(r, query); ok {
			setRequestQuery(r, text)
		}
	}
	for _, key := range [...]string{"match[]", "match"} {
		for i, selector := range r.Form[key] {
			if text, ok := p.translateFieldValues(r, selector); ok {
				r.Form[key][i] = text
				if r.PostForm.Has(key) && i < len(r.PostForm[key]) {
					r.PostForm[key][i] = text
				}
				if values := r.URL.Query(); values.Has(key) && i < len(values[key]) {
					values[key][i] = text
					r.URL.RawQuery = values.Encode()
				}
			}
		}
	}
}

// fieldValueMemoMaxSize bounds the memo of translated queries, as requestTextCacheMaxSize bounds the request text.
const fieldValueMemoMaxSize = 1024

type fieldValueMemoEntry struct{ text, outcome string }

// translateFieldValues is the translation of one query text of a request. The result is a function of the query,
// the table and the names the label translator resolves, so it is memoised by the query as sent and the scope of
// the aliases the translator learned (label_alias_scopes.go) (a rule evaluated every minute costs one lookup); the
// memo is cleared when the field mappings are reloaded.
func (p *Proxy) translateFieldValues(r *http.Request, query string) (string, bool) {
	t := p.fieldValues
	if !t.mayChange(query) {
		return query, false
	}
	lt := p.labelsFor(r.Context())
	key := query
	if id := lt.aliasScopeID(); id != 0 {
		key = strconv.FormatUint(id, 36) + "\x00" + query
	}
	if v, ok := p.fieldValueMemo.Load(key); ok {
		e := v.(fieldValueMemoEntry)
		return p.fieldValueResult(r, query, e, 0)
	}
	start := time.Now()
	if cachedQueryValidation(query).msg != "" {
		return query, false
	}
	text, outcome := t.translateChecked(query, lt.ToVL)
	if outcome == fieldValueTranslated && cachedQueryValidation(text).msg != "" {
		text, outcome = query, fieldValueInvalidText
	}
	e := fieldValueMemoEntry{text, outcome}
	if p.fieldValueMemoSize.Load() < fieldValueMemoMaxSize {
		if _, loaded := p.fieldValueMemo.LoadOrStore(key, e); !loaded {
			p.fieldValueMemoSize.Add(1)
		}
	}
	return p.fieldValueResult(r, query, e, time.Since(start))
}

func (p *Proxy) fieldValueResult(r *http.Request, query string, e fieldValueMemoEntry, took time.Duration) (string, bool) {
	if e.outcome == fieldValueUnchanged {
		return query, false
	}
	p.observeInternalOperation(r.Context(), "field_value_translation", e.outcome, took)
	if e.outcome == fieldValueTranslated {
		return e.text, true
	}
	return query, false
}
