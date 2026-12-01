package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Field value translation (-field-value-translation).
//
// A field can hold several spellings of one value: an ingest pipeline normalizes some sources (production, prd and
// live become prod) while a client still writes the long spelling in its queries and alerts. The configuration names
// one canonical value for each class of spellings. A query value that is an alias is replaced by its canonical value
// before any handler reads the query, so the translation is one value in, one value out: the match is never widened.
// A value that is already canonical, or in no class, is left exactly as sent.
//
// The translation reads the query text, never the stored data, and only these places:
//   - the matchers of a stream selector ({env="production"}, also in a metric query and in match[]);
//   - a label filter stage written before any stage that can add or rename a label (| env="staging").
//
// The matchers = and != are translated by value; =~ and !~ only when the regex is a plain alternation of literals
// (production|staging). A query the validation rejects is never changed, so an error answer names the text as sent.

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

// translate returns query with the alias values of its stream selectors and early label filters replaced, and
// whether it changed. vlField maps a label name of the query to its VictoriaLogs field. A query with no alias in it
// costs one scan for each alias and allocates nothing.
func (t *fieldValueTranslation) translate(query string, vlField func(string) string) (string, bool) {
	if t == nil || !t.mayChange(query) {
		return query, false
	}
	var edits []valueEdit
	s := valueScanner{t: t, q: query, vlField: vlField}
	edits = s.scan(edits)
	if len(edits) == 0 {
		return query, false
	}
	var b strings.Builder
	b.Grow(len(query))
	last := 0
	for _, e := range edits {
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

type valueScanner struct {
	t       *fieldValueTranslation
	q       string
	vlField func(string) string
	// labelsChanged is set after a stage that can add, rename or drop a label: a label filter behind it may read a
	// parsed label, not the stored field.
	labelsChanged bool
}

func (s *valueScanner) scan(edits []valueEdit) []valueEdit {
	q := s.q
	for i := 0; i < len(q); {
		switch c := q[i]; c {
		case '"', '`':
			i = literalEnd(q, i)
		case '{':
			s.labelsChanged = false
			var next int
			var ok bool
			edits, next, ok = s.selector(edits, i)
			if ok {
				i = next
			} else {
				i++
			}
		case '|':
			if i+1 < len(q) && (q[i+1] == '=' || q[i+1] == '~') {
				i += 2 // a line filter: |= and |~
				continue
			}
			var next int
			edits, next = s.stage(edits, i+1)
			i = next
		default:
			i++
		}
	}
	return edits
}

// selector reads {name op "value", ...} at q[open] and translates the matchers it holds. ok is false when the text is
// not a plain selector; then nothing is translated from it.
func (s *valueScanner) selector(edits []valueEdit, open int) ([]valueEdit, int, bool) {
	q := s.q
	var found []valueEdit
	i := open + 1
	for {
		i = skipSpace(q, i)
		if i >= len(q) {
			return edits, open, false
		}
		if q[i] == '}' {
			return append(edits, found...), i + 1, true
		}
		name, next := readName(q, i)
		if name == "" {
			return edits, open, false
		}
		i = skipSpace(q, next)
		op, next := readMatchOp(q, i)
		if op == "" {
			return edits, open, false
		}
		i = skipSpace(q, next)
		if i >= len(q) || (q[i] != '"' && q[i] != '`') {
			return edits, open, false
		}
		end := literalEnd(q, i)
		if end > len(q) || q[end-1] != q[i] || end-i < 2 {
			return edits, open, false
		}
		if e, ok := s.matcherEdit(name, op, i, end); ok {
			found = append(found, e)
		}
		i = skipSpace(q, end)
		if i < len(q) && q[i] == ',' {
			i++
		}
	}
}

// stage reads what follows a | at q[from]. A label filter written before any label-changing stage is translated;
// every other stage only moves the scan on (its strings are skipped by the caller's loop).
func (s *valueScanner) stage(edits []valueEdit, from int) ([]valueEdit, int) {
	q := s.q
	i := skipSpace(q, from)
	name, next := readName(q, i)
	if name == "" {
		return edits, from
	}
	j := skipSpace(q, next)
	if op, _ := readMatchOp(q, j); op == "" || !labelFilterOperator(q, j) {
		// A stage with a keyword (json, logfmt, drop, label_format, ...): the labels may change behind it.
		if name != "line_format" && name != "decolorize" {
			s.labelsChanged = true
		}
		return edits, next
	}
	if s.labelsChanged {
		return edits, next
	}
	// A label filter: name op "value" [and|or|, name op "value"]...
	for {
		op, afterOp := readMatchOp(q, j)
		if op == "" || !labelFilterOperator(q, j) {
			return edits, next
		}
		k := skipSpace(q, afterOp)
		if k >= len(q) || (q[k] != '"' && q[k] != '`') {
			return edits, next
		}
		end := literalEnd(q, k)
		if end > len(q) || q[end-1] != q[k] || end-k < 2 {
			return edits, next
		}
		if e, ok := s.matcherEdit(name, op, k, end); ok {
			edits = append(edits, e)
		}
		next = end
		m := skipSpace(q, end)
		switch {
		case m < len(q) && q[m] == ',':
			m++
		case hasWord(q, m, "and"):
			m += 3
		case hasWord(q, m, "or"):
			m += 2
		default:
			return edits, next
		}
		m = skipSpace(q, m)
		name, next = readName(q, m)
		if name == "" {
			return edits, end
		}
		j = skipSpace(q, next)
	}
}

// matcherEdit is the edit of the string literal q[start:end] of a matcher on name, when its value is translated.
func (s *valueScanner) matcherEdit(name, op string, start, end int) (valueEdit, bool) {
	aliases := s.t.byField[s.vlField(name)]
	if aliases == nil {
		return valueEdit{}, false
	}
	value, ok := literalValue(s.q[start:end])
	if !ok {
		return valueEdit{}, false
	}
	switch op {
	case "=", "!=":
		canonical, ok := aliases[value]
		if !ok {
			return valueEdit{}, false
		}
		return valueEdit{start, end, strconv.Quote(canonical)}, true
	default: // =~ and !~: a plain alternation of literals only
		parts := strings.Split(value, "|")
		changed := false
		for i, part := range parts {
			if !plainAlternative(part) {
				return valueEdit{}, false
			}
			if canonical, ok := aliases[part]; ok {
				parts[i] = canonical
				changed = true
			}
		}
		if !changed {
			return valueEdit{}, false
		}
		return valueEdit{start, end, strconv.Quote(strings.Join(parts, "|"))}, true
	}
}

// plainAlternative reports a regex alternative that matches only itself: no regex metacharacter.
func plainAlternative(part string) bool {
	for i := 0; i < len(part); i++ {
		c := part[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '-':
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

// readName reads a label name at q[i]: letters, digits, _ and . (a dotted name is a field name).
func readName(q string, i int) (string, int) {
	start := i
	for i < len(q) {
		c := q[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '.' {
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
	// "= =" cannot occur; a following = would make it a comparison.
	return next >= len(q) || q[next] != '='
}

func hasWord(q string, i int, word string) bool {
	if i+len(word) > len(q) || q[i:i+len(word)] != word {
		return false
	}
	end := i + len(word)
	return end == len(q) || q[end] == ' ' || q[end] == '\t' || q[end] == '\n' || q[end] == '('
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

func (p *Proxy) translateFieldValues(r *http.Request, query string) (string, bool) {
	t := p.fieldValues
	if !t.mayChange(query) {
		return query, false
	}
	start := time.Now()
	if cachedQueryValidation(query).msg != "" {
		return query, false
	}
	text, ok := t.translate(query, p.labelTranslator.ToVL)
	if !ok {
		return query, false
	}
	if cachedQueryValidation(text).msg != "" {
		p.observeInternalOperation(r.Context(), "field_value_translation", "refused", time.Since(start))
		return query, false
	}
	p.observeInternalOperation(r.Context(), "field_value_translation", "translated", time.Since(start))
	return text, true
}
