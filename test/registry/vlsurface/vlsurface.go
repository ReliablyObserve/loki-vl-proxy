// Package vlsurface recomputes which VictoriaLogs pipes and stats functions the proxy emits, for the
// inventory file conformance/registry/generated/vl/logsql-surface.json (the offline mode of the
// conformance gate's surface step).
//
// A file of the proxy's LogsQL builders counts for a construct when one of its Go string literals holds
// it (a pipe as "| name", a stats function as "name("), when it builds a logsql AST type whose String
// method writes it, or, for a stats function, when the translator picks the name from a table. Literals
// written as regular expressions are LogQL the proxy reads, not LogsQL it writes, and are skipped.
//
// The Python script this replaces read every source file once per construct; this reads each file once.
// Word and space tests follow Python's str rules (Unicode letters, digits and underscore; str.isspace),
// and text is read the way Python's open() reads it (invalid UTF-8 dropped, CR and CRLF become LF), so
// the two agree byte for byte on the same tree.
package vlsurface

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Where the proxy builds LogsQL, the AST file whose String methods write it, and the directory whose name
// tables map a LogQL function to the stats function it emits.
var (
	Emitters = []string{"internal/translator", "internal/translate", "internal/proxy"}
	ASTFile  = "internal/logsql/ast.go"
)

const tablesDir = "internal/translator"

// readText reads a file as Python's open(path, encoding="utf-8", errors="ignore") does.
func readText(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	s := strings.ToValidUTF8(string(raw), "")
	if strings.Contains(s, "\r") {
		s = strings.ReplaceAll(s, "\r\n", "\n")
		s = strings.ReplaceAll(s, "\r", "\n")
	}
	return s, nil
}

// isWord is Python's \w for str patterns.
func isWord(r rune) bool {
	return r == '_' || unicode.IsLetter(r) || unicode.IsNumber(r)
}

// isSpace is Python's \s for str patterns (str.isspace).
func isSpace(r rune) bool {
	return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f)
}

func skipSpace(s string, i int) int {
	for i < len(s) {
		r, n := utf8.DecodeRuneInString(s[i:])
		if !isSpace(r) {
			break
		}
		i += n
	}
	return i
}

func wordRun(s string, i int) int {
	j := i
	for j < len(s) {
		r, n := utf8.DecodeRuneInString(s[j:])
		if !isWord(r) {
			break
		}
		j += n
	}
	return j
}

func prevRune(s string, i int) (rune, bool) {
	if i == 0 {
		return 0, false
	}
	r, _ := utf8.DecodeLastRuneInString(s[:i])
	return r, true
}

// goLiterals lists the interpreted and raw string literals of Go source, in order, still escaped.
// Comments and rune literals are skipped, so a quote inside them never shifts the pairing.
func goLiterals(text string) []string {
	var out []string
	i, n := 0, len(text)
	for i < n {
		c := text[i]
		switch {
		case strings.HasPrefix(text[i:], "//"):
			j := strings.IndexByte(text[i:], '\n')
			if j < 0 {
				i = n
			} else {
				i += j
			}
		case strings.HasPrefix(text[i:], "/*"):
			j := strings.Index(text[i+2:], "*/")
			if j < 0 {
				i = n
			} else {
				i += 2 + j + 2
			}
		case c == '\'':
			j := i + 1
			for j < n && text[j] != '\'' {
				if text[j] == '\\' {
					j += 2
				} else {
					j++
				}
			}
			i = j + 1
		case c == '"':
			j := i + 1
			for j < n && text[j] != '"' && text[j] != '\n' {
				if text[j] == '\\' && j+1 < n {
					j += 2
				} else {
					j++
				}
			}
			end := j
			if end > n {
				end = n
			}
			out = append(out, text[i+1:end])
			i = j + 1
		case c == '`':
			j := strings.IndexByte(text[i+1:], '`')
			if j < 0 {
				j = n
			} else {
				j += i + 1
			}
			out = append(out, text[i+1:j])
			i = j + 1
		default:
			i++
		}
	}
	return out
}

// matches reports whether a literal holds the construct: a pipe as `|\s*name\b`, a stats function as
// `(?:^|[^\w.])name\s*\((?!\{)`.
func matches(kind, name, v string) bool {
	if kind == "pipe" {
		for from := 0; ; {
			k := strings.IndexByte(v[from:], '|')
			if k < 0 {
				return false
			}
			p := skipSpace(v, from+k+1)
			if strings.HasPrefix(v[p:], name) && wordBoundaryAfter(v, p+len(name)) {
				return true
			}
			from += k + 1
		}
	}
	for from := 0; ; {
		k := strings.Index(v[from:], name)
		if k < 0 {
			return false
		}
		at := from + k
		if r, ok := prevRune(v, at); !ok || (!isWord(r) && r != '.') {
			p := skipSpace(v, at+len(name))
			if p < len(v) && v[p] == '(' && !(p+1 < len(v) && v[p+1] == '{') {
				return true
			}
		}
		from = at + 1
	}
}

// wordBoundaryAfter is Python's \b at index q, after a match that ends there.
func wordBoundaryAfter(v string, q int) bool {
	last, ok := prevRune(v, q)
	if !ok {
		return false
	}
	next := false
	if q < len(v) {
		r, _ := utf8.DecodeRuneInString(v[q:])
		next = isWord(r)
	}
	return isWord(last) != next
}

// astTypes returns the logsql AST types whose String method writes the construct.
func astTypes(kind, name, ast string) map[string]bool {
	types := map[string]bool{}
	starts := []int{0}
	for i := 0; i < len(ast); i++ {
		if ast[i] == '\n' && strings.HasPrefix(ast[i+1:], "func ") {
			starts = append(starts, i+1)
		}
	}
	for k, s := range starts {
		e := len(ast)
		if k+1 < len(starts) {
			e = starts[k+1]
		}
		chunk := ast[s:e]
		recv, ok := stringReceiver(chunk)
		if !ok {
			continue
		}
		lits := goLiterals(chunk)
		hit := false
		for _, v := range lits {
			if matches(kind, name, v) || (kind == "stats" && v == name+"(") {
				hit = true
				break
			}
		}
		if hit {
			types[recv] = true
		}
	}
	return types
}

const stringSuffix = ") String() string {"

// stringReceiver matches `func \((?:\w+ )?\*?(\w+)\) String\(\) string \{` at the start of chunk.
func stringReceiver(chunk string) (string, bool) {
	const head = "func ("
	if !strings.HasPrefix(chunk, head) {
		return "", false
	}
	p := len(head)
	try := func(q int) (string, bool) {
		if q < len(chunk) && chunk[q] == '*' {
			q++
		}
		e := wordRun(chunk, q)
		if e > q && strings.HasPrefix(chunk[e:], stringSuffix) {
			return chunk[q:e], true
		}
		return "", false
	}
	if w := wordRun(chunk, p); w > p && w < len(chunk) && chunk[w] == ' ' {
		if name, ok := try(w + 1); ok {
			return name, true
		}
	}
	return try(p)
}

func hasBuilt(text string, types map[string]bool) bool {
	const tag = "logsql."
	for from := 0; ; {
		k := strings.Index(text[from:], tag)
		if k < 0 {
			return false
		}
		at := from + k
		if r, ok := prevRune(text, at); !ok || !isWord(r) {
			s := at + len(tag)
			e := wordRun(text, s)
			if e > s && types[text[s:e]] {
				if p := skipSpace(text, e); p < len(text) && (text[p] == '{' || text[p] == '(') {
					return true
				}
			}
		}
		from = at + 1
	}
}

// isRegexLiteral is `\\[sbdw|]|\(\?[:i]`: a literal written as a regular expression.
func isRegexLiteral(v string) bool {
	for i := 0; i+1 < len(v); i++ {
		if v[i] == '\\' && strings.IndexByte("sbdw|", v[i+1]) >= 0 {
			return true
		}
		if v[i] == '(' && v[i+1] == '?' && i+2 < len(v) && (v[i+2] == ':' || v[i+2] == 'i') {
			return true
		}
	}
	return false
}

// tableValue is `(?:[^=!<>]=|:|\breturn)\s*"name"` searched in the text.
func tableValue(text, name string) bool {
	quoted := `"` + name + `"`
	for from := 0; ; {
		k := strings.Index(text[from:], quoted)
		if k < 0 {
			return false
		}
		at := from + k
		before := strings.TrimRightFunc(text[:at], isSpace)
		switch {
		case strings.HasSuffix(before, ":"):
			return true
		case strings.HasSuffix(before, "="):
			if r, ok := prevRune(before, len(before)-1); ok && !strings.ContainsRune("=!<>", r) {
				return true
			}
		case strings.HasSuffix(before, "return"):
			if r, ok := prevRune(before, len(before)-len("return")); !ok || !isWord(r) {
				return true
			}
		}
		from = at + 1
	}
}

// followedByPlus is `"v"\s*\+` searched in the text.
func followedByPlus(text, v string) bool {
	quoted := `"` + v + `"`
	for from := 0; ; {
		k := strings.Index(text[from:], quoted)
		if k < 0 {
			return false
		}
		at := from + k + len(quoted)
		if p := skipSpace(text, at); p < len(text) && text[p] == '+' {
			return true
		}
		from += k + 1
	}
}

type file struct {
	rel  string
	dir  string
	text string
	lits []string // the literals that are not regular expressions
}

// Scanner holds the source tree of the proxy, read once.
type Scanner struct {
	root  string
	ast   string
	files []file
}

// NewScanner reads the AST file and every non-test Go file under the emitter directories of root.
func NewScanner(root string) (*Scanner, error) {
	s := &Scanner{root: root}
	if text, err := readText(filepath.Join(root, ASTFile)); err == nil {
		s.ast = text
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	for _, dir := range Emitters {
		base := filepath.Join(root, dir)
		err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				if os.IsNotExist(err) && path == base {
					return nil
				}
				return err
			}
			name := d.Name()
			if d.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				return nil
			}
			text, err := readText(path)
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			f := file{rel: filepath.ToSlash(rel), dir: dir, text: text}
			for _, v := range goLiterals(text) {
				if !isRegexLiteral(v) {
					f.lits = append(f.lits, v)
				}
			}
			s.files = append(s.files, f)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Uses lists, sorted, the files of the proxy that emit the construct.
func (s *Scanner) Uses(kind, name string) []string {
	types := map[string]bool{}
	if s.ast != "" {
		types = astTypes(kind, name, s.ast)
	}
	seen := map[string]bool{}
	for _, f := range s.files {
		hit := false
		for _, v := range f.lits {
			if v == name+"(" && !followedByPlus(f.text, v) {
				continue
			}
			if matches(kind, name, v) {
				hit = true
				break
			}
		}
		if !hit && kind == "stats" && f.dir == tablesDir && tableValue(f.text, name) {
			hit = true
		}
		if !hit && len(types) > 0 && hasBuilt(f.text, types) {
			hit = true
		}
		if hit {
			seen[f.rel] = true
		}
	}
	out := make([]string, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// Refresh recomputes used_by_proxy and used_in of the inventory at path from the tree at root and
// rewrites the file as Python's json.dump(indent=2, sort_keys=True) plus a newline would. It returns the
// number of constructs and how many the proxy emits.
func Refresh(root, path string) (total, used int, err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, err
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return 0, 0, err
	}
	list, ok := doc["constructs"].([]any)
	if !ok {
		return 0, 0, fmt.Errorf("%s: no constructs list", path)
	}
	scan, err := NewScanner(root)
	if err != nil {
		return 0, 0, err
	}
	for _, item := range list {
		entry, ok := item.(map[string]any)
		if !ok {
			return 0, 0, fmt.Errorf("%s: a construct is not an object", path)
		}
		kind, kok := entry["kind"].(string)
		name, nok := entry["name"].(string)
		if !kok || !nok {
			return 0, 0, fmt.Errorf("%s: a construct has no kind or name", path)
		}
		uses := scan.Uses(kind, name)
		entry["used_by_proxy"] = len(uses) > 0
		in := make([]any, len(uses))
		for i, u := range uses {
			in[i] = u
		}
		entry["used_in"] = in
		if len(uses) > 0 {
			used++
		}
	}
	var out bytes.Buffer
	encode(&out, doc, 0)
	out.WriteByte('\n')
	return len(list), used, os.WriteFile(path, out.Bytes(), 0o644)
}

// encode writes v the way Python's json.dumps(indent=2, sort_keys=True) does (ensure_ascii on).
func encode(b *bytes.Buffer, v any, depth int) {
	pad := func(d int) { b.WriteString(strings.Repeat("  ", d)) }
	switch x := v.(type) {
	case map[string]any:
		if len(x) == 0 {
			b.WriteString("{}")
			return
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		b.WriteString("{\n")
		for i, k := range keys {
			pad(depth + 1)
			quote(b, k)
			b.WriteString(": ")
			encode(b, x[k], depth+1)
			if i < len(keys)-1 {
				b.WriteByte(',')
			}
			b.WriteByte('\n')
		}
		pad(depth)
		b.WriteByte('}')
	case []any:
		if len(x) == 0 {
			b.WriteString("[]")
			return
		}
		b.WriteString("[\n")
		for i, e := range x {
			pad(depth + 1)
			encode(b, e, depth+1)
			if i < len(x)-1 {
				b.WriteByte(',')
			}
			b.WriteByte('\n')
		}
		pad(depth)
		b.WriteByte(']')
	case string:
		quote(b, x)
	case bool:
		fmt.Fprintf(b, "%t", x)
	case nil:
		b.WriteString("null")
	default: // numbers: whole values only, as the inventory holds none
		fmt.Fprintf(b, "%v", x)
	}
}

func quote(b *bytes.Buffer, s string) {
	b.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"':
			b.WriteString(`\"`)
		case r == '\\':
			b.WriteString(`\\`)
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\r':
			b.WriteString(`\r`)
		case r == '\t':
			b.WriteString(`\t`)
		case r == '\b':
			b.WriteString(`\b`)
		case r == '\f':
			b.WriteString(`\f`)
		case r < 0x20:
			fmt.Fprintf(b, `\u%04x`, r)
		case r < 0x7f:
			b.WriteRune(r)
		case r > 0xffff:
			r -= 0x10000
			fmt.Fprintf(b, `\u%04x\u%04x`, 0xd800+(r>>10), 0xdc00+(r&0x3ff))
		default:
			fmt.Fprintf(b, `\u%04x`, r)
		}
	}
	b.WriteByte('"')
}

// Summary is the line the script prints after a refresh.
func Summary(path string, used, total int) string {
	return fmt.Sprintf("%s: %d of %d constructs emitted by the proxy", path, used, total)
}
