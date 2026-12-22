package errorregistry

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

// The patterns below are Python's, with \w, \s and \d spelled as Python reads them (Unicode letters and digits,
// Unicode white space); Go's own \w and \s are ASCII only.
const (
	reW = `[\p{L}\p{N}_]`
	reS = `[\t-\r\x1c-\x1f \x{85}\x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}]`
	reD = `\p{Nd}`
)

func pattern(p string) *regexp.Regexp {
	p = strings.NewReplacer(`\w`, reW, `\s`, reS, `\d`, reD).Replace(p)
	return regexp.MustCompile(p)
}

var (
	kindNameRe   = pattern(`(?m)^\s*(Kind\w+):\s*"(\w+)",`)
	textConstRe  = pattern(`(?m)^\s*(text\w+)\s*=\s*("(?:[^"\\]|\\.)*")`)
	summaryRe    = pattern(`(?m)((?:^\s*//.*\n)+)\s*(Msg\w+)\n`)
	messageRowRe = pattern(`(?m)^\s*(Msg\w+):\s*\{"([a-z-]+)", (Kind\w+), (?:http\.(Status\w+)|(StatusClientClosedRequest)), (Shape\w+)\},`)
	funcRe       = pattern(`(?m)^func (\w+)\(`)
	newErrorRe   = pattern(`newError\((Msg\w+),`)
	stringLitRe  = pattern(`\A"(?:[^"\\]|\\.)*"\z`)
	quoteCallRe  = pattern(`\Astrconv\.Quote\((\w+)\)\z`)
	convCallRe   = pattern(`\A(?:strconv\.\w+|FormatDuration)\((\w+)\)\z`)
	methodCallRe = pattern(`\A(\w+)\.(?:String|Error)\(\)\z`)
	identRe      = pattern(`\A\w+\z`)
	commentRe    = pattern(`\A\s*//\s?`)
	versionRe    = pattern(`Loki (\d+\.\d+\.\d+) answers recorded`)
	recordedRe   = pattern(`recorded over HTTP on (\d{4}-\d{2}-\d{2})`)
)

var statusConst = map[string]int{"StatusClientClosedRequest": 499}

var shapeNames = map[string]string{"ShapeRoute": "route", "ShapeFrontend": "frontend", "ShapeHTTPError": "http_error", "ShapeBodyless": "bodyless",
	"ShapeFormatQuery": "format_query", "ShapeRulerJSON": "ruler_json", "ShapeAlertsJSON": "alerts_json"}

var statusNames = map[string]int{
	"http.StatusBadRequest": 400, "http.StatusUnauthorized": 401, "http.StatusForbidden": 403,
	"http.StatusNotFound": 404, "http.StatusMethodNotAllowed": 405, "http.StatusNotAcceptable": 406,
	"http.StatusRequestEntityTooLarge": 413, "http.StatusUnprocessableEntity": 422,
	"http.StatusTooManyRequests": 429, "http.StatusInternalServerError": 500,
	"http.StatusBadGateway": 502, "http.StatusServiceUnavailable": 503,
	"http.StatusGatewayTimeout": 504, "http.StatusRequestTimeout": 408,
}

var errorTypes = map[int]string{400: "bad_data", 404: "not_found", 406: "not_acceptable", 422: "execution",
	499: "canceled", 500: "internal", 502: "unavailable", 503: "timeout", 504: "timeout"}

// errorType is the errorType the proxy derives from a status; "" is Python's None.
func errorType(status int) string {
	if t, ok := errorTypes[status]; ok {
		return t
	}
	if status >= 400 && status < 500 {
		return "bad_data"
	}
	return "internal"
}

// isPySpace is Python's str.isspace for one character.
func isPySpace(r rune) bool {
	switch {
	case r >= '\t' && r <= '\r', r >= 0x1c && r <= 0x1f, r == ' ', r == 0x85, r == 0xa0, r == 0x1680,
		r >= 0x2000 && r <= 0x200a, r == 0x2028, r == 0x2029, r == 0x202f, r == 0x205f, r == 0x3000:
		return true
	}
	return false
}

func pyStrip(s string) string { return strings.TrimFunc(s, isPySpace) }

// pyFields is Python's str.split() with no argument.
func pyFields(s string) []string { return strings.FieldsFunc(s, isPySpace) }

// message is one lokierr message read from the Go source.
type message struct {
	ID           string
	Const        string
	Kind         string
	Status       int
	Shape        string
	Constructors []string
	Templates    []string
	Summary      string
}

func goString(lit string) string {
	var out string
	if err := json.Unmarshal([]byte(lit), &out); err != nil {
		panic(fatal(fmt.Sprintf("a Go string literal %s is not JSON: %v", lit, err)))
	}
	return out
}

// splitTopLevel splits expr at sep outside quotes and brackets, each part stripped.
func splitTopLevel(expr []rune, sep rune) []string {
	var parts []string
	var current []rune
	depth := 0
	var quote rune
	for i := 0; i < len(expr); i++ {
		c := expr[i]
		switch {
		case quote != 0:
			current = append(current, c)
			if c == '\\' && quote != '`' {
				current = append(current, expr[i+1])
				i++
			} else if c == quote {
				quote = 0
			}
		case c == '"' || c == '`':
			quote = c
			current = append(current, c)
		case c == '(' || c == '[' || c == '{':
			depth++
			current = append(current, c)
		case c == ')' || c == ']' || c == '}':
			depth--
			current = append(current, c)
		case c == sep && depth == 0:
			parts = append(parts, pyStrip(string(current)))
			current = nil
		default:
			current = append(current, c)
		}
	}
	return append(parts, pyStrip(string(current)))
}

// templateOf is the text a Go constructor expression renders, variable parts as <name>; ok is false when it is no
// plain concatenation.
func templateOf(expr string, texts map[string]string) (string, bool) {
	var out strings.Builder
	for _, part := range splitTopLevel([]rune(expr), '+') {
		var m []string
		switch {
		case stringLitRe.MatchString(part):
			out.WriteString(goString(part))
		case hasKey(texts, part):
			out.WriteString(texts[part])
		case match(quoteCallRe, part, &m):
			out.WriteString(`"<` + m[1] + `>"`)
		case match(convCallRe, part, &m), match(methodCallRe, part, &m):
			out.WriteString("<" + m[1] + ">")
		case identRe.MatchString(part):
			out.WriteString("<" + part + ">")
		default:
			return "", false
		}
	}
	return out.String(), true
}

func hasKey(m map[string]string, k string) bool { _, ok := m[k]; return ok }

func match(re *regexp.Regexp, text string, out *[]string) bool {
	*out = re.FindStringSubmatch(text)
	return *out != nil
}

// callArguments is the top-level arguments of the call whose opening parenthesis is at text[start-1], and the
// offset just past its closing parenthesis; a call may span several lines. Whitespace inside an argument is one space.
func callArguments(text []rune, start int) ([]string, int) {
	depth, i := 1, start
	var quote rune
	var current []rune
	var args []string
	for i < len(text) && depth > 0 {
		c := text[i]
		switch {
		case quote != 0:
			current = append(current, c)
			if c == '\\' && quote != '`' {
				current = append(current, text[i+1])
				i++
			} else if c == quote {
				quote = 0
			}
		case c == '"' || c == '\'' || c == '`':
			quote = c
			current = append(current, c)
		case c == '(' || c == '[' || c == '{':
			depth++
			current = append(current, c)
		case c == ')' || c == ']' || c == '}':
			depth--
			if depth > 0 {
				current = append(current, c)
			}
		case c == ',' && depth == 1:
			args = append(args, pyStrip(string(current)))
			current = nil
		default:
			current = append(current, c)
		}
		i++
	}
	args = append(args, pyStrip(string(current)))
	for n, a := range args {
		args[n] = strings.Join(pyFields(a), " ")
	}
	return args, i
}

// parseMessages reads every lokierr message: id, const, kind, status, shape, constructors, templates, summary.
func parseMessages(text, kindsText string) (map[string]*message, []string) {
	kindNames := map[string]string{}
	for _, m := range kindNameRe.FindAllStringSubmatch(kindsText, -1) {
		kindNames[m[1]] = m[2]
	}
	texts := map[string]string{}
	for _, m := range textConstRe.FindAllStringSubmatch(text, -1) {
		texts[m[1]] = goString(m[2])
	}
	summaries := map[string]string{}
	for _, m := range summaryRe.FindAllStringSubmatch(text, -1) {
		var lines []string
		for _, line := range strings.Split(pyStrip(m[1]), "\n") {
			lines = append(lines, pyStrip(commentRe.ReplaceAllString(line, "")))
		}
		summaries[m[2]] = strings.Join(lines, " ")
	}
	for k, v := range summaries {
		if strings.HasPrefix(v, k+":") {
			v = strings.TrimLeftFunc(v[len(k)+1:], isPySpace)
		}
		summaries[k] = v
	}
	messages := map[string]*message{}
	var order []string
	for _, m := range messageRowRe.FindAllStringSubmatch(text, -1) {
		kconst, ident, kind, httpStatus, custom, shape := m[1], m[2], m[3], m[4], m[5], m[6]
		kindName, ok := kindNames[kind]
		if !ok {
			panic(fatal("KeyError: " + kind))
		}
		msg := &message{ID: ident, Const: kconst, Kind: kindName, Shape: shapeNames[shape], Summary: summaries[kconst]}
		if custom != "" {
			msg.Status = statusConst[custom]
		} else {
			st, ok := statusNames["http."+httpStatus]
			if !ok {
				panic(fatal("KeyError: http." + httpStatus))
			}
			msg.Status = st
		}
		if _, seen := messages[kconst]; !seen {
			order = append(order, kconst)
		}
		messages[kconst] = msg
	}
	type fn struct {
		pos  int
		name string
	}
	var funcs []fn
	for _, m := range funcRe.FindAllStringSubmatchIndex(text, -1) {
		funcs = append(funcs, fn{m[0], text[m[2]:m[3]]})
	}
	runes := []rune(text)
	for _, m := range newErrorRe.FindAllStringSubmatchIndex(text, -1) {
		cst := text[m[2]:m[3]]
		msg, ok := messages[cst]
		if !ok {
			continue
		}
		open := m[0] + strings.Index(text[m[0]:], "(") + 1
		args, _ := callArguments(runes, len([]rune(text[:open])))
		name := ""
		for _, f := range funcs {
			if f.pos < m[0] {
				name = f.name
			}
		}
		if !contains(msg.Constructors, name) {
			msg.Constructors = append(msg.Constructors, name)
		}
		if len(args) > 1 {
			if tpl, ok := templateOf(args[1], texts); ok && !contains(msg.Templates, tpl) {
				msg.Templates = append(msg.Templates, tpl)
			}
		}
	}
	return messages, order
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}
