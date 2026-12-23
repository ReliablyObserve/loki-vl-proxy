package errorregistry

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyre"
)

var (
	pattern       = pyre.Pattern
	pyStrip       = pyre.Strip
	isPySpace     = pyre.IsSpace
	statusNames   = pyre.StatusNames
	callArguments = pyre.CallArguments
)

func errorType(status int) string { return pyre.ErrorType(status) }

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
	for _, m := range newErrorRe.FindAllStringSubmatchIndex(text, -1) {
		cst := text[m[2]:m[3]]
		msg, ok := messages[cst]
		if !ok {
			continue
		}
		open := m[0] + strings.Index(text[m[0]:], "(") + 1
		args, _ := callArguments(text, open)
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
