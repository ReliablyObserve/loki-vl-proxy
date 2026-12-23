// Package syncerrors lists every place the proxy writes a client-facing error (internal/proxy), by status: the
// writer helper, the status, the message text where it is a literal, and whether the text is formatted at run time.
// It writes conformance/registry/generated/proxy/errors.json and a registry item for each status that has none.
//
// It is the Go form of conformance/scripts/sync_errors.py and writes the same bytes.
package syncerrors

import (
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyre"
)

const (
	sourceDir  = "internal/proxy"
	outputJSON = "conformance/registry/generated/proxy/errors.json"
	itemsDir   = "conformance/registry/loki/errors"
	derived    = "derived" // a status computed at run time is grouped under one key
)

// writer says where the status and the message sit in a helper's arguments; "layer" helpers pass an error through
// the error layer and have neither.
type writer struct {
	mode            string
	statusAt, msgAt int
}

var writers = map[string]writer{
	"writeError": {"msg", 1, 2}, "writeErrorCause": {"msg", 1, 2}, "writeErrorShaped": {"msg", 1, 2},
	"writeErrorCtx": {"msg", 2, 3}, "writeErrorCauseCtx": {"msg", 2, 3}, "writeErrorShapedCtx": {"msg", 2, 3},
	"writeDeleteError": {"msg", 1, 2}, "writeLokiTextError": {"msg", 1, 2},
	"writeErr": {"layer", 0, 0}, "writeErrShaped": {"layer", 0, 0},
	"writeBackendError": {"layer", 0, 0}, "writeGrafanaStatsFailure": {"layer", 0, 0},
	"writeVLStatsErrorBody": {"layer", 0, 0}, "fail": {"layer", 0, 0},
}

var (
	writerRe      = pyre.Pattern(`p\.(` + strings.Join(writerNames(), "|") + `)\(`)
	httpErrorRe   = pyre.Pattern(`http\.Error\(`)
	bodylessRe    = pyre.Pattern(`writeBodylessError\(`)
	funcRe        = pyre.Pattern(`(?m)^func (?:\([^)]*\) )?(\w+)\(`)
	constRe       = pyre.Pattern(`(?m)^\s*(?:(?:const|var)\s+)?(\w+)\s*(?:string\s*)?=\s*("(?:[^"\\]|\\.)*")\s*(?://.*)?$`)
	messageRe     = pyre.Pattern(`"([^"]{4,})"`)
	onlyLiteralRe = pyre.Pattern(`\A"(?:[^"\\]|\\.)*"\z`)
)

func writerNames() []string {
	names := make([]string, 0, len(writers))
	for n := range writers {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

type file struct {
	path  string
	text  string
	funcs []funcDecl // the function declarations in order, each with where its match ends
}

type funcDecl struct {
	end  int
	name string
}

func newFile(p, text string) *file {
	f := &file{path: p, text: text}
	for _, m := range funcRe.FindAllStringSubmatchIndex(text, -1) {
		f.funcs = append(f.funcs, funcDecl{m[1], text[m[2]:m[3]]})
	}
	return f
}

// boundaryBefore is Python's \b before a word character: the character before is not one.
func (f *file) boundaryBefore(at int) bool {
	if at == 0 {
		return true
	}
	r, _ := utf8.DecodeLastRuneInString(f.text[:at])
	return !pyre.IsWord(r)
}

// enclosing is the name of the last function declared before the offset (its declaration ends at or before it), or "".
func (f *file) enclosing(offset int) string {
	i := sort.Search(len(f.funcs), func(i int) bool { return f.funcs[i].end > offset })
	if i == 0 {
		return ""
	}
	return f.funcs[i-1].name
}

type entry struct {
	where, writer string
	statusToken   *string
	status        *int
	errorType     *string
	message       *string
	kind          string
	dynamic       bool
	errorText     bool
	expression    string
}

func (e *entry) toMap() map[string]any {
	opt := func(p *string) any {
		if p == nil {
			return nil
		}
		return *p
	}
	var status any
	if e.status != nil {
		status = *e.status
	}
	return map[string]any{"where": e.where, "writer": e.writer, "status_token": opt(e.statusToken), "status": status,
		"error_type": opt(e.errorType), "message": opt(e.message), "kind": e.kind, "dynamic": e.dynamic,
		"error_text": e.errorText, "expression": e.expression}
}

func stringConstants(files []*file) map[string]string {
	found := map[string]string{}
	for _, f := range files {
		for _, m := range constRe.FindAllStringSubmatch(f.text, -1) {
			if _, ok := found[m[1]]; !ok {
				found[m[1]] = m[2]
			}
		}
	}
	return found
}

func isLiteral(argument string, constants map[string]string) bool {
	for _, p := range strings.Split(argument, "+") {
		p = pyre.Strip(p)
		if _, ok := constants[p]; !onlyLiteralRe.MatchString(p) && !ok {
			return false
		}
	}
	return true
}

func messageOf(argument string, constants map[string]string) *string {
	if m := messageRe.FindStringSubmatch(argument); m != nil {
		return &m[1]
	}
	for _, p := range strings.Split(argument, "+") {
		if lit, ok := constants[pyre.Strip(p)]; ok {
			r := []rune(lit)
			s := string(r[1 : len(r)-1])
			return &s
		}
	}
	return nil
}

func site(f *file, offset int, wr string, statusToken *string, argument, kind string, constants map[string]string) *entry {
	var status *int
	if statusToken != nil {
		if n, ok := pyre.StatusNames[*statusToken]; ok {
			status = &n
		} else if n, err := strconv.Atoi(*statusToken); err == nil && isDigits(*statusToken) {
			status = &n
		}
	}
	var et *string
	if status != nil {
		t := pyre.ErrorType(*status)
		et = &t
	}
	where := f.enclosing(offset)
	if where == "" {
		where = "(package level)"
	}
	var message *string
	if kind != "layer" {
		message = messageOf(argument, constants)
	}
	expr := []rune(argument)
	if len(expr) > 160 {
		expr = expr[:160]
	}
	return &entry{where: f.path + " " + where, writer: wr, statusToken: statusToken, status: status, errorType: et, message: message,
		kind: kind, dynamic: kind == "dynamic", errorText: kind == "dynamic" && strings.Contains(argument, ".Error()"), expression: string(expr)}
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func sp(s string) *string { return &s }

func (f *file) call(end int) []string {
	args, _ := pyre.CallArguments(f.text, end)
	return args
}

func scan(f *file, constants map[string]string) []*entry {
	var out []*entry
	for _, m := range writerRe.FindAllStringSubmatchIndex(f.text, -1) {
		if !f.boundaryBefore(m[0]) {
			continue
		}
		name := f.text[m[2]:m[3]]
		if _, isWriter := writers[f.enclosing(m[0])]; isWriter {
			continue // a writer's own body passes its parameters on; its callers are the sites
		}
		args := f.call(m[1])
		w := writers[name]
		if w.mode == "layer" {
			out = append(out, site(f, m[0], name, nil, strings.Join(args[1:], ", "), "layer", constants))
			continue
		}
		if len(args) <= w.msgAt {
			continue
		}
		kind := "dynamic"
		if isLiteral(args[w.msgAt], constants) {
			kind = "literal"
		}
		out = append(out, site(f, m[0], name, sp(args[w.statusAt]), args[w.msgAt], kind, constants))
	}
	for _, m := range httpErrorRe.FindAllStringIndex(f.text, -1) {
		if !f.boundaryBefore(m[0]) {
			continue
		}
		args := f.call(m[1])
		if len(args) < 3 {
			continue
		}
		kind := "dynamic"
		if isLiteral(args[1], constants) {
			kind = "literal"
		}
		out = append(out, site(f, m[0], "http.Error", sp(args[2]), args[1], kind, constants))
	}
	for _, m := range bodylessRe.FindAllStringIndex(f.text, -1) {
		if !f.boundaryBefore(m[0]) {
			continue
		}
		if f.enclosing(m[0]) == "writeBodylessError" || (m[0] >= 5 && f.text[m[0]-5:m[0]] == "func ") {
			continue
		}
		args := f.call(m[1])
		var token *string
		if len(args) > 1 {
			token = sp(args[1])
		}
		out = append(out, site(f, m[0], "writeBodylessError", token, "", "no_body", constants))
	}
	return out
}

type statusSummary struct {
	count, literal, layer, noBody, dynamic, errorText int
	errorType                                         *string
	messages                                          []string
}

// fatal ends the run with the message on stderr, as the script's traceback did.
type fatal string

// Run does what the script's main did, relative to base, and returns the exit status.
func Run(base string, stdout, stderr io.Writer) (code int) {
	root, err := os.OpenRoot(base)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "syncerrors:", err)
		return 1
	}
	defer func() { _ = root.Close() }()
	defer func() {
		if r := recover(); r != nil {
			_, _ = fmt.Fprintln(stderr, "syncerrors:", r)
			code = 1
		}
	}()
	return run(root, stdout)
}

func readText(root *os.Root, p string) string {
	data, err := root.ReadFile(p)
	if err != nil {
		panic(fatal(err.Error()))
	}
	if !utf8.Valid(data) {
		panic(fatal(p + ": not valid UTF-8"))
	}
	t := strings.ReplaceAll(string(data), "\r\n", "\n")
	return strings.ReplaceAll(t, "\r", "\n")
}

func run(root *os.Root, stdout io.Writer) int {
	dir, err := root.Open(sourceDir)
	if err != nil {
		panic(fatal(err.Error()))
	}
	names, err := dir.Readdirnames(-1)
	_ = dir.Close()
	if err != nil {
		panic(fatal(err.Error()))
	}
	sort.Strings(names)
	var files []*file
	for _, n := range names {
		if strings.HasSuffix(n, ".go") && !strings.HasSuffix(n, "_test.go") {
			files = append(files, newFile(sourceDir+"/"+n, readText(root, sourceDir+"/"+n)))
		}
	}
	constants := stringConstants(files)
	var entries []*entry
	for _, f := range files {
		entries = append(entries, scan(f, constants)...)
	}
	keys, summaries, byStatus := summarise(entries)
	list := make([]any, len(entries))
	for i, e := range entries {
		list[i] = e.toMap()
	}
	doc := map[string]any{"entries": list, "summary": map[string]any{"call_sites": len(entries), "by_status": byStatus}}
	write(root, outputJSON, string(pyjson.Marshal(doc)))
	if err := root.MkdirAll(itemsDir, 0o755); err != nil {
		panic(fatal(err.Error()))
	}
	written := 0
	for _, k := range keys {
		target := itemsDir + "/status-" + k + ".yaml"
		if _, err := root.Stat(target); err == nil {
			continue
		}
		s := summaries[k]
		var msgs []string
		for i, m := range s.messages {
			if i == 40 {
				break
			}
			msgs = append(msgs, "    - "+pyjson.Quote(m))
		}
		et := "None"
		if s.errorType != nil {
			et = *s.errorType
		}
		write(root, target, fmt.Sprintf("id: status-%s\nstatus: %s\nerror_type: %s\ngenerated:\n  proxy_call_sites: %d\n  dynamic_sites: %d\n  literal_messages:\n%s\n\n",
			k, k, et, s.count, s.dynamic, strings.Join(msgs, "\n"))+
			"loki_behaviour: |\n  TODO: when Loki returns this status, with its own message text\n"+
			"  and errorType, and which errors take precedence over it.\n"+
			"precedence: []   # failure classes Loki evaluates before this one\n"+
			"consumers: |\n  TODO: how Grafana Explore and Logs Drilldown render it.\n"+
			"cases: []        # case ids that assert status, errorType, message and headers together\n")
		written++
	}
	_, _ = fmt.Fprintf(stdout, "errors: %d call sites across %d statuses (%d registry files written)\n", len(entries), len(keys), written)
	for _, k := range keys {
		s := summaries[k]
		_, _ = fmt.Fprintf(stdout, "  %-7s sites=%3d literal=%3d layer=%3d dynamic=%3d (error text %d)\n", k, s.count, s.literal, s.layer, s.dynamic, s.errorText)
	}
	return 0
}

func write(root *os.Root, p, text string) {
	if err := root.MkdirAll(path.Dir(p), 0o755); err != nil {
		panic(fatal(err.Error()))
	}
	if err := root.WriteFile(p, []byte(text), 0o644); err != nil {
		panic(fatal(err.Error()))
	}
}

// summarise groups the sites by status and counts each group.
func summarise(entries []*entry) ([]string, map[string]*statusSummary, map[string]any) {
	groups := map[string][]*entry{}
	for _, e := range entries {
		key := derived
		if e.status != nil && *e.status != 0 {
			key = strconv.Itoa(*e.status)
		}
		groups[key] = append(groups[key], e)
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	summaries := map[string]*statusSummary{}
	byStatus := map[string]any{}
	for _, k := range keys {
		s := &statusSummary{count: len(groups[k]), errorType: groups[k][0].errorType}
		seen := map[string]bool{}
		for _, e := range groups[k] {
			switch e.kind {
			case "literal":
				s.literal++
			case "layer":
				s.layer++
			case "no_body":
				s.noBody++
			}
			if e.dynamic {
				s.dynamic++
			}
			if e.errorText {
				s.errorText++
			}
			if e.message != nil && *e.message != "" && !seen[*e.message] {
				seen[*e.message] = true
				s.messages = append(s.messages, *e.message)
			}
		}
		sort.Strings(s.messages)
		summaries[k] = s
		msgs := make([]any, len(s.messages))
		for i, m := range s.messages {
			msgs[i] = m
		}
		var et any
		if s.errorType != nil {
			et = *s.errorType
		}
		byStatus[k] = map[string]any{"count": s.count, "error_type": et, "messages": msgs, "literal_sites": s.literal,
			"layer_sites": s.layer, "no_body_sites": s.noBody, "dynamic_sites": s.dynamic, "error_text_sites": s.errorText}
	}
	return keys, summaries, byStatus
}
