package logql

import (
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"text/template"
	"text/template/parse"
)

// LineTemplate is a line_format template parsed with the same function set
// validation uses, so it exists exactly when Loki accepts the template.
type LineTemplate struct {
	// Canonical is the parse tree printed back: spacing inside actions,
	// comments and trim markers do not change it, and parsing it again gives
	// the same tree. A template with define or block keeps its text, and so
	// does one whose printed tree would read differently: text ending in "{"
	// that a trim marker joined to an action prints as "{{{".
	Canonical string
	// Fields are the distinct names read as {{.name}} (or $.name), in first
	// use order. Inside range and with the dot is another value, so the list
	// can name more than the labels the template reads, never fewer.
	Fields []string
	// Funcs are the distinct functions called, __line__ and __timestamp__
	// included, in first use order.
	Funcs []string
	// ReadsDot is true when the template uses the whole label map ({{.}},
	// {{index . "a"}}), so Fields does not list every label it can read.
	ReadsDot bool
	// Simple is true when the template is text and {{.name}} actions only.
	Simple bool
	// LineChain is the functions the template applies to the line, in order, when the template is one action that
	// reads __line__ through a pipeline of function calls whose other arguments are number literals and nothing else
	// ({{ __line__ | upper }}, {{ substr 0 4 __line__ }}, {{ __line__ | trunc 3 | lower }}); nil otherwise. An empty
	// chain is the line itself ({{ __line__ }}).
	LineChain []string
	// LineChainArgs are the number literals each function of LineChain is called with, as written.
	LineChainArgs [][]string
}

// lineTemplates holds the typed template (nil for one that does not parse) of the line_format texts met, while it
// holds fewer than lineTemplatesMax, so a template that queries repeat is parsed once: text/template's parse costs
// tens of allocations and kilobytes, more than the rest of the query's parse. A LineTemplate is never changed once
// typed, so every query with the text shares it. Like the proxy's validation cache, it stops growing when it is full.
var (
	lineTemplates     sync.Map // template text -> *LineTemplate
	lineTemplateCount atomic.Int32
)

// lineTemplatesMax bounds the number of templates lineTemplates holds, and lineTemplateMaxBytes the length of a
// template text it keeps: the cache holds at most lineTemplatesMax small texts and their types.
const (
	lineTemplatesMax     = 1024
	lineTemplateMaxBytes = 1024
)

// typeLineTemplate parses a line_format template; nil when it does not parse
// (validation reports Loki's error for it). The typed template of a text met
// before is the one parsed then (lineTemplates).
func typeLineTemplate(text string) *LineTemplate {
	if len(text) > lineTemplateMaxBytes {
		return typeLineTemplateUncached(text)
	}
	if v, ok := lineTemplates.Load(text); ok {
		return v.(*LineTemplate)
	}
	lt := typeLineTemplateUncached(text)
	if lineTemplateCount.Load() < lineTemplatesMax {
		// The text is part of the query it came from: the cache keeps a copy, not the whole query.
		key := strings.Clone(text)
		if lt != nil && lt.Canonical == text {
			lt.Canonical = key
		}
		if _, loaded := lineTemplates.LoadOrStore(key, lt); !loaded {
			lineTemplateCount.Add(1)
		}
	}
	return lt
}

// typeLineTemplateUncached is typeLineTemplate without the cache.
func typeLineTemplateUncached(text string) *LineTemplate {
	t, err := template.New("line").Option("missingkey=zero").Funcs(lokiTemplateFunctions).Parse(text)
	if err != nil || t.Tree == nil {
		return nil
	}
	lt := &LineTemplate{Canonical: text, Simple: true}
	if len(t.Templates()) == 1 {
		if c := t.Root.String(); !strings.Contains(c, "{{{") {
			lt.Canonical = c
		}
	} else {
		lt.Simple = false
	}
	w := templateWalker{lt: lt, fields: map[string]bool{}, funcs: map[string]bool{}}
	for _, n := range t.Root.Nodes {
		switch x := n.(type) {
		case *parse.TextNode:
		case *parse.ActionNode:
			if !simpleFieldAction(x) {
				lt.Simple = false
			}
		default:
			lt.Simple = false
		}
	}
	if len(t.Templates()) == 1 {
		lt.LineChain, lt.LineChainArgs = lineChainOf(t.Root)
	}
	w.walk(t.Root)
	defs := t.Templates()
	sort.Slice(defs, func(i, j int) bool { return defs[i].Name() < defs[j].Name() })
	for _, d := range defs {
		if d != t && d.Tree != nil {
			w.walk(d.Root)
		}
	}
	return lt
}

// lineChainOf is LineTemplate.LineChain of a template's tree: one action, without declarations, whose first command
// is __line__ alone or a call whose last argument is __line__, and whose later commands are calls, every argument but
// the line a number literal; nil for any other tree.
func lineChainOf(root *parse.ListNode) ([]string, [][]string) {
	if root == nil || len(root.Nodes) != 1 {
		return nil, nil
	}
	action, ok := root.Nodes[0].(*parse.ActionNode)
	if !ok || len(action.Pipe.Decl) != 0 || len(action.Pipe.Cmds) == 0 {
		return nil, nil
	}
	chain, chainArgs := []string{}, [][]string{}
	for i, cmd := range action.Pipe.Cmds {
		args := cmd.Args
		if i == 0 {
			last, ok := args[len(args)-1].(*parse.IdentifierNode)
			if !ok || last.Ident != "__line__" {
				return nil, nil
			}
			args = args[:len(args)-1] // the line, the value the call (or the pipeline) starts from
			if len(args) == 0 {
				continue
			}
		}
		fn, ok := args[0].(*parse.IdentifierNode)
		if !ok || fn.Ident == "__line__" {
			return nil, nil
		}
		var numbers []string
		for _, arg := range args[1:] {
			n, ok := arg.(*parse.NumberNode)
			if !ok {
				return nil, nil
			}
			numbers = append(numbers, n.Text)
		}
		chain, chainArgs = append(chain, fn.Ident), append(chainArgs, numbers)
	}
	return chain, chainArgs
}

// simpleFieldAction reports whether a is {{.name}}: one field, no pipe, no
// declaration.
func simpleFieldAction(a *parse.ActionNode) bool {
	if len(a.Pipe.Decl) != 0 || len(a.Pipe.Cmds) != 1 || len(a.Pipe.Cmds[0].Args) != 1 {
		return false
	}
	f, ok := a.Pipe.Cmds[0].Args[0].(*parse.FieldNode)
	return ok && len(f.Ident) == 1
}

type templateWalker struct {
	lt     *LineTemplate
	fields map[string]bool
	funcs  map[string]bool
}

func (w *templateWalker) field(name string) {
	if !w.fields[name] {
		w.fields[name] = true
		w.lt.Fields = append(w.lt.Fields, name)
	}
}

func (w *templateWalker) walk(n parse.Node) {
	switch x := n.(type) {
	case *parse.ListNode:
		if x == nil {
			return
		}
		for _, c := range x.Nodes {
			w.walk(c)
		}
	case *parse.ActionNode:
		w.walk(x.Pipe)
	case *parse.PipeNode:
		if x == nil {
			return
		}
		for _, c := range x.Cmds {
			w.walk(c)
		}
	case *parse.CommandNode:
		for _, a := range x.Args {
			w.walk(a)
		}
	case *parse.FieldNode:
		w.field(x.Ident[0])
	case *parse.VariableNode:
		// $ is the label map at the top: $.name reads a label.
		if x.Ident[0] == "$" && len(x.Ident) > 1 {
			w.field(x.Ident[1])
		} else if x.Ident[0] == "$" {
			w.lt.ReadsDot = true
		}
	case *parse.DotNode:
		w.lt.ReadsDot = true
	case *parse.ChainNode:
		w.walk(x.Node)
	case *parse.IdentifierNode:
		if !w.funcs[x.Ident] {
			w.funcs[x.Ident] = true
			w.lt.Funcs = append(w.lt.Funcs, x.Ident)
		}
	case *parse.IfNode:
		w.branch(&x.BranchNode)
	case *parse.RangeNode:
		w.branch(&x.BranchNode)
	case *parse.WithNode:
		w.branch(&x.BranchNode)
	case *parse.TemplateNode:
		w.walk(x.Pipe)
	}
}

func (w *templateWalker) branch(b *parse.BranchNode) {
	w.walk(b.Pipe)
	w.walk(b.List)
	w.walk(b.ElseList)
}

// ParseLineTemplate is the typed form of a template text (a line_format template or a label_format value),
// nil when it does not parse.
func ParseLineTemplate(text string) *LineTemplate { return typeLineTemplate(text) }
