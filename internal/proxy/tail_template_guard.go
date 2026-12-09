package proxy

import (
	"context"
	"strings"
	"text/template"
)

// tailMainTemplateFuncs are the function names the tail's template check knew before the template pipeline (main at
// 5bea62733): a live tail whose query has a stage after a template that calls a function is not yet run through the
// evaluator (open case semantics/template-function-stages-the-proxy-does-not-run), so it keeps main's answer, its
// 400 for a name outside this list included, until the follow-up change that runs the tail through the evaluator
// removes this guard (owner decision 2026-12-09).
var tailMainTemplateFuncs = []string{"printf", "print", "println", "html", "js", "urlquery", "ToUpper", "ToLower", "Title",
	"Replace", "TrimSpace", "TrimPrefix", "TrimSuffix", "HasPrefix", "HasSuffix", "Contains", "default"}

// tailMainTemplateError is main's answer to the tail's line_format tmplStr when the tail's query has a stage after a
// template that calls a function VictoriaLogs' format pipe cannot run (backendQuery is the query backendLogQuery
// leaves for VictoriaLogs): the parse error of main's template check, for a name main did not know; nil otherwise.
func tailMainTemplateError(ctx context.Context, backendQuery, tmplStr string) error {
	if tmplStr == "" || templateTranslateRefusal(ctx, strings.TrimSpace(backendQuery)) == nil {
		return nil
	}
	funcs := make(template.FuncMap, len(tailMainTemplateFuncs))
	for _, name := range tailMainTemplateFuncs {
		funcs[name] = func(...any) string { return "" }
	}
	// Parsing only checks the names; the template is never executed.
	if _, err := template.New("line").Option("missingkey=zero").Funcs(funcs).Parse(tmplStr); err != nil { // #nosec G708 -- parsed, never executed
		return lineFormatParseError(tmplStr, err)
	}
	return nil
}
