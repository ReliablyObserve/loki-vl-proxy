package proxy

import (
	"regexp"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// A line filter after a line_format the evaluator runs is evaluated by the proxy, over every entry the prefix
// returns: a selective filter (|= "PATCH /API/USERS 204" after {{ __line__ | upper }}) read the whole window of the
// prefix to find a handful of lines. When the template only takes part of the line or changes its case, a line the
// filter keeps holds the filter's text in a form VictoriaLogs can find: the text itself under a part of the line, any
// spelling of it that the case function maps to it under a case change. templatePrefilters gives the prefix those
// filters. They are necessary conditions only: the stages from the split still run over every entry, so the answer
// is the one without them, read from fewer entries.

// templateSubstringFuncs are the template functions whose result is a run of the bytes of their text (Sprig's trunc
// and substr, line_format_funcs.go), or the text itself when the call fails (Loki keeps the line of a failed
// line_format).
var templateSubstringFuncs = map[string]bool{"trunc": true, "substr": true}

// templateCaseFuncs are the template functions that map each rune of their text (strings.ToUpper, strings.ToLower).
var templateCaseFuncs = map[string]func(rune) rune{
	"upper": unicode.ToUpper, "ToUpper": unicode.ToUpper, "lower": unicode.ToLower, "ToLower": unicode.ToLower,
}

// templatePrefilters are the line filters the prefix of stages may hold besides its own: for each |= filter right
// after a line_format of the line through substring functions and at most one case function (LineTemplate.LineChain),
// the same filter when the chain has no case function, and otherwise a regular expression that matches every spelling
// of the text the case function maps to it (templateCasePreimage). None for another shape, a filter with
// alternatives, an empty text, or a text that is not valid UTF-8 or holds U+FFFD (the case functions write U+FFFD for
// a byte that is not UTF-8).
func templatePrefilters(stages []logqlpkg.Stage) []logqlpkg.Stage {
	if len(stages) < 2 {
		return nil
	}
	lf, ok := stages[0].(*logqlpkg.LineFormatStage)
	if !ok {
		return nil
	}
	tmpl := lf.Tmpl
	if tmpl == nil {
		tmpl = logqlpkg.ParseLineTemplate(lf.Template)
	}
	if tmpl == nil || tmpl.LineChain == nil {
		return nil
	}
	var caseFunc func(rune) rune
	for _, fn := range tmpl.LineChain {
		switch {
		case templateSubstringFuncs[fn]:
		case templateCaseFuncs[fn] != nil && caseFunc == nil:
			caseFunc = templateCaseFuncs[fn]
		default:
			return nil
		}
	}
	var out []logqlpkg.Stage
	for _, stage := range stages[1:] {
		filter, ok := stage.(*logqlpkg.LineFilterStage)
		if !ok || filter.Op != logqlpkg.LineFilterContains {
			break
		}
		text := filter.Value
		if filter.IP || len(filter.Or) > 0 || text == "" || !utf8.ValidString(text) || strings.ContainsRune(text, utf8.RuneError) {
			continue
		}
		if caseFunc == nil {
			same := *filter
			out = append(out, &same)
			continue
		}
		out = append(out, &logqlpkg.LineFilterStage{Op: logqlpkg.LineFilterMatchRe, Value: templateCasePreimage(text, caseFunc)})
	}
	return out
}

// templateExactCaseFilters is how many line filters right after stages[0] the prefix's filters (templatePrefilters)
// decide exactly: stages[0] is a line_format of the line through one case function only, and each |= text is one the
// case function leaves as it is (`{{ __line__ | upper }} |= "PATCH"`), so a line holds a run of runes the function
// maps to the text exactly when the function's output holds the text, and the class (templateCasePreimage) is that
// condition. Zero for any other shape.
func templateExactCaseFilters(stages []logqlpkg.Stage) int {
	if len(stages) < 2 {
		return 0
	}
	lf, ok := stages[0].(*logqlpkg.LineFormatStage)
	if !ok {
		return 0
	}
	tmpl := lf.Tmpl
	if tmpl == nil {
		tmpl = logqlpkg.ParseLineTemplate(lf.Template)
	}
	if tmpl == nil || len(tmpl.LineChain) != 1 || templateCaseFuncs[tmpl.LineChain[0]] == nil {
		return 0
	}
	caseFunc := templateCaseFuncs[tmpl.LineChain[0]]
	n := 0
	for _, stage := range stages[1:] {
		filter, ok := stage.(*logqlpkg.LineFilterStage)
		text := ""
		if ok {
			text = filter.Value
		}
		if !ok || filter.Op != logqlpkg.LineFilterContains || filter.IP || len(filter.Or) > 0 || text == "" ||
			!utf8.ValidString(text) || strings.ContainsRune(text, utf8.RuneError) ||
			strings.ContainsFunc(text, func(c rune) bool { return caseFunc(c) != c }) {
			break
		}
		n++
	}
	return n
}

// templateCasePreimage is a regular expression that matches, in a line, every run of runes that caseFunc maps to
// text rune by rune, and text itself (the line of a failed line_format): each rune of text becomes the class of the
// runes caseFunc maps to it and the rune itself.
func templateCasePreimage(text string, caseFunc func(rune) rune) string {
	var b strings.Builder
	for _, c := range text {
		pre := templateCaseInverse(caseFunc)[c]
		if len(pre) == 0 {
			b.WriteString(regexp.QuoteMeta(string(c)))
			continue
		}
		b.WriteByte('[')
		b.WriteString(regexp.QuoteMeta(string(c)))
		for _, r := range pre {
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
		b.WriteByte(']')
	}
	return b.String()
}

var (
	templateUpperInverse, templateLowerInverse map[rune][]rune
	templateCaseInverseOnce                    sync.Once
)

// templateCaseInverse is, for each rune, the other runes caseFunc maps to it, built the first time a preimage is
// asked. unicode.ToUpper and unicode.ToLower map only the runes of unicode.CaseRanges (every other rune is its own
// case), so those are the runes mapped.
func templateCaseInverse(caseFunc func(rune) rune) map[rune][]rune {
	templateCaseInverseOnce.Do(func() {
		templateUpperInverse, templateLowerInverse = map[rune][]rune{}, map[rune][]rune{}
		for _, cr := range unicode.CaseRanges {
			for r := rune(cr.Lo); r <= rune(cr.Hi); r++ {
				if u := unicode.ToUpper(r); u != r {
					templateUpperInverse[u] = append(templateUpperInverse[u], r)
				}
				if l := unicode.ToLower(r); l != r {
					templateLowerInverse[l] = append(templateLowerInverse[l], r)
				}
			}
		}
	})
	if caseFunc('a') == 'A' {
		return templateUpperInverse
	}
	return templateLowerInverse
}
