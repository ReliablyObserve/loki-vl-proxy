// Package capturemarkers is test support: it writes the pair of LogsQL queries a comparison of the lowering with the
// string translator holds where the plan has a `| regexp` or `| pattern` stage the lowering sends with its capture
// markers (lower.WritesParsedEmptyLabels; semantics/regexp-empty-group-label, semantics/pattern-empty-capture-label).
// The translator's query gets the pipes the lowering writes for each such stage in place of its own
// `| extract "<pattern>"` or `| extract_regexp "<regexp>"` (translate.ExtractPatternStage,
// translate.ExtractRegexpStage), and the lowering's query loses the markers its groupings and field lists carry
// (translate.CaptureSet.MarkersFor). Both are the lowering's own, by design, held to Loki by the differentials of
// internal/proxy and pinned by the text tests of internal/queryplan/lower; the rest of the text is held by the
// comparison that takes the pair. Nothing in the proxy imports it.
package capturemarkers

import (
	"reflect"
	"regexp"
	"slices"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// Stages are the parser stages of a plan the lowering sends with capture markers: the patterns of its `| pattern`
// stages the extract pipe reads, and the regexps of its `| regexp` stages with a marker, each once.
type Stages struct {
	Patterns []string
	Regexps  []string
}

// Of reads the stages of p. A nil plan, or one with no such stage, names none.
func Of(p *queryplan.Plan) Stages {
	var s Stages
	if p == nil {
		return s
	}
	forEachParse(p.Root, func(ps *queryplan.Parse) {
		switch ps.Type {
		case logql.ParserPattern:
			if _, _, ok := translate.ExtractPatternStage(ps.Param); ok && !slices.Contains(s.Patterns, ps.Param) {
				s.Patterns = append(s.Patterns, ps.Param)
			}
		case logql.ParserRegexp:
			if set := translate.RegexpCaptureSet(ps.Param); set.Marker != "" && !slices.Contains(s.Regexps, ps.Param) {
				s.Regexps = append(s.Regexps, ps.Param)
			}
		}
	})
	return s
}

// Any reports whether s names a stage.
func (s Stages) Any() bool { return len(s.Patterns)+len(s.Regexps) > 0 }

// Compared is the pair a comparison holds: want, the translator's query, with the lowering's pipes for each stage of
// s in place of the translator's pipe for it, and got, the lowering's query, without the markers its stats groupings,
// fields and delete lists carry. The pair is returned as given when s names no stage.
func (s Stages) Compared(want, got *logsql.Query) (*logsql.Query, *logsql.Query) {
	if !s.Any() || want == nil || got == nil {
		return want, got
	}
	w := *want
	w.Pipes = withoutMarkers(s.substitute(want.Pipes))
	g := *got
	g.Pipes = withoutMarkers(got.Pipes)
	return &w, &g
}

// Same reports whether the lowering's text reads as the translator's once the pair is written (Compared): both
// parsed by the LogsQL parser and equal node for node. Where they differ, the translator's text with the lowering's
// pipes written in place of its own (substituteText) is sent through the outbound regexp guard again, as the
// lowering's text was once the pipes were in it (logsql.GuardRegexpNewlines or GuardRegexpExact: a text the pipes
// take past the guard's size bound gets its compact form, as the lowering's did), and compared again; a text the
// parser rejects (a stats function the proxy answers itself, `__rate_counter__`) is compared as text there, the
// markers of the lowering's lists taken out.
func (s Stages) Same(wantText, gotText string) bool {
	if !s.Any() {
		return wantText == gotText
	}
	want, werr := logsql.Parse(wantText)
	got, gerr := logsql.Parse(gotText)
	if werr == nil && gerr == nil {
		if w, g := s.Compared(want, got); reflect.DeepEqual(w, g) {
			return true
		}
	}
	substituted := s.substituteText(wantText)
	for _, w := range []string{substituted, logsql.GuardRegexpNewlines(substituted), logsql.GuardRegexpExact(substituted)} {
		if s.sameWritten(w, gotText) {
			return true
		}
	}
	return false
}

// sameWritten compares a translator's text that holds the lowering's pipes with the lowering's text: parsed, the
// markers of the lists taken out, or as text where the parser rejects one.
func (s Stages) sameWritten(wantText, gotText string) bool {
	want, werr := logsql.Parse(wantText)
	got, gerr := logsql.Parse(gotText)
	if werr != nil || gerr != nil {
		return listMarker.ReplaceAllString(gotText, "$1") == wantText
	}
	want.Pipes = withoutMarkers(want.Pipes)
	got.Pipes = withoutMarkers(got.Pipes)
	return reflect.DeepEqual(want, got)
}

// substituteText is the translator's text with the lowering's pipes written in place of its pipe for each stage of
// s: the pattern's extract pipe, the regexp's extract_regexp pipe in either quoting.
func (s Stages) substituteText(text string) string {
	for _, pat := range s.Patterns {
		own, _, _ := translate.ExtractPatternStage(pat)
		text = strings.ReplaceAll(text, logsql.PipeExtract{Pattern: pat}.String(), pipesText(own))
	}
	for _, re := range s.Regexps {
		stage, _ := translate.ExtractRegexpStage(re)
		for _, quoted := range []bool{false, true} {
			first := stage[0].(logsql.PipeExtractRegexp)
			first.Quoted = quoted
			own := append([]logsql.Pipe{first}, stage[1:]...)
			text = strings.ReplaceAll(text, logsql.PipeExtractRegexp{Pattern: re, Quoted: quoted}.String(), pipesText(own))
		}
	}
	return text
}

// listMarker is a capture marker in a stats grouping or a fields list, with the separator before it: the markers
// the lowering appends after the labels (translate.LabelsWithCaptureMarkers), never the first of a list.
var listMarker = regexp.MustCompile(`, __lvp_rm_[0-9a-f]+(?:_[0-9]+r?)?([,)]| \||$)`)

// pipesText is the text of pipes as the builders write them: each after a space, the first without it.
func pipesText(pipes []logsql.Pipe) string {
	return strings.TrimPrefix(logsql.Query{Pipes: pipes}.String(), "* ")
}

// substitute is pipes with the lowering's pipes in place of the translator's pipe for each stage of s: the extract
// pipe of a pattern, the extract_regexp pipe of a regexp (the lowering's first pipe takes the translator's source
// field, options and quoting, which are not the stage's). The pipes are read back from their text, as a lowering's
// query is: the nodes the parser builds, not the ones the stage builds.
func (s Stages) substitute(pipes []logsql.Pipe) []logsql.Pipe {
	out := make([]logsql.Pipe, 0, len(pipes))
	for _, pipe := range pipes {
		var own []logsql.Pipe
		switch pp := pipe.(type) {
		case logsql.PipeExtract:
			if pp.If == nil && (pp.From == "" || pp.From == "_msg") && slices.Contains(s.Patterns, pp.Pattern) {
				own, _, _ = translate.ExtractPatternStage(pp.Pattern)
			}
		case logsql.PipeExtractRegexp:
			if pp.If == nil && slices.Contains(s.Regexps, pp.Pattern) {
				stage, _ := translate.ExtractRegexpStage(pp.Pattern)
				first := stage[0].(logsql.PipeExtractRegexp)
				first.From, first.KeepOriginalFields, first.SkipEmptyResults, first.Quoted = pp.From, pp.KeepOriginalFields, pp.SkipEmptyResults, pp.Quoted
				own = append([]logsql.Pipe{first}, stage[1:]...)
			}
		}
		if own == nil {
			out = append(out, pipe)
			continue
		}
		parsed, err := logsql.Parse(logsql.Query{Pipes: own}.String())
		if err != nil {
			panic(err)
		}
		out = append(out, parsed.Pipes...)
	}
	return out
}

// withoutMarkers is pipes with the capture markers taken out of each stats grouping, fields list and delete list (a
// delete of markers alone is left out); nil where no key is left, as the parser leaves it.
func withoutMarkers(pipes []logsql.Pipe) []logsql.Pipe {
	out := make([]logsql.Pipe, 0, len(pipes))
	for _, pipe := range pipes {
		switch pp := pipe.(type) {
		case logsql.PipeStats:
			var by []logsql.GroupKey
			for _, k := range pp.By {
				if !translate.IsCaptureMarker(k.Field) {
					by = append(by, k)
				}
			}
			pp.By = by
			pipe = pp
		case logsql.PipeFields:
			pp.Labels = slices.DeleteFunc(slices.Clone(pp.Labels), translate.IsCaptureMarker)
			pipe = pp
		case logsql.PipeDelete:
			pp.Labels = slices.DeleteFunc(slices.Clone(pp.Labels), translate.IsCaptureMarker)
			if len(pp.Labels) == 0 {
				continue
			}
			pipe = pp
		}
		out = append(out, pipe)
	}
	return out
}

// forEachParse calls fn for each parser stage of the log queries under n, in query order.
func forEachParse(n queryplan.Node, fn func(*queryplan.Parse)) {
	switch n := n.(type) {
	case *queryplan.LogSelect:
		for _, st := range n.Stages {
			if p, ok := st.(*queryplan.Parse); ok {
				fn(p)
			}
		}
	case *queryplan.RangeAgg:
		if n.In != nil {
			forEachParse(n.In, fn)
		}
	case *queryplan.VectorAgg:
		forEachParse(n.In, fn)
	case *queryplan.Rank:
		forEachParse(n.In, fn)
	case *queryplan.LabelReplace:
		forEachParse(n.In, fn)
	case *queryplan.BinOp:
		forEachParse(n.L, fn)
		forEachParse(n.R, fn)
	}
}
