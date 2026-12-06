package queryplan

import (
	"regexp"
	"slices"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// ParsedLabels are the labels a pipeline's stages write from the line: every
// key a full json, logfmt or unpack stage finds (All), or the names an
// extraction list, a regexp or pattern capture or a label_format target gives
// (Names, in Loki's label names). Loki gives such a label one name; the proxy's
// field mappings never give it another (RuleParsedLabelOneName).
type ParsedLabels struct {
	All   bool
	Names []string
}

// Empty reports a pipeline that writes no label from the line.
func (pl ParsedLabels) Empty() bool { return !pl.All && len(pl.Names) == 0 }

// Has reports a label the stages may write from the line.
func (pl ParsedLabels) Has(name string) bool {
	return pl.All || slices.Contains(pl.Names, name)
}

// union is the labels either pipeline may write.
func (pl ParsedLabels) union(o ParsedLabels) ParsedLabels {
	if pl.All || o.All {
		return ParsedLabels{All: true}
	}
	if len(pl.Names) == 0 {
		return o
	}
	out := pl
	for _, n := range o.Names {
		if !slices.Contains(out.Names, n) {
			out.Names = append(out.Names, n)
		}
	}
	return out
}

// patternCapture is a named capture of a pattern parser (<name>; <_> names none).
var patternCapture = regexp.MustCompile(`<([A-Za-z_][A-Za-z0-9_]*)>`)

// Parsed is the union of the labels every pipeline of the plan writes from
// the line (ParsedLabelsOf): All when one stage writes every key it finds. It
// is the attribute RuleParsedLabelOneName reads, computed on demand.
func (p *Plan) Parsed() ParsedLabels {
	var out ParsedLabels
	var buf [16]Node
	stack := append(buf[:0], p.Root)
	for len(stack) > 0 && !out.All {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		switch x := n.(type) {
		case *LogSelect:
			out = out.union(ParsedLabelsOf(x.Stages))
		case *RangeAgg:
			if x.In != nil {
				stack = append(stack, x.In)
			}
		case *VectorAgg:
			stack = append(stack, x.In)
		case *Rank:
			stack = append(stack, x.In)
		case *LabelReplace:
			stack = append(stack, x.In)
		case *BinOp:
			stack = append(stack, x.R, x.L)
		}
	}
	return out
}

// ParsedLabelsOf reads the labels the stages write from the line.
func ParsedLabelsOf(stages []Stage) ParsedLabels {
	var out ParsedLabels
	add := func(name string) {
		if name != "" && name != "_" && !slices.Contains(out.Names, name) {
			out.Names = append(out.Names, name)
		}
	}
	for _, st := range stages {
		switch st := st.(type) {
		case *Parse:
			switch st.Type {
			case logql.ParserJSON, logql.ParserLogfmt:
				if len(st.Fields) == 0 {
					return ParsedLabels{All: true}
				}
				for _, f := range st.Fields {
					add(f.Name)
				}
			case logql.ParserUnpack:
				return ParsedLabels{All: true}
			case logql.ParserRegexp:
				re, err := regexp.Compile(st.Param)
				if err != nil {
					return ParsedLabels{All: true} // unknown names: read as every name
				}
				for _, n := range re.SubexpNames() {
					add(n)
				}
			case logql.ParserPattern:
				for _, m := range patternCapture.FindAllStringSubmatch(st.Param, -1) {
					add(m[1])
				}
			}
		case *LabelFormat:
			for _, f := range st.Formats {
				add(f.Name)
			}
		}
	}
	return out
}
