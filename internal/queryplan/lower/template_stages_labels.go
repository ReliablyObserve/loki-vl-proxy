package lower

import (
	"regexp/syntax"
	"slices"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// LiteralRegexpMatcher is a label matcher with a regexp that only spells a literal string, written as the exact
// matcher it is: Loki anchors a label regexp at both ends (`=~"ErrX"` matches the value ErrX and nothing else), so the
// plan's stats pushdown, value restriction and nested value guard take it as `="ErrX"`. Any other matcher is
// returned as it is: a meta character, a case-insensitive flag, an empty pattern.
func LiteralRegexpMatcher(cmp, value string) (string, string) {
	if cmp != "=~" && cmp != "!~" || value == "" {
		return cmp, value
	}
	re, err := syntax.Parse(value, syntax.Perl)
	if err != nil || re.Op != syntax.OpLiteral || re.Flags&syntax.FoldCase != 0 {
		return cmp, value
	}
	if cmp == "=~" {
		return "=", string(re.Rune)
	}
	return "!=", string(re.Rune)
}

// OrderedLabelFilterExpr is the one comparison of a label filter stage the label filter readers compile: a string
// comparison, or an ip() equality or inequality on any label but detected_level; ok is false for a group, a
// conjunction or another kind of value.
func OrderedLabelFilterExpr(stage *logql.LabelFilterStage) (*logql.LabelFilterExpr, bool) {
	expr := stage.Expr
	if expr == nil {
		expr, _ = logql.ParseLabelFilterExpr(stage.Raw)
	}
	if expr == nil || !expr.IsLeaf() || strings.HasPrefix(stage.Raw, "(") {
		return nil, false
	}
	switch expr.Kind {
	case logql.LabelFilterValueString:
		return expr, slices.Contains([]string{"=", "!=", "=~", "!~"}, expr.Cmp)
	case logql.LabelFilterValueIP:
		return expr, (expr.Cmp == "=" || expr.Cmp == "!=") && expr.Name != "detected_level"
	default:
		return nil, false
	}
}

// UnwrapComparison reads a label filter stage (a group of one filter included) that compares one label, named
// with letters, digits and underscores, with a number, a duration or a byte size: the label, the comparison and the
// literal as written.
func UnwrapComparison(stage *logql.LabelFilterStage) (label, cmp, literal string, ok bool) {
	if stage == nil || stage.Expr == nil || !stage.Expr.IsLeaf() || !UnwrapPlainLabelName(stage.Expr.Name) {
		return "", "", "", false
	}
	e := stage.Expr
	switch e.Kind {
	case logql.LabelFilterValueNumber, logql.LabelFilterValueDuration, logql.LabelFilterValueBytes:
	default:
		return "", "", "", false
	}
	switch e.Cmp {
	case "==", "!=", ">=", "<=", ">", "<", "=":
	default:
		return "", "", "", false
	}
	return e.Name, e.Cmp, e.Value, true
}

// UnwrapPlainLabelName reports a label name of letters, digits and underscores that does not start with a digit:
// the names a numeric comparison is read for.
func UnwrapPlainLabelName(name string) bool {
	for i, c := range name {
		if !UnwrapNameRune(c) || i == 0 && c >= '0' && c <= '9' {
			return false
		}
	}
	return name != ""
}

// UnwrapNameRune reports an ASCII letter, digit or underscore.
func UnwrapNameRune(c rune) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}
