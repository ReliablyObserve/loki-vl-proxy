package logsql

// Template is a filter tree built once and printed with arguments: a FieldFilter of Expr whose Field or Value is
// TemplateSlot(i) is written with Args[i] in that place, exactly as the FieldFilter holding Args[i] would be written.
// A caller that writes the same large filter for many fields builds its tree once and pays one node per use.
//
// The arguments are written as a FieldFilter writes its Field and Value: a field name is written as it is (quote it
// with QuoteFieldName first), a regexp value is quoted. Only AllOf, AnyOf, Group, Exclude and FieldFilter take
// arguments below them; any other node is written as it is (ValidTemplate reports such a tree).
type Template struct {
	Expr FilterExpr
	Args [TemplateSlots]string
}

// TemplateSlots is the number of arguments a Template takes.
const TemplateSlots = 4

// templateSlots are the placeholders: a NUL can not reach a field name or value unquoted, so no FieldFilter built from
// a query holds one.
var templateSlots = [TemplateSlots]string{"\x00slot0", "\x00slot1", "\x00slot2", "\x00slot3"}

// TemplateSlot is the placeholder of argument i of a Template.
func TemplateSlot(i int) string { return templateSlots[i] }

func (t Template) String() string { return string(t.appendTo(make([]byte, 0, 256))) }
func (t Template) appendTo(b []byte) []byte {
	return appendTemplate(b, t.Expr, &t.Args)
}
func (t Template) filterExpr() {}

// ValidTemplate reports whether every node of expr that holds a placeholder below it is one Template substitutes in.
func ValidTemplate(expr FilterExpr) bool {
	switch f := expr.(type) {
	case AllOf:
		for _, c := range f {
			if !ValidTemplate(c) {
				return false
			}
		}
		return true
	case AnyOf:
		for _, c := range f {
			if !ValidTemplate(c) {
				return false
			}
		}
		return true
	case Group:
		return ValidTemplate(f.Expr)
	case Exclude:
		_, not := f.Expr.(NotExpr)
		return !not && ValidTemplate(f.Expr)
	case FieldFilter:
		return true
	}
	return !holdsSlot(expr.String())
}

func holdsSlot(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == 0 {
			return true
		}
	}
	return false
}

func templateArg(s string, args *[TemplateSlots]string) string {
	if len(s) == len(templateSlots[0]) && s[0] == 0 {
		for i, slot := range templateSlots {
			if s == slot {
				return args[i]
			}
		}
	}
	return s
}

// appendTemplate appends f with the arguments in place of the placeholders, as f's own appendTo writes it.
func appendTemplate(b []byte, f FilterExpr, args *[TemplateSlots]string) []byte {
	switch f := f.(type) {
	case FieldFilter:
		f.Field, f.Value = templateArg(f.Field, args), templateArg(f.Value, args)
		return f.appendTo(b)
	case Group:
		return append(appendTemplate(append(b, '('), f.Expr, args), ')')
	case Exclude:
		if _, ok := f.Expr.(NotExpr); ok {
			return f.appendTo(b)
		}
		return appendTemplateOperand(append(b, '-'), f.Expr, 3, args)
	case AllOf:
		for i, c := range f {
			if i > 0 {
				b = append(b, ' ')
			}
			b = appendTemplateOperand(b, c, 2, args)
		}
		return b
	case AnyOf:
		for i, c := range f {
			if i > 0 {
				b = append(b, " OR "...)
			}
			b = appendTemplate(b, c, args)
		}
		return b
	}
	return appendFilter(b, f)
}

func appendTemplateOperand(b []byte, f FilterExpr, prec int, args *[TemplateSlots]string) []byte {
	if filterPrec(f) < prec {
		return append(appendTemplate(append(b, '('), f, args), ')')
	}
	return appendTemplate(b, f, args)
}
