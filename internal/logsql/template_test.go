package logsql

import "testing"

// A Template prints its tree with the arguments where the placeholders are, as the tree built with the arguments
// prints, and binds inside another filter as its tree does.
func TestTemplatePrintsTheTreeWithItsArguments(t *testing.T) {
	tree := func(field, value, pattern string) FilterExpr {
		return Group{Expr: AnyOf{
			AllOf{FieldFilter{Field: field, Op: FieldOpGT, Value: value}, Exclude{Expr: FieldFilter{Field: field, Op: FieldOpExact, Value: ""}}},
			AllOf{FieldFilter{Field: field, Op: FieldOpRegexp, Value: pattern}, Exclude{Expr: AnyOf{FieldFilter{Field: field, Op: FieldOpAny}, Word{Value: "w"}}}},
		}}
	}
	built := tree(TemplateSlot(0), TemplateSlot(1), TemplateSlot(2))
	if !ValidTemplate(built) {
		t.Fatal("the tree is a valid template")
	}
	for _, args := range [][3]string{{"status", "500", `^[0-9]+$`}, {`"IN"`, "-1.5", `^"quoted"\.$`}, {QuoteFieldName("größe"), "0", ""}} {
		tpl := Template{Expr: built, Args: [TemplateSlots]string{args[0], args[1], args[2]}}
		want := tree(args[0], args[1], args[2])
		if got := tpl.String(); got != want.String() {
			t.Errorf("got %s\nwant %s", got, want.String())
		}
		any := Template{Expr: AnyOf{FieldFilter{Field: TemplateSlot(0), Op: FieldOpAny}, Word{Value: "w"}}, Args: tpl.Args}
		ref := AnyOf{FieldFilter{Field: args[0], Op: FieldOpAny}, Word{Value: "w"}}
		for _, pair := range [][2]FilterExpr{{AllOf{Word{Value: "x"}, any}, AllOf{Word{Value: "x"}, ref}}, {Exclude{Expr: any}, Exclude{Expr: ref}}} {
			if got, want := pair[0].String(), pair[1].String(); got != want {
				t.Errorf("nested: got %s\nwant %s", got, want)
			}
		}
	}
	// A node Template does not substitute in, holding a placeholder, is reported.
	if ValidTemplate(AndExpr{Left: FieldFilter{Field: TemplateSlot(0), Op: FieldOpAny}, Right: Word{Value: "w"}}) {
		t.Error("an AndExpr holding a placeholder is not a valid template")
	}
	if ValidTemplate(Exclude{Expr: NotExpr{Expr: FieldFilter{Field: TemplateSlot(0), Op: FieldOpAny}}}) {
		t.Error("an Exclude of a NotExpr holding a placeholder is not a valid template")
	}
	if !ValidTemplate(AndExpr{Left: Word{Value: "a"}, Right: Word{Value: "b"}}) {
		t.Error("a node without a placeholder is a valid template")
	}
}
