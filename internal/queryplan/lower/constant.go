package lower

import (
	"slices"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// A constant query reads no log data: a number, a vector(n), a binary operation of them (a chain at any depth, with a
// bool modifier, a vector matching or a set operator), and label_replace calls around one that answers a vector. Loki
// answers it at every evaluation time from the constants alone, and so does the proxy: the plan lowers it to its
// operators (physical.ScalarOp, physical.VectorOp, physical.Binary, physical.LabelMap), the handlers evaluate them
// (internal/proxy constant_plan.go) and send nothing to VictoriaLogs. The string translator writes such a query as a
// phrase to search for; no handler sends that text.
//
// A label_replace call inside a binary operation is not a constant query here: the labels it writes take part in the
// vector matching, which the evaluator does not model.

// Constant reports whether root is a constant query.
func Constant(root queryplan.Node) bool {
	_, ok := constantRoot(root)
	return ok
}

// constantRoot is the operand under the label_replace calls of a constant query root, or false.
func constantRoot(root queryplan.Node) (queryplan.Node, bool) {
	x, calls := root, 0
	for {
		lr, ok := x.(*queryplan.LabelReplace)
		if !ok {
			break
		}
		x, calls = lr.In, calls+1
	}
	if !constantOperand(x) || !constantSetOperands(x) {
		return nil, false
	}
	// label_replace over a number is not a constant query here: Loki's answer for it is held as a control
	// (TestConstantQueriesMatchLoki), the route is main's.
	if calls > 0 && !constantVector(x) {
		return nil, false
	}
	return x, true
}

// constantSetOperands reports whether every set operator in the constant x has a vector on both sides: one next to a
// number is Loki's parse error, which the request's validation answers.
func constantSetOperands(x queryplan.Node) bool {
	b, ok := x.(*queryplan.BinOp)
	if !ok {
		return true
	}
	if setOperator(b.Op) && (!constantVector(b.L) || !constantVector(b.R)) {
		return false
	}
	return constantSetOperands(b.L) && constantSetOperands(b.R)
}

// constantVector reports whether the constant x answers a vector: it holds a vector(n).
func constantVector(x queryplan.Node) bool {
	switch v := x.(type) {
	case *queryplan.VectorLit:
		return true
	case *queryplan.BinOp:
		return constantVector(v.L) || constantVector(v.R)
	}
	return false
}

// ConstantPlan lowers a constant query root, or answers false for a root that is not one. The label_replace calls are
// not bounded by maxLabelReplaceNesting, a limit of the translator's text: the handlers apply them in turn.
func ConstantPlan(root queryplan.Node) (physical.Op, bool, error) {
	x, ok := constantRoot(root)
	if !ok {
		return nil, false, nil
	}
	var specs []physical.LabelReplace
	for n := root; n != x; {
		lr := n.(*queryplan.LabelReplace)
		specs = append(specs, physical.LabelReplace{DstLabel: lr.Dst, Replacement: lr.Replacement, SrcLabel: lr.Src, Regex: lr.Regex})
		n = lr.In
	}
	op := constantOp(x)
	if len(specs) == 0 {
		return op, true, nil
	}
	// The calls are read outermost first and applied innermost first.
	slices.Reverse(specs)
	return physical.LabelMap{Replace: specs, In: op}, true, nil
}

// constantOp is the operator of a constant (constantOperand): the number, the vector(n), or the binary operation of
// the operators of its operands.
func constantOp(x queryplan.Node) physical.Op {
	switch v := x.(type) {
	case *queryplan.Scalar:
		return physical.ScalarOp{V: v.V, Text: binNumber(v.V)}
	case *queryplan.VectorLit:
		return physical.VectorOp{V: v.V, Text: vectorText(v.V)}
	case *queryplan.BinOp:
		b := physical.Binary{Op: v.Op, Bool: v.Bool, L: constantOp(v.L), R: constantOp(v.R)}
		b.Match, b.Tail = binMatching(v.Match)
		return b
	}
	return nil
}
