package lower

import (
	"regexp"
	"slices"
	"sync"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// A filter on detected_level after a stage (semantics/level-filter-after-stage). Loki attaches detected_level to
// every entry at ingest, so a later parser never writes it: a key or capture of that name becomes
// detected_level_extracted. Line filters, line_format, decolorize, parsers, and a drop, keep or label_format that
// does not name the label leave it as ingested, and a filter on it selects the same entries ahead of those stages,
// where the lowering writes it. A drop of the name, or a keep without it, removes the label: a filter that follows
// with no parser in between compares "". A drop or keep matcher on the label removes it from the entries whose
// ingest value the matcher accepts (a drop) or rejects (a keep), and a json or logfmt parser after a removal writes
// the line's key of the name where the label was removed (where it is a stream label, the key still becomes
// detected_level_extracted): the filter is written ahead of the stages on the ingest value and the line's key, held
// before the stage that writes the label (heldLevelPlan). Any other stage that touches the label (a label_format
// from or to it, a second removal or parser after one, a parser with an extraction list or flags, a parser reading
// a line a stage rewrote, unpack) leaves the filter to the string translator.

// levelState is what detected_level holds at a stage of a pipeline.
type levelState uint8

const (
	// levelIngest is the value Loki attached at ingest.
	levelIngest levelState = iota
	// levelAbsent is no label.
	levelAbsent
	// levelOther is a value the lowering does not follow.
	levelOther
	// levelRemoved is the ingest value, removed from the entries a drop or keep matcher picked.
	levelRemoved
	// levelParsed is the value after a json or logfmt parser that follows a removal: the line's key of the name where
	// the label was removed, the ingest value elsewhere.
	levelParsed
)

// levelTrack is what detected_level holds at a stage: the state and, for a label a drop or keep matcher removed from
// some entries (levelRemoved, levelParsed), that matcher and the parser after it.
type levelTrack struct {
	state levelState
	// removal is the matcher on detected_level of the drop (keeps false) or keep (keeps true) that removed the label
	// where it accepts (a drop) or rejects (a keep) the ingest value; nil for a removal from every entry.
	removal *logql.DropMatcher
	keeps   bool
	// parser is the parser after the removal (levelParsed).
	parser logql.ParserType
	// lineChanged says a stage rewrote the line (line_format, decolorize): a later parser reads another text.
	lineChanged bool
}

// with is t in state, with no removal matcher and no parser.
func (t levelTrack) with(state levelState) levelTrack {
	return levelTrack{state: state, lineChanged: t.lineChanged}
}

// removedWhere is the state after a drop or keep with a matcher on detected_level: the ingest value removed where the
// matcher picks it, when the stage has one such matcher and does not name the label bare; another value otherwise.
func (t levelTrack) removedWhere(labels []string, matchers []logql.DropMatcher, keeps bool) levelTrack {
	var m *logql.DropMatcher
	for i := range matchers {
		if matchers[i].Name == translate.DetectedLevelLabel {
			if m != nil {
				return t.with(levelOther)
			}
			m = &matchers[i]
		}
	}
	if t.state != levelIngest || slices.Contains(labels, translate.DetectedLevelLabel) {
		return t.with(levelOther)
	}
	t.state, t.removal, t.keeps = levelRemoved, m, keeps
	return t
}

// writesLevelKey reports a parser that writes every key of the line under its name: json and logfmt with no
// extraction list, no json expression and no logfmt flag.
func writesLevelKey(p *queryplan.Parse) bool {
	switch p.Type {
	case logql.ParserJSON:
		return p.Param == "" && p.Fields == nil
	case logql.ParserLogfmt:
		return p.Param == "" && p.Fields == nil && !p.Strict && !p.KeepEmpty
	}
	return false
}

// levelTransition is the state after the stage st, and whether a filter on detected_level may not stay behind st as
// the string translator writes it (every stage but a line filter, a label filter and a drop of the parser error
// labels alone).
func levelTransition(t levelTrack, st queryplan.Stage) (levelTrack, bool) {
	switch s := st.(type) {
	case *queryplan.LineFilter, *queryplan.LabelFilter:
		return t, false
	case *queryplan.Drop:
		if dropsOnlyErrorLabels(s) {
			return t, false
		}
		switch {
		case matchesName(s.Matchers, translate.DetectedLevelLabel):
			return t.removedWhere(s.Labels, s.Matchers, false), true
		case slices.Contains(s.Labels, translate.DetectedLevelLabel) && t.state != levelOther:
			return t.with(levelAbsent), true
		}
		return t, true
	case *queryplan.Keep:
		switch {
		case matchesName(s.Matchers, translate.DetectedLevelLabel):
			return t.removedWhere(s.Labels, s.Matchers, true), true
		case !slices.Contains(s.Labels, translate.DetectedLevelLabel) && t.state != levelOther:
			return t.with(levelAbsent), true
		}
		return t, true
	case *queryplan.LabelFormat:
		for _, f := range s.Formats {
			if f.Name == translate.DetectedLevelLabel || f.Rename && f.Value == translate.DetectedLevelLabel {
				return t.with(levelOther), true
			}
		}
		return t, true
	case *queryplan.LineFormat, *queryplan.Decolorize:
		t.lineChanged = true
		return t, true
	case *queryplan.Parse:
		switch s.Type {
		case logql.ParserJSON, logql.ParserLogfmt, logql.ParserRegexp, logql.ParserPattern:
			if t.state == levelIngest {
				return t, true
			}
		}
		if (t.state == levelAbsent || t.state == levelRemoved) && !t.lineChanged && writesLevelKey(s) {
			t.state, t.parser = levelParsed, s.Type
			return t, true
		}
		return t.with(levelOther), true
	}
	return t.with(levelOther), true
}

// HeldLevel reports stages after which a filter on detected_level in a log query reads a value the lowering holds
// ahead of them (heldLevelPlan): a drop or keep matcher on the label, or a json or logfmt parser after a removal,
// behind which the plan filters the value Loki holds at the filter, not a field the stages leave. readsIngest says the
// held value reads the ingest level (a matcher decided the removal), which the plan derives only where the line is
// read for it (not under -detected-level-body-scan=false).
func HeldLevel(stages []queryplan.Stage) (held, readsIngest bool) {
	var t levelTrack
	for _, st := range stages {
		t, _ = levelTransition(t, st)
	}
	return t.state == levelRemoved || t.state == levelParsed, t.removal != nil
}

// HeldLevelParsed reports a log query with a filter on detected_level behind a json or logfmt parser that follows a
// removal of the label (levelParsed): that parser writes the value the filter reads, so the query is Loki's only with
// every parser it names; readsIngest as HeldLevel.
func HeldLevelParsed(p *queryplan.Plan) (parsed, readsIngest bool) {
	sel, ok := p.Root.(*queryplan.LogSelect)
	if !ok {
		return false, false
	}
	var t levelTrack
	for _, st := range sel.Stages {
		if f, ok := st.(*queryplan.LabelFilter); ok && t.state == levelParsed && f.Expr != nil && namesLevel(f.Expr) {
			parsed, readsIngest = true, readsIngest || t.removal != nil
		}
		t, _ = levelTransition(t, st)
	}
	return parsed, readsIngest
}

// matchesName reports a drop or keep matcher on the label name.
func matchesName(matchers []logql.DropMatcher, name string) bool {
	return slices.ContainsFunc(matchers, func(m logql.DropMatcher) bool { return m.Name == name })
}

// The plans of a filter every entry passes and of one none passes.
var (
	levelAllRows = &levelFilterNodes{}
	levelNoRows  = &levelFilterNodes{Never: true}
)

// isConstantLevelPlan reports a plan that does not read the label: it may stand anywhere.
func isConstantLevelPlan(p *levelFilterNodes) bool { return p == levelAllRows || p == levelNoRows }

// checkLevelAfterStage is the plan of a label filter that names detected_level after a stage, in the state the label
// is in there, or the construct of one the lowering does not write. A filter on the ingest value is written as one no
// stage precedes (levelStage); a comparison with "" there, and any filter on a removed label, passes every entry or
// none; one on a label a matcher removed from some entries reads the value held ahead of the stages (heldLevelPlan).
func checkLevelAfterStage(e *logql.LabelFilterExpr, t levelTrack, prof Profile) (*levelFilterNodes, string) {
	if t.state == levelOther {
		return nil, levelAfterStageConstruct
	}
	if !e.IsLeaf() {
		return nil, levelTreeConstruct
	}
	if e.Name != translate.DetectedLevelLabel {
		return nil, levelSpellingConstruct
	}
	op := e.Cmp
	if op == "==" {
		op = "="
	}
	stringFilter := e.Kind == logql.LabelFilterValueString && (op == "=" || op == "!=" || op == "=~" || op == "!~")
	switch {
	case !stringFilter:
		return nil, levelFormConstruct
	case t.state == levelAbsent:
		return constantLevelPlan(op, e.Value, "")
	case t.state == levelRemoved || t.state == levelParsed:
		return heldLevelPlan(op, e.Value, t, prof)
	case e.Value == "" && (op == "=" || op == "!="):
		// Every entry has a level at ingest: any value that is not "" answers for it.
		return constantLevelPlan(op, e.Value, "unknown")
	}
	return levelStage(e, prof)
}

// levelKeyPrefix is the prefix of the scratch field a held level plan unpacks the line's key of the name into.
const levelKeyPrefix = "__dl_p_"

// heldLevelPlan is the plan of the matcher op value on detected_level in the state t (levelRemoved, levelParsed),
// written ahead of the stages: the line's key of the name is unpacked where a parser follows the removal (not where
// the stream holds the label: Loki writes that key as detected_level_extracted), the chain derives the ingest value
// into __dl where a removal matcher reads it, and one filter picks the entries whose value at the filter the
// matcher accepts. With R the removal, F the matcher, L the ingest value and K the key ("" with no parser):
// (R(L) and F(K)) or (not R(L) and F(L)). A metric row, and a log query that reads the stored level fields alone
// (-detected-level-body-scan=false) where the removal reads the ingest value, are left to the string translator.
func heldLevelPlan(op, value string, t levelTrack, prof Profile) (*levelFilterNodes, string) {
	mode := levelFilterMode(prof)
	if mode == translate.DetectedLevelFilterMetric || t.removal != nil && mode != translate.DetectedLevelFilterLogs {
		return nil, levelAfterStageConstruct
	}
	key := heldLevelKey{op: op, value: value, state: t.state, parser: t.parser, keeps: t.keeps}
	if t.removal != nil {
		key.removed, key.removalOp, key.removalValue = true, t.removal.Op, t.removal.Value
	}
	heldLevelPlans.RLock()
	memo, ok := heldLevelPlans.m[key]
	heldLevelPlans.RUnlock()
	if ok {
		return memo.plan, memo.construct
	}
	plan, c := buildHeldLevelPlan(op, value, t)
	if len(value) <= maxLevelPlanValue && len(key.removalValue) <= maxLevelPlanValue {
		heldLevelPlans.Lock()
		if len(heldLevelPlans.m) < maxLevelPlans {
			heldLevelPlans.m[key] = heldLevelMemo{plan: plan, construct: c}
		}
		heldLevelPlans.Unlock()
	}
	return plan, c
}

// heldLevelKey is what a held level plan is built from: the filter, the state, and the removal and parser before it.
type heldLevelKey struct {
	op, value               string
	state                   levelState
	parser                  logql.ParserType
	removed, keeps          bool
	removalOp, removalValue string
}

type heldLevelMemo struct {
	plan      *levelFilterNodes
	construct string
}

// heldLevelPlans holds the held plans built so far, by heldLevelKey, bounded as levelPlans is.
var heldLevelPlans = struct {
	sync.RWMutex
	m map[heldLevelKey]heldLevelMemo
}{m: make(map[heldLevelKey]heldLevelMemo)}

// buildHeldLevelPlan is heldLevelPlan without the memo.
func buildHeldLevelPlan(op, value string, t levelTrack) (*levelFilterNodes, string) {
	f, err := translate.MatchDetectedLevel(op, value)
	if err != nil {
		return nil, levelFormConstruct
	}
	// The matcher on "": what it answers for an entry whose label was removed and the line holds no key.
	onEmpty, c := constantLevelPlan(op, value, "")
	if c != "" {
		return nil, c
	}
	empty := onEmpty == levelAllRows
	// The matcher on the line's key, held to "" for a missing one.
	var onKey logsql.FilterExpr
	var keyPipes []logsql.Pipe
	if t.state == levelParsed {
		key := levelKeyPrefix + translate.DetectedLevelLabel
		cond := lvBang(inStream(translate.DetectedLevelLabel))
		fields := []string{translate.LogsQLFieldName(translate.DetectedLevelLabel)}
		if t.parser == logql.ParserJSON {
			keyPipes = []logsql.Pipe{logsql.PipeUnpackJSON{If: cond, From: "_msg", Fields: fields, ResultPrefix: levelKeyPrefix}}
		} else {
			keyPipes = []logsql.Pipe{logsql.PipeUnpackLogfmt{If: cond, From: "_msg", Fields: fields, ResultPrefix: levelKeyPrefix}}
		}
		if empty {
			onKey = lvGroup(logsql.AnyOf{lvEmpty(key), lvGroup(levelMatchNode(f, key))})
		} else {
			onKey = lvGroup(logsql.AllOf{lvAny(key), lvGroup(levelMatchNode(f, key))})
		}
		if t.removal == nil {
			// Removed from every entry: the key alone decides, and the ingest value is not derived.
			return &levelFilterNodes{Held: true, Match: onKey, Pipes: append(keyPipes,
				logsql.PipeFilter{Expr: onKey}, logsql.PipeDelete{Labels: []string{key}})}, ""
		}
	}
	// The removal is a label matcher: the whole value against its regexp, as a stream selector's matcher reads it.
	m := t.removal
	picked := lvGroup(translate.ComputedFieldFilter(dlField, m.Op == "!=" || m.Op == "!~", m.Op == "=~" || m.Op == "!~", m.Value))
	removed, kept := picked, lvBang(picked)
	if t.keeps {
		removed, kept = kept, removed
	}
	onIngest := logsql.AllOf{kept, lvGroup(levelMatchNode(f, dlField))}
	var match logsql.FilterExpr
	var prefilter logsql.FilterExpr
	switch {
	case onKey != nil:
		match = logsql.AnyOf{lvGroup(logsql.AllOf{removed, onKey}), lvGroup(onIngest)}
		if pre := levelPrefilterNode(f); !empty && !f.Negated && pre != nil {
			// An entry the filter keeps has a key the matcher accepts, or an ingest value it accepts: the chain derives
			// the value only on the entries the key or the filter's prefilter lets through.
			keyPipes = append(keyPipes, logsql.PipeFilter{Expr: logsql.AnyOf{pre, onKey}})
		}
	case value == "" && op == "=":
		// No ingest value is "": the entries the removal picked, as a level filter on the ingest value would pick them.
		match, prefilter = removed, exactRemovalPrefilter(m, !t.keeps)
	case value == "" && op == "!=":
		// Every ingest value is not "": the entries that keep the label.
		match, prefilter = kept, exactRemovalPrefilter(m, t.keeps)
	case empty:
		match = logsql.AnyOf{removed, lvGroup(levelMatchNode(f, dlField))}
	default:
		// The entries the matcher picks keep the label: the filter's prefilter holds for them.
		match = onIngest
		if !f.Negated {
			prefilter = levelPrefilterNode(f)
		}
	}
	chain := levelChainLogs()
	pipes := make([]logsql.Pipe, 0, len(chain)+len(keyPipes)+2)
	pipes = append(append(append(pipes, keyPipes...), chain...), logsql.PipeFilter{Expr: match}, logsql.PipeDelete{Labels: levelScratchAll})
	return &levelFilterNodes{Held: true, Prefilter: prefilter, Match: match, Pipes: pipes}, ""
}

// exactRemovalPrefilter is the prefilter of the entries whose ingest value the removal matcher m names exactly (`=`),
// where those are the entries a filter keeps (picked); nil otherwise.
func exactRemovalPrefilter(m *logql.DropMatcher, picked bool) logsql.FilterExpr {
	if !picked || m.Op != "=" {
		return nil
	}
	f, err := translate.MatchDetectedLevel("=", m.Value)
	if err != nil {
		return nil
	}
	return levelPrefilterNode(f)
}

// constantLevelPlan is the plan of the matcher op value on a label that holds label on every entry.
func constantLevelPlan(op, value, label string) (*levelFilterNodes, string) {
	var match bool
	switch op {
	case "=", "!=":
		match = label == value
	default:
		re, err := regexp.Compile("^(?:" + translate.LokiLabelFilterPattern(value) + ")$")
		if err != nil {
			return nil, levelFormConstruct
		}
		match = re.MatchString(label)
	}
	if op == "!=" || op == "!~" {
		match = !match
	}
	if match {
		return levelAllRows, ""
	}
	return levelNoRows, ""
}

// hoistLevelFilters is sel with the filters on the ingest value after the stage at index first moved ahead of it,
// in their order: the pipeline Loki answers the same for, since the filters read the value no stage between changes.
func hoistLevelFilters(sel *queryplan.LogSelect, levels *levelStages, first int) *queryplan.LogSelect {
	var moved, rest []queryplan.Stage
	// The plans follow the stage order: those of the moved filters come ahead of the constant ones left behind.
	var ahead, behind []*levelFilterNodes
	k := 0
	for i, st := range sel.Stages {
		if f, ok := st.(*queryplan.LabelFilter); ok && isLevelLeaf(f.Expr) {
			p := levels.plan(k)
			k++
			switch {
			case i < first:
				ahead = append(ahead, p)
			case isConstantLevelPlan(p):
				behind = append(behind, p)
			default:
				ahead = append(ahead, p)
				moved = append(moved, st)
				continue
			}
		}
		if i >= first {
			rest = append(rest, st)
		}
	}
	stages := append(append(append(make([]queryplan.Stage, 0, len(sel.Stages)), sel.Stages[:first]...), moved...), rest...)
	ordered := levelStages{any: levels.any, mode: levels.mode, hoistFrom: len(ahead) - len(moved), hoistTo: len(ahead)}
	for _, p := range append(ahead, behind...) {
		ordered.add(p)
	}
	*levels = ordered
	return &queryplan.LogSelect{Matchers: sel.Matchers, Stages: stages, Sem: sel.Sem}
}

// guard is the pipes of a parser behind the derivation of detected_level in a metric row whose level filter the
// lowering moved ahead of the stages it followed: a grouping reads the derived value from the field of that name,
// which the parser must not overwrite with a line's own key of the name (Loki's detected_level_extracted).
// VictoriaLogs' keep_original_fields keeps every field already set, as Loki keeps a stream label or structured
// metadata over a parsed key. A query that wrote its filter ahead of the parser itself keeps the text it had.
func (w *levelWriter) guard(pipes []logsql.Pipe) []logsql.Pipe {
	if !w.wrote || w.levels.mode != translate.DetectedLevelFilterMetric || w.levels.hoistTo <= w.levels.hoistFrom {
		return pipes
	}
	out := slices.Clone(pipes)
	for i, p := range out {
		switch p := p.(type) {
		case logsql.PipeUnpackJSON:
			p.KeepOriginalFields = true
			out[i] = p
		case logsql.PipeUnpackLogfmt:
			p.KeepOriginalFields = true
			out[i] = p
		case logsql.PipeExtract:
			p.KeepOriginalFields = true
			out[i] = p
		case logsql.PipeExtractRegexp:
			p.KeepOriginalFields = true
			out[i] = p
		}
	}
	return out
}

// WritesLevelAfterStage reports a plan with a filter on detected_level after a stage that the lowering writes as
// Loki reads it, where the string translator filters the field a parser, a drop or a formatting stage leaves, or a
// metric with a parser behind such a filter, whose derived value the translator lets the parser overwrite
// (semantics/level-filter-after-stage).
func WritesLevelAfterStage(p *queryplan.Plan) bool { return nodeWritesLevelAfterStage(p.Root) }

func nodeWritesLevelAfterStage(n queryplan.Node) bool {
	switch n := n.(type) {
	case *queryplan.LogSelect:
		return selectWritesLevelAfterStage(n)
	case *queryplan.RangeAgg:
		return n.In != nil && (selectWritesLevelAfterStage(n.In) || parsesBehindLevelFilter(n.In))
	case *queryplan.VectorAgg:
		return nodeWritesLevelAfterStage(n.In)
	case *queryplan.Rank:
		return nodeWritesLevelAfterStage(n.In)
	case *queryplan.LabelReplace:
		return nodeWritesLevelAfterStage(n.In)
	case *queryplan.BinOp:
		return nodeWritesLevelAfterStage(n.L) || nodeWritesLevelAfterStage(n.R)
	}
	return false
}

// parsesBehindLevelFilter reports a log query with a parser behind a filter on detected_level: in a metric row the
// lowering keeps the derived value over the parser (guard).
func parsesBehindLevelFilter(sel *queryplan.LogSelect) bool {
	filtered := false
	for _, st := range sel.Stages {
		switch s := st.(type) {
		case *queryplan.LabelFilter:
			filtered = filtered || s.Expr != nil && isLevelLeaf(s.Expr) && s.Expr.Value != ""
		case *queryplan.Parse:
			if filtered && s.Type != logql.ParserUnpack {
				return true
			}
		}
	}
	return false
}

// FiltersLevelFirst reports a metric of one log query with a filter on detected_level that no stage precedes: the
// string translator's text derives detected_level for it too.
func FiltersLevelFirst(p *queryplan.Plan) bool {
	n := p.Root
	for {
		switch v := n.(type) {
		case *queryplan.VectorAgg:
			n = v.In
			continue
		case *queryplan.LabelReplace:
			n = v.In
			continue
		case *queryplan.RangeAgg:
			if v.In == nil {
				return false
			}
			for _, st := range v.In.Stages {
				if f, ok := st.(*queryplan.LabelFilter); ok {
					if f.Expr != nil && isLevelLeaf(f.Expr) {
						return true
					}
					continue
				}
				if _, changes := levelTransition(levelTrack{}, st); changes {
					return false
				}
			}
		}
		return false
	}
}

func selectWritesLevelAfterStage(sel *queryplan.LogSelect) bool {
	state, staged, found := levelTrack{}, false, false
	for _, st := range sel.Stages {
		if f, ok := st.(*queryplan.LabelFilter); ok {
			if staged && f.Expr != nil && namesLevel(f.Expr) {
				if _, c := checkLevelAfterStage(f.Expr, state, Profile{}); c != "" {
					return false
				}
				found = true
			}
			continue
		}
		if next, changes := levelTransition(state, st); changes {
			state, staged = next, true
		}
	}
	return found
}
