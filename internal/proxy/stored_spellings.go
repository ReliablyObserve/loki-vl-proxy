package proxy

import (
	"context"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// spellingProbePrefix holds what a parser reads from the line apart from a copied stored value.
const spellingProbePrefix = "__lvp_body_"

// storedSpellingNames are the other fields VictoriaLogs can store the label under where the label translation leaves
// it as written (lower.StoredSpellingKeys without the label itself), nil under another label style.
func storedSpellingNames(lt *LabelTranslator, label string) []string {
	if lt == nil || lt.style != LabelStyleUnderscores {
		return nil
	}
	keys := lower.StoredSpellingKeys(label, lt.ToVL(label))
	if len(keys) < 2 {
		return nil
	}
	return keys[1:]
}

// storedSpellingCopied marks a request whose stats pushdown copies stored spellings (storedSpellingCopies).
type storedSpellingCopied struct{}

// storedSpellingCopies are the pipes the stats pushdown runs ahead of its own on the labels its filters compare: a
// row that stores the label under another spelling and not under its own name gets it under its own name, where the
// pipes and the checks that follow read it as the stored value Loki's label of that name is
// (semantics/underscore-label-filter-on-stored-dotted-field). A pipe ahead of the pushdown's filters keeps
// VictoriaLogs from skipping blocks by them, so the pipes are written only where one limit 1 read finds a row of the
// window that stores another spelling.
func (p *Proxy) storedSpellingCopies(ctx context.Context, base string, filters []translator.DropCondition, start, end time.Time) (string, error) {
	lt := p.labelsFor(ctx)
	var pipes []logsql.Pipe
	var stored logsql.AnyOf
	var done []string
	for _, filter := range filters {
		if filter.Field == detectedLevelLabel || containsString(done, filter.Field) {
			continue
		}
		done = append(done, filter.Field)
		own := logsql.QuoteFieldName(filter.Field)
		for _, name := range storedSpellingNames(lt, filter.Field) {
			missing := logsql.NotExpr{Expr: logsql.FieldFilter{Field: own, Op: logsql.FieldOpAny}}
			held := logsql.FieldFilter{Field: logsql.QuoteFieldName(name), Op: logsql.FieldOpAny}
			stored = append(stored, held)
			pipes = append(pipes, logsql.PipeFormat{If: logsql.AllOf{missing, held}, Template: "<" + name + ">", ResultField: own})
		}
	}
	if len(pipes) == 0 {
		return "", nil
	}
	found, err := p.storedSpellingHeld(ctx, base, stored, start, end)
	if err != nil || !found {
		return "", err
	}
	return appendPipes("", pipes...), nil
}

// storedSpellingHeldVerdict is what a covered window of the stored spelling verdict found: a row that stores another
// spelling.
const storedSpellingHeldVerdict = "held"

// storedSpellingHeld reports whether a row of base in [start, end] stores one of the spellings stored matches. The
// read only decides whether the copy pipes are written, and the pipes are exact on any window (a row without another
// spelling, or with its own name, passes them unchanged), so a found row is remembered with the window
// like no row found (coveredWindowProbe), and a part of a later window that the entry does not cover is not read again
// once a row was found: the pipes are written either way.
//
// The entry never covers the last -parse-risk-probe-settle before now (coveredWindowProbe), so lines arriving late
// for recent timestamps are read on every request until a row was found.
func (p *Proxy) storedSpellingHeld(ctx context.Context, base string, stored logsql.AnyOf, start, end time.Time) (bool, error) {
	key := "stored-spelling-held:v2:" + getOrgID(ctx) + ":" + stored.String() + ":" + base
	read := appendPipes(base, logsql.PipeFilter{Expr: stored}, logsql.PipeLimit{N: 1})
	acc, _, err := p.coveredWindowProbe(ctx, key, start, end, func(from, to time.Time, acc string) (string, bool, error) {
		if acc == storedSpellingHeldVerdict {
			return acc, false, nil
		}
		found, err := p.statsPushdownRiskExists(ctx, read, from, to)
		if err != nil {
			return acc, true, err
		}
		if found {
			return storedSpellingHeldVerdict, false, nil
		}
		return acc, false, nil
	})
	return acc == storedSpellingHeldVerdict, err
}

// orderedStatsBase is the stats pushdown's base query and its stored spelling copies; the returned context is marked
// when it copies, for the parse-risk probes to read the line apart from a copied value.
func (p *Proxy) orderedStatsBase(ctx context.Context, plan *orderedJSONMetricPlan, start, end time.Time) (context.Context, string, string, error) {
	base, err := p.translateQueryWithContext(ctx, plan.statsQuery())
	if err != nil {
		return ctx, "", "", err
	}
	copies, err := p.storedSpellingCopies(ctx, base, plan.pushdownFilters, start, end)
	if copies != "" {
		ctx = context.WithValue(ctx, storedSpellingCopied{}, true)
	}
	return ctx, base, copies, err
}
