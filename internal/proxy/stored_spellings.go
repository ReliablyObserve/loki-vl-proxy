package proxy

import (
	"context"
	"errors"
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

// storedSpellingCopied marks a request whose stats pushdown copies stored spellings (withStoredSpellingCopies).
type storedSpellingCopied struct{}

// storedSpellingCopyPipes are the pipes the stats pushdown runs ahead of its own on the labels its filters compare: a
// row that stores the label under another spelling and not under its own name gets it under its own name, where the
// pipes and the checks that follow read it as the stored value Loki's label of that name is
// (semantics/underscore-label-filter-on-stored-dotted-field). stored matches a row that holds one of the other
// spellings.
func storedSpellingCopyPipes(lt *LabelTranslator, filters []translator.DropCondition) (string, logsql.AnyOf) {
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
	return appendPipes("", pipes...), stored
}

// orderedStatsAnswer is one attempt of the stats pushdown (orderedJSONStatsBucketsWith).
type orderedStatsAnswer struct {
	body              []byte
	served            bool
	parseDisagreement bool
	err               error
}

// withStoredSpellingCopies answers attempt with the copy pipes (storedSpellingCopyPipes) where a row of base in
// [start, end] stores another spelling, and without them otherwise: a pipe ahead of the pushdown's filters keeps
// VictoriaLogs from skipping blocks by them. A remembered verdict decides at once. Otherwise the limit 1 read that
// decides runs beside the attempt without the pipes, so a window that holds no such row costs no extra round trip;
// when the read finds one, that attempt is discarded and attempt runs again with the pipes. The answer is the one a
// read made first would lead to: the read's error, or the attempt the verdict selects. A request marked by
// deterministicProbes reads first, so its VictoriaLogs calls keep their order.
func (p *Proxy) withStoredSpellingCopies(ctx context.Context, base string, filters []translator.DropCondition, start, end time.Time, attempt func(context.Context, string) orderedStatsAnswer) orderedStatsAnswer {
	pipes, stored := storedSpellingCopyPipes(p.labelsFor(ctx), filters)
	if pipes == "" {
		return attempt(ctx, "")
	}
	copied := context.WithValue(ctx, storedSpellingCopied{}, true)
	held, err := p.storedSpellingHeld(ctx, base, stored, start, end, false)
	switch {
	case err == nil && held:
		return attempt(copied, pipes)
	case err == nil:
		return attempt(ctx, "")
	case !errors.Is(err, errStoredSpellingUnread):
		return orderedStatsAnswer{err: err}
	}
	if deterministicProbes(ctx) {
		if held, err = p.storedSpellingHeld(ctx, base, stored, start, end, true); err != nil {
			return orderedStatsAnswer{err: err}
		}
		if held {
			return attempt(copied, pipes)
		}
		return attempt(ctx, "")
	}
	type verdict struct {
		held bool
		err  error
	}
	read := make(chan verdict, 1)
	go func() {
		held, err := p.storedSpellingHeld(ctx, base, stored, start, end, true)
		read <- verdict{held, err}
	}()
	answer := attempt(ctx, "")
	v := <-read
	switch {
	case v.err != nil:
		return orderedStatsAnswer{err: v.err}
	case v.held:
		return attempt(copied, pipes)
	}
	return answer
}

// errStoredSpellingUnread is storedSpellingHeld's answer, without read, for a window its remembered verdict does not
// decide.
var errStoredSpellingUnread = errors.New("stored spelling verdict not remembered for the window")

// storedSpellingHeldVerdict is what a covered window of the stored spelling verdict found: a row that stores another
// spelling.
const storedSpellingHeldVerdict = "held"

// storedSpellingHeld reports whether a row of base in [start, end] stores one of the spellings stored matches; without
// read it answers only from the remembered verdict, and errStoredSpellingUnread where that does not decide. The
// read only decides whether the copy pipes are written, and the pipes are exact on any window (a row without another
// spelling, or with its own name, passes them unchanged), so a found row is remembered with the window
// like no row found (coveredWindowProbe), and a part of a later window that the entry does not cover is not read again
// once a row was found: the pipes are written either way.
//
// The entry never covers the last -parse-risk-probe-settle before now (coveredWindowProbe), so lines arriving late
// for recent timestamps are read on every request until a row was found.
func (p *Proxy) storedSpellingHeld(ctx context.Context, base string, stored logsql.AnyOf, start, end time.Time, read bool) (bool, error) {
	key := "stored-spelling-held:v2:" + getOrgID(ctx) + ":" + stored.String() + ":" + base
	query := appendPipes(base, logsql.PipeFilter{Expr: stored}, logsql.PipeLimit{N: 1})
	acc, _, err := p.coveredWindowProbe(ctx, key, start, end, func(from, to time.Time, acc string) (string, bool, error) {
		if acc == storedSpellingHeldVerdict {
			return acc, false, nil
		}
		if !read {
			return acc, true, errStoredSpellingUnread
		}
		found, err := p.statsPushdownRiskExists(ctx, query, from, to)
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
