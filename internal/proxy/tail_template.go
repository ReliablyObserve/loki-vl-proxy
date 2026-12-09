package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

// tailTemplate runs, on the proxy, the stages of a live tail's query from its first template that calls a function
// whose output a later stage or the answer reads (the template pipeline evaluator: VictoriaLogs' format pipe has no
// template functions). VictoriaLogs tails the prefix (the stages before the split, translated as a tail of its own);
// its history is the evaluator's log read of the whole query, newest first up to the limit as Loki reads it, and
// each live entry goes through the evaluator's run before its frame, as Loki's tailer runs the pipeline on every
// pushed entry. Memory is one page of the prefix for the history and one batch for the live entries.
type tailTemplate struct {
	plan *templatePipelinePlan
	run  *templatePipelineRun
	// categorized is the client's encoding: categorize-labels with structured metadata emitted. The prefix is
	// always read categorized, as the evaluator reads it (templatePrefixReader).
	categorized bool
}

// newTailTemplate is the template run of a tail's query, nil when the tail's translation answers it: a query whose
// template output no later stage reads, or one the evaluator does not plan.
func (p *Proxy) newTailTemplate(r *http.Request, query string) (*tailTemplate, error) {
	plan := templatePipelinePlanOf(query, false)
	if plan == nil || plan.rangeOp != "" {
		return nil, nil
	}
	backendQuery, _ := p.backendLogQuery(query)
	if templateFunctionOnVictoriaLogs(strings.TrimSpace(backendQuery)) == nil {
		return nil, nil
	}
	run, err := newTemplatePipelineRun(r.Context(), plan.stages)
	if err != nil {
		return nil, err
	}
	return &tailTemplate{plan: plan, run: run, categorized: p.shouldEmitStructuredMetadata(r)}, nil
}

// apply runs the stages over the prefix's entries (categorized tuples) and returns the entries they keep, encoded
// as the client asked. An entry whose run fails a bound of the proxy fails the batch.
func (tt *tailTemplate) apply(entries []tailEntry) ([]tailEntry, error) {
	out := entries[:0]
	for _, te := range entries {
		e, err := tailTemplateEntry(te)
		if err != nil {
			return nil, err
		}
		keep, err := tt.run.apply(&e)
		if err != nil {
			return nil, err
		}
		if keep {
			out = append(out, tt.encode(&e))
		}
	}
	return out, nil
}

// tailTemplateEntry is a tail entry as the evaluator reads it: the stream labels, and the structured metadata and
// parsed labels of a categorized tuple.
func tailTemplateEntry(te tailEntry) (templatePipelineEntry, error) {
	raw, err := json.Marshal(te.value)
	if err != nil {
		return templatePipelineEntry{}, err
	}
	var value []json.RawMessage
	if err := json.Unmarshal(raw, &value); err != nil {
		return templatePipelineEntry{}, err
	}
	return decodeTemplatePrefixEntry(te.stream, value)
}

// encode is the tail entry of an evaluated entry, in the client's encoding (templateEntryLabels).
func (tt *tailTemplate) encode(e *templatePipelineEntry) tailEntry {
	labels, meta, parsed := templateEntryLabels(e, tt.categorized)
	if tt.categorized {
		return tailEntry{ts: e.ns, stream: labels, value: []interface{}{e.ts, e.line, map[string]interface{}{"structuredMetadata": meta, "parsed": parsed}}}
	}
	return tailEntry{ts: e.ns, stream: labels, value: []interface{}{e.ts, e.line}}
}

// history reads the tail's history through the evaluator: the newest limit entries the whole query keeps in
// [start, end], as a backward log query answers them (Loki reads a tail's history through its query path), oldest
// first.
func (p *Proxy) tailTemplateHistory(ctx context.Context, r *http.Request, tt *tailTemplate, start, end time.Time, limit int) ([]tailEntry, error) {
	entries, err := p.templatePipelineLogEntries(r.WithContext(ctx), tt.plan, tt.run, start, end.Add(time.Nanosecond), limit, false)
	if err != nil {
		return nil, err
	}
	out := make([]tailEntry, 0, len(entries))
	for i := len(entries) - 1; i >= 0; i-- {
		out = append(out, tt.encode(&entries[i]))
	}
	return out, nil
}

// fetchTailTemplateHistory is fetchTailHistory for a tail the evaluator runs: the same window, limit and
// max_query_length rule, the entries read through the evaluator. The read is best effort as Loki's lookback is: one
// that runs out of its time sends no history; an answer of the routes that is not 200 (templatePrefixFailure), or a
// bound of the proxy, fails the request before the upgrade.
func (p *Proxy) fetchTailTemplateHistory(parent context.Context, r *http.Request, logsqlQuery string, tp *tailPipeline) (tailHistory, error) {
	now := time.Now()
	h := tailHistory{start: tailHistoryStart(r.FormValue("start"), now), end: now}
	limits := p.requestQueryLimits(parent)
	if queryLengthTypedError(limits.MaxQueryLength, h.start, h.end) != nil {
		// No history, and the probe call fetchTailHistory makes before the upgrade.
		return p.fetchTailHistory(parent, logsqlQuery, r.FormValue("start"), r.FormValue("limit"), tp)
	}
	ctx, cancel := context.WithTimeout(parent, tailHistoryTimeout)
	defer cancel()
	entries, err := p.tailTemplateHistory(ctx, r, tp.template, h.start, h.end, tailHistoryLimit(r.FormValue("limit"), limits.MaxEntriesLimitPerQuery))
	if err != nil {
		if parent.Err() == nil && ctx.Err() == nil {
			return h, err
		}
		p.log.Debug("tail history skipped", "error", err)
		return h, nil
	}
	h.entries = entries
	if h.entries == nil {
		h.entries = []tailEntry{}
	}
	return h, nil
}
