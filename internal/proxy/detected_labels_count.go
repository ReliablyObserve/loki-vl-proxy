package proxy

import (
	"context"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	fastjson "github.com/valyala/fastjson"
)

// detectedLabelsDerivedServiceName is the field the count read derives
// service_name into, apart from a stored service_name field it also counts.
const detectedLabelsDerivedServiceName = "lvp_detected_service_name"

// detectLabelCardinalities answers /detected_labels from one count read: the
// query's stream label names come from the metadata inventory's memory
// (streamFieldNamesFromMemory: the sealed buckets /labels kept in the shared
// read cache, no VictoriaLogs call), and every label's cardinality from one
// stats call, `stats count_uniq(label) ...`, over the window. count_uniq
// counts a label's distinct non-empty values over the window's rows, which
// are the values of the window's streams: the number the stream listing
// (/select/logsql/streams) gave, without the listing. VictoriaLogs answers
// stream_field_names and stream_field_values with a full stream listing each
// (lib/logstorage GetStreamFieldNames, GetStreamFieldValues), so a value
// listing per label would cost more than the one listing it replaces.
//
// service_name is derived per row from the stream label sources the window
// has, in the order deriveServiceName reads them, as the listing derived it
// per stream (ensureSyntheticServiceName).
//
// The labels the listing path takes from its line scan are taken from the same
// scan (detectScannedLabels): level when no stream label is named level, and
// service_name when no stream label is a service name source (every stream
// then derives unknown_service). A failed scan leaves them out and marks the
// answer degraded, as the listing path does (keepAnswerNearNow).
//
// ok is false when the answer needs the listing path: VictoriaLogs before the
// coalesce pipe, no stream label names in memory (a cold window reads the
// listing, one call, as before), or two stored fields listed under one label
// name.
func (p *Proxy) detectLabelCardinalities(ctx context.Context, query, start, end string, lineLimit int) ([]map[string]interface{}, bool, error) {
	caps := p.logsqlCapabilities()
	if !caps.PipeCoalesce || !p.supportsStreamMetadataEndpoints() {
		return nil, false, nil
	}
	for _, candidate := range fieldDetectionQueryCandidates(query) {
		logsqlQuery, err := p.translateQueryWithContext(ctx, candidate)
		if err != nil {
			continue
		}
		params := url.Values{}
		params.Set("query", logsqlQuery)
		if start != "" {
			params.Set("start", start)
		}
		if end != "" {
			params.Set("end", end)
		}
		names, ok := p.streamFieldNamesFromMemory(ctx, params)
		if !ok {
			// The names would cost a VictoriaLogs call, and a listing of the
			// window's streams is one call; the count read saves nothing then.
			return nil, false, nil
		}
		if len(names) == 0 {
			continue
		}
		cardinality, read, ok, err := p.countDetectedLabels(ctx, logsqlQuery, params, names)
		if err != nil || !ok {
			return nil, ok, err
		}
		if len(cardinality) > 0 && (!read.hasLevel || read.unknownServiceOnly) {
			p.supplementDetectedLabelCounts(ctx, query, start, end, lineLimit, cardinality, read)
		}
		return formatDetectedLabelCardinalities(cardinality), true, nil
	}
	return nil, false, nil
}

// streamFieldNamesFromMemory is the window's stream label names from the
// bucket entries of the metadata inventory in memory, as the names-only
// /labels listing reads them (answerNamesFromMemory), without a VictoriaLogs
// call and without starting background work. ok is false when the inventory
// does not hold the window or the window is not one it buckets. A holding
// bucket can list names the same UTC day holds outside the window: such a
// label counts no value in the window and drops out of the answer.
func (p *Proxy) streamFieldNamesFromMemory(ctx context.Context, params url.Values) ([]string, bool) {
	const path = "/select/logsql/stream_field_names"
	now := time.Now()
	ctx = withNamesOnlyListing(ctx)
	plan, ok := p.inventoryPlan(path, params, now)
	if !ok {
		return nil, false
	}
	base := p.inventoryKeyBase(ctx, path, params)
	if _, oversize := p.inventoryListingMarker(ctx, base); oversize {
		return nil, false
	}
	items, miss, _ := p.answerNamesFromMemory(path, base, plan, now)
	if miss != "" {

		return nil, false
	}
	p.observeInternalOperation(ctx, "metadata_inventory", "memory", time.Since(now))
	names := listingValues(items)
	p.labelsFor(ctx).LearnStreamFieldAliases(names)
	return names, true
}

// supplementDetectedLabelCounts adds the labels the listing path takes from
// its line scan (mergeDetectedLabelSupplements): level when no stream label is
// level, and service_name when every stream derives unknown_service.
func (p *Proxy) supplementDetectedLabelCounts(ctx context.Context, query, start, end string, lineLimit int, cardinality map[string]int, read detectedLabelsCountRead) {
	if lineLimit > p.limits().DetectedScanLines {
		lineLimit = p.limits().DetectedScanLines
	}
	scanned, err := p.detectScannedLabels(ctx, query, start, end, lineLimit)
	if err != nil {
		// An answer without the labels the failed scan supplies is no settled
		// one (answer_cache_settled.go).
		keepAnswerNearNow(ctx)
		return
	}
	if summary := scanned["level"]; summary != nil && !read.hasLevel {
		cardinality["level"] = len(summary.values)
	}
	if summary := scanned["service_name"]; summary != nil && read.unknownServiceOnly {
		cardinality["service_name"] = len(summary.values)
	}
}

// countDetectedLabels runs the count read for the stream label names of one
// candidate query and returns each label's cardinality.
func (p *Proxy) countDetectedLabels(ctx context.Context, logsqlQuery string, params url.Values, names []string) (map[string]int, detectedLabelsCountRead, bool, error) {
	plan, ok := p.detectedLabelsCountPlan(names)
	if !ok {
		return nil, plan, false, nil
	}
	params = cloneURLValues(params)
	params.Set("query", logsqlQuery+" "+plan.pipes)
	body, err := p.postVolumeStats(ctx, "/select/logsql/stats_query", params)
	if err != nil {
		return nil, plan, false, err
	}
	counts, err := parseDetectedLabelCounts(body)
	if err != nil {
		return nil, plan, false, err
	}
	if counts[detectedLabelsRowsAlias] == 0 {
		// The listing finds no stream in a window without rows: no label.
		return map[string]int{}, plan, true, nil
	}
	cardinality := map[string]int{}
	for i, label := range plan.labels {
		if n := counts["c"+strconv.Itoa(i)]; n > 0 {
			cardinality[label] = n
		}
	}
	cardinality["service_name"] = 1 // every stream derives unknown_service
	if !plan.unknownServiceOnly {
		cardinality["service_name"] = counts[detectedLabelsServiceAlias]
	}
	return cardinality, plan, true, nil
}

const (
	detectedLabelsRowsAlias    = "rows"
	detectedLabelsServiceAlias = "service_name_count"
)

// detectedLabelsCountRead is the count read of a set of stream label names:
// the pipes after the query, and the Loki label each count_uniq column (c<i>)
// is the cardinality of.
type detectedLabelsCountRead struct {
	pipes  string
	labels []string
	// hasLevel is a stream label listed as level; unknownServiceOnly no
	// stream label among the service name sources.
	hasLevel, unknownServiceOnly bool
}

// detectedLabelsCountPlan builds the count read for names, VictoriaLogs'
// stream field names. ok is false for a set the listing path answers.
func (p *Proxy) detectedLabelsCountPlan(names []string) (detectedLabelsCountRead, bool) {
	stream := make(map[string]bool, len(names))
	for _, name := range names {
		stream[name] = true
	}
	var sources []string
	for _, field := range serviceNameSourceFields {
		if stream[field] {
			sources = append(sources, logsql.QuoteFieldName(field))
		}
	}
	var read detectedLabelsCountRead
	read.unknownServiceOnly = len(sources) == 0
	funcs := []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: detectedLabelsRowsAlias}}
	owner := map[string]string{} // Loki label -> the stored field listed under it
	var one [1]string
	for _, name := range names {
		for _, label := range p.labelTranslator.listedNames(name, &one) {
			if label == "" || label == "service_name" {
				continue
			}
			if prev, ok := owner[label]; ok && prev != name {
				// Two stored fields listed under one label: their values are a
				// union the per-field counts cannot give.
				return detectedLabelsCountRead{}, false
			}
			owner[label] = name
			if label == "level" {
				read.hasLevel = true
			}
			funcs = append(funcs, logsql.StatsFuncAlias{
				Func:  logsql.CountUniq{Field: logsql.QuoteFieldName(name)},
				Alias: "c" + strconv.Itoa(len(read.labels)),
			})
			read.labels = append(read.labels, label)
		}
	}
	if read.unknownServiceOnly {
		read.pipes = logsql.PipeStats{Funcs: funcs}.String()
		return read, true
	}
	funcs = append(funcs, logsql.StatsFuncAlias{
		Func:  logsql.CountUniq{Field: detectedLabelsDerivedServiceName},
		Alias: detectedLabelsServiceAlias,
	})
	read.pipes = logsql.PipeCoalesce{Fields: sources, Default: translate.UnknownServiceNameValue, Result: detectedLabelsDerivedServiceName}.String() +
		" " + logsql.PipeStats{Funcs: funcs}.String()
	return read, true
}

// parseDetectedLabelCounts reads a stats_query answer: one series per stats
// function, named by its alias, with the count as its value.
func parseDetectedLabelCounts(body []byte) (map[string]int, error) {
	v, err := fastjson.ParseBytes(body)
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	for _, item := range v.GetArray("data", "result") {
		name := string(item.GetStringBytes("metric", "__name__"))
		value := item.GetArray("value")
		if name == "" || len(value) != 2 {
			continue
		}
		raw := value[1].GetStringBytes()
		n, err := strconv.Atoi(strings.TrimSpace(string(raw)))
		if err != nil {
			return nil, err
		}
		counts[name] = n
	}
	return counts, nil
}

// formatDetectedLabelCardinalities writes the labels as
// formatDetectedLabelSummaries does: service_name first, then by name.
func formatDetectedLabelCardinalities(cardinality map[string]int) []map[string]interface{} {
	out := make([]map[string]interface{}, 0, len(cardinality))
	if n, ok := cardinality["service_name"]; ok {
		out = append(out, map[string]interface{}{"label": "service_name", "cardinality": n})
	}
	names := make([]string, 0, len(cardinality))
	for label := range cardinality {
		if label != "service_name" {
			names = append(names, label)
		}
	}
	sort.Strings(names)
	for _, label := range names {
		out = append(out, map[string]interface{}{"label": label, "cardinality": cardinality[label]})
	}
	return out
}
