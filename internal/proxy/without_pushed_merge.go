package proxy

import (
	"bytes"
	"cmp"
	"context"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	fj "github.com/valyala/fastjson"
)

// A `without` folded in VictoriaLogs (translator.PushDownWithout, lower.FoldPushed) is grouped by the stream text with
// the excluded pairs cut out, and the labels the answer gets are the stream's translated, with the ones the proxy
// derives on the read path. Two streams that differ only in such a label, one pushed with service_name and one whose
// service_name Loki derives from app at ingest, are two groups in VictoriaLogs and one series in Loki: the answer held
// two series with Loki's labels whose values added up to Loki's (the 2026-12-30 daily report, registry
// semantics/without-pushdown-derived-label-merge). For one `without` level over a range aggregation the groups that
// write the same labels are combined into one series by the operator's merge (lower.PushedFoldMerge), before the
// answer is translated, so every writer and the series limit see Loki's series.

// pushedFoldMergeKey carries the merge of a pushed `without` fold's answer to the stats call that reads it.
type pushedFoldMergeKey struct{}

// withPushedFoldMerge marks r's answer for the merge of the groups whose labels are one Loki series, when the plan of
// query is a single `without` level whose groups combine (lower.PushedFoldMerge).
func withPushedFoldMerge(r *http.Request, query string) *http.Request {
	plan := resolvedPlan(query)
	if plan == nil {
		return r
	}
	m, ok := lower.PushedFoldMerge(plan.Root)
	if !ok {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), pushedFoldMergeKey{}, m))
}

// pushedFoldMergeResponseVersion fences the answers cached before the groups of a pushed `without` fold that write the
// same labels were combined (two series with one label set).
const pushedFoldMergeResponseVersion = "@without-pushed-merge-v1:"

// pushedFoldMergeResponseKeyVersion is the fence of a query whose plan is a single `without` level the merge applies to.
// It is read from the query's shared plan, after the screen of the stream level fence (streamLevelSeriesScan reads
// the word without in every spelling the parser reads), so no other query's key changes.
func pushedFoldMergeResponseKeyVersion(query string) string {
	plan := resolvedPlan(dynamicQuery(query))
	if plan == nil {
		return ""
	}
	if _, ok := lower.PushedFoldMerge(plan.Root); !ok {
		return ""
	}
	return pushedFoldMergeResponseVersion
}

const (
	pushedSeriesHead   = `{"metric":`
	pushedSeriesValues = `,"values":[`
)

// mergePushedFoldSeries combines the series of a stats_query_range answer whose translated labels are the same by m,
// point by point, keeping the first series' place and metric. An answer with no two such series is returned as it is,
// after one scan for the series' metrics and a translation of each.
func (p *Proxy) mergePushedFoldSeries(body []byte, m lower.FoldMerge, originalQuery string) []byte {
	if bytes.Count(body, []byte(pushedSeriesHead)) < 2 {
		return body
	}
	grouping := requestedLevelGrouping(originalQuery)
	translated, synthetic := make(map[string]string, 8), make(map[string]string, 8)
	var parser fj.Parser
	first := map[string]int{}
	var key strings.Builder
	keys := []string(nil)
	collision := false
	for at := 0; ; {
		i := bytes.Index(body[at:], []byte(pushedSeriesHead))
		if i < 0 {
			break
		}
		start := at + i + len(pushedSeriesHead)
		// A string's quotes are escaped, so the values key ends the metric object.
		end := bytes.Index(body[start:], []byte(pushedSeriesValues))
		if end < 0 {
			return body
		}
		at = start + end
		metric, err := parser.ParseBytes(body[start:at])
		if err != nil {
			return body
		}
		labels, _ := p.translateStatsQRMetricFJ(metric, grouping, translated, synthetic)
		key.Reset()
		writePushedSeriesKey(&key, labels)
		k := key.String()
		if _, seen := first[k]; seen {
			collision = true
		} else {
			first[k] = len(keys)
		}
		keys = append(keys, k)
	}
	if !collision {
		return body
	}
	merged, ok := mergePushedSeriesBody(body, keys, m)
	if !ok {
		return body
	}
	return merged
}

// writePushedSeriesKey writes the labels in name order, each name and value length-prefixed.
func writePushedSeriesKey(b *strings.Builder, labels map[string]string) {
	names := make([]string, 0, len(labels))
	for name := range labels {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		b.WriteString(strconv.Itoa(len(name)))
		b.WriteByte(':')
		b.WriteString(name)
		value := labels[name]
		b.WriteString(strconv.Itoa(len(value)))
		b.WriteByte(':')
		b.WriteString(value)
	}
}

// mergePushedSeriesBody rewrites data.result of body, whose series have the label keys keys in order: the series of a
// key become one, at the first one's place, with the union of their points in time order and m over the values of a
// time two of them hold. A sum of rates adds the counts (each value times m.Per, rounded to the whole number it is)
// and divides once, as Loki's value is the count of the series' lines divided by the range.
func mergePushedSeriesBody(body []byte, keys []string, m lower.FoldMerge) ([]byte, bool) {
	per := m.Per.Seconds()
	var parser fj.Parser
	v, err := parser.ParseBytes(body)
	if err != nil {
		return nil, false
	}
	result := v.Get("data", "result")
	if result == nil || result.Type() != fj.TypeArray {
		return nil, false
	}
	series := result.GetArray()
	if len(series) != len(keys) {
		return nil, false
	}
	type point struct {
		ts     float64
		raw    *fj.Value // the time as written
		text   *fj.Value // the value as written
		value  float64
		merged bool
	}
	at := map[string]int{}
	var groups [][]point
	var metrics []*fj.Value
	for i, s := range series {
		values := s.Get("values")
		if s.Get("metric") == nil || values == nil || values.Type() != fj.TypeArray {
			return nil, false
		}
		g, ok := at[keys[i]]
		if !ok {
			g = len(groups)
			at[keys[i]] = g
			groups = append(groups, nil)
			metrics = append(metrics, s.Get("metric"))
		}
		for _, pt := range values.GetArray() {
			pair := pt.GetArray()
			if len(pair) != 2 || pair[1].Type() != fj.TypeString {
				return nil, false
			}
			ts, err := pair[0].Float64()
			if err != nil {
				return nil, false
			}
			value, err := strconv.ParseFloat(string(pair[1].GetStringBytes()), 64)
			if err != nil {
				return nil, false
			}
			groups[g] = append(groups[g], point{ts: ts, raw: pair[0], text: pair[1], value: value})
		}
	}
	if per > 0 && m.Op == logqlpkg.VectorSum {
		// The groups' rates read back as their counts: whole numbers once multiplied by the range, up to the last
		// digits of the division VictoriaLogs did. A value that is not one keeps the plain sum of the rates.
		counts := true
		for _, points := range groups {
			for _, pt := range points {
				c := math.Round(pt.value * per)
				if math.IsNaN(c) || math.IsInf(c, 0) || math.Abs(c) >= 1<<51 || math.Abs(pt.value*per-c) > 1e-6 {
					counts = false
				}
			}
		}
		if !counts {
			per = 0
		}
		for _, points := range groups {
			for i := range points {
				if per > 0 {
					points[i].value = math.Round(points[i].value * per)
				}
			}
		}
	} else {
		per = 0
	}
	var arena fj.Arena
	out := arena.NewArray()
	for g, points := range groups {
		slices.SortStableFunc(points, func(a, b point) int { return cmp.Compare(a.ts, b.ts) })
		kept := points[:0]
		for _, pt := range points {
			if n := len(kept); n > 0 && kept[n-1].ts == pt.ts {
				last := &kept[n-1]
				switch m.Op {
				case logqlpkg.VectorMax:
					if pt.value > last.value {
						last.value = pt.value
					}
				case logqlpkg.VectorMin:
					if pt.value < last.value {
						last.value = pt.value
					}
				default:
					last.value += pt.value
				}
				last.merged = true
				continue
			}
			kept = append(kept, pt)
		}
		values := arena.NewArray()
		for j, pt := range kept {
			pair := arena.NewArray()
			pair.SetArrayItem(0, pt.raw)
			if pt.merged {
				v := pt.value
				if per > 0 && m.Op == logqlpkg.VectorSum {
					v /= per
				}
				pair.SetArrayItem(1, arena.NewString(strconv.FormatFloat(v, 'f', -1, 64)))
			} else {
				pair.SetArrayItem(1, pt.text)
			}
			values.SetArrayItem(j, pair)
		}
		item := arena.NewObject()
		item.Set("metric", metrics[g])
		item.Set("values", values)
		out.SetArrayItem(g, item)
	}
	v.Get("data").Set("result", out)
	return v.MarshalTo(nil), true
}
