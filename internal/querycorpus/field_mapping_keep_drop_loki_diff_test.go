package querycorpus_test

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The Loki differential of keep and drop stages that name one name of a mapped field
// (semantics/field-mapping-both-keep-drop-one-name). It uses the mappings of the field-mapping differential
// (fmMappings: k8s.pod.name as pod and k8s_pod_name, k8s.namespace.name as namespace and k8s_namespace_name).
// VictoriaLogs (the serve oracle, v1.54.0 and v1.49.0) stores the fields two ways, one service each:
//
//   - fm-kd-stream: the fields are stream fields;
//   - fm-kd-meta: the fields are fields of the entry outside the stream, structured metadata in a Loki answer.
//
// Loki (the process oracle for each line of a log query, the engine oracle for metric queries) holds the same lines
// the way a migration sees them: the alias reference stores pod and namespace, the both reference stores both names
// of each field, as stream labels or as structured metadata. The lines are logfmt without a key named like a mapped
// field, so no parsed key collides with a stored one (semantics/parsed-key-named-like-structured-metadata is another
// class). The unset and original modes are pinned to the answers recorded at the base.

const kdAnswersPath = "testdata/field-mapping-keep-drop-loki-diff.jsonl.gz"

// kdStream is one stream of the fixture: where it stores the mapped fields (stream or meta) and its index.
type kdStream struct {
	Class string `json:"class"`
	I     int    `json:"i"`
}

func (s kdStream) service() string { return "fm-kd-" + s.Class }

func kdStreams() []kdStream {
	return []kdStream{{"stream", 0}, {"stream", 1}, {"meta", 2}, {"meta", 3}}
}

func (s kdStream) pod() string { return fmt.Sprintf("pod-%d", s.I) }

// vlStream is the stream as VictoriaLogs stores it, and vlFields the entry's other stored fields.
func (s kdStream) vlStream() [][2]string {
	out := [][2]string{{"service.name", s.service()}}
	if s.Class == "stream" {
		return append(out, [2]string{"k8s.namespace.name", "ns-a"}, [2]string{"k8s.pod.name", s.pod()})
	}
	return append(out, [2]string{"zone", fmt.Sprintf("z%d", s.I)})
}

func (s kdStream) vlFields() [][2]string {
	if s.Class == "stream" {
		return nil
	}
	return [][2]string{{"k8s.namespace.name", "ns-m"}, {"k8s.pod.name", s.pod()}}
}

// lokiNames are the stored names of the reference ref for the stream's mapped fields.
func (s kdStream) lokiNames(ref string) map[string]string {
	ns := "ns-a"
	if s.Class == "meta" {
		ns = "ns-m"
	}
	out := map[string]string{"pod": s.pod(), "namespace": ns}
	if ref == "both" {
		out["k8s_pod_name"], out["k8s_namespace_name"] = s.pod(), ns
	}
	return out
}

// lokiLabels and lokiMetadata are the stream's labels and an entry's structured metadata in the reference ref.
func (s kdStream) lokiLabels(ref string) map[string]string {
	out := map[string]string{"service_name": s.service()}
	if s.Class == "stream" {
		for k, v := range s.lokiNames(ref) {
			out[k] = v
		}
	} else {
		out["zone"] = fmt.Sprintf("z%d", s.I)
	}
	return out
}

func (s kdStream) lokiMetadata(ref string) map[string]string {
	out := map[string]string{"detected_level": "info"}
	if s.Class == "meta" {
		for k, v := range s.lokiNames(ref) {
			out[k] = v
		}
	}
	return out
}

// kdFixture is a logfmt line every 43 seconds per stream over the metric window and 20 minutes before it, less one of
// every i+2 for stream i, so the streams' counts differ.
func kdFixture() []fmEntry {
	var out []fmEntry
	span := metricWindow + 20*time.Minute
	first := metricEnd.Add(-span)
	const every = 43 * time.Second
	for s, st := range kdStreams() {
		for k := 0; ; k++ {
			at := first.Add(time.Duration(k)*every + time.Duration(s)*3*time.Second + 250*time.Microsecond)
			if !at.Before(metricEnd) {
				break
			}
			if k%(st.I+2) == 1 {
				continue
			}
			out = append(out, fmEntry{Stream: s, TS: at.UnixNano(), Line: fmt.Sprintf("level=info msg=m n=%d", k)})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].TS < out[j].TS })
	return out
}

func kdLokiStreams(entries []fmEntry, ref string) []oraclerun.EngineStream {
	streams := kdStreams()
	out := make([]oraclerun.EngineStream, len(streams))
	for i, s := range streams {
		out[i].Labels = s.lokiLabels(ref)
	}
	for _, e := range entries {
		s := streams[e.Stream]
		out[e.Stream].Entries = append(out[e.Stream].Entries, oraclerun.EngineEntry{TS: e.TS, Line: e.Line, Metadata: s.lokiMetadata(ref)})
	}
	return out
}

func kdVLRows(entries []fmEntry) []oraclerun.ServeRow {
	streams := kdStreams()
	out := make([]oraclerun.ServeRow, 0, len(entries))
	for _, e := range entries {
		s := streams[e.Stream]
		out = append(out, oraclerun.ServeRow{TS: e.TS, Stream: s.vlStream(), Fields: append([][2]string{{"_msg", e.Line}}, s.vlFields()...)})
	}
	return out
}

// kdQueries are the log and metric shapes over each service.
func kdQueries() []fmQuery {
	var out []fmQuery
	for _, class := range []string{"stream", "meta"} {
		sel := `{service_name="fm-kd-` + class + `"}`
		for _, st := range []string{"", "keep pod", "keep k8s_pod_name", "keep pod, k8s_pod_name", "keep namespace, pod",
			"drop pod", "drop k8s_pod_name", "drop pod, k8s_pod_name", "drop namespace, k8s_pod_name",
			`drop pod="pod-0"`, `drop k8s_pod_name="pod-3"`, `drop pod=~"pod-[02]"`, `keep pod="pod-1"`, `keep k8s_pod_name!="pod-2"`,
			"drop pod | keep k8s_pod_name", `drop k8s_pod_name | pod=~"pod-.*"`, `drop pod | k8s_pod_name="pod-1"`,
			"logfmt | drop pod", "logfmt | keep k8s_pod_name, n", `logfmt | drop k8s_pod_name | n="4"`,
			// Controls: names no mapping reads (zone, the meta streams' stream field) or the label style alone renames.
			"drop zone", "drop service_name", "keep zone"} {
			q := sel
			if st != "" {
				q += " | " + st
			}
			out = append(out, fmQuery{q: q, parser: "logfmt", kind: "log", reqs: []metricRequest{fmLogRequest(q)}})
		}
		for _, m := range []string{
			`sum by (k8s_pod_name) (count_over_time(%s | drop pod [5m]))`,
			`sum by (pod) (count_over_time(%s | drop k8s_pod_name [5m]))`,
			`sum by (pod, k8s_pod_name) (count_over_time(%s | drop pod="pod-0" [5m]))`,
			`sum by (pod, k8s_pod_name) (count_over_time(%s | keep k8s_pod_name [5m]))`,
			`count_over_time(%s | drop pod [5m])`,
			`count_over_time(%s | keep k8s_pod_name [5m])`,
			// Controls: the same aggregations without a keep or drop, and with a stage on a name no mapping reads.
			`sum by (k8s_pod_name) (count_over_time(%s [5m]))`,
			`sum by (pod) (count_over_time(%s [5m]))`,
			`sum by (pod, k8s_pod_name) (count_over_time(%s [5m]))`,
			`count_over_time(%s [5m])`,
			`count_over_time(%s | drop zone [5m])`,
			`count_over_time(%s | drop service_name [5m])`,
			`sum by (service_name, zone) (count_over_time(%s | drop zone="z2" [5m]))`,
		} {
			mq := fmt.Sprintf(m, sel)
			out = append(out, fmQuery{q: mq, parser: "logfmt", kind: "metric", reqs: metricRequests(mq, 5*time.Minute)})
		}
	}
	return out
}

func (fq fmQuery) kdInputsHash(entries []fmEntry) string {
	b, _ := json.Marshal(struct {
		S []kdStream
		E []fmEntry
	}{kdStreams(), entries})
	var s strings.Builder
	s.Write(b)
	s.WriteString("\x00" + fq.id())
	for _, r := range fq.reqs {
		s.WriteString("\x00" + r.kind + "\x00" + r.form.Encode())
	}
	b, _ = json.Marshal(fmMappings())
	s.Write(b)
	return shortHash(s.String())
}

// kdLokiLog is Loki's answer to a log query of the reference: the kept entries, by time.
func kdLokiLog(t *testing.T, q, ref string, entries []fmEntry) metricLokiAnswer {
	t.Helper()
	streams := kdStreams()
	cases := make([]oraclerun.ProcessCase, len(entries))
	for i, e := range entries {
		s := streams[e.Stream]
		cases[i] = oraclerun.ProcessCase{ID: strconv.Itoa(i), Query: q, Labels: s.lokiLabels(ref), Line: e.Line, Metadata: s.lokiMetadata(ref), WithCategories: true}
	}
	answers, err := oraclerun.LokiProcess(filepath.Join("..", "..", "test", "oracle", "loki"), cases)
	if err != nil {
		t.Fatal(err)
	}
	kept := map[string]jlEntryAnswer{}
	for i, a := range answers {
		if a.Error != "" {
			return metricLokiAnswer{Status: 400, Error: a.Error}
		}
		if !a.Selected || !a.Keep {
			continue
		}
		kept[strconv.FormatInt(entries[i].TS, 10)] = jlEntryAnswer{Line: a.Line, Stream: a.Stream, Metadata: jlWithoutLevel(a.StructuredMetadata), Parsed: jlWithoutLevel(a.Parsed)}
	}
	body, _ := json.Marshal(kept)
	return metricLokiAnswer{Status: 200, Body: body}
}

func readKDAnswers(t *testing.T) map[string]*fmRecord {
	t.Helper()
	f, err := os.Open(kdAnswersPath)
	if err != nil {
		t.Fatalf("%s: %v: LVP_RUN_ORACLES=1 records it", kdAnswersPath, err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*fmRecord{}
	sc := bufio.NewScanner(zr)
	sc.Buffer(make([]byte, 1<<20), 1<<28)
	for sc.Scan() {
		var r fmRecord
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		out[r.ID] = &r
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func writeKDAnswers(t *testing.T, recs []*fmRecord) {
	t.Helper()
	f, err := os.Create(kdAnswersPath)
	if err != nil {
		t.Fatal(err)
	}
	zw, err := gzip.NewWriterLevel(f, gzip.BestCompression)
	if err != nil {
		t.Fatal(err)
	}
	zw.ModTime = time.Time{}
	enc := json.NewEncoder(zw)
	enc.SetEscapeHTML(false)
	for _, r := range recs {
		if err := enc.Encode(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

const kdTenantKey = "field-mapping-keep-drop"

// recordKDAnswers runs the oracles: Loki over every request of both references, and every request the handler sends
// under every profile and mode through VictoriaLogs' query server of each version. The pinned answers of the modes
// without a reference are kept unless LVP_FIELD_MAPPING_PIN=1 records them again (at the base).
func recordKDAnswers(t *testing.T, queries []fmQuery, entries []fmEntry) {
	t.Helper()
	root := filepath.Join("..", "..")
	var prior map[string]*fmRecord
	if os.Getenv("LVP_FIELD_MAPPING_PIN") != "1" {
		prior = readKDAnswers(t)
	}
	recs := make([]*fmRecord, len(queries))
	for i, fq := range queries {
		recs[i] = &fmRecord{ID: fq.id(), Inputs: fq.kdInputsHash(entries), Loki: map[string]map[string]metricLokiAnswer{}, VL: map[string]map[string]metricVLAnswer{},
			Pinned: map[string]map[string]map[string]string{}}
	}
	for _, ref := range fmRefs {
		var sets []oraclerun.EngineDataSet
		for i, fq := range queries {
			recs[i].Loki[ref] = map[string]metricLokiAnswer{}
			if fq.kind != "metric" {
				recs[i].Loki[ref][fq.reqs[0].kind] = kdLokiLog(t, fq.q, ref, entries)
				continue
			}
			set := oraclerun.EngineDataSet{Streams: kdLokiStreams(entries, ref)}
			for _, r := range fq.reqs {
				set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: strconv.Itoa(i) + "/" + r.kind, Instant: r.instant, Form: r.form.Encode()})
			}
			sets = append(sets, set)
		}
		loki, err := oraclerun.LokiEngine(filepath.Join(root, "test", "oracle", "loki"), sets)
		if err != nil {
			t.Fatal(err)
		}
		for i, fq := range queries {
			if fq.kind != "metric" {
				continue
			}
			for _, r := range fq.reqs {
				a := loki[strconv.Itoa(i)+"/"+r.kind]
				recs[i].Loki[ref][r.kind] = metricLokiAnswer{Status: a.Status, Body: a.Body, Error: a.Error}
			}
		}
	}
	tenant := diffTenant(kdTenantKey, kdTenantKey)
	for _, prof := range diffProfiles() {
		srv, err := oraclerun.StartVLServe(filepath.Join(root, "test", "oracle", "vl"), prof.modfile, []oraclerun.ServeDataSet{{Tenant: tenant, Rows: kdVLRows(entries)}})
		if err != nil {
			t.Fatal(err)
		}
		for i, fq := range queries {
			front := &metricFront{version: prof.version, upstream: srv.URL, tenant: tenant, recorded: map[string]metricVLAnswer{}}
			recs[i].Pinned[prof.version] = map[string]map[string]string{}
			for _, mode := range fmModes() {
				recs[i].Pinned[prof.version][mode.name()] = map[string]string{}
				for _, r := range fq.reqs {
					run := runFMHandler(t, prof, mode, fq, r, front)
					runFMHandler(t, prof, mode, fq, r, front)
					if mode.ref == "" {
						recs[i].Pinned[prof.version][mode.name()][r.kind] = canonicalJLBody(run.body)
					}
				}
			}
			recs[i].VL[prof.version] = front.recorded
		}
		srv.Stop()
	}
	for i := range recs {
		if p := prior[recs[i].ID]; p != nil && p.Inputs == recs[i].Inputs {
			recs[i].Pinned = p.Pinned
		}
	}
	writeKDAnswers(t, recs)
	t.Logf("recorded %s: %d queries", kdAnswersPath, len(recs))
}

// The rows that still differ from Loki here belong to other classes; each shows on a control shape too (the same
// aggregation without the keep or drop, or a stage on a name no mapping reads). fmKnownAliasBase and
// fmKnownBothBaseGrouping are the field-mapping differential's (a keep's series are grouped by the names it keeps,
// keepSeriesGrouping, so a keep of the -label-style name meets the step = range grouping defect).
const (
	// kdKnownBareDrop: a bare range aggregation keeps a stream label a drop removes in its series, also for a name no
	// mapping reads (drop zone, drop service_name) (semantics/metric-bare-drop-keeps-stream-label).
	kdKnownBareDrop = "a bare range aggregation keeps a dropped stream label in its series"
	// kdKnownBothBareDrop: kdKnownBareDrop in the both mode for a drop of one name of a mapped field. A fix of that
	// class must leave the field's other names (bothNameSurvives): deleting the stored field removes them too, and
	// these rows must then leave kdKnown.
	kdKnownBothBareDrop = "both mode: a bare range aggregation keeps a dropped name; the fix must keep the field's other names"
	// kdKnownDropMatcherSeries: semantics/drop-matcher-metric-series.
	kdKnownDropMatcherSeries = "a metric over a drop matcher keeps one series per stream with the dropped value"
	// kdKnownMetadataSeries: metric-identity/structured-metadata-splits-series, accepted.
	kdKnownMetadataSeries = "the series of a bare range aggregation carry no structured metadata"
	// kdKnownBothTwoNames: in the both mode a grouping that lists two names of one field answers one of them
	// (semantics/field-mapping-both-grouping-two-names).
	kdKnownBothTwoNames = "both mode: a grouping by two names of one field answers one name"
)

// kdKnown are the rows that still differ from Loki, by mode and query id, with their class.
var kdKnown = map[string]string{
	`alias log {service_name="fm-kd-meta"} | keep k8s_pod_name`:                                                         fmKnownAliasBase,
	`alias log {service_name="fm-kd-meta"} | logfmt | keep k8s_pod_name, n`:                                             fmKnownAliasBase,
	`alias log {service_name="fm-kd-stream"} | drop k8s_pod_name`:                                                       fmKnownAliasBase,
	`alias log {service_name="fm-kd-stream"} | drop k8s_pod_name | pod=~"pod-.*"`:                                       fmKnownAliasBase,
	`alias log {service_name="fm-kd-stream"} | drop namespace, k8s_pod_name`:                                            fmKnownAliasBase,
	`alias log {service_name="fm-kd-stream"} | drop pod | k8s_pod_name="pod-1"`:                                         fmKnownAliasBase,
	`alias log {service_name="fm-kd-stream"} | logfmt | drop k8s_pod_name | n="4"`:                                      fmKnownAliasBase,
	`alias metric count_over_time({service_name="fm-kd-meta"} [5m])`:                                                    kdKnownMetadataSeries,
	`alias metric count_over_time({service_name="fm-kd-meta"} | drop pod [5m])`:                                         kdKnownBareDrop,
	`alias metric count_over_time({service_name="fm-kd-meta"} | drop service_name [5m])`:                                kdKnownBareDrop,
	`alias metric count_over_time({service_name="fm-kd-meta"} | drop zone [5m])`:                                        kdKnownBareDrop,
	`alias metric count_over_time({service_name="fm-kd-meta"} | keep k8s_pod_name [5m])`:                                fmKnownAliasBase,
	`alias metric count_over_time({service_name="fm-kd-stream"} | drop pod [5m])`:                                       kdKnownBareDrop,
	`alias metric count_over_time({service_name="fm-kd-stream"} | drop service_name [5m])`:                              kdKnownBareDrop,
	`alias metric count_over_time({service_name="fm-kd-stream"} | keep k8s_pod_name [5m])`:                              fmKnownAliasBase,
	`alias metric sum by (k8s_pod_name) (count_over_time({service_name="fm-kd-meta"} [5m]))`:                            fmKnownAliasBase,
	`alias metric sum by (k8s_pod_name) (count_over_time({service_name="fm-kd-meta"} | drop pod [5m]))`:                 fmKnownAliasBase,
	`alias metric sum by (k8s_pod_name) (count_over_time({service_name="fm-kd-stream"} [5m]))`:                          fmKnownAliasBase,
	`alias metric sum by (k8s_pod_name) (count_over_time({service_name="fm-kd-stream"} | drop pod [5m]))`:               fmKnownAliasBase,
	`alias metric sum by (pod, k8s_pod_name) (count_over_time({service_name="fm-kd-meta"} [5m]))`:                       fmKnownAliasBase,
	`alias metric sum by (pod, k8s_pod_name) (count_over_time({service_name="fm-kd-meta"} | drop pod="pod-0" [5m]))`:    fmKnownAliasBase,
	`alias metric sum by (pod, k8s_pod_name) (count_over_time({service_name="fm-kd-meta"} | keep k8s_pod_name [5m]))`:   fmKnownAliasBase,
	`alias metric sum by (pod, k8s_pod_name) (count_over_time({service_name="fm-kd-stream"} [5m]))`:                     fmKnownAliasBase,
	`alias metric sum by (pod, k8s_pod_name) (count_over_time({service_name="fm-kd-stream"} | drop pod="pod-0" [5m]))`:  fmKnownAliasBase,
	`alias metric sum by (pod, k8s_pod_name) (count_over_time({service_name="fm-kd-stream"} | keep k8s_pod_name [5m]))`: fmKnownAliasBase,
	`alias metric sum by (service_name, zone) (count_over_time({service_name="fm-kd-meta"} | drop zone="z2" [5m]))`:     kdKnownDropMatcherSeries,
	`both metric count_over_time({service_name="fm-kd-meta"} [5m])`:                                                     kdKnownMetadataSeries,
	`both metric count_over_time({service_name="fm-kd-meta"} | drop pod [5m])`:                                          kdKnownBothBareDrop,
	`both metric count_over_time({service_name="fm-kd-meta"} | drop service_name [5m])`:                                 kdKnownBareDrop,
	`both metric count_over_time({service_name="fm-kd-meta"} | drop zone [5m])`:                                         kdKnownBareDrop,
	`both metric count_over_time({service_name="fm-kd-meta"} | keep k8s_pod_name [5m])`:                                 fmKnownBothBaseGrouping,
	`both metric count_over_time({service_name="fm-kd-stream"} | drop pod [5m])`:                                        kdKnownBothBareDrop,
	`both metric count_over_time({service_name="fm-kd-stream"} | drop service_name [5m])`:                               kdKnownBareDrop,
	`both metric count_over_time({service_name="fm-kd-stream"} | keep k8s_pod_name [5m])`:                               fmKnownBothBaseGrouping,
	`both metric sum by (k8s_pod_name) (count_over_time({service_name="fm-kd-meta"} [5m]))`:                             fmKnownBothBaseGrouping,
	`both metric sum by (k8s_pod_name) (count_over_time({service_name="fm-kd-meta"} | drop pod [5m]))`:                  fmKnownBothBaseGrouping,
	`both metric sum by (k8s_pod_name) (count_over_time({service_name="fm-kd-stream"} [5m]))`:                           fmKnownBothBaseGrouping,
	`both metric sum by (k8s_pod_name) (count_over_time({service_name="fm-kd-stream"} | drop pod [5m]))`:                fmKnownBothBaseGrouping,
	`both metric sum by (pod, k8s_pod_name) (count_over_time({service_name="fm-kd-meta"} [5m]))`:                        kdKnownBothTwoNames,
	`both metric sum by (pod, k8s_pod_name) (count_over_time({service_name="fm-kd-meta"} | drop pod="pod-0" [5m]))`:     kdKnownBothTwoNames,
	`both metric sum by (pod, k8s_pod_name) (count_over_time({service_name="fm-kd-meta"} | keep k8s_pod_name [5m]))`:    kdKnownBothTwoNames,
	`both metric sum by (pod, k8s_pod_name) (count_over_time({service_name="fm-kd-stream"} [5m]))`:                      kdKnownBothTwoNames,
	`both metric sum by (pod, k8s_pod_name) (count_over_time({service_name="fm-kd-stream"} | drop pod="pod-0" [5m]))`:   kdKnownBothTwoNames,
	`both metric sum by (pod, k8s_pod_name) (count_over_time({service_name="fm-kd-stream"} | keep k8s_pod_name [5m]))`:  kdKnownBothTwoNames,
	`both metric sum by (service_name, zone) (count_over_time({service_name="fm-kd-meta"} | drop zone="z2" [5m]))`:      kdKnownDropMatcherSeries,
}

// TestFieldMappingKeepDropOneNameMatchesLoki replays the recorded answers through the handlers: the unset and
// original modes answer byte for byte what they answered at the base; alias and both answer what their Loki
// reference answers, apart from the rows listed in kdKnown.
//
// conformance: field-mapping-label-names, semantics/field-mapping-both-keep-drop-one-name
func TestFieldMappingKeepDropOneNameMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	entries := kdFixture()
	queries := kdQueries()
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordKDAnswers(t, queries, entries)
	}
	answers := readKDAnswers(t)
	report := os.Getenv("LVP_FIELD_MAPPING_REPORT") == "1"
	matched, runs := map[string]int{}, map[string]int{}
	for _, fq := range queries {
		rec := answers[fq.id()]
		if rec == nil || rec.Inputs != fq.kdInputsHash(entries) {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", fq.id())
		}
		for _, prof := range diffProfiles() {
			for _, mode := range fmModes() {
				differs := map[string]string{}
				for _, mr := range fq.reqs {
					run := runFMHandler(t, prof, mode, fq, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
					if missing := answerRequests(run.missing); len(missing) > 0 {
						t.Fatalf("%s %s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mode.name(), mr.kind, fq.id(), missing[0])
					}
					if os.Getenv("LVP_FIELD_MAPPING_SENT") == "1" && prof.name == diffProfiles()[0].name && mode.ref == "both" {
						for _, k := range run.sent {
							t.Logf("SENT %s %s %s | %s", mode.name(), mr.kind, fq.id(), k)
						}
					}
					if mode.ref == "" {
						if want := rec.Pinned[prof.version][mode.name()][mr.kind]; canonicalJLBody(run.body) != want {
							t.Errorf("%s %s %s %s: the answer changed:\n got %.2000s\nwant %.2000s", prof.name, mode.name(), mr.kind, fq.id(), canonicalJLBody(run.body), want)
						}
						continue
					}
					var d metricDiff
					if fq.kind == "log" {
						d = compareJLLog(rec.Loki[mode.ref][mr.kind], run)
					} else {
						d = compareMetric(rec.Loki[mode.ref][mr.kind], run)
					}
					for c, ex := range d.classes {
						differs[mr.kind+": "+c] = ex
					}
				}
				if mode.ref == "" {
					continue
				}
				key := mode.name()
				runs[key]++
				known := kdKnown[key+" "+fq.id()]
				switch {
				case len(differs) == 0:
					matched[key]++
					if known != "" && !report {
						t.Errorf("%s %s %s matches Loki: remove it from kdKnown (%s)", prof.name, key, fq.id(), known)
					}
				case report:
					for _, c := range sortedKeysOf(differs) {
						t.Logf("DIFF %s %s %s: %s: %.600s", prof.name, key, fq.id(), c, differs[c])
					}
				case known == "":
					for _, c := range sortedKeysOf(differs) {
						t.Errorf("%s %s %s: %s: %.600s", prof.name, key, fq.id(), c, differs[c])
					}
				}
			}
		}
	}
	for _, k := range sortedKeysOf(runs) {
		t.Logf("%s: %d of %d query x profile runs match Loki", k, matched[k], runs[k])
	}
}
