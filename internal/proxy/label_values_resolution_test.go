package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// resolutionVL is a VictoriaLogs stand-in for label value listings: streams
// with stream fields and other fields, a selector matching the streams that
// hold one of its quoted values, and a call count per endpoint and field.
type resolutionVL struct {
	streams []resolutionStream

	mu    sync.Mutex
	calls map[string]int
}

type resolutionStream struct {
	stream, other map[string]string
}

func (v *resolutionVL) matching(query string) []resolutionStream {
	if strings.TrimSpace(query) == "*" || query == "" {
		return v.streams
	}
	var out []resolutionStream
	for _, s := range v.streams {
		for _, value := range s.stream {
			if strings.Contains(query, strconv.Quote(value)) {
				out = append(out, s)
				break
			}
		}
	}
	return out
}

func (v *resolutionVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	field := r.Form.Get("field")
	path := strings.TrimPrefix(r.URL.Path, "/select/logsql/")
	v.mu.Lock()
	if v.calls == nil {
		v.calls = map[string]int{}
	}
	v.calls[path]++
	if field != "" {
		v.calls[path+" "+field]++
	}
	v.mu.Unlock()
	set := map[string]bool{}
	for _, s := range v.matching(r.Form.Get("query")) {
		switch path {
		case "stream_field_names":
			for name := range s.stream {
				set[name] = true
			}
		case "field_names":
			for name := range s.stream {
				set[name] = true
			}
			for name := range s.other {
				set[name] = true
			}
		case "stream_field_values":
			if value, ok := s.stream[field]; ok {
				set[value] = true
			}
		case "field_values":
			if value, ok := s.stream[field]; ok {
				set[value] = true
			} else if value, ok := s.other[field]; ok {
				set[value] = true
			}
		}
	}
	items := make([]map[string]any, 0, len(set))
	for _, value := range slices.Sorted(func(yield func(string) bool) {
		for value := range set {
			if !yield(value) {
				return
			}
		}
	}) {
		items = append(items, map[string]any{"value": value, "hits": 1})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"values": items})
}

func (v *resolutionVL) snapshot() map[string]int {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := v.calls
	v.calls = map[string]int{}
	return out
}

// twoPassLabelValues is the label value lookup before the declared-field and
// one-resolution rules: under a selector, a resolution from the unscoped field
// names, and when its fields list no value a second one from the selector's.
// secondPass reports an answer the second resolution found.
func twoPassLabelValues(ctx context.Context, p *Proxy, labelName string, params url.Values, secondPass *bool) ([]string, error) {
	resolved := func(namesParams url.Values) ([]string, error) {
		available := []string{}
		if p.supportsStreamMetadataEndpoints() {
			fields, err := p.fetchAllFieldNamesCached(withNamesOnlyListing(ctx), namesParams)
			if err != nil && !shouldFallbackToGenericMetadata(err) {
				return nil, err
			}
			available = fields
		}
		available = appendUniqueStrings(available, p.snapshotDeclaredLabelFields()...)
		resolution := p.labelTranslator.ResolveLabelCandidates(labelName, available)
		if len(resolution.candidates) == 0 {
			resolution = p.labelTranslator.ResolveLabelCandidates(labelName, p.snapshotDeclaredLabelFields())
		}
		if len(resolution.candidates) == 0 {
			resolution = fieldResolution{candidates: []string{p.labelTranslator.ToVL(labelName)}}
		}
		return p.readLabelValueFields(ctx, resolution.candidates, params)
	}
	if unscoped, ok := p.unscopedResolutionParams(ctx, params); ok {
		values, err := resolved(unscoped)
		if err != nil || len(values) > 0 {
			return values, err
		}
		values, err = resolved(params)
		*secondPass = len(values) > 0
		return values, err
	}
	return resolved(params)
}

// The label value lookup gives the answer of the two-pass lookup it replaces
// for every label, selector, stored field set, declared field set, mapping,
// label style and field-mapping label mode: the declared-field shortcut and
// the skipped second resolution only leave out reads that cannot add a value.
//
// conformance: semantics/label-values-one-resolution
func TestLabelValuesOneResolutionMatchesTwoPass(t *testing.T) {
	pool := []string{
		"k8s.pod.name", "k8s_pod_name", "k8s-pod-name", "pod",
		"k8s.namespace.name", "k8s_namespace_name", "namespace", "ns",
		"service.name", "service_name", "service.instance.id", "service_instance_id",
		"level", "detected_level", "attr.y", "attr-y", "attr_y", "custom.team", "team",
	}
	labels := []string{
		"pod", "k8s_pod_name", "namespace", "ns", "k8s_namespace_name", "service_instance_id",
		"detected_level", "level", "attr_y", "team", "custom_team", "absent_label",
	}
	modes := []FieldMappingLabelMode{FieldMappingLabelModeUnset, FieldMappingLabelModeOriginal, FieldMappingLabelModeAlias, FieldMappingLabelModeBoth}
	mappingPool := []FieldMapping{
		{VLField: "k8s.pod.name", LokiLabel: "pod"},
		{VLField: "k8s.namespace.name", LokiLabel: "namespace"},
		{VLField: "k8s.namespace.name", LokiLabel: "ns"},
		{VLField: "custom.team", LokiLabel: "team"},
		{VLField: "attr-y", LokiLabel: "attr_y"},
	}
	pick := func(rng *rand.Rand, from []string, p float64) []string {
		var out []string
		for _, s := range from {
			if rng.Float64() < p {
				out = append(out, s)
			}
		}
		return out
	}
	end := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	base := url.Values{
		"start": {strconv.FormatInt(end.Add(-5*time.Minute).UnixNano(), 10)},
		"end":   {strconv.FormatInt(end.UnixNano(), 10)},
	}
	cases := 400
	if testing.Short() {
		cases = 150
	}
	compared, nonEmpty, secondFound := 0, 0, 0
	for seed := 0; seed < cases; seed++ {
		rng := rand.New(rand.NewSource(int64(seed)))
		vl := &resolutionVL{}
		for i := 0; i < 1+rng.Intn(3); i++ {
			s := resolutionStream{stream: map[string]string{"app": fmt.Sprintf("app%d", i)}, other: map[string]string{}}
			for _, name := range pick(rng, pool, 0.25) {
				value := fmt.Sprintf("%s-%d", name, i)
				if rng.Intn(3) == 0 {
					s.other[name] = value
				} else {
					s.stream[name] = value
				}
			}
			vl.streams = append(vl.streams, s)
		}
		srv := httptest.NewServer(vl)
		var mappings []FieldMapping
		for _, m := range mappingPool {
			if rng.Intn(2) == 0 {
				mappings = append(mappings, m)
			}
		}
		style := LabelStyleUnderscores
		if rng.Intn(4) == 0 {
			style = LabelStylePassthrough
		}
		cfg := Config{
			LabelStyle: style, MetadataFieldMode: MetadataFieldModeTranslated,
			FieldMappingLabelMode: modes[rng.Intn(len(modes))], FieldMappings: mappings,
			ExtraLabelFields: pick(rng, pool, 0.2),
		}
		two := newMappingProxy(t, srv.URL, nil, cfg)
		one := newMappingProxy(t, srv.URL, nil, cfg)
		for _, label := range labels {
			for _, selector := range []string{"*", `{app="app0"}`, `{app="app1"}`, `{app="app9"}`} {
				params := url.Values{}
				for k, v := range base {
					params[k] = v
				}
				params.Set("query", selector)
				var second bool
				want, errWant := twoPassLabelValues(context.Background(), two, label, params, &second)
				got, errGot := one.fetchPreferredLabelValues(context.Background(), label, params)
				if (errWant != nil) != (errGot != nil) || !slices.Equal(want, got) {
					t.Fatalf("seed %d cfg %+v streams %+v label %s selector %s: got %v (%v), two-pass %v (%v)",
						seed, cfg, vl.streams, label, selector, got, errGot, want, errWant)
				}
				compared++
				if len(want) > 0 {
					nonEmpty++
				}
				if second {
					secondFound++
				}
			}
		}
		srv.Close()
	}
	// The comparison must hold answers with values, and answers only the
	// second resolution finds.
	if nonEmpty*10 < compared || secondFound == 0 {
		t.Fatalf("%d of %d answers list a value, %d from a second resolution: the comparison is too weak", nonEmpty, compared, secondFound)
	}
	t.Logf("%d answers compared, %d with values, %d from a second resolution", compared, nonEmpty, secondFound)
}

// A label whose first resolution step reads a declared field resolves without
// a field-name listing, and under a selector its values are read once: the
// selector's own names could not resolve it to another field.
//
// conformance: semantics/label-values-one-resolution
func TestLabelValuesOneResolutionCalls(t *testing.T) {
	vl := &resolutionVL{streams: []resolutionStream{
		{stream: map[string]string{"app": "api", "k8s.pod.name": "api-1", "service.instance.id": "i1"}},
		{stream: map[string]string{"app": "legacy", "service_instance_id": "i2"}},
	}}
	srv := httptest.NewServer(vl)
	defer srv.Close()
	p := newMappingProxy(t, srv.URL, nil, Config{
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
		FieldMappingLabelMode: FieldMappingLabelModeBoth,
		FieldMappings:         []FieldMapping{{VLField: "k8s.pod.name", LokiLabel: "pod"}},
		ExtraLabelFields:      []string{"k8s.pod.name", "attr.unused"},
	})
	end := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	params := func(query string) url.Values {
		return url.Values{
			"query": {query},
			"start": {strconv.FormatInt(end.Add(-5*time.Minute).UnixNano(), 10)},
			"end":   {strconv.FormatInt(end.UnixNano(), 10)},
		}
	}
	for _, tc := range []struct {
		label, query string
		want         []string
		calls        map[string]int
	}{
		// Declared: no field-name listing, one values read, scoped or not.
		{"pod", "*", []string{"api-1"}, map[string]int{"field_values": 1, "field_values k8s.pod.name": 1}},
		{"k8s_pod_name", `{app="legacy"}`, []string{}, map[string]int{"field_values": 1, "field_values k8s.pod.name": 1}},
		// A declared field the first step does not name (attr_unused could be
		// stored as such): the unscoped names, and the selector's are not read.
		{"attr_unused", `{app="api"}`, []string{}, map[string]int{"field_names": 1, "field_values": 1, "field_values attr.unused": 1}},
		// No stored or declared field resolves service_name: the fallback field
		// is read once (the unscoped names of the window are cached).
		{"service_name", `{app="legacy"}`, []string{}, map[string]int{"stream_field_values": 1, "stream_field_values service.name": 1}},
		// The unscoped names resolve service_instance_id to the stored field of
		// that name (the exact step), which the selector does not hold; its own
		// names resolve it to service.instance.id (the dotted step after it), so
		// the second resolution still runs.
		{"service_instance_id", `{app="api"}`, []string{"i1"}, map[string]int{
			"field_names": 1, "stream_field_values": 2,
			"stream_field_values service_instance_id": 1, "stream_field_values service.instance.id": 1,
		}},
	} {
		vl.snapshot()
		got, err := p.fetchPreferredLabelValues(context.Background(), tc.label, params(tc.query))
		if err != nil || !slices.Equal(got, tc.want) {
			t.Fatalf("%s %s: %v %v, want %v", tc.label, tc.query, got, err, tc.want)
		}
		calls := vl.snapshot()
		if tc.calls != nil && !maps.Equal(calls, tc.calls) {
			t.Fatalf("%s %s: calls %v, want %v", tc.label, tc.query, calls, tc.calls)
		}
	}
}
