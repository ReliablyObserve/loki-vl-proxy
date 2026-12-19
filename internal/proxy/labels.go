package proxy

import (
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// LabelStyle controls how VL field names are translated to Loki label names in responses,
// and how Loki label names are translated back to VL field names in queries.
type LabelStyle string

const (
	// LabelStylePassthrough passes VL field names through unchanged.
	// Use when VL already stores labels in Loki-compatible format (underscores).
	LabelStylePassthrough LabelStyle = "passthrough"

	// LabelStyleUnderscores converts dots to underscores in label names (response direction)
	// and underscores back to dots for known OTel fields (query direction).
	// Use when VL stores OTel-style dotted names (e.g., "service.name") and you want
	// Loki-compatible underscore names (e.g., "service_name") in Grafana.
	LabelStyleUnderscores LabelStyle = "underscores"
)

// MetadataFieldMode controls how VictoriaLogs field-oriented APIs expose
// non-stream fields such as parsed values and structured metadata.
type MetadataFieldMode string

const (
	// MetadataFieldModeNative keeps VictoriaLogs field names as stored.
	MetadataFieldModeNative MetadataFieldMode = "native"
	// MetadataFieldModeTranslated exposes only Loki-compatible translated aliases.
	MetadataFieldModeTranslated MetadataFieldMode = "translated"
	// MetadataFieldModeHybrid exposes both the native VL field name and the
	// translated Loki-compatible alias when they differ.
	MetadataFieldModeHybrid MetadataFieldMode = "hybrid"
)

// FieldMapping defines a custom field name mapping between VL and Loki.
type FieldMapping struct {
	VLField   string `json:"vl_field" yaml:"vl_field"`     // field name as stored in VictoriaLogs
	LokiLabel string `json:"loki_label" yaml:"loki_label"` // label name exposed via Loki API
}

type metadataFieldExposure struct {
	name    string
	isAlias bool
}

type fieldResolution struct {
	candidates []string
	ambiguous  bool
}

// LabelTranslator handles bidirectional label name translation between VL and Loki.
type LabelTranslator struct {
	style    LabelStyle
	vlToLoki map[string]string // VL field name → Loki label name
	lokiToVL map[string]string // Loki label name → VL field name

	// learnedScopes keeps the runtime-learned underscore -> dotted aliases of
	// custom attributes discovered from backend field inventory, one set per
	// VictoriaLogs tenant scope (label_alias_scopes.go). A view returned by
	// forAliasScope reads the aliases of learned (nil: none) and teaches the
	// scope of scopeKey; the translator the proxy is configured with has neither,
	// so it neither learns nor reads an alias.
	learnedScopes *learnedAliasStore
	learned       *learnedAliasScope
	scopeKey      *aliasScopeKey

	translateOTel bool

	// mappings are the custom mappings in configuration order.
	mappings []FieldMapping
	// Reserved targets use stream matchers, including newline semantics different from ordinary field filters.
	reservedRegexpMappings bool
	// labelMode and listing are set by SetFieldMappingLabelMode for the alias
	// and both modes; listing maps a mapped VL field to the names listings show.
	labelMode FieldMappingLabelMode
	listing   map[string][]string
	// aliases maps a mapped VL field to its aliases (SetFieldMappingLabelMode).
	aliases map[string][]string
}

// NewLabelTranslator creates a label translator with the given style and custom mappings.
// Custom mappings take precedence over automatic translation.
func NewLabelTranslator(style LabelStyle, mappings []FieldMapping) *LabelTranslator {
	lt := &LabelTranslator{
		style:         style,
		vlToLoki:      make(map[string]string),
		lokiToVL:      make(map[string]string),
		learnedScopes: newLearnedAliasStore(),
		translateOTel: true,
		mappings:      mappings,
	}

	// Register custom mappings (bidirectional)
	for _, m := range mappings {
		if m.VLField != "" && m.LokiLabel != "" {
			lt.vlToLoki[m.VLField] = m.LokiLabel
			lt.lokiToVL[m.LokiLabel] = m.VLField
			if regexpReservedField(m.VLField) {
				lt.reservedRegexpMappings = true
			}
		}
	}

	return lt
}

// Match the field normalization used by selector and label-filter lowering.
func regexpReservedField(field string) bool {
	field = translate.SanitizeFieldIdentifier(field)
	return logsql.ReservedFieldName(field) || logsql.ReservedFieldNameOtherCase(field)
}

// ToLoki translates a VL field name to a Loki-compatible label name (response direction).
func (lt *LabelTranslator) ToLoki(vlField string) string {
	// Custom mapping takes precedence
	if mapped, ok := lt.vlToLoki[vlField]; ok {
		return mapped
	}

	switch lt.style {
	case LabelStyleUnderscores:
		return SanitizeLabelName(vlField)
	default:
		return vlField
	}
}

// ToLokiStream translates the name of a VictoriaLogs stream field (a key of a row's _stream, a name a stream field
// listing holds) to the stream label name Loki answers it under (response direction). Loki keeps a stream label under
// the name it was pushed with, whatever the name holds (`a__b`, `a_`, `__x`); only the names a stream label cannot
// carry in Loki (a dot, a dash) are renamed, as ToLoki renames every field. Custom mappings take precedence.
func (lt *LabelTranslator) ToLokiStream(vlField string) string {
	if mapped, ok := lt.vlToLoki[vlField]; ok {
		return mapped
	}
	if lt.style == LabelStyleUnderscores {
		return StreamLabelName(vlField)
	}
	return vlField
}

// ToVL translates a Loki label name to a VL field name (query direction).
func (lt *LabelTranslator) ToVL(lokiLabel string) string {
	// Custom mapping takes precedence
	if mapped, ok := lt.lokiToVL[lokiLabel]; ok {
		return mapped
	}
	if lokiLabel == "detected_level" {
		return "level"
	}

	switch lt.style {
	case LabelStyleUnderscores:
		// Scope note: translateOTel gates ONLY the built-in knownUnderscoreToDot
		// mapping below. Custom -field-mapping rules (handled above via lt.lokiToVL)
		// and runtime-learned aliases (below) are intentionally NOT gated — the
		// former is explicit operator intent and the latter reflects the actual VL
		// field inventory, so both stay correct regardless of how known OTel labels
		// are stored.
		//
		// When translateOTel is enabled (default), rewrite known OTel semantic
		// convention labels from underscore to dotted form (e.g.
		// k8s_container_name → k8s.container.name) for the upstream query.
		// When disabled (-translate-otel-attributes=false), skip this layer so the
		// underscore form reaches the loop/passthrough below — useful when VL
		// stores OTel attributes with underscores (Vector/Promtail/Fluent-bit via
		// Elasticsearch bulk ingest).
		if lt.translateOTel {
			if dotted, ok := knownUnderscoreToDot[lokiLabel]; ok {
				return dotted
			}
		}
		// For custom attributes, use learned aliases only when they were resolved
		// uniquely from backend field inventory.
		if learned, ok := lt.resolveLearnedAlias(lokiLabel); ok {
			return learned
		}
		// For unknown labels, pass through as-is — the VL field might already be underscore-based.
		return lokiLabel
	default:
		return lokiLabel
	}
}

func (lt *LabelTranslator) resolveLearnedAlias(lokiLabel string) (string, bool) {
	if lt == nil || lt.style != LabelStyleUnderscores || lt.learned == nil {
		return "", false
	}
	return lt.learned.resolve(lokiLabel)
}

func (lt *LabelTranslator) SetTranslateOTel(v bool) {
	lt.translateOTel = v
	lt.learnedScopes.dropViews()
}

// LearnFieldAliases captures runtime underscore -> dotted mappings for custom
// fields based on backend field inventory, into the scope of the view
// (forAliasScope); the configured translator learns nothing. Mappings are
// installed only when an alias resolves to exactly one VL field; collisions are
// marked ambiguous.
func (lt *LabelTranslator) LearnFieldAliases(fields []string) {
	lt.learnAliases(fields, false)
}

// LearnStreamFieldAliases is LearnFieldAliases for names of stream fields (a stream field listing, the _stream of a
// row): a stream field is answered under StreamLabelName, so only a name that one renames teaches an alias (`a.b` as
// `a_b`), never `a__b`, which Loki keeps as written. The scope also remembers the stream fields that keep their name
// where a stored field of that name would be renamed: a listing of every field (field_names) holds them too, and
// teaches no alias for them (`a_b` is no Loki label of a stream label `a__b`).
func (lt *LabelTranslator) LearnStreamFieldAliases(fields []string) {
	lt.learnAliases(fields, true)
}

func (lt *LabelTranslator) learnAliases(fields []string, stream bool) {
	if lt == nil || lt.style != LabelStyleUnderscores || lt.scopeKey == nil || len(fields) == 0 {
		return
	}

	// The scope the view reads, found when a name first needs it: a view made before its scope was registered holds
	// none, and the live one is read.
	var scope *learnedAliasScope
	scoped := false
	var buckets map[string]map[string]struct{}
	var kept []string
	for _, field := range fields {
		field = strings.TrimSpace(field)
		if field == "" {
			continue
		}
		alias := ""
		if stream {
			alias = strings.TrimSpace(lt.ToLokiStream(field))
			if _, mapped := lt.vlToLoki[field]; !mapped && alias == field && lt.ToLoki(field) != field {
				kept = append(kept, field)
			}
		} else {
			alias = strings.TrimSpace(lt.ToLoki(field))
			if alias != field && alias != "" {
				if !scoped {
					if scope = lt.learned; scope == nil {
						scope = lt.learnedScopes.lookup(*lt.scopeKey)
					}
					scoped = true
				}
				if scope.isStreamKept(field) {
					continue
				}
			}
		}
		if alias == "" || alias == field {
			continue
		}
		// Explicit and known mappings always win.
		if _, ok := lt.lokiToVL[alias]; ok {
			continue
		}
		if _, ok := knownUnderscoreToDot[alias]; ok {
			continue
		}
		if buckets == nil {
			buckets = make(map[string]map[string]struct{}, len(fields))
		}
		bucket := buckets[alias]
		if bucket == nil {
			bucket = make(map[string]struct{}, 1)
			buckets[alias] = bucket
		}
		bucket[field] = struct{}{}
	}
	if len(buckets) == 0 && len(kept) == 0 {
		return
	}

	lt.learnedScopes.learn(lt, buckets, kept)
}

func appendUniqueString(values []string, value string) []string {
	value = strings.TrimSpace(value)
	if value == "" {
		return values
	}
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}

func containsString(values []string, value string) bool {
	value = strings.TrimSpace(value)
	if value == "" {
		return false
	}
	for _, existing := range values {
		if existing == value {
			return true
		}
	}
	return false
}

// firstLabelCandidate returns the field the first step of
// ResolveLabelCandidates checks for lokiLabel: when available holds it, the
// resolution is that field alone, whatever else available holds. "" for an
// empty label.
func (lt *LabelTranslator) firstLabelCandidate(lokiLabel string) string {
	label := strings.TrimSpace(lokiLabel)
	if label == "" {
		return ""
	}
	if lt != nil {
		if mapped, ok := lt.lokiToVL[label]; ok {
			return mapped
		}
	}
	if label == "detected_level" {
		return "level"
	}
	return label
}

// ResolveLabelCandidates resolves a Loki label name to one or more VL native field names
// using runtime field inventory when available. Exact native matches win for backward
// compatibility; translated aliases are only used automatically when they are unique.
func (lt *LabelTranslator) ResolveLabelCandidates(lokiLabel string, available []string) fieldResolution {
	label := strings.TrimSpace(lokiLabel)
	if label == "" {
		return fieldResolution{}
	}

	if len(available) == 0 {
		if lt == nil {
			return fieldResolution{candidates: []string{label}}
		}
		return fieldResolution{candidates: []string{lt.ToVL(label)}}
	}

	var candidates []string
	addIfAvailable := func(name string) bool {
		if !containsString(available, name) {
			return false
		}
		candidates = appendUniqueString(candidates, name)
		return true
	}

	if lt != nil {
		if mapped, ok := lt.lokiToVL[label]; ok && addIfAvailable(mapped) {
			return fieldResolution{candidates: candidates}
		}
	}
	if label == "detected_level" && addIfAvailable("level") {
		return fieldResolution{candidates: candidates}
	}
	if addIfAvailable(label) {
		return fieldResolution{candidates: candidates}
	}
	// Same scope rule as ToVL: only the built-in knownUnderscoreToDot lookup is
	// gated by translateOTel. The check goes BEFORE addIfAvailable because
	// addIfAvailable has a side effect (it appends to `candidates`) — short-
	// circuiting on the flag after the append would still leave the dotted
	// form in the result set.
	if lt != nil && lt.translateOTel {
		if dotted, ok := knownUnderscoreToDot[label]; ok && addIfAvailable(dotted) {
			return fieldResolution{candidates: candidates}
		}
	}

	for _, field := range available {
		translated := field
		if lt != nil {
			translated = lt.ToLokiStream(field)
		}
		if translated == label {
			candidates = appendUniqueString(candidates, field)
		}
	}
	return fieldResolution{
		candidates: candidates,
		ambiguous:  len(candidates) > 1,
	}
}

// ResolveMetadataCandidates resolves a detected field name to one or more native VL field
// names while preserving the current metadata exposure mode. Exact native matches win;
// otherwise translated metadata aliases are only used when uniquely resolvable.
func (lt *LabelTranslator) ResolveMetadataCandidates(fieldName string, available []string, mode MetadataFieldMode) fieldResolution {
	name := strings.TrimSpace(fieldName)
	if name == "" {
		return fieldResolution{}
	}
	if len(available) == 0 {
		return fieldResolution{}
	}
	if containsString(available, name) {
		return fieldResolution{candidates: []string{name}}
	}
	if lt == nil {
		return fieldResolution{}
	}

	var candidates []string
	for _, field := range available {
		for _, exposure := range lt.metadataFieldExposures(field, mode) {
			if exposure.name == name {
				candidates = appendUniqueString(candidates, field)
				break
			}
		}
	}
	return fieldResolution{
		candidates: candidates,
		ambiguous:  len(candidates) > 1,
	}
}

// TranslateLabelsMap translates all keys in a labels map of stored fields (response direction): ToLoki names each.
// Always returns a new map — callers may mutate the result (e.g. ensureSyntheticServiceName)
// and the input may be a cached map from parseStreamLabels.
func (lt *LabelTranslator) TranslateLabelsMap(labels map[string]string) map[string]string {
	return lt.translateLabelsMap(labels, labelsAreStored, nil)
}

// TranslateStreamLabelsMap is TranslateLabelsMap for the labels of a stream (a row's parsed _stream and the labels
// derived from it): ToLokiStream names each, so Loki's stream label names stay as written.
func (lt *LabelTranslator) TranslateStreamLabelsMap(labels map[string]string) map[string]string {
	return lt.translateLabelsMap(labels, labelsAreStream, nil)
}

// TranslateRowLabelsMap is TranslateLabelsMap for the labels of a series or row that holds stream labels beside
// fields of another kind (a stats group by (...) beside _stream): a key the row's stream holds is named as a stream
// label, any other as a stored field.
func (lt *LabelTranslator) TranslateRowLabelsMap(labels, stream map[string]string) map[string]string {
	return lt.translateLabelsMap(labels, labelsOfRow, stream)
}

// labelKind says which names a labels map holds for translateLabelsMap.
type labelKind uint8

const (
	labelsAreStored labelKind = iota // stored fields (structured metadata, parsed keys)
	labelsAreStream                  // stream labels
	labelsOfRow                      // stream labels beside other fields, told apart by the row's stream
)

// nameOf is the Loki name of key k of a map of kind kind.
func (lt *LabelTranslator) nameOf(k string, kind labelKind, stream map[string]string) string {
	switch kind {
	case labelsAreStream:
		return lt.ToLokiStream(k)
	case labelsOfRow:
		if _, ok := stream[k]; ok {
			return lt.ToLokiStream(k)
		}
	}
	return lt.ToLoki(k)
}

func (lt *LabelTranslator) translateLabelsMap(labels map[string]string, kind labelKind, stream map[string]string) map[string]string {
	lt.learnFieldAliasesFromMap(labels, kind, stream)
	result := make(map[string]string, len(labels))
	if lt.style == LabelStylePassthrough && len(lt.vlToLoki) == 0 {
		for k, v := range labels {
			result[k] = v
		}
		return result
	}
	for k, v := range labels {
		lokiKey := lt.nameOf(k, kind, stream)
		// Coalesce: prefer non-empty when multiple source fields map to the same
		// Loki key (e.g. "service.name" and "service_name" both become "service_name").
		if v != "" || result[lokiKey] == "" {
			result[lokiKey] = v
		}
	}
	return result
}

// TranslateLabelsMapInto translates all keys in src and writes the result into dst.
// dst must be empty (caller's responsibility). It is filled in-place so the caller
// can pool the backing map and avoid per-call allocation.
func (lt *LabelTranslator) TranslateLabelsMapInto(src, dst map[string]string) {
	lt.translateLabelsMapInto(src, dst, labelsAreStored)
}

// TranslateStreamLabelsMapInto is TranslateLabelsMapInto for the labels of a stream (TranslateStreamLabelsMap).
func (lt *LabelTranslator) TranslateStreamLabelsMapInto(src, dst map[string]string) {
	lt.translateLabelsMapInto(src, dst, labelsAreStream)
}

func (lt *LabelTranslator) translateLabelsMapInto(src, dst map[string]string, kind labelKind) {
	lt.learnFieldAliasesFromMap(src, kind, nil)
	if lt.style == LabelStylePassthrough && len(lt.vlToLoki) == 0 {
		for k, v := range src {
			dst[k] = v
		}
		return
	}
	for k, v := range src {
		lokiKey := lt.nameOf(k, kind, nil)
		if v != "" || dst[lokiKey] == "" {
			dst[lokiKey] = v
		}
	}
}

// TranslateLabelsList translates a list of label names (response direction). In
// the alias and both field-mapping label modes a mapped field gives every name
// its listings show.
func (lt *LabelTranslator) TranslateLabelsList(labels []string) []string {
	lt.LearnFieldAliases(labels)
	if lt.style == LabelStylePassthrough && len(lt.vlToLoki) == 0 {
		return labels
	}
	seen := make(map[string]bool, len(labels))
	result := make([]string, 0, len(labels))
	var one [1]string
	for _, l := range labels {
		for _, translated := range lt.listedNames(l, &one) {
			if !seen[translated] {
				seen[translated] = true
				result = append(result, translated)
			}
		}
	}
	return result
}

func (lt *LabelTranslator) learnFieldAliasesFromMap(labels map[string]string, kind labelKind, stream map[string]string) {
	if lt == nil || lt.style != LabelStyleUnderscores || len(labels) == 0 {
		return
	}
	// A name the stored rule leaves as it is (isValidLabelName) teaches nothing to either learner, so the common map
	// of plain names allocates nothing and reads no scope.
	var fields, streamFields []string
	for field := range labels {
		if field != "" && isValidLabelName(field) {
			continue
		}
		if kind == labelsAreStream {
			streamFields = append(streamFields, field)
			continue
		}
		if _, ok := stream[field]; ok && kind == labelsOfRow {
			streamFields = append(streamFields, field)
			continue
		}
		fields = append(fields, field)
	}
	lt.LearnFieldAliases(fields)
	lt.LearnStreamFieldAliases(streamFields)
}

// IsPassthrough returns true if no translation is needed.
func (lt *LabelTranslator) IsPassthrough() bool {
	return lt.style == LabelStylePassthrough && len(lt.vlToLoki) == 0
}

func normalizeMetadataFieldMode(mode MetadataFieldMode) MetadataFieldMode {
	switch mode {
	case MetadataFieldModeNative, MetadataFieldModeTranslated, MetadataFieldModeHybrid:
		return mode
	default:
		return MetadataFieldModeHybrid
	}
}

func (lt *LabelTranslator) metadataFieldExposures(vlField string, mode MetadataFieldMode) []metadataFieldExposure {
	vlField = strings.TrimSpace(vlField)
	if vlField == "" {
		return nil
	}

	mode = normalizeMetadataFieldMode(mode)
	if names, ok := lt.mappedMetadataExposures(vlField, mode); ok {
		return names
	}
	translated := vlField
	if lt != nil {
		translated = lt.ToLoki(vlField)
	}

	seen := make(map[string]struct{}, 2)
	result := make([]metadataFieldExposure, 0, 2)
	add := func(name string, isAlias bool) {
		name = strings.TrimSpace(name)
		if name == "" {
			return
		}
		if _, ok := seen[name]; ok {
			return
		}
		seen[name] = struct{}{}
		result = append(result, metadataFieldExposure{name: name, isAlias: isAlias})
	}

	switch mode {
	case MetadataFieldModeNative:
		add(vlField, false)
	case MetadataFieldModeTranslated:
		add(translated, translated != vlField)
	default:
		add(vlField, false)
		add(translated, translated != vlField)
	}

	return result
}

// isValidLabelName reports whether SanitizeLabelName returns name unchanged: ASCII [a-zA-Z_][a-zA-Z0-9_]* with no
// run of two underscores, and not a lone underscore (`a_`, `_odd`, `a_b`). A name that is not (`a__b`, `__name__`)
// takes the slow path, which may still return it unchanged.
// Precondition: name is not empty (SanitizeLabelName guards against empty input).
func isValidLabelName(name string) bool {
	c0 := name[0]
	if c0 >= '0' && c0 <= '9' {
		return false // would need "key_" prefix
	}
	if name == "_" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= utf8.RuneSelf {
			return false // multi-byte: fall through to slow path
		}
		if c == '_' && i > 0 && name[i-1] == '_' {
			return false
		}
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

// SanitizeLabelName converts a field name to the label name Loki stores a structured metadata field of that name
// under: Loki renames every structured metadata name at ingest (recorded from a live Loki push:
// semantics/stored-label-names-as-loki). Every run of characters other than [a-zA-Z0-9] (underscores included)
// becomes one underscore; a name wrapped in double underscores (`__name__`, `__error__`) keeps the wrapper around
// its renamed inside; "key_" is prefixed to a name that starts with a digit. A trailing underscore is kept. A name
// that renames to underscores only (`_`, `___`, `é`) is one Loki refuses to store: it is answered as key_empty, as
// is the empty name.
// The fast path (isValidLabelName) returns a name the renaming leaves unchanged with no allocation; the slow path
// is one O(n) scan.
func SanitizeLabelName(name string) string {
	if name == "" {
		return "key_empty"
	}
	if isValidLabelName(name) {
		return name
	}
	inner, wrapped := name, len(name) >= 4 && strings.HasPrefix(name, "__") && strings.HasSuffix(name, "__")
	if wrapped {
		inner = name[2 : len(name)-2]
	}
	// The renamed name is never longer than name: the wrapper's underscores are name's own, and every rune of the
	// inside becomes at most one byte.
	b := make([]byte, 0, len(name))
	if wrapped {
		b = append(b, '_', '_')
	}
	prevUnderscore := false
	for i := 0; i < len(inner); {
		r, size := rune(inner[i]), 1
		if inner[i] >= utf8.RuneSelf {
			r, size = utf8.DecodeRuneInString(inner[i:])
		}
		i += size
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b = append(b, byte(r)) // safe: only ASCII at this point
			prevUnderscore = false
			continue
		}
		if !prevUnderscore {
			b = append(b, '_')
			prevUnderscore = true
		}
	}
	if wrapped {
		b = append(b, '_', '_')
	}
	if strings.Trim(string(b), "_") == "" {
		return "key_empty"
	}
	if b[0] >= '0' && b[0] <= '9' {
		return "key_" + string(b)
	}
	return string(b)
}

// knownUnderscoreToDot maps well-known Loki/Prometheus underscore labels back to
// OTel semantic convention dotted names. Used for query-direction translation when
// label-style=underscores and VL stores OTel-style dots.
var knownUnderscoreToDot = map[string]string{
	// OTel resource attributes
	"service_name":                "service.name",
	"service_namespace":           "service.namespace",
	"service_version":             "service.version",
	"service_instance_id":         "service.instance.id",
	"deployment_environment":      "deployment.environment",
	"deployment_environment_name": "deployment.environment.name",
	"telemetry_sdk_name":          "telemetry.sdk.name",
	"telemetry_sdk_language":      "telemetry.sdk.language",
	"telemetry_sdk_version":       "telemetry.sdk.version",

	// Kubernetes attributes
	"k8s_pod_name":         "k8s.pod.name",
	"k8s_pod_uid":          "k8s.pod.uid",
	"k8s_namespace_name":   "k8s.namespace.name",
	"k8s_node_name":        "k8s.node.name",
	"k8s_container_name":   "k8s.container.name",
	"k8s_deployment_name":  "k8s.deployment.name",
	"k8s_daemonset_name":   "k8s.daemonset.name",
	"k8s_statefulset_name": "k8s.statefulset.name",
	"k8s_replicaset_name":  "k8s.replicaset.name",
	"k8s_job_name":         "k8s.job.name",
	"k8s_cronjob_name":     "k8s.cronjob.name",
	"k8s_cluster_name":     "k8s.cluster.name",

	// Cloud attributes
	"cloud_provider":          "cloud.provider",
	"cloud_platform":          "cloud.platform",
	"cloud_region":            "cloud.region",
	"cloud_availability_zone": "cloud.availability_zone",
	"cloud_account_id":        "cloud.account.id",

	// Host attributes
	"host_name": "host.name",
	"host_id":   "host.id",
	"host_type": "host.type",
	"host_arch": "host.arch",

	// Process attributes
	"process_pid":             "process.pid",
	"process_executable_name": "process.executable.name",
	"process_executable_path": "process.executable.path",
	"process_command":         "process.command",
	"process_runtime_name":    "process.runtime.name",
	"process_runtime_version": "process.runtime.version",

	// OS attributes
	"os_type":    "os.type",
	"os_version": "os.version",

	// Log-specific
	"log_file_path": "log.file.path",
	"log_file_name": "log.file.name",
	"log_iostream":  "log.iostream",

	// Network
	"net_host_name": "net.host.name",
	"net_host_port": "net.host.port",
	"net_peer_name": "net.peer.name",
	"net_peer_port": "net.peer.port",

	// Container
	"container_id":         "container.id",
	"container_name":       "container.name",
	"container_runtime":    "container.runtime",
	"container_image_name": "container.image.name",
	"container_image_tag":  "container.image.tag",
}

func canonicalLabelsKey(labels map[string]string) string {
	if len(labels) == 0 {
		return "{}"
	}
	// None allocated for a few labels.
	var buf [16][2]string
	pairs := buf[:0]
	for key, value := range labels {
		pairs = append(pairs, [2]string{key, value})
	}
	slices.SortFunc(pairs, func(a, b [2]string) int { return strings.Compare(a[0], b[0]) })
	return canonicalLabelsKeyOfSorted(pairs)
}

// maxCanonicalLabelsKeyHint caps the room canonicalLabelsKeyOfSorted reserves before writing.
const maxCanonicalLabelsKeyHint = 1 << 16

// canonicalLabelsKeyOfSorted is canonicalLabelsKey of the labels pairs holds, sorted by name, each name once.
func canonicalLabelsKeyOfSorted(pairs [][2]string) string {
	if len(pairs) == 0 {
		return "{}"
	}
	// One allocation for the text (its length is known before it is written); the hint is capped, a longer text
	// grows as it is written.
	size := 1
	for _, pair := range pairs {
		if size += len(pair[0]) + len(pair[1]) + 4; size > maxCanonicalLabelsKeyHint {
			size = maxCanonicalLabelsKeyHint
			break
		}
	}
	var b strings.Builder
	b.Grow(size)
	b.WriteByte('{')
	for i, pair := range pairs {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(pair[0])
		b.WriteString(`="`)
		// Each quote of the value is written escaped, in place: no copy of the value per escaped label (a parser's
		// series value holds the quotes of every label it packs).
		value := pair[1]
		for {
			at := strings.IndexByte(value, '"')
			if at < 0 {
				break
			}
			b.WriteString(value[:at])
			b.WriteString(`\"`)
			value = value[at+1:]
		}
		b.WriteString(value)
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

// isLokiLabelIdentifier reports whether name is a label name Loki's push API stores as a stream label as written:
// [A-Za-z_][A-Za-z0-9_]* (its label parser refuses every other name).
func isLokiLabelIdentifier(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || i > 0 && c >= '0' && c <= '9' {
			continue
		}
		return false
	}
	return true
}

// StreamLabelName is the name Loki answers a stream label stored under name as: the name itself when Loki can hold it
// as a stream label (isLokiLabelIdentifier: `a__b`, `a_`, `__x`, `_x` stay as written, where a structured metadata
// name is renamed at ingest), the name its OTLP index label normalization gives for one it cannot (`a.b`, `a-b`).
func StreamLabelName(name string) string {
	if isLokiLabelIdentifier(name) {
		return name
	}
	return holdableStreamName(name)
}

// holdableStreamName rewrites a name Loki cannot hold as a stream label to the name Loki answers it as when the label
// comes in through an OTLP resource attribute kept as an index label (the only way such a name reaches a stream): each
// run of characters outside [A-Za-z0-9] (underscores included) becomes one underscore, a trailing one stays and a
// leading digit gets a key_ prefix. Written apart from SanitizeLabelName, whose rule is the ingest rule of structured
// metadata names, so a change to one does not move the other.
func holdableStreamName(name string) string {
	b := make([]byte, 0, len(name))
	for _, r := range name {
		if r < utf8.RuneSelf && (r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') {
			b = append(b, byte(r))
			continue
		}
		if len(b) == 0 || b[len(b)-1] != '_' {
			b = append(b, '_')
		}
	}
	switch {
	case len(b) == 0:
		return "key_empty"
	case b[0] >= '0' && b[0] <= '9':
		return "key_" + string(b)
	}
	return string(b)
}
