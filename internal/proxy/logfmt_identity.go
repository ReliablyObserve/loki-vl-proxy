package proxy

import (
	"strings"
	"unicode/utf8"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// logfmtIdentityGroupDirty reports a canonical value of the logfmt series identity (lower.LogfmtIdentityKeyPipes)
// whose rows the exact reader answers although the screen left them clean (lower.LogfmtIdentityDirty): a parsed key
// Loki's parser refuses (one holding a double quote, U+FFFD or invalid UTF-8, or an empty key), two keys Loki writes
// under one label name (`a.b` and `a_b`), or a key that names Loki's error labels (Loki answers its pipeline error
// unless the query drops them). The value alone decides it, so the check costs no read.
func logfmtIdentityGroupDirty(value string) bool {
	fields := parseStreamLabelsUncached(value)
	names := make(map[string]bool, len(fields))
	for name, v := range fields {
		key, ok := strings.CutPrefix(name, rootIdentityPrefix)
		if !ok || v == "" {
			continue
		}
		if key == "" || strings.ContainsAny(key, "\"�") || !utf8.ValidString(key) {
			return true
		}
		label := orderedJSONLabelName(key, true)
		if label == errorLabel || label == errorDetailsLabel || names[label] {
			return true
		}
		names[label] = true
	}
	return false
}

// logfmtIdentityMetric is the Loki labels of a clean group of the logfmt series identity, read from its canonical
// value: the stream's labels as the proxy translates them; the detected_level stored with the line, unless the stream
// carries the label (rule 1 of detected_level.go); then every parsed key with a value, under Loki's label name for it
// (orderedJSONLabelName), with `_extracted` added when a stream label or the stored metadata already holds the name.
// A value logfmtIdentityGroupDirty marks has no clean name.
func (n *rootNamer) logfmtIdentityMetric(value string) map[string]string {
	fields := parseStreamLabelsUncached(value)
	desc := n.p.logQueryStreamDescriptor(n.lt, fields["_stream"], fields["level"], n.streamLabelCache, n.streamDescriptorCache)
	metric := cloneStringMap(desc.translatedLabels)
	if stored := fields[detectedLevelLabel]; stored != "" && desc.streamLabels[detectedLevelLabel] == "" {
		if c := canonicalLevel([]byte(stored)); c != "" {
			stored = c
		}
		metric[detectedLevelLabel] = stored
	}
	base := make(map[string]bool, len(metric))
	for name := range metric {
		base[name] = true
	}
	for name, v := range fields {
		key, ok := strings.CutPrefix(name, rootIdentityPrefix)
		if !ok || v == "" {
			continue
		}
		label := orderedJSONLabelName(key, true)
		if base[label] {
			label += extractedSuffix
		}
		if _, taken := metric[label]; taken {
			continue
		}
		metric[label] = v
	}
	return metric
}

// logfmtIdentityRowLabels is the Loki labels of one row the identity reads again (a row the screen or its group marks):
// the stream's labels, the row's detected_level (setBareParserMetricDetectedLevel), then the pairs of Loki's logfmt
// reader (templateExpressionParse), `__error__` included when the line names it.
func (n *rootNamer) logfmtIdentityRowLabels(entry map[string]interface{}, rowLevels *logRowLevels) map[string]string {
	return n.logfmtIdentityRowLabelsWith(logfmtIdentityStage, entry, rowLevels)
}

// logfmtIdentityRowLabelsWith is logfmtIdentityRowLabels with the query's logfmt stage, its flags read as Loki reads
// them (templateExpressionParse).
func (n *rootNamer) logfmtIdentityRowLabelsWith(stage *logqlpkg.ParserStage, entry map[string]interface{}, rowLevels *logRowLevels) map[string]string {
	return n.logfmtIdentityRowLabelsHinted(stage, nil, entry, rowLevels)
}

// logfmtIdentityRowLabelsHinted is logfmtIdentityRowLabelsWith under Loki's parser hints (nil for none): the labels
// the evaluator reads the row with (templateExpressionParse).
func (n *rootNamer) logfmtIdentityRowLabelsHinted(stage *logqlpkg.ParserStage, hints []string, entry map[string]interface{}, rowLevels *logRowLevels) map[string]string {
	msg, _ := entry["_msg"].(string)
	desc := n.p.logQueryStreamDescriptor(n.lt, asString(entry["_stream"]), asString(entry["level"]), n.streamLabelCache, n.streamDescriptorCache)
	labels := cloneStringMap(desc.translatedLabels)
	setBareParserMetricDetectedLevel(labels, entry, desc, rowLevels)
	templateExpressionParse(stage, msg, labels, map[string]bool{}, hints)
	return labels
}

// logfmtIdentityStage is the identity's parser: one bare `| logfmt`.
var logfmtIdentityStage = &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt}
