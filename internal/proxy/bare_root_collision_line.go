package proxy

import (
	"strconv"
	"strings"
)

// rootCollisionLine is the line a series' parsed keys were read from, written so the raw evaluator's naming reads a
// key named like a stream label as it reads it on a stored line (lineFieldExposure.readsLineKey): Loki renames such a
// key name_extracted whatever its value, but a row with no line tells it from the stream label's own stored copy only
// by a value that differs, and a key holding the stream's value lost its name_extracted label. fields are the series'
// canonical fields (rootIdentityPrefix names the parsed keys), streamLabels the labels of its stream. The line holds
// the parsed keys that are a stream label's name, with a scalar value (the naming reads their names, no other key of
// the line, and never a value), as a json object, or as logfmt pairs after a logfmt stage alone; it is "" when none is
// (the naming then needs no line). A series that also holds the key name_extracted (both keys of a line name one
// label, which Loki gives to the first in line order, a difference the canonical value cannot decide) is named from
// the colliding key: the other is taken out of row, so the answer does not turn on the order of a map.
func (n *rootNamer) rootCollisionLine(fields, streamLabels map[string]string, row map[string]interface{}) string {
	logfmt := n.exposure != nil && n.exposure.logfmtAll && !n.exposure.jsonAll
	var b strings.Builder
	for name, value := range fields {
		key, ok := strings.CutPrefix(name, rootIdentityPrefix)
		if _, onStream := streamLabels[key]; !ok || value == "" || !onStream {
			continue
		}
		delete(row, key+extractedSuffix)
		switch {
		case logfmt && b.Len() > 0:
			b.WriteByte(' ')
		case !logfmt && b.Len() > 0:
			b.WriteByte(',')
		case !logfmt:
			b.WriteByte('{')
		}
		if logfmt {
			b.WriteString(key + "=1")
		} else {
			b.WriteString(strconv.Quote(key) + ":1")
		}
	}
	if b.Len() > 0 && !logfmt {
		b.WriteByte('}')
	}
	return b.String()
}
