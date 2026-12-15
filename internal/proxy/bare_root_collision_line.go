package proxy

import (
	stdjson "encoding/json"
	"sort"
	"strconv"
	"strings"
)

// rootCollisionLine is the line a series' parsed keys were read from, written so the raw evaluator's naming reads a
// key named like a stream label as it reads it on a stored line (lineFieldExposure.readsLineKey): Loki renames such a
// key name_extracted whatever its value, but a row with no line tells it from the stream label's own stored copy only
// by a value that differs, and a key holding the stream's value lost its name_extracted label. fields are the series'
// canonical fields (rootIdentityPrefix names the parsed keys), streamLabels the labels of its stream. The line is ""
// when no parsed key is a stream label's name (the naming then needs none), else the parsed keys as a json object, or
// as logfmt pairs after a logfmt stage alone. A series that also holds the key name_extracted (both keys of a line
// name one label, which Loki gives to the first in line order, a difference the canonical value cannot decide) is
// named from the colliding key: the other is taken out of row, so the answer does not turn on the order of a map.
func (n *rootNamer) rootCollisionLine(fields, streamLabels map[string]string, row map[string]interface{}) string {
	var keys []string
	collides := false
	for name, value := range fields {
		if key, ok := strings.CutPrefix(name, rootIdentityPrefix); ok && value != "" {
			keys = append(keys, key)
			_, onStream := streamLabels[key]
			collides = collides || onStream
		}
	}
	if !collides {
		return ""
	}
	sort.Strings(keys)
	for _, key := range keys {
		if _, onStream := streamLabels[key]; onStream {
			delete(row, key+extractedSuffix)
		}
	}
	if e := n.exposure; e != nil && e.logfmtAll && !e.jsonAll {
		var b strings.Builder
		for i, key := range keys {
			if i > 0 {
				b.WriteByte(' ')
			}
			b.WriteString(key + "=" + strconv.Quote(fields[rootIdentityPrefix+key]))
		}
		return b.String()
	}
	line := make(map[string]string, len(keys))
	for _, key := range keys {
		line[key] = fields[rootIdentityPrefix+key]
	}
	b, _ := stdjson.Marshal(line)
	return string(b)
}
