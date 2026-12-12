package proxy

import (
	"iter"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/grafana/jsonparser"
	fj "github.com/valyala/fastjson"
)

// storesFieldsBesideLine reports a row whose JSON line VictoriaLogs kept and
// which holds a stored field that is no key of that line: not an internal
// field, a stream field, the level fields or a name the query's stages write
// (e.names). VictoriaLogs does not parse a line it keeps, so such a row comes
// from a pipeline that stores a record's attributes beside the line; its stored
// level is the record's own structured metadata, which Loki shows when it is
// pushed beside the line (semantics/stored-level-hidden-beside-json-level-key).
// A row whose every stored field is a key of its line keeps the reading of
// hidesStoredLevel: the pipeline copied the level from the line, and Loki,
// holding only the line, shows no level label. A Loki with OTLP ingest of pod
// logs shows the stored level of rows that also store pod, node and resource
// attributes beside the line, as this rule does.
func (e *lineFieldExposure) storesFieldsBesideLine(line []byte, fields iter.Seq[string], stream map[string]string) bool {
	if decided, beside := e.besideLineDecided(line); decided {
		return beside
	}
	for name := range fields {
		if e.storedBesideLine(line, name, stream) {
			return true
		}
	}
	return false
}

// storesFieldsBesideLineFJ is storesFieldsBesideLine over a VictoriaLogs row
// object, reading its field names in place (no copy of a name).
func (e *lineFieldExposure) storesFieldsBesideLineFJ(line []byte, obj *fj.Object, stream map[string]string) bool {
	if decided, beside := e.besideLineDecided(line); decided {
		return beside
	}
	beside := false
	obj.Visit(func(key []byte, _ *fj.Value) {
		if !beside && e.storedBesideLine(line, string(key), stream) {
			beside = true
		}
	})
	return beside
}

// besideLineDecided settles storesFieldsBesideLine without reading the row's
// fields: no exposure or a line that is no JSON object stores nothing beside
// it, and the operator's declaration (-structured-metadata-series-identity)
// makes every stored field beside the stream fields the row's structured
// metadata.
func (e *lineFieldExposure) besideLineDecided(line []byte) (decided, beside bool) {
	if e == nil || len(line) < 2 || line[0] != '{' {
		return true, false
	}
	if e.storedFieldsAreMetadata {
		// The stored level is the record's own, with no other field beside it.
		return true, true
	}
	return false, false
}

// storedBesideLine reports a stored field name that is no key of the line:
// not internal, a stream field, the level fields, a name the query's stages
// write (e.names) or a reserved double-underscore name (the proxy's own
// scratch fields, such as the window phase of a range metric's read, and the
// parse error fields), which no record stores as its metadata.
func (e *lineFieldExposure) storedBesideLine(line []byte, name string, stream map[string]string) bool {
	if name == "" || name == "level" || name == detectedLevelLabel || strings.HasPrefix(name, "__") || isVLInternalField(name) || e.names.has(name) {
		return false
	}
	if _, onStream := stream[name]; onStream {
		return false
	}
	return !jsonLineHoldsField(line, name)
}

// filtersHiddenStoredLevel reports whether a label filter on level may drop a
// row (filtersLineFields) whose stored level the answer can hide
// (hidesStoredLineLevelFJ): no stage reads the line's level, so a row that
// VictoriaLogs matches by its stored level can be dropped. Only such a query
// reads refill pages up front (refillFirstPageLimit); any other label filter
// is decided by VictoriaLogs for almost every row, and its first read keeps
// the request's limit.
func (e *lineFieldExposure) filtersHiddenStoredLevel() bool {
	if e == nil || e.jsonAll || e.names.has("level") {
		return false
	}
	for _, f := range e.filters {
		if f.name == "level" && !f.matchesEmpty {
			return true
		}
	}
	return false
}

// hidesStoredLineLevelFJ reports a VictoriaLogs row whose stored level the
// answer hides because its line holds the level (hidesStoredLevel, or the
// placeholder line's rule) and the row stores no field beside the line
// (storesFieldsBesideLine). streamLabels are the row's stream labels, which
// hold no level. The converters (visibleStoredLevelFJ) and the label-filter
// refill (filterLineFieldPage) read this one rule, so a page keeps exactly the
// rows the answer keeps.
func (e *lineFieldExposure) hidesStoredLineLevelFJ(row *fj.Value, streamLabels map[string]string) bool {
	line := row.GetStringBytes(translate.StoredLineField)
	if len(line) == 0 {
		line = row.GetStringBytes("_msg")
	}
	if readsPlaceholderAsLine(e, line) {
		return e.hidesPlaceholderLevel()
	}
	if !e.hidesStoredLevel(line) {
		return false
	}
	obj, err := row.Object()
	return err != nil || !e.storesFieldsBesideLineFJ(line, obj, streamLabels)
}

// jsonLineHoldsField reports whether name is a top-level key of the JSON line,
// or a field VictoriaLogs flattens from one of its objects (a.b from {"a":{"b":..}}).
func jsonLineHoldsField(line []byte, name string) bool {
	if _, _, _, err := jsonparser.Get(line, name); err == nil {
		return true
	}
	if i := strings.IndexByte(name, '.'); i > 0 {
		_, _, _, err := jsonparser.Get(line, name[:i])
		return err == nil
	}
	return false
}

// rowLineKeys is jsonLineKeys of a row's line, without level when the row
// stores fields beside its line (storesFieldsBesideLine) and no stage reads
// the line's level: the stored level is then the record's structured
// metadata, and the classification (fieldCategory, hiddenBefore) treats it as
// such. A stream label level, or a stage that reads the line's level (a full
// | json, an extraction list naming it), keeps the key: that level is the
// line's, named level_extracted beside a stream label as Loki names it.
func (e *lineFieldExposure) rowLineKeys(line []byte, fields iter.Seq[string], stream map[string]string) map[string]bool {
	keys, check := e.lineKeysWithLevel(line, stream)
	if check && e.storesFieldsBesideLine(line, fields, stream) {
		delete(keys, "level")
	}
	return keys
}

// rowLineKeysFJ is rowLineKeys over a VictoriaLogs row object.
func (e *lineFieldExposure) rowLineKeysFJ(line []byte, obj *fj.Object, stream map[string]string) map[string]bool {
	keys, check := e.lineKeysWithLevel(line, stream)
	if check && e.storesFieldsBesideLineFJ(line, obj, stream) {
		delete(keys, "level")
	}
	return keys
}

// lineKeysWithLevel is jsonLineKeys of the line, and whether rowLineKeys
// reads the row's fields: the line holds a scalar level key that no stage
// reads and no stream label level exists.
func (e *lineFieldExposure) lineKeysWithLevel(line []byte, stream map[string]string) (map[string]bool, bool) {
	keys := jsonLineKeys(line)
	object, ok := keys["level"]
	if !ok || object || e == nil || e.names.has("level") || e.exposesJSONLine(keys) {
		return keys, false
	}
	_, onStream := stream["level"]
	return keys, !onStream
}

// fjFieldNames yields the field names of a VictoriaLogs row.
func fjFieldNames(row *fj.Value) iter.Seq[string] {
	obj, err := row.Object()
	if err != nil {
		return func(func(string) bool) {}
	}
	return fjObjectFieldNames(obj)
}

// fjObjectFieldNames yields the field names of a VictoriaLogs row object.
func fjObjectFieldNames(obj *fj.Object) iter.Seq[string] {
	return func(yield func(string) bool) {
		stop := false
		obj.Visit(func(key []byte, _ *fj.Value) {
			if !stop && !yield(string(key)) {
				stop = true
			}
		})
	}
}
