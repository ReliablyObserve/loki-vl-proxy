package proxy

import (
	"iter"
	"strings"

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
	if e == nil || len(line) < 2 || line[0] != '{' {
		return false
	}
	if e.storedFieldsAreMetadata {
		// The operator declared every stored field beside the stream fields the row's structured metadata
		// (-structured-metadata-series-identity): the stored level is the record's own, with no other field beside it.
		return true
	}
	for name := range fields {
		if name == "" || name == "level" || name == detectedLevelLabel || isVLInternalField(name) || e.names.has(name) {
			continue
		}
		if _, onStream := stream[name]; onStream {
			continue
		}
		if !jsonLineHoldsField(line, name) {
			return true
		}
	}
	return false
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
	keys := jsonLineKeys(line)
	object, ok := keys["level"]
	if !ok || object || e == nil || e.names.has("level") || e.exposesJSONLine(keys) {
		return keys
	}
	if _, onStream := stream["level"]; onStream {
		return keys
	}
	if e.storesFieldsBesideLine(line, fields, stream) {
		delete(keys, "level")
	}
	return keys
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
