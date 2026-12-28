package proxy

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"sync"

	"github.com/grafana/jsonparser"
	fj "github.com/valyala/fastjson"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// jsonLineErrorKind is how a log query's `| json` stage marks a line it cannot parse, read from the query's parsed
// pipeline (logParseErrorLabels): VictoriaLogs' unpack_json marks nothing, so the proxy sets the labels Loki's
// parser sets on the line it answers.
type jsonLineErrorKind uint8

const (
	// jsonLineErrorNone: the query sets no parse error label the proxy can tell from the line.
	jsonLineErrorNone jsonLineErrorKind = iota
	// jsonLineErrorFull: `| json` reads every member; a line it fails on gets __error__=JSONParserErr and
	// __error_details__, jsonparser's message.
	jsonLineErrorFull
	// jsonLineErrorExpressions: `| json a, b="c"` reads the listed members; a line that does not open like a JSON
	// value gets __error__=JSONParserErr with no details, and a member it fails to read gets the error with
	// jsonparser's message.
	jsonLineErrorExpressions
)

// jsonLineErrors is the parse error marking of a log query (logParseErrorLabels).
type jsonLineErrors struct {
	kind jsonLineErrorKind
	// paths are the key paths of an extraction list, in the written order (jsonLineErrorExpressions).
	paths [][]string
	// errorDroppedAlone is set when a later `| drop` removes __error__ and not __error_details__: Loki then drops the
	// details as well on a line `| json` failed on before it read a label (recorded answers).
	errorDroppedAlone bool
}

// jsonLineMaxDepth bounds the walk into nested objects. Loki's parser walks every nested object (an error 70
// objects deep is recorded), so the bound is far above any line a log answer holds; it only keeps a hostile line's
// recursion small.
const jsonLineMaxDepth = 4096

// logParseErrorLabels is the parse error marking of a log query's pipeline: a single `| json` stage that reads the
// stored line (no line_format, decolorize or unpack before it) in a pipeline with no stage that reads or writes an
// error label by name (a label filter, a label_format, a drop or keep condition other than
// `__error__="JSONParserErr"`) and no later stage that sets an error of its own (a strict logfmt, an unpack). Any
// other pipeline keeps the answer it had (no marking). Drop and keep stages apply to the labels after they are set,
// as Loki applies them.
func logParseErrorLabels(pipeline []logqlpkg.Stage) jsonLineErrors {
	var w jsonLineErrorWalk
	for _, stage := range pipeline {
		if !w.stage(stage) {
			return jsonLineErrors{}
		}
	}
	if w.out.kind == jsonLineErrorNone {
		return jsonLineErrors{}
	}
	w.out.errorDroppedAlone = w.out.errorDroppedAlone && !w.detailsDropped
	return w.out
}

// jsonLineErrorWalk reads a pipeline's stages in order for logParseErrorLabels.
type jsonLineErrorWalk struct {
	out                           jsonLineErrors
	lineRewritten, detailsDropped bool
}

// stage reads one stage; false means the pipeline gets no marking.
func (w *jsonLineErrorWalk) stage(stage logqlpkg.Stage) bool {
	switch s := stage.(type) {
	case *logqlpkg.ParserStage:
		return w.parser(s)
	case *logqlpkg.LineFormatStage, *logqlpkg.DecolorizeStage:
		w.lineRewritten = w.lineRewritten || w.out.kind == jsonLineErrorNone
	case *logqlpkg.LabelFilterStage:
		return s.Expr != nil && !labelFilterNamesError(s.Expr)
	case *logqlpkg.LabelFormatStage:
		return !slices.ContainsFunc(s.Formats, func(f logqlpkg.LabelFormat) bool {
			return isErrorLabelName(f.Name) || (f.Rename && isErrorLabelName(f.Value)) || !f.Rename && strings.Contains(f.Value, "__error")
		})
	case *logqlpkg.DropStage:
		return w.drop(s)
	case *logqlpkg.KeepStage:
		return !slices.ContainsFunc(s.Matchers, matcherNamesError)
	}
	return true
}

func (w *jsonLineErrorWalk) parser(s *logqlpkg.ParserStage) bool {
	switch {
	case s.Type == logqlpkg.ParserJSON:
		if w.out.kind != jsonLineErrorNone || w.lineRewritten {
			return false
		}
		w.out.kind = jsonLineErrorFull
		if len(s.Fields) > 0 {
			w.out.kind = jsonLineErrorExpressions
			for _, f := range s.Fields {
				path := lower.JSONExpressionPath(f.Expression)
				if len(path) == 0 {
					return false
				}
				w.out.paths = append(w.out.paths, path)
			}
		}
	case s.Type == logqlpkg.ParserUnpack:
		if w.out.kind != jsonLineErrorNone {
			return false
		}
		w.lineRewritten = true
	case s.Type == logqlpkg.ParserLogfmt && s.Strict:
		return w.out.kind == jsonLineErrorNone
	}
	return true
}

func (w *jsonLineErrorWalk) drop(s *logqlpkg.DropStage) bool {
	if w.out.kind == jsonLineErrorNone {
		// The proxy applies a drop to the entry's labels whatever its place: one before the parser that names an
		// error label would remove the labels set here.
		return !slices.ContainsFunc(s.Labels, isErrorLabelName) && !slices.ContainsFunc(s.Matchers, matcherNamesError)
	}
	for _, name := range s.Labels {
		w.out.errorDroppedAlone = w.out.errorDroppedAlone || name == "__error__"
		w.detailsDropped = w.detailsDropped || name == "__error_details__"
	}
	for _, m := range s.Matchers {
		switch {
		case m.Name == "__error__" && m.Op == "=" && m.Value == "JSONParserErr":
			w.out.errorDroppedAlone = true
		case m.Name == "__error__" && m.Op == "=":
			// Drops no error this stage sets.
		case isErrorLabelName(m.Name):
			// A drop by the details' text, or of the error by a pattern: not read from the line here.
			return false
		}
	}
	return true
}

func matcherNamesError(m logqlpkg.DropMatcher) bool { return isErrorLabelName(m.Name) }

// logQueryJSONLineErrors is logParseErrorLabels of a log query's text, no marking when it does not parse.
func logQueryJSONLineErrors(query string) jsonLineErrors {
	lq, err := parsedLogQuery(query)
	if err != nil {
		return jsonLineErrors{}
	}
	return logParseErrorLabels(lq.Pipeline)
}

func isErrorLabelName(name string) bool {
	return name == "__error__" || name == "__error_details__"
}

func labelFilterNamesError(e *logqlpkg.LabelFilterExpr) bool {
	if e == nil {
		return false
	}
	if e.IsLeaf() {
		return isErrorLabelName(e.Name)
	}
	return labelFilterNamesError(e.Left) || labelFilterNamesError(e.Right)
}

// jsonLineBufPool holds the byte copies of lines jsonLineError and jsonExpressionLineError read, so reading a row
// allocates nothing.
var jsonLineBufPool = sync.Pool{New: func() any { b := make([]byte, 0, 512); return &b }}

// putJSONLineBuf returns a line copy's buffer to the pool, unless a long line grew it past 64 KiB.
func putJSONLineBuf(bp *[]byte, data []byte) {
	if cap(data) <= 64<<10 {
		*bp = data
		jsonLineBufPool.Put(bp)
	}
}

// jsonLineError is the error Loki's `| json` stage sets on a line, nil when it sets none: reading the line's members
// as one object, and the members of every nested object, fails where jsonparser fails (recorded answers:
// testdata/json_line_errors_loki.json). read reports whether a label was read before the error: a string, number
// or boolean member with a name (a key that is not blank, as orderedJSONLabelName names it, or any key of a nested
// object, which takes its parent's name).
func jsonLineError(line string) (read bool, err error) {
	bp := jsonLineBufPool.Get().(*[]byte)
	data := append((*bp)[:0], line...)
	var walk func(data []byte, depth int) error
	walk = func(data []byte, depth int) error {
		return jsonparser.ObjectEach(data, func(key, value []byte, kind jsonparser.ValueType, _ int) error {
			switch {
			case kind == jsonparser.Object && depth < jsonLineMaxDepth:
				return walk(value, depth+1)
			case !read && orderedJSONScalarType(kind) && (depth > 0 || len(bytes.TrimSpace(key)) > 0):
				read = true
			}
			return nil
		})
	}
	err = walk(data, 0)
	putJSONLineBuf(bp, data)
	return read, err
}

// errJSONExpressionLine marks a line an extraction list does not read as JSON: Loki sets no details for it.
var errJSONExpressionLine = errors.New("")

// jsonExpressionLineError is the error Loki's `| json a, b="c"` sets on a line, nil when it sets none: a line that
// is not empty and does not open with a brace, a bracket or a quote fails with no details (errJSONExpressionLine),
// any other fails where reading a listed member fails, in the written order.
func jsonExpressionLineError(line string, paths [][]string) error {
	if line == "" {
		return nil
	}
	if c := line[0]; c != '{' && c != '[' && c != '"' {
		return errJSONExpressionLine
	}
	bp := jsonLineBufPool.Get().(*[]byte)
	data := append((*bp)[:0], line...)
	var err error
	for _, path := range paths {
		if _, _, _, e := jsonparser.Get(data, path...); e != nil && !errors.Is(e, jsonparser.KeyPathNotFoundError) {
			err = e
			break
		}
	}
	putJSONLineBuf(bp, data)
	return err
}

// setJSONLineErrorLabels sets the parse error labels of m for the line on parsed (on buf, cleared, when parsed is
// nil) and returns the map that holds them.
func setJSONLineErrorLabels(m jsonLineErrors, line string, parsed, buf map[string]string) map[string]string {
	var err error
	keepDetails := true
	switch m.kind {
	case jsonLineErrorFull:
		var read bool
		read, err = jsonLineError(line)
		keepDetails = read || !m.errorDroppedAlone
	case jsonLineErrorExpressions:
		err = jsonExpressionLineError(line, m.paths)
	}
	if err == nil {
		return parsed
	}
	if parsed == nil {
		parsed = buf
	}
	parsed["__error__"] = "JSONParserErr"
	if details := err.Error(); details != "" && keepDetails {
		parsed["__error_details__"] = details
	}
	return parsed
}

// jsonParserLine is the line a log query's `| json` stage read for a row: the stored line VictoriaLogs copied aside
// when a later line_format rewrote _msg (translate.StoredLineField), else the stored _msg. ok is false for a row
// VictoriaLogs unpacked at ingest (no stored line, fields to rebuild one from): that row was a JSON object it read,
// which Loki's parser read too, and the rebuilt line is not the line Loki saw. A row with neither is an empty line
// (msg, the line the proxy answers, empty), which Loki's parser rejects.
func (p *Proxy) jsonParserLine(row *fj.Value, msg string) (string, bool) {
	return p.jsonParserLineOf(string(row.GetStringBytes(translate.StoredLineField)), row.GetStringBytes("_msg"), msg)
}

// jsonParserLineOfEntry is jsonParserLine of a decoded row (the streamed log path).
func (p *Proxy) jsonParserLineOfEntry(entry map[string]interface{}, msg string) (string, bool) {
	stored, _ := entry[translate.StoredLineField].(string)
	raw, _ := entry["_msg"].(string)
	return p.jsonParserLineOf(stored, []byte(raw), msg)
}

func (p *Proxy) jsonParserLineOf(stored string, raw []byte, msg string) (string, bool) {
	if stored != "" {
		return stored, true
	}
	if !isVLMissingMsgBytes(raw, p.defaultMsgValue()) {
		return string(raw), true
	}
	return msg, msg == ""
}
