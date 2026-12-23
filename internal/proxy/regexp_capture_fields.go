package proxy

import (
	"regexp"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

func regexpCaptureFields(query string) map[string]bool {
	return captureFieldsOf(query, false)
}

// captureFieldsOf is pipelineRegexpCaptureFields over a query's pipeline (none when it has no regexp or pattern
// stage, or does not parse); renamed follows a later rename (renamedCaptureFields).
func captureFieldsOf(query string, renamed bool) map[string]bool {
	if !regexpParserStageRE.MatchString(query) && !patternParserStageRE.MatchString(query) {
		return nil
	}
	lq, err := parseLogQLQuery(noFlowCtx, query)
	if err != nil {
		return nil
	}
	if renamed {
		return renamedCaptureFields(lq.Pipeline)
	}
	return pipelineRegexpCaptureFields(lq.Pipeline)
}

func pipelineRegexpCaptureFields(pipeline []logqlpkg.Stage) map[string]bool {
	var names map[string]bool
	add := func(name string) {
		if name == "" {
			return
		}
		if names == nil {
			names = make(map[string]bool)
		}
		names[name] = true
	}
	for _, stage := range pipeline {
		parser, ok := stage.(*logqlpkg.ParserStage)
		if !ok {
			continue
		}
		switch parser.Type {
		case logqlpkg.ParserRegexp:
			re, err := regexp.Compile(parser.Param)
			if err != nil {
				continue
			}
			for _, name := range re.SubexpNames() {
				add(name)
			}
		case logqlpkg.ParserPattern:
			// A pattern's placeholders come back as the fields of the regexp the stage is sent as.
			for _, name := range translate.PatternCaptureNames(parser.Param) {
				add(name)
			}
		}
	}
	return names
}

// Promote only named captures, keeping unrelated backend fields in metadata.
func promoteRegexpCaptureFields(names map[string]bool, sm, parsed map[string]string) map[string]string {
	for name := range names {
		if value, ok := sm[name]; ok {
			if parsed == nil {
				parsed = make(map[string]string)
			}
			parsed[name] = value
			delete(sm, name)
		}
	}
	return parsed
}

func mergeRegexpCaptureLabels(labels, parsed map[string]string, names map[string]bool) map[string]string {
	var result map[string]string
	for name := range names {
		value, ok := parsed[name]
		if !ok {
			continue
		}
		if result == nil {
			result = make(map[string]string, len(labels))
			for k, v := range labels {
				result[k] = v
			}
		}
		result[name] = value
	}
	if result != nil {
		return result
	}
	return labels
}

// renamedCaptureFields is pipelineRegexpCaptureFields with a later `label_format h=g` followed: the row holds the
// capture's value under h, as Loki's labels do, so the log route merges the renamed label (an empty one included)
// and not the source. pipelineRegexpCaptureFields itself stays the per-stage set pipelineLineFields and the exposure
// agree on.
func renamedCaptureFields(pipeline []logqlpkg.Stage) map[string]bool {
	names := pipelineRegexpCaptureFields(pipeline)
	if len(names) == 0 {
		return names
	}
	for _, stage := range pipeline {
		lf, ok := stage.(*logqlpkg.LabelFormatStage)
		if !ok {
			continue
		}
		for _, f := range lf.Formats {
			if f.Rename && names[f.Value] {
				delete(names, f.Value)
				names[f.Name] = true
			}
		}
	}
	return names
}

// queryRenamedCaptureFields is renamedCaptureFields over a query's pipeline (none when it does not parse).
func queryRenamedCaptureFields(query string) map[string]bool {
	return captureFieldsOf(query, true)
}
