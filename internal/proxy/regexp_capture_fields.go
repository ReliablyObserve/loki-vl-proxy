package proxy

import (
	"regexp"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

func regexpCaptureFields(query string) map[string]bool {
	if !regexpParserStageRE.MatchString(query) && !patternParserStageRE.MatchString(query) {
		return nil
	}
	lq, err := parseLogQLQuery(noFlowCtx, query)
	if err != nil {
		return nil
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
