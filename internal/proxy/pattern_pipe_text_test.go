package proxy

import (
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// patternPipeText is the text the translator writes for a `| pattern` stage: the pattern's regexp in an
// extract_regexp pipe, with the capture markers of translate.ExtractPatternStage
// (semantics/pattern-empty-capture-label).
func patternPipeText(text string) string {
	pipes, _, ok := translate.ExtractPatternStage(text)
	if !ok {
		return ""
	}
	parts := make([]string, 0, len(pipes))
	for _, p := range pipes {
		parts = append(parts, p.String())
	}
	return strings.Join(parts, " ")
}
