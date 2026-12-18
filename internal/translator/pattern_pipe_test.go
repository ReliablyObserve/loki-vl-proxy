package translator

import (
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// patternPipe is the text the translator writes for a `| pattern` stage: the pattern's regexp in an extract_regexp
// pipe, with the capture markers of translate.ExtractPatternStage (semantics/pattern-empty-capture-label).
func patternPipe(text string) string {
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
