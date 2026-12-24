package proxy

import (
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// patternPipeText is the text the proxy sends for a `| pattern` stage, from the typed lowering: the extract pipe
// with plain placeholders and the capture markers of translate.ExtractPatternStage, or the pattern's regexp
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
