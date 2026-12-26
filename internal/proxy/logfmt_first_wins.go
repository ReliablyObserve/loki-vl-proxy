package proxy

import (
	"context"
	"net/http"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The one-read answer of a sum by labels over a bare `| logfmt` range function whose window holds lines that write a
// grouping label's key twice (lower.LogfmtAlikeKeyPattern) and no line Loki's reader and a text read give a different
// value (lower.LogfmtAlikeHardCandidates, the unterminated quotes): the handlers' stats read with the lowering's
// pipes that read such a line as Loki does (lower.FirstWinsPipes), one backend read in place of the identity route's
// listings.

// logfmtFirstWinsKey marks a request whose lowering reads a grouping label on a line that writes its key twice as
// Loki does (lower.Profile LogfmtFirstWins).
type logfmtFirstWinsKey struct{}

// withLogfmtFirstWins is r with the mark in its context.
func withLogfmtFirstWins(r *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), logfmtFirstWinsKey{}, true))
}

// logfmtFirstWins reports the mark.
func logfmtFirstWins(ctx context.Context) bool {
	on, _ := ctx.Value(logfmtFirstWinsKey{}).(bool)
	return on
}

// logfmtFirstWinsCacheKey keeps the translation of a marked request apart from the one every other request reads: the
// lowering's text reads a line that writes a grouping key twice as Loki does.
func logfmtFirstWinsCacheKey(ctx context.Context, key string) (string, bool) {
	if !logfmtFirstWins(ctx) {
		return key, false
	}
	return "\x00logfmt-first-wins\x00" + key, true
}

// logfmtFirstWinsFence keys an answer read with the mark apart from the same query's answer without it.
func logfmtFirstWinsFence(r *http.Request, logfmtWord bool) string {
	if r == nil || !logfmtWord || !logfmtFirstWins(r.Context()) {
		return ""
	}
	return ":lffw1"
}

// firstWinsReads reports whether the handlers' text of query under the mark holds the pipes of every grouping label
// (the lowering declines a construct it does not cover, and the string translator's text has none): the answer
// asked with the mark is then the first-wins one, never the plain text's.
func (p *Proxy) firstWinsReads(r *http.Request, query string, groups []string) bool {
	if !p.queryPlanLowering || len(groups) == 0 {
		return false
	}
	marked := withLogfmtFirstWins(r)
	text, err := p.translateQueryWithContext(marked.Context(), query)
	if err != nil {
		return false
	}
	for _, g := range groups {
		if _, ok := lower.FirstWinsPipes(g); !ok || !strings.Contains(text, "(?P<"+g+">") {
			return false
		}
	}
	return true
}
