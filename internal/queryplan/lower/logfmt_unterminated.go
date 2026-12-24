package lower

import (
	"regexp"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// logfmtUnterminatedQuote is a quoted value that never closes: a quote right after `=`, then bytes up to the end of the
// line that hold no quote but an escaped one (a backslash and the byte after it, or a backslash that ends the line).
// Loki's logfmt reader ends the line's pairs at such a value; VictoriaLogs' unpack_logfmt reads the quoted value as far
// as the next space and extracts the keys after it. A quote right after `=` opens a value wherever it stands in the
// line, so a line whose unclosed quote starts later than a closed one is matched at the unclosed one. The classes hold
// no letter, so VictoriaLogs parses the term at no cost of its own.
const logfmtUnterminatedQuote = `(?s)="(?:[^"\\]|\\.)*\\?$`

// LogfmtUnterminatedQuoteCandidates is the filter of the lines whose quoted value never closes, the lines on which the
// two logfmt readers read the keys after the quote otherwise (a superset: a line that holds a stray quote after `=` in
// a position neither reader opens a value at is matched too, and read by the exact reader).
func LogfmtUnterminatedQuoteCandidates() logsql.FilterExpr {
	return logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: logfmtUnterminatedQuote}
}

// LogfmtRepeatedGroups screens for two keys that can become the same label.
// Quoted content can produce false positives, which use the exact reader.
func LogfmtRepeatedGroups(original logsql.FilterExpr, labels []string) logsql.FilterExpr {
	// Keep the generated backend filter bounded even for wide groupings.
	// Two assignments are necessary for two non-empty values. A broader
	// filter only makes more rows take the existing bounded reader.
	const maxPatternBytes = 4096
	size := 0
	var alternatives logsql.AnyOf
	for _, label := range labels {
		if label == "" {
			continue
		}
		size += 2*(len(label)+strings.Count(label, "_")*len("[^a-zA-Z0-9]")) + 64
		if size > maxPatternBytes {
			return logsql.AnyOf{logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: `(?s)=.*=`}, original}
		}
		key := strings.ReplaceAll(regexp.QuoteMeta(label), "_", "[^a-zA-Z0-9]")
		if len(label) > 1 && label[0] == '_' && label[1] >= '0' && label[1] <= '9' {
			key = "(?:[^a-zA-Z0-9])?" + strings.TrimPrefix(key, "[^a-zA-Z0-9]")
		}
		alternatives = append(alternatives, logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: `(?s)(?:^|[\x00- "])` + key + `=.*[\x00- "]` + key + "="})
	}
	if len(alternatives) == 0 {
		return original
	}
	return append(alternatives, original)
}

const LogfmtFirstCapture = "lvpFirstGroup"
const LogfmtFirstStream = "lvpFirstStream"

// LogfmtFirstGroupPipes removes stored fields before capturing into a private
// column. An unmatched row must survive as a group without a value.
func LogfmtFirstGroupPipes(label string) []logsql.Pipe {
	if label == "" || label[0] == '_' || label == "level" || label == "detected_level" || label == "service_name" || label == LogfmtFirstCapture || label == LogfmtFirstStream || !shortPlanText(label) {
		return nil
	}
	if !plainLabelName(label) || strings.ContainsAny(label, ".-") || label[0] >= '0' && label[0] <= '9' {
		return nil
	}
	key := strings.ReplaceAll(label, "_", "[._]")
	return []logsql.Pipe{
		logsql.PipeFields{Labels: []string{"_time", "_stream", "_msg"}},
		logsql.PipeCopy{Pairs: [][2]string{{"_stream", LogfmtFirstStream}}},
		logsql.PipeExtractRegexp{Pattern: "^" + key + "=(?P<" + LogfmtFirstCapture + ">[A-Za-z0-9_]+)(?: [A-Za-z0-9][A-Za-z0-9_.]*=[A-Za-z0-9_]+)*$"},
	}
}
