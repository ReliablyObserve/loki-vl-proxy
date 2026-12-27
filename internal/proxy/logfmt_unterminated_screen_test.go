package proxy

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

const logfmtUnterminatedVLRecordingPath = "testdata/logfmt-unterminated-screen-vl.json.gz"

// logfmtUnterminatedLines is the hostile line table of the unterminated-quote screen: the identity route's table (empty
// values, repeated keys, control bytes, escapes, quotes in every place), and lines written from plain pairs with an
// unclosed quoted value inserted at a place of its own.
func logfmtUnterminatedLines() []string {
	var lines []string
	for _, row := range logfmtIdentityTable() {
		lines = append(lines, row.line)
	}
	r := rand.New(rand.NewSource(29))
	keys := []string{"level", "path", "msg", "a", "b", "k", "x_y"}
	plain := []string{"v", "/p/q", "200", "", `"x y"`, `"a=b c=d"`, `"say \"hi\" =x"`, `"café A"`, `"\\"`, `"tab\there"`, `""`, "1.5"}
	open := []string{`"unterminated`, `"x y z`, `"a=b c=d`, `"trail\`, `"esc \" still open`, `"two \\\" open`, `"`, `"{"a":1}`, `"eé`, `"x"y"z`}
	for len(lines) < 7000 {
		var b strings.Builder
		n := 1 + r.Intn(5)
		at := -1
		if r.Intn(3) > 0 {
			at = r.Intn(n)
		}
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteString([]string{" ", " ", " ", "  "}[r.Intn(4)])
			}
			k := keys[r.Intn(len(keys))]
			if i == at {
				b.WriteString(k + "=" + open[r.Intn(len(open))])
				continue
			}
			b.WriteString(k + "=" + plain[r.Intn(len(plain))])
		}
		lines = append(lines, b.String())
	}
	return lines
}

// logfmtUnterminatedRead is what a reader makes of a line, over the names a sum by can group by (letters, digits,
// underscore): label -> value, a label with no value left out (a label of no value is an absent one in a series).
type logfmtUnterminatedRead map[string]string

var (
	groupableName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

func (a logfmtUnterminatedRead) differs(b logfmtUnterminatedRead) bool {
	return fmt.Sprint(a) != fmt.Sprint(b) // fmt prints a map in key order
}

// logfmtOtherOpenClass names the open class of another difference a line holds (a repeated key, a quote in a bare
// value or after a closed one, a control byte, `=` inside a bare value, a token that opens with a quote, a byte that is
// not text, a key that is not a name or names a stream label), or "" for a line that holds none of them. Their cases
// stay open beside the unterminated quote's. The line is read left to right as the two readers read it up to a quoted
// value that never closes; that value and what follows are the screen's.
func logfmtOtherOpenClass(line string) string {
	switch {
	case !utf8.ValidString(line) || strings.ContainsRune(line, '\uFFFD'):
		return "bytes_not_text"
	case strings.ContainsAny(line, "\x00\x01\x02\x03\x04\x05\x06\x07\x08\t\n\v\f\r\x0e\x0f\x7f"):
		return "control_byte"
	case strings.HasPrefix(strings.TrimSpace(line), "{"):
		return "braced_line"
	case strings.Contains(line, "'"):
		return "apostrophe"
	}
	seen := map[string]bool{}
	for i := 0; i < len(line); {
		if line[i] == ' ' {
			i++
			continue
		}
		start := i
		for i < len(line) && line[i] != ' ' && line[i] != '=' {
			i++
		}
		key := line[start:i]
		switch {
		case key == "":
			return "empty_key"
		case strings.Contains(key, `"`):
			return "quoted_key"
		case !groupableName.MatchString(key):
			return "key_not_a_name"
		case key == "app" || key == "i" || key == "service_name" || key == "detected_level":
			return "stream_name_key"
		case seen[key]:
			return "repeated_key"
		}
		if i >= len(line) || line[i] != '=' {
			continue // a bare key: a valued one after it is read alike by both readers
		}
		seen[key] = true
		i++
		if i < len(line) && line[i] == '"' {
			j, closed := i+1, false
			for j < len(line) {
				if line[j] == '\\' {
					j += 2
					continue
				}
				if line[j] == '"' {
					closed = true
					break
				}
				j++
			}
			if !closed {
				return "" // the unterminated quote: the screen's
			}
			i = j + 1
			if i < len(line) && line[i] != ' ' {
				return "junk_after_quote"
			}
			continue
		}
		start = i
		for i < len(line) && line[i] != ' ' {
			i++
		}
		switch value := line[start:i]; {
		case strings.Contains(value, `"`):
			return "quote_in_bare_value"
		case strings.Contains(value, "="):
			return "bare_equals"
		}
	}
	return ""
}

// logfmtOtherClassCases names the open registry case that holds each other class of difference: the case file exists
// and is open, so a class this screen does not catch is a counted open item, never a silent one.
var logfmtOtherClassCases = map[string]string{
	"repeated_key":        "semantics/logfmt-duplicate-key-first-wins",
	"bytes_not_text":      "semantics/logfmt-malformed-lines",
	"control_byte":        "semantics/logfmt-malformed-lines",
	"braced_line":         "semantics/logfmt-malformed-lines",
	"apostrophe":          "semantics/logfmt-malformed-lines",
	"empty_key":           "semantics/logfmt-malformed-lines",
	"quoted_key":          "semantics/logfmt-malformed-lines",
	"key_not_a_name":      "semantics/logfmt-malformed-lines",
	"stream_name_key":     "semantics/logfmt-malformed-lines",
	"junk_after_quote":    "semantics/logfmt-malformed-lines",
	"quote_in_bare_value": "semantics/logfmt-malformed-lines",
	"bare_equals":         "semantics/logfmt-malformed-lines",
}

// openCaseFile reports whether the registry case id exists with a gap that is open.
func openCaseFile(t *testing.T, id string) bool {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "..", "conformance", "registry", "cases", id+".yaml"))
	if err != nil {
		t.Fatalf("case %s: %v", id, err)
	}
	_, gap, found := strings.Cut(string(body), "\ngap:\n")
	if !found {
		t.Fatalf("case %s has no gap", id)
	}
	for _, line := range strings.Split(gap, "\n") {
		if strings.HasPrefix(line, "  status:") {
			return strings.TrimSpace(strings.TrimPrefix(line, "  status:")) == "open"
		}
	}
	return false
}

// TestLogfmtUnterminatedQuoteScreenCoversEveryDifference holds the unterminated-quote candidates
// (lower.LogfmtUnterminatedQuoteCandidates) to the two readers over a hostile line table: Loki's `| logfmt` (recorded
// with the pipeline oracle) and VictoriaLogs' unpack_logfmt (test/oracle/vl serve, v1.49 and v1.56). Every line on
// which they give a different label over a name a sum by can group by (an empty value is an absent label), and that
// holds none of the other classes (logfmtOtherOpenClass, each held by an open registry case: logfmtOtherClassCases), is
// a line the candidates match: a window the filter finds no line in is read alike by both readers over those names
// and over the classes the filter does not name only as those cases say. The candidates are the filter as
// VictoriaLogs evaluates it, not a Go reading of the regexp.
//
// conformance: semantics/logfmt-unterminated-quote-ends-line
func TestLogfmtUnterminatedQuoteScreenCoversEveryDifference(t *testing.T) {
	live := os.Getenv("LVP_RUN_ORACLES") == "1"
	var recorded logfmtVLRecording
	if !live {
		recorded = readLogfmtUnterminatedRecording(t)
	} else if os.Getenv("LVP_RECORD_VL_ORACLE") == "1" {
		recorded = logfmtVLRecording{}
		t.Cleanup(func() { writeLogfmtUnterminatedRecording(t, recorded) })
	}
	lines := logfmtUnterminatedLines()
	cases := make([]oraclerun.ProcessCase, len(lines))
	for i, line := range lines {
		cases[i] = oraclerun.ProcessCase{ID: strconv.Itoa(i), Query: `{app="e"} | logfmt`, Labels: map[string]string{"app": "e", "i": strconv.Itoa(i)}, Line: line}
	}
	answers := lokiProcessAnswers(t, "logfmt_unterminated_screen", cases)
	at := time.Unix(1700000400, 0).UTC()
	var store oraclerun.ServeDataSet
	for i, line := range lines {
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: at.UnixNano() + int64(i), Stream: [][2]string{{"app", "e"}, {"i", strconv.Itoa(i)}}, Fields: [][2]string{{"_msg", line}}})
	}
	const prefix = "p_"
	unpack := `* | copy i as __n | unpack_logfmt from _msg result_prefix "` + prefix + `"`
	candidates := logfmtIdentityLineText(logsql.AllOf{logsql.Wildcard{}, lower.LogfmtUnterminatedQuoteCandidates()}, logsql.PipeFields{Labels: []string{"i"}})
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			var backend *oraclerun.VLServer
			if live {
				var err error
				backend, err = oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{store})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(backend.Stop)
			}
			form := func(q string) url.Values {
				return url.Values{"query": {q}, "start": {at.Add(-time.Minute).Format(time.RFC3339)}, "end": {at.Add(time.Minute).Format(time.RFC3339)}}
			}
			vl := make([]logfmtUnterminatedRead, len(lines))
			for _, text := range strings.Split(strings.TrimSpace(string(logfmtVLAnswer(t, backend, recorded, version.name, "unpack", unpack, form(unpack)))), "\n") {
				var row map[string]string
				if err := json.Unmarshal([]byte(text), &row); err != nil {
					t.Fatal(err)
				}
				i, err := strconv.Atoi(row["__n"])
				if err != nil {
					t.Fatalf("row %s: %v", text, err)
				}
				read := logfmtUnterminatedRead{}
				for name, value := range row {
					if label, ok := strings.CutPrefix(name, prefix); ok && value != "" && groupableName.MatchString(label) {
						read[label] = value
					}
				}
				vl[i] = read
			}
			matched := map[int]bool{}
			for _, text := range strings.Split(strings.TrimSpace(string(logfmtVLAnswer(t, backend, recorded, version.name, "candidates", candidates, form(candidates)))), "\n") {
				if text == "" {
					continue
				}
				var row map[string]string
				if err := json.Unmarshal([]byte(text), &row); err != nil {
					t.Fatal(err)
				}
				i, err := strconv.Atoi(row["i"])
				if err != nil {
					t.Fatal(err)
				}
				matched[i] = true
			}
			var missed []string
			differing, covered, alike, falsePositives := 0, 0, 0, 0
			others := map[string]int{}
			for i, line := range lines {
				loki := logfmtUnterminatedRead{}
				for name, value := range answers[i].Labels {
					if name == "app" || name == "i" || name == "service_name" || value == "" || !groupableName.MatchString(name) {
						continue
					}
					loki[name] = value
				}
				if !vl[i].differs(loki) {
					if matched[i] {
						falsePositives++
					}
					continue
				}
				differing++
				switch class := logfmtOtherOpenClass(line); {
				case matched[i]:
					covered++
				case class == "repeated_key" && alikeScreenMatches(line):
					// the grouping label's key written twice: the alike-key screen's lines (logfmt_alike_split.go), asked
					// beside this one for a sum by that label
					alike++
				case class != "":
					others[class]++
				default:
					missed = append(missed, fmt.Sprintf("line %q: VictoriaLogs %v, Loki %v", line, vl[i], loki))
				}
			}
			for class := range others {
				if id, ok := logfmtOtherClassCases[class]; !ok || !openCaseFile(t, id) {
					t.Errorf("class %q of a differing line has no open registry case (%q)", class, id)
				}
			}
			sort.Strings(missed)
			for i, m := range missed {
				if i == 40 {
					break
				}
				t.Error(m)
			}
			if len(missed) > 0 {
				t.Fatalf("%d of %d differing lines are neither matched by the candidates nor of another open class", len(missed), differing)
			}
			if covered < 500 {
				t.Fatalf("%d covered differences: the table no longer holds unterminated quotes", covered)
			}
			t.Logf("%s: %d lines, %d differ: %d matched by the candidates, %d by the alike-key screen, others of an open class %v; %d matched lines are read alike", version.name, len(lines), differing, covered, alike, others, falsePositives)
		})
	}
}

func readLogfmtUnterminatedRecording(t *testing.T) logfmtVLRecording {
	t.Helper()
	f, err := os.Open(logfmtUnterminatedVLRecordingPath)
	if err != nil {
		t.Fatalf("%s: %v: LVP_RUN_ORACLES=1 LVP_RECORD_VL_ORACLE=1 records it", logfmtUnterminatedVLRecordingPath, err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var rec logfmtVLRecording
	if err := json.NewDecoder(zr).Decode(&rec); err != nil {
		t.Fatal(err)
	}
	return rec
}

func writeLogfmtUnterminatedRecording(t *testing.T, rec logfmtVLRecording) {
	t.Helper()
	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	zw.ModTime = time.Time{}
	enc := json.NewEncoder(zw)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(rec); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(logfmtUnterminatedVLRecordingPath, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// writtenKeys are the keys a logfmt line writes: the name at the start of each space-separated token, before its `=`
// or bare.
func writtenKeys(line string) []string {
	var keys []string
	for _, tok := range strings.Fields(line) {
		name, _, _ := strings.Cut(tok, "=")
		if name != "" && groupableName.MatchString(name) {
			keys = append(keys, name)
		}
	}
	return keys
}

// alikeScreenMatches reports whether the alike-key screen (lower.LogfmtAlikeKeyPattern) of every key line writes twice
// matches line: the line's repeated key is the screen's, whatever else of the line is another open class's.
func alikeScreenMatches(line string) bool {
	seen := map[string]int{}
	for _, name := range writtenKeys(line) {
		seen[name]++
	}
	repeated := 0
	for name, n := range seen {
		if n < 2 {
			continue
		}
		repeated++
		pattern, ok := lower.LogfmtAlikeKeyPattern([]string{name})
		if !ok || !regexp.MustCompile(pattern).MatchString(line) {
			return false
		}
	}
	return repeated > 0
}
