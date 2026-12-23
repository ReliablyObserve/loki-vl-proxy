package syncerrors

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const source = `package proxy

const lokiErrInternal = "internal server error"

func (p *Proxy) writeError(w http.ResponseWriter, code int, msg string) {
	p.writeErrorCause(w, code, msg, nil)
}

func (p *Proxy) writeErr(w http.ResponseWriter, ctx context.Context, err error) int {
	return 0
}

func (p *Proxy) handle(w http.ResponseWriter, r *http.Request, err error) {
	p.writeError(w, http.StatusBadRequest, "invalid query")
	p.writeError(w, http.StatusInternalServerError, lokiErrInternal)
	p.writeError(w, http.StatusBadRequest, "parse error: "+err.Error())
	p.writeErrorShaped(w, status, fmt.Sprintf("limit %d", n), err, writeLokiHTTPError)
	p.writeErr(w, r.Context(), err)
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	writeBodylessError(w, http.StatusMethodNotAllowed)
}
`

func scanSource(t *testing.T, src string) map[string]any {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "internal/proxy"), 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"internal/proxy/a.go":      src,
		"internal/proxy/a_test.go": "package proxy\nfunc t() { p.writeError(w, 400, \"x\") }\n",
	}
	for p, text := range files {
		if err := os.WriteFile(filepath.Join(dir, p), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var out, errb bytes.Buffer
	if code := Run(dir, &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	data, err := os.ReadFile(filepath.Join(dir, "conformance/registry/generated/proxy/errors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func entries(doc map[string]any) []map[string]any {
	var out []map[string]any
	for _, e := range doc["entries"].([]any) {
		out = append(out, e.(map[string]any))
	}
	return out
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestEveryWriterIsFoundAndClassified(t *testing.T) {
	type site struct {
		writer string
		status any
		kind   string
		text   bool
	}
	want := []site{
		{"writeError", 400.0, "literal", false},
		{"writeError", 500.0, "literal", false}, // a string constant is text the proxy wrote
		{"writeError", 400.0, "dynamic", true},
		{"writeErrorShaped", nil, "dynamic", false},
		{"writeErr", nil, "layer", false},
		{"http.Error", 405.0, "literal", false},
		{"writeBodylessError", 405.0, "no_body", false},
	}
	got := entries(scanSource(t, source))
	if len(got) != len(want) {
		t.Fatalf("%d sites, want %d", len(got), len(want))
	}
	for i, w := range want {
		e := got[i]
		if e["writer"] != w.writer || e["status"] != w.status || e["kind"] != w.kind || e["error_text"] != w.text {
			t.Errorf("site %d: %v, want %+v", i, e, w)
		}
	}
	if got[1]["message"] != "internal server error" {
		t.Errorf("the constant's text is %v", got[1]["message"])
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestAWriterPassingItsParametersOnAndTestFilesAreNotSites(t *testing.T) {
	for _, e := range entries(scanSource(t, source)) {
		if e["writer"] == "writeErrorCause" || strings.Contains(e["where"].(string), "a_test.go") {
			t.Errorf("not a site: %v", e)
		}
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestASiteIsNamedByItsFunctionAndSurvivesLinesAddedAboveIt(t *testing.T) {
	before := entries(scanSource(t, source))
	after := entries(scanSource(t, strings.Replace(source, "package proxy\n", "package proxy\n\n// a comment\n// another\n", 1)))
	b1, _ := json.Marshal(before)
	b2, _ := json.Marshal(after)
	if string(b1) != string(b2) {
		t.Error("an edit above a site changed the file")
	}
	if before[0]["where"] != "internal/proxy/a.go handle" {
		t.Errorf("where: %v", before[0]["where"])
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestTheSummaryCountsEachKind(t *testing.T) {
	by := scanSource(t, source)["summary"].(map[string]any)["by_status"].(map[string]any)
	count := func(status, key string) float64 { return by[status].(map[string]any)[key].(float64) }
	if count("400", "literal_sites") != 1 || count("400", "dynamic_sites") != 1 || count("400", "error_text_sites") != 1 {
		t.Errorf("400: %v", by["400"])
	}
	if count("derived", "layer_sites") != 1 || count("derived", "dynamic_sites") != 1 || count("405", "no_body_sites") != 1 {
		t.Errorf("derived or 405: %v %v", by["derived"], by["405"])
	}
}
