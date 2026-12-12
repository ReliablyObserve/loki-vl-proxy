package proxy

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// The evaluator's categorized tuples leave a category with no label out, as Loki and the native routes do: after a
// template that adds no label the third element is {"structuredMetadata":{…}}, never with "parsed":{} (the live tail
// against Loki 3.7.10 on the e2e stack showed Loki's frames without it); a label_format's label is in "parsed".
//
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplatePipelineCategorizedLeavesEmptyCategoriesOut(t *testing.T) {
	base := time.Unix(1767225600, 0).UnixNano()
	backend, _ := templateVolumeBackend(t, base, 20, nil)
	p := templateTestProxy(t, backend.URL, func(c *Config) { c.EmitStructuredMetadata = true })
	for _, c := range []struct{ query, want, absent string }{
		{`{app="web"} | line_format "{{ __line__ | upper }}" |= "LINE 7"`, `"LINE 7 NEEDLE",{"structuredMetadata":{"detected_level":"unknown"}}]`, `"parsed":{}`},
		{`{app="web"} | label_format x="{{ __line__ | trunc 4 }}" |= "line 7"`, `"parsed":{"x":"line"}`, `"parsed":{}`},
	} {
		form := templateVolumeForm(base, base+int64(time.Second))
		form.Set("query", c.query)
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+form.Encode(), nil)
		req.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
		w := httptest.NewRecorder()
		p.handleQueryRange(w, req)
		body := w.Body.String()
		if w.Code != http.StatusOK || !strings.Contains(body, c.want) || strings.Contains(body, c.absent) {
			t.Errorf("%s: %d, want %s and no %s: %.600s", c.query, w.Code, c.want, c.absent, body)
		}
	}
}
