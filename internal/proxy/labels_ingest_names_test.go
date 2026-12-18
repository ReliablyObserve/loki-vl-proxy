package proxy

import (
	"encoding/json"
	"os"
	"testing"
)

// TestSanitizeLabelNameMatchesRecordedLokiIngest holds SanitizeLabelName to the names a live Loki 3.7.10 answers
// structured metadata under (testdata/loki_ingest_label_names.json: one field per entry pushed to its push API, the
// name its log query answers): Loki renames every structured metadata name at ingest, and a name it refuses to store
// (the push fails) is answered as key_empty.
//
// conformance: semantics/stored-label-names-as-loki
func TestSanitizeLabelNameMatchesRecordedLokiIngest(t *testing.T) {
	raw, err := os.ReadFile("testdata/loki_ingest_label_names.json")
	if err != nil {
		t.Fatal(err)
	}
	var rec struct {
		Names []struct {
			Name       string `json:"name"`
			PushStatus int    `json:"push_status"`
			LokiName   string `json:"loki_name"`
		} `json:"names"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatal(err)
	}
	refused := 0
	for _, r := range rec.Names {
		want := r.LokiName
		if r.PushStatus != 204 {
			want, refused = "key_empty", refused+1
		}
		if got := SanitizeLabelName(r.Name); got != want {
			t.Errorf("SanitizeLabelName(%q) = %q, Loki stores it as %q (push %d)", r.Name, got, want, r.PushStatus)
		}
		if got := SanitizeLabelName(r.Name); isValidLabelName(r.Name) && got != r.Name {
			t.Errorf("fast path of %q answers %q", r.Name, got)
		}
	}
	if len(rec.Names) < 50 || refused == 0 {
		t.Fatalf("%d recorded names, %d refused: the recording must hold both", len(rec.Names), refused)
	}
}
