package proxy

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// The replay sites that call writeReplayBody answered with setReplayContentType, the status (when set) and the body.
// The helper must give the same status, Content-Type, nosniff and body bytes for every code a buffered answer holds.
func TestWriteReplayBodyMatchesTheSeparateCalls(t *testing.T) {
	body := []byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`)
	for _, code := range []int{0, http.StatusOK, http.StatusNoContent, http.StatusBadRequest, http.StatusNotFound, http.StatusInternalServerError, http.StatusGatewayTimeout} {
		old := httptest.NewRecorder()
		old.Header().Set("Content-Type", "text/html") // a copied backend type is replaced in both
		setReplayContentType(old, code)
		if code != 0 {
			old.WriteHeader(code)
		}
		_, _ = old.Write(body)

		got := httptest.NewRecorder()
		got.Header().Set("Content-Type", "text/html")
		writeReplayBody(got, code, body)

		if got.Code != old.Code || got.Body.String() != old.Body.String() ||
			got.Header().Get("Content-Type") != old.Header().Get("Content-Type") ||
			got.Header().Get("X-Content-Type-Options") != old.Header().Get("X-Content-Type-Options") {
			t.Fatalf("code %d: got %d %q %q %q, want %d %q %q %q", code,
				got.Code, got.Header().Get("Content-Type"), got.Header().Get("X-Content-Type-Options"), got.Body.String(),
				old.Code, old.Header().Get("Content-Type"), old.Header().Get("X-Content-Type-Options"), old.Body.String())
		}
	}
}

// BenchmarkWriteReplayBody is the replay write against the three calls it replaces.
func BenchmarkWriteReplayBody(b *testing.B) {
	body := make([]byte, 4096)
	b.Run("helper", func(b *testing.B) {
		w := &discardResponseWriter{h: make(http.Header)}
		b.ReportAllocs()
		for b.Loop() {
			writeReplayBody(w, http.StatusOK, body)
		}
	})
	b.Run("separate", func(b *testing.B) {
		w := &discardResponseWriter{h: make(http.Header)}
		b.ReportAllocs()
		for b.Loop() {
			setReplayContentType(w, http.StatusOK)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		}
	})
}
