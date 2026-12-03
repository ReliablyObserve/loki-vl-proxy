package proxy

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// BenchmarkFoldStreamCaptureWrite writes a folded answer of 64 chunks of 256 KiB through the `without` fold capture,
// held (the handler reads it back) and streamed (it goes to the parent).
func BenchmarkFoldStreamCaptureWrite(b *testing.B) {
	chunk := make([]byte, answerStreamChunk)
	for i := range chunk {
		chunk[i] = 'x'
	}
	const chunks = 64
	b.Run("held", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(chunks * answerStreamChunk)
		for b.Loop() {
			c := &foldStreamCapture{buffered: &bufferedResponseWriter{header: make(http.Header)}, parent: httptest.NewRecorder()}
			for range chunks {
				if _, err := c.Write(chunk); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("streamed", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(chunks * answerStreamChunk)
		for b.Loop() {
			parent := &discardResponseWriter{h: make(http.Header)}
			c := &foldStreamCapture{buffered: &bufferedResponseWriter{header: make(http.Header)}, parent: parent}
			c.answerStreamed()
			// As the stream does before its first byte.
			parent.h.Set("Content-Type", "application/json")
			parent.h.Set("X-Content-Type-Options", "nosniff")
			for range chunks {
				if _, err := c.Write(chunk); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
