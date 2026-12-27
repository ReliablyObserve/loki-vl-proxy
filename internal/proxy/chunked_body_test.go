package proxy

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestChunkedBodyHoldsWhatWasWritten(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for _, total := range []int{0, 1, chunkedBodyFirst - 1, chunkedBodyFirst, chunkedBodyFirst + 1, 3 * chunkedBodyFirst, 10 << 20} {
		want := make([]byte, total)
		rng.Read(want)
		var b chunkedBody
		var ref bytes.Buffer
		for at := 0; at < total; {
			n := min(1+rng.Intn(300_000), total-at)
			b.add(want[at : at+n])
			ref.Write(want[at : at+n])
			at += n
			if b.Len() != at {
				t.Fatalf("len %d, want %d", b.Len(), at)
			}
		}
		if got := b.Bytes(); !bytes.Equal(got, want) || len(got) != total {
			t.Fatalf("total %d: bytes differ", total)
		}
		if got := b.Bytes(); !bytes.Equal(got, want) {
			t.Fatalf("total %d: second Bytes differs", total)
		}
		if total > 0 {
			b.add([]byte("tail"))
			if !bytes.Equal(b.Bytes(), append(append([]byte(nil), want...), "tail"...)) {
				t.Fatalf("total %d: add after Bytes lost data", total)
			}
		}
	}
}

// A body of n bytes is allocated about twice (the chunks, then the joined array), where a bytes.Buffer grown by
// doubling allocated about three times.
func TestChunkedBodyAllocationsStayBounded(t *testing.T) {
	if raceDetectorEnabled { // the detector drops pooled buffers at random and adds its own allocations
		t.Skip("allocation bounds are measured without the race detector")
	}
	piece := make([]byte, 32<<10)
	const total = 64 << 20
	got := allocatedBytes(func() {
		var b chunkedBody
		for b.Len() < total {
			b.add(piece)
		}
		_ = b.Bytes()
	})
	if limit := uint64(total) * 21 / 10; got > limit {
		t.Fatalf("allocated %d bytes for a %d byte body, want at most %d", got, total, limit)
	}
}
