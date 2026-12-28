package proxy

// chunkedBody collects a body written in pieces whose size is not known in advance. A bytes.Buffer doubles its one
// array as it grows, so a body of n bytes allocates about three times n on the way; this keeps the pieces in chunks that
// grow to a bound and are joined once, by Bytes, into one array of exactly the body's size.
type chunkedBody struct {
	chunks [][]byte
	n      int
}

const (
	chunkedBodyFirst = 64 << 10
	chunkedBodyMax   = 4 << 20
)

// Len is the bytes written.
func (b *chunkedBody) Len() int { return b.n }

// add appends p.
func (b *chunkedBody) add(p []byte) {
	written := len(p)
	for len(p) > 0 {
		last := len(b.chunks) - 1
		if last < 0 || len(b.chunks[last]) == cap(b.chunks[last]) {
			size := chunkedBodyFirst
			if last >= 0 {
				size = min(2*cap(b.chunks[last]), chunkedBodyMax)
			}
			b.chunks = append(b.chunks, make([]byte, 0, size))
			last++
		}
		room := cap(b.chunks[last]) - len(b.chunks[last])
		take := min(room, len(p))
		b.chunks[last] = append(b.chunks[last], p[:take]...)
		p = p[take:]
	}
	b.n += written
}

// Bytes joins the chunks into one array of Len bytes, which the body then is (a later Write adds to it).
func (b *chunkedBody) Bytes() []byte {
	switch len(b.chunks) {
	case 0:
		return nil
	case 1:
		return b.chunks[0]
	}
	joined := make([]byte, 0, b.n)
	for _, c := range b.chunks {
		joined = append(joined, c...)
	}
	b.chunks = [][]byte{joined}
	return joined
}
