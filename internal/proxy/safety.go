package proxy

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
)

var errBodyTooLarge = errors.New("body exceeds configured limit")

// backendBodyTooLargeError is a backend response above the bytes the proxy
// buffers for it: HTTP 502 naming the flag, never a truncated body. It matches
// errBodyTooLarge, so the paths that already degrade on that sentinel keep
// doing so.
type backendBodyTooLargeError struct {
	limit int64
}

func (e *backendBodyTooLargeError) Error() string {
	return fmt.Sprintf("backend response exceeds %d bytes; narrow the query or increase -backend-max-buffered-response-bytes", e.limit)
}

func (e *backendBodyTooLargeError) Is(target error) bool { return target == errBodyTooLarge }

// readBackendBody reads a backend response body up to limit bytes; a longer
// body fails with a backendBodyTooLargeError instead of a truncated read.
func readBackendBody(r io.Reader, limit int64) ([]byte, error) {
	body, err := readBodyLimited(r, limit)
	if errors.Is(err, errBodyTooLarge) {
		return nil, newBackendBodyTooLarge(limit)
	}
	return body, err
}

// readBufferedBackendBody reads a backend response the proxy buffers whole,
// bounded by -backend-max-buffered-response-bytes.
func (p *Proxy) readBufferedBackendBody(r io.Reader) ([]byte, error) {
	return readBackendBody(r, int64(p.limits().BufferedBackendBodyBytes))
}

// memoryBody is a response body the proxy rewrote and holds in memory (unwrapStripResponse, levelWitnessResponse):
// the next reader of the response takes its bytes as they are (takeMemoryBody) instead of copying them into a buffer
// of its own. A stats answer passes two rewrites and the bucket read; on a day of a series per line (fifty answers of
// about 13 MB) each copy was an allocation the size of the answer.
type memoryBody struct {
	bytes.Reader
	b []byte
}

func (*memoryBody) Close() error { return nil }

// newMemoryBody is a response body of b, which the response then owns.
func newMemoryBody(b []byte) io.ReadCloser {
	m := &memoryBody{b: b}
	m.Reset(b)
	return m
}

// takeMemoryBody returns the bytes of r when r is a memoryBody nothing has read yet, and empties it: the caller owns
// the bytes, as it owns a buffer it reads the body into.
func takeMemoryBody(r io.Reader) ([]byte, bool) {
	m, ok := r.(*memoryBody)
	if !ok || m.Len() != len(m.b) {
		return nil, false
	}
	b := m.b
	m.b = nil
	m.Reset(nil)
	return b, true
}

// limitedMemoryBody is readBodyLimited's answer for the bytes of a memoryBody.
func limitedMemoryBody(b []byte, limit int64) ([]byte, error) {
	if limit > 0 && int64(len(b)) > limit {
		return b[:limit], errBodyTooLarge
	}
	return b, nil
}

func safeAddCap(parts ...int) int {
	total := 0
	for _, part := range parts {
		if part <= 0 {
			continue
		}
		if total > math.MaxInt-part {
			return math.MaxInt
		}
		total += part
	}
	return total
}

func readBodyLimited(r io.Reader, limit int64) ([]byte, error) {
	if b, ok := takeMemoryBody(r); ok {
		return limitedMemoryBody(b, limit)
	}
	if limit <= 0 {
		return io.ReadAll(r)
	}
	cap := limit + 1
	if cap > 128*1024 {
		cap = 128 * 1024
	}
	buf := bytes.NewBuffer(make([]byte, 0, cap))
	_, err := buf.ReadFrom(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	body := buf.Bytes()
	if int64(len(body)) > limit {
		return body[:limit], errBodyTooLarge
	}
	return body, nil
}
