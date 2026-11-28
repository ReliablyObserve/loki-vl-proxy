package middleware

import (
	"bufio"
	"bytes"
	"fmt"
	gzip "github.com/klauspost/compress/gzip"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
)

type responseCompressor interface {
	io.WriteCloser
	Flush() error
}

type responseCompressionMode string

const (
	ResponseCompressionNone responseCompressionMode = "none"
	ResponseCompressionAuto responseCompressionMode = "auto"
	ResponseCompressionGzip responseCompressionMode = "gzip"
)

type CompressionOptions struct {
	Mode     string
	MinBytes int
}

type encodedResponseCapture struct {
	encoding string
	buf      bytes.Buffer
	callback func(string, []byte)
	// prefixCallback, when set, gets the length of the encoding at the
	// point MarkEncodedResponsePrefix flushed it (-1 when no mark was made).
	prefixCallback func(string, []byte, int)
	mark           int
}

// compressedResponseWriter delays compression until the handler proves the
// response is worth compressing. This keeps small control-plane responses cheap
// and lets inner handlers serve pre-compressed cache variants directly.
//
// `buf` is a POOLED *bytes.Buffer (see acquireHoldBuf/releaseHoldBuf). It must
// be released exactly once — either in startCompression (after the buffered
// bytes have been forwarded to the compressor) or in startBypass (after the
// buffered bytes have been forwarded to the underlying writer). The fallthrough
// case in finish() will release it as a safety net.
type compressedResponseWriter struct {
	http.ResponseWriter
	encoding   string
	minBytes   int
	writer     responseCompressor
	release    func()
	statusCode int
	started    bool
	bypass     bool
	buf        *bytes.Buffer
	capture    *encodedResponseCapture
}

func (w *compressedResponseWriter) Write(b []byte) (int, error) {
	if w.started {
		if w.bypass {
			header := w.Header()
			if strings.TrimSpace(header.Get("Content-Type")) == "" {
				header.Set("Content-Type", "text/plain; charset=utf-8")
			}
			if strings.TrimSpace(header.Get("X-Content-Type-Options")) == "" {
				header.Set("X-Content-Type-Options", "nosniff")
			}
			return w.ResponseWriter.Write(b)
		}
		return w.writer.Write(b)
	}
	if w.statusCode == 0 {
		w.statusCode = http.StatusOK
	}
	if w.shouldBypassCompression() {
		if err := w.startBypass(); err != nil {
			return 0, err
		}
		header := w.Header()
		if strings.TrimSpace(header.Get("Content-Type")) == "" {
			header.Set("Content-Type", "text/plain; charset=utf-8")
		}
		if strings.TrimSpace(header.Get("X-Content-Type-Options")) == "" {
			header.Set("X-Content-Type-Options", "nosniff")
		}
		return w.ResponseWriter.Write(b)
	}
	if w.minBytes <= 0 {
		if err := w.startCompression(); err != nil {
			return 0, err
		}
		return w.writer.Write(b)
	}
	// Defensive: buf may have been pre-released if finish() ran already (e.g.
	// handler panic recovered upstream). Re-acquire to handle the stray write
	// rather than panicking on a nil deref.
	if w.buf == nil {
		w.buf = acquireHoldBuf()
	}
	_, _ = w.buf.Write(b)
	if w.buf.Len() >= w.minBytes {
		if err := w.startCompression(); err != nil {
			return 0, err
		}
	}
	return len(b), nil
}

func (w *compressedResponseWriter) WriteHeader(code int) {
	if w.started {
		return
	}
	if w.writer != nil {
		w.Header().Del("Content-Length")
		w.statusCode = code
		w.ResponseWriter.WriteHeader(code)
		return
	}
	w.statusCode = code
}

func (w *compressedResponseWriter) Flush() {
	if !w.started {
		if w.shouldBypassCompression() {
			_ = w.startBypass()
		} else {
			_ = w.startCompression()
		}
	}
	if !w.bypass && w.writer != nil {
		_ = w.writer.Flush()
	}
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *compressedResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := w.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, fmt.Errorf("hijack not supported")
}

func (w *compressedResponseWriter) finish() error {
	defer w.releaseCompressor()
	// Safety net: if startCompression / startBypass didn't already release
	// the pooled hold buffer (e.g. handler returned without writing anything),
	// release it here. releaseHoldBuf tolerates a nil buf.
	defer w.releaseHoldBuf()

	if !w.started {
		// buf is nil when the handler never wrote anything (Write acquires
		// lazily). Treat that as zero buffered bytes for the bypass-or-
		// compress decision; either branch handles nil buf correctly.
		bufLen := 0
		if w.buf != nil {
			bufLen = w.buf.Len()
		}
		if w.shouldBypassCompression() || bufLen < w.minBytes {
			if err := w.startBypass(); err != nil {
				return err
			}
		} else {
			if err := w.startCompression(); err != nil {
				return err
			}
		}
	}
	var closeErr error
	if !w.bypass && w.writer != nil {
		closeErr = w.writer.Close()
	}
	w.finalizeEncodedCapture()
	return closeErr
}

// releaseHoldBuf returns w.buf to holdBufPool and clears the field so a stray
// later Write or Flush doesn't operate on a recycled buffer. Idempotent.
func (w *compressedResponseWriter) releaseHoldBuf() {
	if w.buf == nil {
		return
	}
	releaseHoldBuf(w.buf)
	w.buf = nil
}

func (w *compressedResponseWriter) shouldBypassCompression() bool {
	if w.encoding == "" || !responseStatusAllowsBody(w.statusCode) {
		return true
	}
	return strings.TrimSpace(w.Header().Get("Content-Encoding")) != ""
}

func (w *compressedResponseWriter) startCompression() error {
	if w.started {
		return nil
	}
	w.started = true
	addVaryHeader(w.Header(), "Accept-Encoding")
	w.Header().Set("Content-Encoding", w.encoding)
	w.Header().Del("Content-Length")
	dst := io.Writer(w.ResponseWriter)
	if w.capture != nil {
		// A tee that DropEncodedResponseCapture can stop: the capture is read at each write.
		dst = encodedCaptureTee{w}
	}
	compressor, release := acquireResponseCompressor(w.encoding, dst)
	w.writer = compressor
	w.release = release
	if w.statusCode != 0 {
		w.ResponseWriter.WriteHeader(w.statusCode)
	}
	// Drain the pooled hold buffer into the compressor exactly once, then
	// release it back to the pool — no further reads from w.buf after this
	// because we set it to nil in releaseHoldBuf.
	defer w.releaseHoldBuf()
	if w.buf == nil || w.buf.Len() == 0 {
		return nil
	}
	_, err := w.writer.Write(w.buf.Bytes())
	return err
}

func (w *compressedResponseWriter) startBypass() error {
	if w.started {
		return nil
	}
	w.started = true
	w.bypass = true
	if w.statusCode != 0 {
		w.ResponseWriter.WriteHeader(w.statusCode)
	}
	// Drain and release the hold buffer in one pass — same lifecycle rule as
	// startCompression: w.buf becomes nil after this and any subsequent Write
	// goes straight to the underlying ResponseWriter.
	defer w.releaseHoldBuf()
	if w.buf == nil || w.buf.Len() == 0 {
		return nil
	}
	_, err := w.ResponseWriter.Write(w.buf.Bytes())
	return err
}

func (w *compressedResponseWriter) releaseCompressor() {
	if w.release == nil {
		return
	}
	w.release()
	w.release = nil
}

// encodedCaptureTee writes the encoding to the client and, while the writer still has a capture, to it.
type encodedCaptureTee struct{ w *compressedResponseWriter }

func (t encodedCaptureTee) Write(b []byte) (int, error) {
	n, err := t.w.ResponseWriter.Write(b)
	if c := t.w.capture; c != nil && n > 0 {
		c.buf.Write(b[:n])
	}
	return n, err
}

// dropEncodedResponseCapture stops the tee: nothing more of the encoding is kept, and what was is freed.
func (w *compressedResponseWriter) dropEncodedResponseCapture() { w.capture = nil }

func (w *compressedResponseWriter) registerEncodedResponseCapture(encoding string, callback func(string, []byte)) bool {
	if callback == nil || w.started {
		return false
	}
	encoding = strings.ToLower(strings.TrimSpace(encoding))
	if encoding == "" || encoding != w.encoding {
		return false
	}
	w.capture = &encodedResponseCapture{
		encoding: encoding,
		callback: callback,
	}
	return true
}

func (w *compressedResponseWriter) finalizeEncodedCapture() {
	if w.capture == nil || (w.capture.callback == nil && w.capture.prefixCallback == nil) || w.capture.buf.Len() == 0 {
		return
	}
	encoded := append([]byte(nil), w.capture.buf.Bytes()...)
	if w.capture.prefixCallback != nil {
		w.capture.prefixCallback(w.capture.encoding, encoded, w.capture.mark)
	} else {
		w.capture.callback(w.capture.encoding, encoded)
	}
	w.capture = nil
}

func (w *compressedResponseWriter) registerEncodedPrefixCapture(encoding string, callback func(string, []byte, int)) bool {
	if !w.registerEncodedResponseCapture(encoding, func(string, []byte) {}) {
		return false
	}
	w.capture.callback, w.capture.prefixCallback, w.capture.mark = nil, callback, -1
	return true
}

// markEncodedPrefix flushes the compressor (a sync flush: the encoding so far
// ends on a byte boundary) and records how long the captured encoding is.
func (w *compressedResponseWriter) markEncodedPrefix() bool {
	if !w.started || w.bypass || w.writer == nil || w.capture == nil || w.capture.prefixCallback == nil {
		return false
	}
	if err := w.writer.Flush(); err != nil {
		return false
	}
	w.capture.mark = w.capture.buf.Len()
	return true
}

// skipCompressionUnder keeps a response that has not started compressing
// uncompressed when its body without later additions, n bytes, is under the
// threshold.
func (w *compressedResponseWriter) skipCompressionUnder(n int) bool {
	if w.started || n >= w.minBytes {
		return false
	}
	w.encoding = ""
	return true
}

// gzipWriterChan is a GC-resistant pool of gzip.Writers. sync.Pool entries are
// cleared on every GC cycle; under high allocation pressure (10+ GC/s at c50)
// this forces flate.NewWriter on every request. A buffered channel survives GC.
const gzipWriterChanCap = 128

var gzipWriterChan = func() chan *gzip.Writer {
	ch := make(chan *gzip.Writer, gzipWriterChanCap)
	// Pre-warm with compressor already initialized so Reset(dst) reuses it.
	for range 32 {
		w, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		_ = w.Flush() // forces flate.NewWriter → compressor non-nil after Reset
		w.Reset(io.Discard)
		ch <- w
	}
	return ch
}()

// holdBufPool reuses the byte-staging buffer used by compressedResponseWriter
// during the "wait for minBytes" phase before we know whether to compress or
// bypass. Previously this was a value-type bytes.Buffer inside the wrapper
// struct, allocated fresh per request — under bench load (~10–20 concurrent
// drilldown handlers) every request grew its own buffer through the standard
// doubling sequence and the buffers stayed live until the request completed.
// Pooling these caps the per-handler heap cost at one already-grown buffer.
var holdBufPool = sync.Pool{
	New: func() interface{} {
		// 8 KiB matches the default minBytes for the primary read path
		// (-response-compression-min-bytes default 4096 doubled by the
		// dashboard tier). Smaller responses fit without grow.
		return bytes.NewBuffer(make([]byte, 0, 8*1024))
	},
}

func acquireHoldBuf() *bytes.Buffer {
	b := holdBufPool.Get().(*bytes.Buffer)
	b.Reset()
	return b
}

// holdBufPoolMaxCap is the hard limit on per-buffer capacity returned to the
// holdBufPool. A single ~50 MB response would otherwise pin 50 MB in the
// pool forever; 4 MiB covers the p95 Drilldown response size with headroom.
const holdBufPoolMaxCap = 4 * 1024 * 1024

func releaseHoldBuf(b *bytes.Buffer) {
	if b == nil {
		return
	}
	// Cap-trim oversize buffers before returning to the pool — see
	// holdBufPoolMaxCap. bytes.Buffer doesn't expose a shrink API, so we
	// reset the underlying slice when it has grown past the cap.
	if b.Cap() > holdBufPoolMaxCap {
		*b = bytes.Buffer{}
		b.Grow(8 * 1024)
	}
	holdBufPool.Put(b)
}

// GzipHandler is kept for backward compatibility with existing tests/callers.
func GzipHandler(next http.Handler) http.Handler {
	return CompressionHandler(next, string(ResponseCompressionGzip))
}

type encodedResponseCaptureRegistrar interface {
	registerEncodedResponseCapture(string, func(string, []byte)) bool
}

type responseWriterUnwrapper interface {
	Unwrap() http.ResponseWriter
}

type encodedPrefixCapturer interface {
	registerEncodedPrefixCapture(string, func(string, []byte, int)) bool
	markEncodedPrefix() bool
	skipCompressionUnder(int) bool
}

// findEncodedPrefixCapturer unwraps w to the compression middleware's writer.
func findEncodedPrefixCapturer(w http.ResponseWriter) encodedPrefixCapturer {
	for w != nil {
		if c, ok := w.(encodedPrefixCapturer); ok {
			return c
		}
		unwrapper, ok := w.(responseWriterUnwrapper)
		if !ok {
			return nil
		}
		next := unwrapper.Unwrap()
		if next == w {
			return nil
		}
		w = next
	}
	return nil
}

// RegisterEncodedResponsePrefixCapture is RegisterEncodedResponseCapture for a
// handler that finishes its body after a mark: callback also gets the length
// of the encoding at MarkEncodedResponsePrefix (-1 when none was made). The
// encoding up to the mark is a gzip member's header and a sync-flushed deflate
// stream of the body before the mark (what EncodeGzipPrefix makes).
func RegisterEncodedResponsePrefixCapture(w http.ResponseWriter, encoding string, callback func(string, []byte, int)) bool {
	if c := findEncodedPrefixCapturer(w); c != nil && callback != nil {
		return c.registerEncodedPrefixCapture(encoding, callback)
	}
	return false
}

// MarkEncodedResponsePrefix flushes the response's compressor and marks the
// captured encoding's length for RegisterEncodedResponsePrefixCapture.
func MarkEncodedResponsePrefix(w http.ResponseWriter) bool {
	if c := findEncodedPrefixCapturer(w); c != nil {
		return c.markEncodedPrefix()
	}
	return false
}

// SkipCompressionUnder keeps a response uncompressed when it has not started
// compressing and its body without what the handler adds last (n bytes) is
// under the compression threshold: the addition alone does not make a
// response compressed that would not have been.
func SkipCompressionUnder(w http.ResponseWriter, n int) bool {
	if c := findEncodedPrefixCapturer(w); c != nil {
		return c.skipCompressionUnder(n)
	}
	return false
}

type encodedResponseCaptureDropper interface {
	dropEncodedResponseCapture()
}

// DropEncodedResponseCapture stops the encoded capture RegisterEncodedResponseCapture (or the prefix capture)
// set on the compression middleware's writer under w: a streamed answer is not kept, so its encoding is neither
// held in memory nor handed to the callback.
func DropEncodedResponseCapture(w http.ResponseWriter) {
	for w != nil {
		if d, ok := w.(encodedResponseCaptureDropper); ok {
			d.dropEncodedResponseCapture()
			return
		}
		unwrapper, ok := w.(responseWriterUnwrapper)
		if !ok {
			return
		}
		next := unwrapper.Unwrap()
		if next == w {
			return
		}
		w = next
	}
}

// ResponseControllerTarget returns the writer an http.ResponseController made for w should start from: the writer
// under the compression middleware when w reaches it (the middleware's writer has no Unwrap, so a controller of w
// stops there), or w itself.
func ResponseControllerTarget(w http.ResponseWriter) http.ResponseWriter {
	for cur := w; cur != nil; {
		if cw, ok := cur.(*compressedResponseWriter); ok {
			return cw.ResponseWriter
		}
		unwrapper, ok := cur.(responseWriterUnwrapper)
		if !ok {
			break
		}
		next := unwrapper.Unwrap()
		if next == cur {
			break
		}
		cur = next
	}
	return w
}

// RegisterEncodedResponseCapture asks the compression middleware to tee the
// compressed bytes it emits. This is used by hot caches to persist the exact
// frontend-compatible gzip payload from the initial miss instead of recomputing
// it on the first encoded hit.
func RegisterEncodedResponseCapture(w http.ResponseWriter, encoding string, callback func(string, []byte)) bool {
	for w != nil {
		if registrar, ok := w.(encodedResponseCaptureRegistrar); ok {
			return registrar.registerEncodedResponseCapture(encoding, callback)
		}
		unwrapper, ok := w.(responseWriterUnwrapper)
		if !ok {
			return false
		}
		next := unwrapper.Unwrap()
		if next == w {
			return false
		}
		w = next
	}
	return false
}

func ensureNoSniffHeader(w http.ResponseWriter) {
	if w == nil {
		return
	}
	if strings.TrimSpace(w.Header().Get("X-Content-Type-Options")) == "" {
		w.Header().Set("X-Content-Type-Options", "nosniff")
	}
}

func ensureSafeResponseHeaders(w http.ResponseWriter, defaultContentType string) {
	ensureNoSniffHeader(w)
	if w == nil || strings.TrimSpace(defaultContentType) == "" {
		return
	}
	if strings.TrimSpace(w.Header().Get("Content-Type")) == "" {
		w.Header().Set("Content-Type", defaultContentType)
	}
}

// CompressionHandlerWithOptions negotiates response compression with clients.
// "auto" keeps the gzip path enabled for clients that advertise support.
func CompressionHandlerWithOptions(next http.Handler, opts CompressionOptions) http.Handler {
	selectedMode := normalizeCompressionMode(opts.Mode)
	if selectedMode == ResponseCompressionNone {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ensureSafeResponseHeaders(w, "text/plain; charset=utf-8")
		encoding, minBytes := PlanResponseCompression(r, opts)
		if encoding == "" {
			next.ServeHTTP(w, r)
			return
		}

		cw := &compressedResponseWriter{
			ResponseWriter: w,
			encoding:       encoding,
			minBytes:       minBytes,
			// buf is NIL by construction — acquired lazily on first Write
			// (see Write below). For cache-hit / bypass paths that complete
			// without ever needing to buffer (small responses, status-only
			// replies, pre-compressed cache entries) we never touch the
			// pool, keeping per-request allocations at zero. Pre-lazy-fix
			// the micro-bench gate caught a +275% memory regression here.
		}

		next.ServeHTTP(cw, r)
		_ = cw.finish()
	})
}

// CompressionHandler negotiates response compression with clients.
// "auto" keeps the gzip path enabled for clients that advertise support.
func CompressionHandler(next http.Handler, mode string) http.Handler {
	return CompressionHandlerWithOptions(next, CompressionOptions{Mode: mode})
}

func normalizeCompressionMode(mode string) responseCompressionMode {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", string(ResponseCompressionAuto):
		return ResponseCompressionAuto
	case string(ResponseCompressionNone):
		return ResponseCompressionNone
	case string(ResponseCompressionGzip):
		return ResponseCompressionGzip
	case "zstd":
		return ResponseCompressionGzip
	default:
		return ResponseCompressionAuto
	}
}

// PlanResponseCompression applies route-aware compression policy and returns
// the negotiated encoding plus the minimum response size required before
// compression starts.
func PlanResponseCompression(r *http.Request, opts CompressionOptions) (string, int) {
	selectedMode := normalizeCompressionMode(opts.Mode)
	_, minBytes := compressionPolicyForPath("", selectedMode, opts.MinBytes)
	if r == nil {
		return "", minBytes
	}
	mode, minBytes := compressionPolicyForPath(r.URL.Path, selectedMode, opts.MinBytes)
	if mode == ResponseCompressionNone || isWebSocketUpgrade(r) || r.Method == http.MethodHead {
		return "", minBytes
	}
	return negotiateResponseEncoding(r.Header.Get("Accept-Encoding"), mode), minBytes
}

func negotiateResponseEncoding(acceptEncoding string, mode responseCompressionMode) string {
	switch mode {
	case ResponseCompressionGzip:
		if acceptsEncoding(acceptEncoding, "gzip") {
			return "gzip"
		}
	case ResponseCompressionAuto:
		if acceptsEncoding(acceptEncoding, "gzip") {
			return "gzip"
		}
	}
	return ""
}

// EncodeResponseBody is called once per cache-write to gzip the body before
// storing the encoded variant in compatCacheEncodedVariant. Earlier we tried
// to pool the staging bytes.Buffer here — but the per-call overhead of the
// defer closure + Reset + cap-trim measurably regressed the QueryRange
// micro-bench's allocation count (8 → 23 allocs / op, +275 % memory) without
// changing the absolute footprint enough to matter in stress tests. The
// stress-test heap deltas were negative WITH the pool — but that was because
// pre-pool every call allocated and held the buffer for the lifetime of the
// http handler, whereas the un-pooled version inside this short-lived helper
// is allocated and immediately discarded once the encoded bytes are copied out
// and the buffer escapes scope.
//
// In other words: this is a SHORT-LIVED allocation (single helper invocation,
// no long handler lifetime to extend through), and Go's escape analysis +
// young-gen GC handles it cheaply already. Pooling buffers that don't outlive
// their helper call adds overhead without bounded-heap benefit.
//
// The live-heap fix that DID work was holdBufPool in compressedResponseWriter,
// where the buffer DOES outlive each individual Write (lives across an entire
// HTTP response). That pool stays in place.
func EncodeResponseBody(encoding string, body []byte) ([]byte, error) {
	switch strings.ToLower(strings.TrimSpace(encoding)) {
	case "", "identity":
		return append([]byte(nil), body...), nil
	case "gzip":
		var buf bytes.Buffer
		// Pre-size hint: gzip output for JSON is typically 4–10 % of input.
		// Pre-growing once avoids the standard 8 KiB→16 KiB→… doubling
		// cascade on large bodies without adding per-call allocations.
		if est := len(body) / 10; est > 0 {
			buf.Grow(est)
		}
		compressor, release := acquireResponseCompressor(strings.ToLower(strings.TrimSpace(encoding)), &buf)
		defer release()
		if _, err := compressor.Write(body); err != nil {
			_ = compressor.Close()
			return nil, err
		}
		if err := compressor.Close(); err != nil {
			return nil, err
		}
		return append([]byte(nil), buf.Bytes()...), nil
	default:
		return nil, fmt.Errorf("unsupported encoding %q", encoding)
	}
}

// EncodeGzipPrefix gzips prefix as the unfinished start of one gzip member:
// the header and a deflate stream that is sync-flushed (it ends on a byte
// boundary after an empty stored block) with no final block and no trailer.
// A response cache keeps it and finishes the member per request with
// AppendGzipStoredBlock and AppendGzipTrailer, so a body whose last bytes
// differ per request is still served from a stored encoding.
func EncodeGzipPrefix(prefix []byte) ([]byte, error) {
	var buf bytes.Buffer
	if est := len(prefix) / 10; est > 0 {
		buf.Grow(est)
	}
	compressor, release := acquireResponseCompressor("gzip", &buf)
	defer release()
	if _, err := compressor.Write(prefix); err != nil {
		return nil, err
	}
	if err := compressor.Flush(); err != nil {
		return nil, err
	}
	return append([]byte(nil), buf.Bytes()...), nil
}

// AppendGzipStoredBlock appends the header of a final stored deflate block
// of n bytes (at most 65535), which continues a stream EncodeGzipPrefix left
// on a byte boundary; the n raw bytes follow it.
func AppendGzipStoredBlock(dst []byte, n int) []byte {
	return append(dst, 0x01, byte(n), byte(n>>8), ^byte(n), ^byte(n>>8))
}

// AppendGzipTrailer appends the gzip member trailer: the CRC-32 of all the
// uncompressed bytes and their total length modulo 2^32, little-endian.
func AppendGzipTrailer(dst []byte, crc uint32, size uint32) []byte {
	return append(dst, byte(crc), byte(crc>>8), byte(crc>>16), byte(crc>>24),
		byte(size), byte(size>>8), byte(size>>16), byte(size>>24))
}

func acceptsEncoding(header, encoding string) bool {
	for _, part := range strings.Split(strings.ToLower(header), ",") {
		token := strings.TrimSpace(strings.SplitN(part, ";", 2)[0])
		if token == encoding || token == "*" {
			return true
		}
	}
	return false
}

func acquireResponseCompressor(encoding string, dst io.Writer) (responseCompressor, func()) {
	var gz *gzip.Writer
	select {
	case gz = <-gzipWriterChan:
		gz.Reset(dst)
	default:
		gz, _ = gzip.NewWriterLevel(dst, gzip.BestSpeed)
	}
	return gz, func() {
		gz.Reset(io.Discard)
		select {
		case gzipWriterChan <- gz:
		default: // channel full — let GC collect
		}
	}
}

func compressionPolicyForPath(path string, mode responseCompressionMode, minBytes int) (responseCompressionMode, int) {
	baseMinBytes := minBytes
	if baseMinBytes < 0 {
		baseMinBytes = 0
	}
	switch {
	case mode == ResponseCompressionNone:
		return ResponseCompressionNone, 0
	case isControlPlanePath(path):
		return ResponseCompressionNone, 0
	case isPrimaryReadPath(path):
		return mode, baseMinBytes
	case isMetadataReadPath(path):
		return mode, scaleMinBytes(baseMinBytes, 4)
	default:
		return mode, scaleMinBytes(baseMinBytes, 2)
	}
}

func isControlPlanePath(path string) bool {
	switch path {
	case "/alive", "/livez", "/health", "/healthz", "/ready", "/config", "/loki/api/v1/status/buildinfo":
		return true
	default:
		return false
	}
}

func isPrimaryReadPath(path string) bool {
	switch path {
	case "/loki/api/v1/query", "/loki/api/v1/query_range":
		return true
	default:
		return false
	}
}

func isMetadataReadPath(path string) bool {
	return strings.HasPrefix(path, "/loki/api/v1/label/") ||
		path == "/loki/api/v1/labels" ||
		path == "/loki/api/v1/series" ||
		strings.HasPrefix(path, "/loki/api/v1/index/") ||
		strings.HasPrefix(path, "/loki/api/v1/detected_") ||
		path == "/loki/api/v1/patterns"
}

func scaleMinBytes(baseMinBytes, factor int) int {
	if baseMinBytes <= 0 || factor <= 1 {
		return baseMinBytes
	}
	return baseMinBytes * factor
}

func responseStatusAllowsBody(statusCode int) bool {
	switch {
	case statusCode == 0:
		return true
	case statusCode >= 100 && statusCode < 200:
		return false
	case statusCode == http.StatusNoContent:
		return false
	case statusCode == http.StatusNotModified:
		return false
	default:
		return true
	}
}

func addVaryHeader(header http.Header, value string) {
	for _, existing := range header.Values("Vary") {
		for _, token := range strings.Split(existing, ",") {
			if strings.EqualFold(strings.TrimSpace(token), value) {
				return
			}
		}
	}
	header.Add("Vary", value)
}

func isWebSocketUpgrade(r *http.Request) bool {
	return strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade") &&
		strings.EqualFold(r.Header.Get("Upgrade"), "websocket")
}
