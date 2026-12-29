package proxy

import (
	"net/http"
	"strconv"
	"sync/atomic"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// A number applied to a range aggregation by an arithmetic operator (`max_over_time(…) * 2`, `2 - rate(…)`) needs
// no operand held: the range aggregation is answered as a request of its own and each sample value of its matrix is
// combined with the number as the answer is written (scalarValueWriter). The answer is the range aggregation's: its
// series, their order and labels, its streaming past -backend-max-buffered-response-bytes and every limit check of it
// before its first byte. Only the values change, each through binarySampleValue as the held path computes it, so
// `0 * -1` writes -0 and `x / 0` NaN as Loki does. Comparisons (which drop points and series) and instant answers
// keep the held path.

// scalarRootOps are the arithmetic operators, the operators that keep every point of the vector.
var scalarRootOps = map[string]bool{"+": true, "-": true, "*": true, "/": true, "%": true, "^": true}

// scalarRootOff, set by tests, sends every binary to the held path (the differential against it).
var scalarRootOff atomic.Bool

// scalarRoot is a range aggregation and a number joined by an arithmetic operator.
type scalarRoot struct {
	operand    logqlpkg.Expr
	number     float64
	numberLeft bool
	op         string
}

// scalarRootOf reads expr as a range aggregation and a number joined by an arithmetic operator in a range answer.
func scalarRootOf(expr *logqlpkg.BinOpExpr, resultType string) (scalarRoot, bool) {
	if scalarRootOff.Load() || resultType != "matrix" || !scalarRootOps[expr.Op] || expr.ReturnBool || expr.VectorMatching != nil {
		return scalarRoot{}, false
	}
	leftValue, leftScalar := binaryScalarValue(expr.Left, 0)
	rightValue, rightScalar := binaryScalarValue(expr.Right, 0)
	if leftScalar == rightScalar {
		return scalarRoot{}, false
	}
	s := scalarRoot{operand: expr.Left, number: rightValue, op: expr.Op}
	if leftScalar {
		s = scalarRoot{operand: expr.Right, number: leftValue, numberLeft: true, op: expr.Op}
	}
	if _, ok := s.operand.(*logqlpkg.RangeAggregation); !ok {
		return scalarRoot{}, false
	}
	return s, true
}

// apply is the value a sample v becomes.
func (s scalarRoot) apply(v float64) float64 {
	a, b := v, s.number
	if s.numberLeft {
		a, b = b, a
	}
	value, _ := binarySampleValue(a, b, s.op, false)
	return value
}

// serveScalarRoot answers s: its range aggregation as a request of its own, written through the number.
func (p *Proxy) serveScalarRoot(w http.ResponseWriter, r *http.Request, s scalarRoot) {
	child := cloneMetricQueryRequest(r, s.operand.String())
	child.Header = child.Header.Clone()
	child.Header.Del("Accept-Encoding") // the values are rewritten as text: the inner answer is never compressed
	sw := &scalarValueWriter{ResponseWriter: w, apply: s.apply, status: http.StatusOK}
	p.handleQueryRange(sw, child)
	sw.finish()
}

// scalarValueWriter passes a Loki matrix answer through, rewriting each sample value (the second element of a point
// of a series' "values") as apply gives it. It reads the JSON as it streams: bytes outside strings go out at once, a
// string goes out when it ends. An answer that is not a 2xx goes out unchanged.
type scalarValueWriter struct {
	http.ResponseWriter
	apply   func(float64) float64
	status  int
	started bool
	stack   []scalarJSONFrame
	inStr   bool
	escaped bool
	str     []byte // the string read so far, its quotes excluded
	out     []byte
}

// scalarJSONFrame is an open object or array: the key it is the value of, and in an array the element index, in an
// object whether a key is expected next and the last key read.
type scalarJSONFrame struct {
	array     bool
	key       string
	index     int
	expectKey bool
	lastKey   string
}

func (sw *scalarValueWriter) WriteHeader(status int) {
	if sw.started {
		return
	}
	sw.started, sw.status = true, status
	sw.Header().Del("Content-Length") // a rewritten value may change the length
	if status == http.StatusOK {
		sw.Header().Set("Content-Type", lokiJSONUTF8)
		sw.Header().Set("X-Content-Type-Options", "nosniff")
	} else {
		setReplayContentType(sw.ResponseWriter, status)
	}
	sw.ResponseWriter.WriteHeader(status)
}

func (sw *scalarValueWriter) Write(data []byte) (int, error) {
	if !sw.started {
		sw.WriteHeader(http.StatusOK)
	}
	// The answer's type, as WriteHeader sent it (the same values again: an error's plain text, or JSON), never
	// sniffed.
	if sw.status == http.StatusOK {
		sw.Header().Set("Content-Type", lokiJSONUTF8)
	} else if sw.status >= http.StatusBadRequest {
		sw.Header().Set("Content-Type", "text/plain; charset=utf-8")
	} else {
		sw.Header().Set("Content-Type", "application/json")
	}
	sw.Header().Set("X-Content-Type-Options", "nosniff")
	if sw.status < 200 || sw.status >= 300 {
		return sw.ResponseWriter.Write(data) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; the range metric's own answer
	}
	sw.out = sw.out[:0]
	for _, c := range data {
		sw.read(c)
	}
	if len(sw.out) == 0 {
		return len(data), nil
	}
	if _, err := sw.ResponseWriter.Write(sw.out); err != nil { // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; the range metric's own JSON
		return 0, err
	}
	return len(data), nil
}

// read takes one byte of the answer.
func (sw *scalarValueWriter) read(c byte) {
	if sw.inStr {
		switch {
		case sw.escaped:
			sw.escaped = false
		case c == '\\':
			sw.escaped = true
		case c == '"':
			sw.inStr = false
			sw.endString()
			return
		}
		sw.str = append(sw.str, c)
		return
	}
	top := sw.top()
	switch c {
	case '"':
		sw.inStr, sw.str = true, sw.str[:0]
		return
	case '{', '[':
		key := ""
		if top != nil && !top.array {
			key = top.lastKey
		}
		sw.stack = append(sw.stack, scalarJSONFrame{array: c == '[', key: key, expectKey: c == '{'})
	case '}', ']':
		if len(sw.stack) > 0 {
			sw.stack = sw.stack[:len(sw.stack)-1]
		}
	case ',':
		if top != nil {
			if top.array {
				top.index++
			} else {
				top.expectKey = true
			}
		}
	}
	sw.out = append(sw.out, c)
}

// endString writes the string just read: a key is noted, a sample value is rewritten, anything else is unchanged.
func (sw *scalarValueWriter) endString() {
	top := sw.top()
	if top != nil && !top.array && top.expectKey {
		top.lastKey, top.expectKey = string(sw.str), false
	} else if sw.sampleValue() {
		if v, err := strconv.ParseFloat(string(sw.str), 64); err == nil {
			sw.out = append(sw.out, '"')
			sw.out = strconv.AppendFloat(sw.out, sw.apply(v), 'f', -1, 64)
			sw.out = append(sw.out, '"')
			return
		}
	}
	sw.out = append(sw.out, '"')
	sw.out = append(sw.out, sw.str...)
	sw.out = append(sw.out, '"')
}

// sampleValue reports whether the string just read is the value of a point: element 1 of an array in "values".
func (sw *scalarValueWriter) sampleValue() bool {
	n := len(sw.stack)
	if n < 2 {
		return false
	}
	point, series := sw.stack[n-1], sw.stack[n-2]
	return point.array && point.index == 1 && series.array && series.key == "values"
}

func (sw *scalarValueWriter) top() *scalarJSONFrame {
	if len(sw.stack) == 0 {
		return nil
	}
	return &sw.stack[len(sw.stack)-1]
}

// finish writes what an unfinished string held (an answer cut inside a string: it goes out as it came).
func (sw *scalarValueWriter) finish() {
	if sw.inStr && len(sw.str) > 0 {
		sw.Header().Set("Content-Type", lokiJSONUTF8) // a string is cut only in a 2xx JSON answer
		sw.Header().Set("X-Content-Type-Options", "nosniff")
		_, _ = sw.ResponseWriter.Write(append([]byte{'"'}, sw.str...)) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; the rest of the range metric's own JSON
		sw.inStr, sw.str = false, nil
	}
}

// Flush passes a flush through, so a streamed answer goes out as it is written.
func (sw *scalarValueWriter) Flush() {
	if f, ok := sw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// answerStreamParent lets the range aggregation's answer stream past the buffered bound through the writer.
func (sw *scalarValueWriter) answerStreamParent() http.ResponseWriter { return sw.ResponseWriter }

// Unwrap gives http.ResponseController the writer underneath.
func (sw *scalarValueWriter) Unwrap() http.ResponseWriter { return sw.ResponseWriter }
