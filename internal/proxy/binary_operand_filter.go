package proxy

import (
	"encoding/json"
	"errors"
	"hash/maphash"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// The binary route captures each operand's answer before it joins them (proxyBinaryLogQL). An operand whose captured
// answer passes -backend-max-buffered-response-bytes failed the whole expression with Loki's message-size error,
// where Loki answers it: Loki joins series, it does not keep their text, and most of a wide operand's series find no
// partner (`rate({app}[5m]) + count_over_time({app} | json [1h])`, whose json side carries labels the other side never
// has, answers no series at all).
//
// When an operand's capture overflows, the route evaluates the other operand and then the overflowing one again,
// through an operandKeyFilter that keeps only the series the join reads:
//   - a series whose match key (binaryMatchingLabels, the matcher's own key) the other operand has;
//   - on the "one" side of an arithmetic or comparison join (the right side, the left one with group_right), every
//     series whose key another series of that side repeats: Loki checks that side for duplicate keys whether or not
//     they match, so those series are kept for the matcher's checks (a second pass collects them).
//
// A union (or) keeps every series and is never filtered; `unless` keeps the left series that do not match, so only
// its right side is. Everything else in the answer (status, warnings, statistics) is kept as written; the join then
// runs on its usual rules and gives the answer it gives the whole operand. The capture stays bounded by the same
// limit: a filtered answer that still passes it fails as before.

// errOperandFilterShape is an answer the filter cannot read as a Loki result: the capture fails as it would
// without the filter.
var errOperandFilterShape = errors.New("binary operand answer is not a Loki result")

// operandKeyFilterSide reports whether the operand on side (0 left, 1 right) of op may be filtered by the other
// operand's keys, and whether it is the "one" side whose repeated keys Loki checks.
func operandKeyFilterSide(op string, vm *physical.Matching, side int) (ok, oneSide bool) {
	switch op {
	case "or":
		return false, false
	case "unless":
		return side == 1, false
	case "and":
		return true, false
	}
	one := 1
	if vm != nil && (vm.GroupSide == "group_right" || len(vm.GroupRight) > 0) {
		one = 0
	}
	return true, side == one
}

// operandRestoresGrouping reports an operand whose answer restoreBinaryOperandGrouping rewrites after it is
// captured (a `by (level)` aggregation): its labels change after the capture, so it is never filtered.
func operandRestoresGrouping(expr logqlpkg.Expr) bool {
	aggregation, ok := expr.(*logqlpkg.VectorAggregation)
	if !ok || aggregation.Grouping == nil || aggregation.Grouping.Without {
		return false
	}
	for _, label := range aggregation.Grouping.Labels {
		if label == "level" {
			return true
		}
	}
	return false
}

// binaryOperandKeys are the match keys of an operand's captured answer.
func binaryOperandKeys(body []byte, vm *physical.Matching) (map[string]struct{}, error) {
	var response struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, err
	}
	keys := make(map[string]struct{}, len(response.Data.Result))
	for _, series := range response.Data.Result {
		keys[binaryLabelKey(binaryMatchingLabels(series.Metric, vm))] = struct{}{}
	}
	return keys, nil
}

type operandFilterFrame struct {
	obj       bool
	expectKey bool
	key       string
}

// operandKeyFilter streams an operand's answer and keeps the series the join reads (see above). It reads the JSON
// structure only as far as the result array of `data`; every byte before and after the array is kept as written.
type operandKeyFilter struct {
	vm    *physical.Matching
	keys  map[string]struct{}
	extra map[uint64]struct{} // hashes of repeated "one" side keys kept besides keys
	// oneSide: the keys of dropped series are tracked; repeated collects those dropped twice.
	oneSide  bool
	seed     maphash.Seed
	dropped  map[uint64]struct{}
	repeated map[uint64]struct{}

	phase      uint8 // 0 before the result array, 1 inside it, 2 after it
	stack      []operandFilterFrame
	inStr, esc bool
	keyBuf     []byte
	keyLong    bool
	collecting bool
	elem       []byte
	elemDepth  int
	kept       int
}

func newOperandKeyFilter(vm *physical.Matching, keys map[string]struct{}, extra map[uint64]struct{}, oneSide bool, seed maphash.Seed) *operandKeyFilter {
	f := &operandKeyFilter{vm: vm, keys: keys, extra: extra, oneSide: oneSide, seed: seed}
	if oneSide {
		f.dropped, f.repeated = map[uint64]struct{}{}, map[uint64]struct{}{}
	}
	return f
}

// complete reports an answer read to its end (or one without a result array, kept whole).
func (f *operandKeyFilter) complete() bool { return f.phase != 1 }

// feed reads the next bytes of the answer and passes on, through emit, what is kept.
func (f *operandKeyFilter) feed(data []byte, emit func([]byte) error) error {
	if f.phase == 2 {
		return emit(data)
	}
	elemFrom := 0 // where the current element starts in data
	for i := 0; i < len(data); i++ {
		var err error
		switch {
		case f.phase == 1 && f.elemDepth > 0:
			err = f.elementByte(data, i, elemFrom, emit)
		case f.phase == 1:
			if data[i] == ']' {
				f.phase = 2
				return emit(data[i:])
			}
			elemFrom, err = f.arrayByte(data[i], i, elemFrom)
		default:
			err = f.headByte(data, i, emit)
		}
		if err != nil {
			return err
		}
	}
	switch {
	case f.phase == 0:
		return emit(data)
	case f.phase == 1 && f.elemDepth > 0:
		f.elem = append(f.elem, data[elemFrom:]...)
	}
	return nil
}

// elementByte reads a byte of a series element; the element ends with its closing brace.
func (f *operandKeyFilter) elementByte(data []byte, i, elemFrom int, emit func([]byte) error) error {
	c := data[i]
	if f.inStr {
		f.scanString(c)
		return nil
	}
	switch c {
	case '"':
		f.inStr = true
	case '{', '[':
		f.elemDepth++
	case '}', ']':
		f.elemDepth--
		if f.elemDepth == 0 {
			f.elem = append(f.elem, data[elemFrom:i+1]...)
			return f.element(emit)
		}
	}
	return nil
}

// arrayByte reads a byte of the result array between elements: an element starts, or a separator is skipped.
func (f *operandKeyFilter) arrayByte(c byte, i, elemFrom int) (int, error) {
	switch c {
	case '{':
		f.elemDepth = 1
		f.elem = f.elem[:0]
		return i, nil
	case ',', ' ', '\n', '\r', '\t':
		return elemFrom, nil
	}
	return elemFrom, errOperandFilterShape
}

// headByte reads a byte before the result array, tracking the structure to find `"result"` of `"data"`. The
// bytes before the array are emitted when the array starts (or when the chunk ends).
func (f *operandKeyFilter) headByte(data []byte, i int, emit func([]byte) error) error {
	c := data[i]
	if f.inStr {
		f.keyByte(c)
		return nil
	}
	n := len(f.stack)
	switch c {
	case '"':
		f.inStr = true
		if n > 0 && n <= 2 && f.stack[n-1].obj && f.stack[n-1].expectKey {
			f.collecting, f.keyBuf, f.keyLong = true, f.keyBuf[:0], false
		}
	case '{':
		f.stack = append(f.stack, operandFilterFrame{obj: true, expectKey: true})
	case '[':
		if n == 2 && f.stack[0].obj && f.stack[0].key == "data" && f.stack[1].obj && f.stack[1].key == "result" {
			f.phase = 1
			return emit(data[:i+1])
		}
		f.stack = append(f.stack, operandFilterFrame{})
	case '}', ']':
		if n > 0 {
			f.stack = f.stack[:n-1]
		}
	case ':':
		if n > 0 {
			f.stack[n-1].expectKey = false
		}
	case ',':
		if n > 0 && f.stack[n-1].obj {
			f.stack[n-1].expectKey = true
		}
	}
	return nil
}

// keyByte reads a byte inside a string before the result array, keeping the key being read.
func (f *operandKeyFilter) keyByte(c byte) {
	if f.collecting && !f.esc && c != '"' && c != '\\' {
		if len(f.keyBuf) < 16 {
			f.keyBuf = append(f.keyBuf, c)
		} else {
			f.keyLong = true
		}
	}
	f.scanString(c)
	if !f.inStr && f.collecting {
		f.collecting = false
		key := string(f.keyBuf)
		if f.keyLong {
			key = ""
		}
		f.stack[len(f.stack)-1].key = key
	}
}

func (f *operandKeyFilter) scanString(c byte) {
	switch {
	case f.esc:
		f.esc = false
	case c == '\\':
		f.esc = true
	case c == '"':
		f.inStr = false
	}
}

// element decides one series of the result array.
func (f *operandKeyFilter) element(emit func([]byte) error) error {
	var series struct {
		Metric map[string]string `json:"metric"`
	}
	if err := json.Unmarshal(f.elem, &series); err != nil {
		return errOperandFilterShape
	}
	if !f.keeps(binaryLabelKey(binaryMatchingLabels(series.Metric, f.vm))) {
		return nil
	}
	if f.kept > 0 {
		if err := emit([]byte{','}); err != nil {
			return err
		}
	}
	f.kept++
	return emit(f.elem)
}

func (f *operandKeyFilter) keeps(key string) bool {
	if _, ok := f.keys[key]; ok {
		return true
	}
	if f.extra == nil && !f.oneSide {
		return false
	}
	h := maphash.String(f.seed, key)
	if _, ok := f.extra[h]; ok {
		return true
	}
	if f.oneSide {
		if _, seen := f.dropped[h]; seen {
			f.repeated[h] = struct{}{}
		} else {
			f.dropped[h] = struct{}{}
		}
	}
	return false
}
