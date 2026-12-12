package proxy

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// Wire format of a fleet flight answer, version 1 (GET /_cache/flight, fleet_flight.go).
//
// The owner answers 200 with X-Loki-VL-Flight: accepted as soon as it computed the request's response key and found
// it equal to the asking replica's, and flushes it: that is what -fleet-flight-owner-timeout bounds. The body is a
// sequence of frames, each a type byte:
//
//	H                         heartbeat, every fleetFlightHeartbeat while the answer is not ready
//	V <uvarint ttl ms> <uvarint calls> <uvarint nanos> <uvarint bytes> <uvarint rows> <role> <uvarint n> <n bytes>
//	                          the answer: the value the owner's response cache holds for the key (the body and its
//	                          stats trailer, as a cache hit reads it), its remaining TTL, the VictoriaLogs work that
//	                          built it and the owner's role in the flight
//	F <uvarint status> <class> <uvarint need> <windowFree> <uvarint n> <n bytes: header JSON> <uvarint m> <m bytes>
//	                          a failure the owner's error layer wrote and recorded in a class a local follower of its
//	                          flight is handed (cache.ErrorClass, never ErrorNever), the part of the plan it needs, and
//	                          whether it depends on the window; its header (flightHeader's names) and body
//	U                         no answer to share (the owner's own cancellation, timeout, queue or defect, or a success
//	                          the response cache does not keep): the asking replica answers the request itself
//
// A body that ends before V or U, an unknown frame, or a value above the asking replica's bound is no answer: the
// asking replica answers the request itself. Only a value the owner's response cache keeps (a complete 200) is ever
// relayed as a success; a failure is relayed only with the class the owner's error layer recorded, and the asking
// replica holds and shares it as it holds and shares its own.

const (
	fleetFrameHeartbeat byte = 'H'
	fleetFrameValue     byte = 'V'
	fleetFrameUnshared  byte = 'U'
	fleetFrameFailure   byte = 'F'
	// fleetFrameMaxHeader bounds a failure's header block (a few short names in practice).
	fleetFrameMaxHeader = 64 << 10
)

// fleetAnswer is an owner's answer to a fleet flight: a stored value, or a failure.
type fleetAnswer struct {
	value   []byte
	ttl     time.Duration
	work    metrics.VLWork
	role    metrics.FleetFlightRole
	failure *fleetFailureAnswer
}

// fleetFailureAnswer is a failure the owner's error layer wrote and classified.
type fleetFailureAnswer struct {
	status     int
	class      cache.ErrorClass
	need       queryplan.Failures
	windowFree bool
	header     http.Header
	body       []byte
}

var (
	// errFleetUnshared is an owner without an answer to share (U).
	errFleetRefused  = errors.New("fleet flight: the owner refused the request (peer token or source address)")
	errFleetUnshared = errors.New("fleet flight: the owner has no answer to share")
	// errFleetTooLarge is an answer above the asking replica's bound.
	errFleetTooLarge = errors.New("fleet flight: the owner's answer is above the response cache's entry bound")
	// errFleetFrame is a malformed answer.
	errFleetFrame = errors.New("fleet flight: malformed answer")
)

// readFleetAnswer reads an owner's frames from br until the answer ends; beat runs after every frame (the idle
// watchdog). maxValue bounds the value.
func readFleetAnswer(br *bufio.Reader, maxValue int, beat func()) (fleetAnswer, error) {
	for {
		t, err := br.ReadByte()
		if err != nil {
			return fleetAnswer{}, unexpectedEOF(err)
		}
		beat()
		switch t {
		case fleetFrameHeartbeat:
			continue
		case fleetFrameUnshared:
			return fleetAnswer{}, errFleetUnshared
		case fleetFrameValue:
			return readFleetValue(br, maxValue)
		case fleetFrameFailure:
			return readFleetFailure(br)
		default:
			return fleetAnswer{}, errFleetFrame
		}
	}
}

// readFleetValue reads the rest of a V frame.
func readFleetValue(br *bufio.Reader, maxValue int) (fleetAnswer, error) {
	var v [5]uint64
	for i := range v {
		var err error
		if v[i], err = binary.ReadUvarint(br); err != nil {
			return fleetAnswer{}, unexpectedEOF(err)
		}
		if v[i] > 1<<62 {
			return fleetAnswer{}, errFleetFrame
		}
	}
	role, err := br.ReadByte()
	if err != nil {
		return fleetAnswer{}, unexpectedEOF(err)
	}
	n, err := binary.ReadUvarint(br)
	if err != nil {
		return fleetAnswer{}, unexpectedEOF(err)
	}
	if n > uint64(max(maxValue, 0)) {
		return fleetAnswer{}, errFleetTooLarge
	}
	// The asking replica keeps the value no longer than its own TTL for the key (fleetFlightLead).
	ttl := time.Duration(v[0]) * time.Millisecond
	if ttl <= 0 || uint64(ttl/time.Millisecond) != v[0] {
		return fleetAnswer{}, errFleetFrame // no TTL, or one that overflows
	}
	value := make([]byte, n)
	if _, err := io.ReadFull(br, value); err != nil {
		return fleetAnswer{}, unexpectedEOF(err)
	}
	return fleetAnswer{
		value: value,
		ttl:   ttl,
		work:  metrics.VLWork{Calls: int64(v[1]), Duration: time.Duration(v[2]), Bytes: int64(v[3]), Rows: int64(v[4])},
		role:  metrics.FleetFlightRole(role),
	}, nil
}

// readFleetFailure reads the rest of an F frame.
func readFleetFailure(br *bufio.Reader) (fleetAnswer, error) {
	status, err := binary.ReadUvarint(br)
	if err != nil {
		return fleetAnswer{}, unexpectedEOF(err)
	}
	class, err := br.ReadByte()
	if err != nil {
		return fleetAnswer{}, unexpectedEOF(err)
	}
	need, err := binary.ReadUvarint(br)
	if err != nil {
		return fleetAnswer{}, unexpectedEOF(err)
	}
	windowFree, err := br.ReadByte()
	if err != nil {
		return fleetAnswer{}, unexpectedEOF(err)
	}
	if status < http.StatusBadRequest || status > 599 || !fleetSharedClass(cache.ErrorClass(class)) ||
		need > uint64(^queryplan.Failures(0)) || windowFree > 1 {
		return fleetAnswer{}, errFleetFrame
	}
	block, err := readFleetBlock(br, fleetFrameMaxHeader)
	if err != nil {
		return fleetAnswer{}, err
	}
	var header http.Header
	if err := json.Unmarshal(block, &header); err != nil {
		return fleetAnswer{}, errFleetFrame
	}
	body, err := readFleetBlock(br, errorFlightMaxAnswerBytes)
	if err != nil {
		return fleetAnswer{}, err
	}
	return fleetAnswer{failure: &fleetFailureAnswer{status: int(status), class: cache.ErrorClass(class), need: queryplan.Failures(need),
		windowFree: windowFree == 1, header: header, body: body}}, nil
}

// fleetSharedClass reports a class a local follower of a flight is handed.
func fleetSharedClass(c cache.ErrorClass) bool {
	for _, shared := range cache.ErrorClasses() {
		if c == shared {
			return true
		}
	}
	return false
}

// readFleetBlock reads a length-prefixed block of at most limit bytes.
func readFleetBlock(br *bufio.Reader, limit int) ([]byte, error) {
	n, err := binary.ReadUvarint(br)
	if err != nil {
		return nil, unexpectedEOF(err)
	}
	if n > uint64(limit) {
		return nil, errFleetFrame
	}
	block := make([]byte, n)
	if _, err := io.ReadFull(br, block); err != nil {
		return nil, unexpectedEOF(err)
	}
	return block, nil
}

// appendFleetFailure appends the F frame of a classified failure.
func appendFleetFailure(dst []byte, f fleetFailureAnswer) []byte {
	block, _ := json.Marshal(f.header)
	dst = append(dst, fleetFrameFailure)
	dst = binary.AppendUvarint(dst, uint64(f.status))
	dst = append(dst, byte(f.class))
	dst = binary.AppendUvarint(dst, uint64(f.need))
	windowFree := byte(0)
	if f.windowFree {
		windowFree = 1
	}
	dst = append(dst, windowFree)
	dst = binary.AppendUvarint(dst, uint64(len(block)))
	dst = append(dst, block...)
	dst = binary.AppendUvarint(dst, uint64(len(f.body)))
	return append(dst, f.body...)
}

// unexpectedEOF is err, with a clean end of the stream read as a cut answer.
func unexpectedEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// appendFleetValueHead appends a V frame up to the value's bytes, which the owner writes next from its cache.
func appendFleetValueHead(dst []byte, ttl time.Duration, w metrics.VLWork, role metrics.FleetFlightRole, n int) []byte {
	dst = append(dst, fleetFrameValue)
	dst = binary.AppendUvarint(dst, uint64(max(ttl.Milliseconds(), 1)))
	for _, v := range [...]int64{w.Calls, int64(w.Duration), w.Bytes, w.Rows} {
		dst = binary.AppendUvarint(dst, uint64(max(v, 0)))
	}
	dst = append(dst, byte(role))
	return binary.AppendUvarint(dst, uint64(n))
}
